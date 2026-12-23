package com.github.teamjegl.user.profile

import org.assertj.core.api.Assertions.assertThat
import org.assertj.core.api.Assertions.assertThatThrownBy
import org.flywaydb.core.Flyway
import org.junit.jupiter.api.BeforeAll
import org.junit.jupiter.api.BeforeEach
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.TestInstance
import org.mockito.Mockito.mock
import org.springframework.jdbc.core.simple.JdbcClient
import org.springframework.jdbc.datasource.DriverManagerDataSource
import org.testcontainers.junit.jupiter.Container
import org.testcontainers.junit.jupiter.Testcontainers
import org.testcontainers.postgresql.PostgreSQLContainer
import java.nio.ByteBuffer
import java.util.Base64
import java.util.UUID

/** Issue #8: FOLLOWERS nicknames reach followers only, with exact page sizes and cursors. */
@Testcontainers
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
class ProfileSearchFollowersTest {
    private val dataSource by lazy { DriverManagerDataSource(postgres.jdbcUrl, postgres.username, postgres.password) }
    private val jdbc by lazy { JdbcClient.create(dataSource) }
    private val viewer = id(999)
    private val followees = mutableSetOf<UUID>()
    private val calls = mutableListOf<List<UUID>>()
    private var available = true
    private val port =
        ProfileViewerRelationPort { viewerId, ownerIds ->
            assertThat(viewerId).isEqualTo(viewer)
            assertThat(ownerIds).doesNotContain(viewer)
            calls += ownerIds.toList()
            if (available) ownerIds.filter { it in followees }.toSet() else null
        }
    private val cursors = ProfileSearchCursors("test-secret-".repeat(4))
    private val search by lazy { ProfileSearch(jdbc, mock(ProfileEquipmentStore::class.java), port, cursors) }

    @BeforeAll
    fun migrateAndSeed() {
        Flyway
            .configure()
            .dataSource(dataSource)
            .load()
            .migrate()
        // "Fol" scenario: mixed visibilities in one ordered range.
        insert(1, "Fol_a", Visibility.PUBLIC)
        insert(2, "Fol_a", Visibility.FOLLOWERS)
        insert(3, "Fol_a", Visibility.FOLLOWERS)
        insert(4, "Fol_a", Visibility.FOLLOWERS)
        insert(5, "Fol_a", Visibility.PRIVATE)
        insert(6, "Fol_b", Visibility.FOLLOWERS)
        insert(7, "Fol_b", Visibility.PUBLIC, bio = Visibility.FOLLOWERS)
        insert(8, "Fol_b", Visibility.FOLLOWERS, searchable = false)
        insert(999, "Fol_me", Visibility.FOLLOWERS)
        // "Gap" scenario: a long run of hidden FOLLOWERS rows between two visible rows.
        insert(100, "Gap_a", Visibility.PUBLIC)
        for (index in 101..130) insert(index, "Gap_b", Visibility.FOLLOWERS)
        insert(131, "Gap_c", Visibility.PUBLIC)
    }

    @BeforeEach
    fun reset() {
        followees.clear()
        followees += setOf(id(2), id(4), id(6), id(8))
        calls.clear()
        available = true
    }

    @Test
    fun `followers find FOLLOWERS nicknames at every page size and cursor boundary`() {
        // id(3) is not followed (or blocked: social reports blocked as not-following), id(5) is PRIVATE,
        // id(8) is not searchable even though followed.
        val expected = listOf(1, 2, 4, 6, 7, 999).map(::id)
        for (limit in 1..7) {
            assertThat(paginate("Fol", limit)).describedAs("limit %d", limit).isEqualTo(expected)
        }
    }

    @Test
    fun `non-followers see only PUBLIC nicknames and their own row`() {
        followees.clear()

        assertThat(paginate("Fol", 2)).containsExactly(id(1), id(7), id(999))
    }

    @Test
    fun `social outage hides FOLLOWERS candidates and calls social at most once per page`() {
        available = false

        for (limit in 1..3) {
            calls.clear()
            assertThat(paginate("Fol", limit, maxCallsPerPage = 1)).containsExactly(id(1), id(7), id(999))
        }
    }

    @Test
    fun `items use the same follower decision as the page filter`() {
        val follower = search.search(viewer, "Fol_b", 10, null).items.associateBy { it["userId"] }
        assertThat(follower.keys).containsExactly(id(6), id(7))
        assertThat(follower.getValue(id(7))).containsKey("nickname").doesNotContainKey("bio")

        followees += id(7)
        assertThat(search.search(viewer, "Fol_b", 10, null).items.single { it["userId"] == id(7) })
            .containsEntry("bio", "bio-7")

        available = false
        val outage = search.search(viewer, "Fol_b", 10, null).items.single()
        assertThat(outage).containsEntry("userId", id(7)).doesNotContainKey("bio")
    }

    @Test
    fun `a long hidden run returns short pages with a resumable cursor instead of skipping rows`() {
        val pages = mutableListOf<ProfileSearchPage>()
        var cursor: String? = null
        do {
            val page = search.search(viewer, "Gap", 1, cursor)
            pages += page
            cursor = page.nextCursor
        } while (page.hasNext)

        assertThat(pages.flatMap { it.items }.map { it["userId"] }).containsExactly(id(100), id(131))
        assertThat(pages).allSatisfy { assertThat(it.items).hasSizeLessThanOrEqualTo(1) }
        // The budget stops a request after five batches of two rows, so the hidden run takes several requests.
        assertThat(pages.filter { it.items.isEmpty() && it.hasNext }).isNotEmpty()
        assertThat(pages.last().nextCursor).isNull()
    }

    @Test
    fun `cursors that stop on hidden rows reveal neither the hidden user nor the nickname`() {
        followees.clear()
        val hidden = (101..130).map(::id)
        val issued = mutableListOf<String>()
        var cursor: String? = null
        do {
            val page = search.search(viewer, "Gap", 1, cursor)
            cursor = page.nextCursor
            cursor?.let { issued += it }
        } while (page.hasNext)

        // The scan budget makes some cursors resume after a hidden row; those are the ones that must stay opaque.
        val positions = issued.map { requireNotNull(cursors.decode(viewer, "Gap", it)) }
        assertThat(positions.map { it.userId }).containsAnyElementsOf(hidden)
        for (value in issued) {
            val bytes = Base64.getUrlDecoder().decode(value)
            val text = bytes.decodeToString()
            assertThat(text).doesNotContain("Gap")
            for (userId in hidden + id(100) + id(131)) {
                assertThat(text).doesNotContain(userId.toString()).doesNotContain(userId.toString().takeLast(12))
                assertThat(bytes.asList().windowed(UUID_BYTES)).doesNotContain(raw(userId).asList())
            }
        }
        // A cursor is bound to the viewer and the query and cannot be forged or altered.
        val sample = issued.first()
        val other = id(998)
        assertThatProblem { search.search(other, "Gap", 1, sample) }
        assertThatProblem { search.search(viewer, "Gap_", 1, sample) }
        val flipped = Base64.getUrlDecoder().decode(sample).also { it[it.size - 1] = (it.last() + 1).toByte() }
        assertThatProblem { search.search(viewer, "Gap", 1, base64(flipped)) }
        val legacy = "Gap:1:${hidden.first()}".encodeToByteArray()
        assertThatProblem { search.search(viewer, "Gap", 1, base64(legacy)) }
        val foreign = ProfileSearchCursors("another-secret-".repeat(3)).encode(viewer, "Gap", positions.first())
        assertThatProblem { search.search(viewer, "Gap", 1, foreign) }
    }

    @Test
    fun `the last full page reports no next page`() {
        val page = search.search(viewer, "Fol_b", 2, null)

        assertThat(page.items.map { it["userId"] }).containsExactly(id(6), id(7))
        assertThat(page.hasNext).isFalse()
        assertThat(page.nextCursor).isNull()
    }

    private fun paginate(
        query: String,
        limit: Int,
        maxCallsPerPage: Int = Int.MAX_VALUE,
    ): List<UUID> {
        val seen = mutableListOf<UUID>()
        var cursor: String? = null
        do {
            calls.clear()
            val page = search.search(viewer, query, limit, cursor)
            assertThat(page.items).hasSizeLessThanOrEqualTo(limit)
            assertThat(calls.size).isLessThanOrEqualTo(maxCallsPerPage)
            assertThat(page.nextCursor != null).isEqualTo(page.hasNext)
            page.items.forEach { seen += it["userId"] as UUID }
            cursor = page.nextCursor
        } while (page.hasNext)
        assertThat(seen).doesNotHaveDuplicates()
        return seen
    }

    private fun insert(
        index: Int,
        nickname: String,
        visibility: Visibility,
        bio: Visibility = Visibility.PUBLIC,
        searchable: Boolean = true,
    ) {
        jdbc
            .sql(
                """
                insert into profile (user_id, nickname, bio, locale, time_zone, level, created_at, updated_at,
                    nickname_visibility, bio_visibility, searchable)
                values (:id, :nickname, :bio, 'ko', 'Asia/Seoul', 1, now(), now(), :visibility, :bioVisibility,
                    :searchable)
                """.trimIndent(),
            ).param("id", id(index))
            .param("nickname", nickname)
            .param("bio", "bio-$index")
            .param("visibility", visibility.name)
            .param("bioVisibility", bio.name)
            .param("searchable", searchable)
            .update()
    }

    private fun assertThatProblem(call: () -> Unit) {
        assertThatThrownBy(call).isInstanceOfSatisfying(ProfileProblem::class.java) {
            assertThat(it.code).isEqualTo("PAGINATION_CURSOR_INVALID")
        }
    }

    private fun base64(bytes: ByteArray): String = Base64.getUrlEncoder().withoutPadding().encodeToString(bytes)

    private fun raw(id: UUID): ByteArray =
        ByteBuffer
            .allocate(UUID_BYTES)
            .putLong(id.mostSignificantBits)
            .putLong(id.leastSignificantBits)
            .array()

    private fun id(index: Int): UUID = UUID.fromString("01a22161-fe80-7000-8000-%012d".format(index))

    companion object {
        @Container
        @JvmStatic
        val postgres = PostgreSQLContainer("postgres:17-alpine")
        private const val UUID_BYTES = 16
    }
}
