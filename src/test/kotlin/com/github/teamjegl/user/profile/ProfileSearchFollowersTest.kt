package com.github.teamjegl.user.profile

import org.assertj.core.api.Assertions.assertThat
import org.assertj.core.api.Assertions.assertThatThrownBy
import org.flywaydb.core.Flyway
import org.junit.jupiter.api.AfterEach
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

/**
 * Issue #8 and D-V41-104: FOLLOWERS nicknames reach followers only, blocked users never appear, and each request
 * scans a fixed window whose cursor is the last scanned candidate.
 */
@Testcontainers
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
class ProfileSearchFollowersTest {
    private val dataSource by lazy { DriverManagerDataSource(postgres.jdbcUrl, postgres.username, postgres.password) }
    private val jdbc by lazy { JdbcClient.create(dataSource) }
    private val viewer = id(999)
    private val followees = mutableSetOf<UUID>()
    private val blocked = mutableSetOf<UUID>()
    private val unanswered = mutableSetOf<UUID>()
    private val calls = mutableListOf<List<UUID>>()
    private var available = true
    private val port =
        ProfileViewerRelationPort { viewerId, ownerIds ->
            assertThat(viewerId).isEqualTo(viewer)
            assertThat(ownerIds).doesNotContain(viewer)
            calls += ownerIds.toList()
            if (!available) return@ProfileViewerRelationPort emptyMap()
            ownerIds.filter { it !in unanswered }.associateWith {
                when (it) {
                    in blocked -> ViewerRelation.BLOCKED
                    in followees -> ViewerRelation.FOLLOWING
                    else -> ViewerRelation.NONE
                }
            }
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
        blocked.clear()
        unanswered.clear()
        calls.clear()
        available = true
    }

    /** Removes what [equipBadge] inserted, so no equipment, slot or ownership row reaches another test. */
    @AfterEach
    fun removeEquippedBadges() {
        for (table in listOf("profile_badge_slot", "profile_equipment", "profile_badge_ownership")) {
            jdbc.sql("delete from $table").update()
        }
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
    fun `social outage keeps PUBLIC candidates, hides FOLLOWERS candidates and calls social once per page`() {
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
    fun `view scope rules apply equally to search items and page information`() {
        val store = ProfileEquipmentStore(jdbc, mock(BadgeOwnership::class.java), mock(TitleOwnership::class.java))
        val scoped = ProfileSearch(jdbc, store, port, cursors)
        val before = scoped.search(viewer, "Fol", 3, null)
        val awards = listOf(1, 2, 999).associate { id(it) to equipBadge(id(it), BadgeOwnershipVisibility.HIDDEN) }

        val after = scoped.search(viewer, "Fol", 3, null)
        assertThat(after.items.map { it["userId"] }).containsExactly(id(1), id(2))
        assertThat(after.items).isEqualTo(before.items)
        assertThat(after.hasNext).isEqualTo(before.hasNext)
        assertThat(cursors.decode(viewer, "Fol", after.nextCursor!!))
            .isEqualTo(cursors.decode(viewer, "Fol", before.nextCursor!!))

        val own = scoped.search(viewer, "Fol_me", 3, null).items.single()
        val slot = awards.getValue(viewer)
        assertThat(own)
            .containsEntry("representativeBadgeId", slot.badgeId)
            .containsEntry("equipment", PublicProfileEquipment(badgeSlots = listOf(slot)))
            .containsEntry("appearance", ProfileEquipment(badgeSlots = listOf(slot)).appearance())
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
        // Each request scans exactly one candidate, so every hidden row costs one empty page and nothing more.
        assertThat(pages).hasSize(32)
        assertThat(pages.filter { it.items.isEmpty() && it.hasNext }).hasSize(30)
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

        // Cursors point at the last scanned candidate, here mostly hidden rows; those must stay opaque.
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

    @Test
    fun `blocked candidates are dropped like missing users and never reach any page`() {
        blocked += setOf(id(1), id(2), id(7))

        // id(2) is followed but blocked: the block wins.
        for (limit in 1..7) {
            assertThat(paginate("Fol", limit)).describedAs("limit %d", limit).containsExactly(id(4), id(6), id(999))
        }
        assertThat(paginate("Fol_me", 1)).containsExactly(id(999))
        assertThat(calls).isEmpty()
    }

    @Test
    fun `the scan window, the social calls and the cursor do not depend on block or hide results`() {
        for (limit in 1..7) {
            val open = trace("Fol", limit)
            blocked += (1..8).map(::id)
            followees.clear()
            val closed = trace("Fol", limit)
            blocked.clear()
            available = false
            val outage = trace("Fol", limit)
            available = true
            followees += setOf(id(2), id(4), id(6), id(8))

            assertThat(closed).describedAs("limit %d", limit).isEqualTo(open)
            assertThat(outage).describedAs("limit %d", limit).isEqualTo(open)
            // Every page but the last scans exactly `limit` candidates and sends them in one call.
            assertThat(open.dropLast(1)).allSatisfy { (ids, _) -> assertThat(ids).hasSize(limit) }
        }
    }

    @Test
    fun `a failed chunk keeps its PUBLIC candidates and drops its FOLLOWERS candidates`() {
        unanswered += setOf(id(1), id(2), id(7))

        val items = search.search(viewer, "Fol", 10, null).items.associateBy { it["userId"] }

        // id(2) is followed but unconfirmed, so it is hidden; id(4) and id(6) were confirmed in the same request.
        assertThat(items.keys).containsExactly(id(1), id(4), id(6), id(7), id(999))
        assertThat(items.getValue(id(7))).containsKey("nickname").doesNotContainKey("bio")
        assertThat(calls).hasSize(1)
    }

    @Test
    fun `a full page cursor resumes right after the last scanned candidate without skipping the peeked row`() {
        // Scan order: 1 2 3 4 6 7 999 (5 is PRIVATE, 8 is not searchable). With limit 3 the first request scans
        // 1..3 and only peeks at 4; 3 is hidden, so the page is short and the cursor still points at 3.
        val first = search.search(viewer, "Fol", 3, null)
        assertThat(first.items.map { it["userId"] }).containsExactly(id(1), id(2))
        assertThat(first.hasNext).isTrue()
        assertThat(cursors.decode(viewer, "Fol", first.nextCursor!!)?.userId).isEqualTo(id(3))
        assertThat(calls.single()).containsExactly(id(1), id(2), id(3))

        calls.clear()
        val second = search.search(viewer, "Fol", 3, first.nextCursor)
        assertThat(second.items.map { it["userId"] }).containsExactly(id(4), id(6), id(7))
        assertThat(cursors.decode(viewer, "Fol", second.nextCursor!!)?.userId).isEqualTo(id(7))
        assertThat(calls.single()).containsExactly(id(4), id(6), id(7))

        calls.clear()
        val last = search.search(viewer, "Fol", 3, second.nextCursor)
        assertThat(last.items.map { it["userId"] }).containsExactly(id(999))
        assertThat(last.hasNext).isFalse()
        assertThat(last.nextCursor).isNull()
        // The viewer's own row is never sent to social.
        assertThat(calls).isEmpty()
    }

    /** Pages through [query] and records, per request, the ids sent to social and the decoded cursor. */
    private fun trace(
        query: String,
        limit: Int,
    ): List<Pair<List<UUID>, ProfileSearchCursors.Position?>> {
        val trace = mutableListOf<Pair<List<UUID>, ProfileSearchCursors.Position?>>()
        var cursor: String? = null
        do {
            calls.clear()
            val page = search.search(viewer, query, limit, cursor)
            val position = page.nextCursor?.let { cursors.decode(viewer, query, it) }
            trace += calls.flatten() to position
            assertThat(calls.size).isLessThanOrEqualTo(1)
            cursor = page.nextCursor
        } while (page.hasNext)
        return trace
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

    private fun equipBadge(
        userId: UUID,
        visibility: BadgeOwnershipVisibility,
    ): EquippedBadgeSlot {
        val slot = EquippedBadgeSlot(0, newProfileId(), newProfileId(), visibility)
        jdbc
            .sql(
                """
                with award as (
                    insert into profile_badge_ownership (award_id, badge_id, user_id, badge_visibility, award_sequence,
                        source_type, source_id, granted_at)
                    values (:award, :badge, :user, :visibility, 1, 'ADMIN_GRANT', :award, now())
                ), equipment as (
                    insert into profile_equipment (equipment_id, user_id, version) values (:equipment, :user, 1)
                )
                insert into profile_badge_slot (equipment_id, slot_index, award_id, badge_id)
                values (:equipment, 0, :award, :badge)
                """.trimIndent(),
            ).param("award", slot.awardId)
            .param("badge", slot.badgeId)
            .param("user", userId)
            .param("visibility", visibility.name)
            .param("equipment", newProfileId())
            .update()
        return slot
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
