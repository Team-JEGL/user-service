package com.github.teamjegl.user.profile

import org.assertj.core.api.Assertions.assertThat
import org.flywaydb.core.Flyway
import org.junit.jupiter.api.BeforeAll
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.TestInstance
import org.springframework.jdbc.core.simple.JdbcClient
import org.springframework.jdbc.datasource.DriverManagerDataSource
import org.testcontainers.junit.jupiter.Container
import org.testcontainers.junit.jupiter.Testcontainers
import org.testcontainers.postgresql.PostgreSQLContainer
import java.util.UUID

/** Regression tests for #12: the range form must return exactly what the LIKE-only form returned. */
@Testcontainers
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
class ProfileSearchQueryTest {
    private val dataSource by lazy { DriverManagerDataSource(postgres.jdbcUrl, postgres.username, postgres.password) }
    private val jdbc by lazy { JdbcClient.create(dataSource) }
    private val viewer = UUID.fromString("01a22161-fe80-7000-8000-0000000000ff")
    private val rows = mutableListOf<Row>()

    @BeforeAll
    fun migrateAndSeed() {
        Flyway
            .configure()
            .dataSource(dataSource)
            .load()
            .migrate()
        val nicknames =
            listOf(
                "Page_테스트",
                "Page_테스트",
                "Page_테스트1",
                "PageX테스트",
                "page_테스트",
                "Pa`x",
                "Pa_",
                "가힣",
                "가힣a",
                "가\uD7A4",
                "힣힣",
                "힣",
                MAX_KOREAN,
                MAX_KOREAN.dropLast(1) + "나",
                "ab9",
                "ab9z",
                "ab:",
                "AZ",
                "AZ_",
                "A[",
                "az",
                "a{",
                "a_b",
                "axb",
                MAX_ASCII,
                MAX_ASCII.dropLast(1),
            )
        nicknames.forEachIndexed { index, nickname -> insert(nickname, index, Visibility.PUBLIC, true) }
        // Visibility and searchable must keep their meaning: PUBLIC, FOLLOWERS candidates (filtered later by
        // ProfileSearch) or the viewer's own row are returned.
        insert("Page_테스트", 90, Visibility.PRIVATE, true)
        insert("Page_테스트", 91, Visibility.FOLLOWERS, true)
        insert("Page_비공개", 92, Visibility.PUBLIC, false)
        insert("Page_내것", -1, Visibility.PRIVATE, true)
        jdbc.sql("analyze profile").update()
    }

    @Test
    fun `prefix upper bound increments the last code point`() {
        assertThat(prefixUpperBound("ab")).isEqualTo("ac")
        assertThat(prefixUpperBound("user_")).isEqualTo("user`")
        assertThat(prefixUpperBound("AZ")).isEqualTo("A[")
        assertThat(prefixUpperBound("가힣")).isEqualTo("가\uD7A4")
        assertThat(prefixUpperBound(MAX_KOREAN)).isEqualTo(MAX_KOREAN.dropLast(1) + "\uD7A4")
        assertThat(prefixUpperBound("a\uD7FF")).isEqualTo("a\uE000")
        assertThat(prefixUpperBound("a\uD83D\uDE00")).isEqualTo("a\uD83D\uDE01")
        assertThat(prefixUpperBound("a" + String(Character.toChars(Character.MAX_CODE_POINT)))).isEqualTo("b")
        assertThat(prefixUpperBound(String(Character.toChars(Character.MAX_CODE_POINT)))).isNull()
        assertThat(prefixUpperBound("")).isNull()
    }

    @Test
    fun `range search returns the same pages as the LIKE-only search`() {
        val queries =
            listOf(
                "Pa",
                "Pa_",
                "Page",
                "Page_테스트",
                "page",
                "PageX",
                "가힣",
                "힣",
                "힣힣",
                MAX_KOREAN,
                MAX_KOREAN.dropLast(1),
                "ab",
                "ab9",
                "AZ",
                "A_",
                "az",
                "a_",
                MAX_ASCII,
                MAX_ASCII.dropLast(1),
                "zz",
            )
        for (query in queries) {
            val expected =
                rows
                    .filter { it.nickname.startsWith(query) && it.visible }
                    .sortedWith(compareBy({ if (it.nickname == query) 0 else 1 }, { it.userId.toString() }))
                    .map { it.userId }
            for (pageSize in listOf(1, 2, 100)) {
                assertThat(paginate(query, pageSize, SEARCH_SQL))
                    .describedAs("range %s/%d", query, pageSize)
                    .isEqualTo(expected)
                assertThat(paginate(query, pageSize, LEGACY_SQL))
                    .describedAs("like %s/%d", query, pageSize)
                    .isEqualTo(expected)
            }
        }
    }

    @Test
    fun `generic plan keeps the nickname range as an index condition`() {
        dataSource.connection.use { connection ->
            connection.createStatement().use { statement ->
                statement.execute("set plan_cache_mode = force_generic_plan")
                // The seeded table is tiny; disable sequential scans so the test checks index eligibility.
                statement.execute("set enable_seqscan = off")
                statement.execute(
                    "prepare range_page(varchar, uuid, varchar, integer, uuid, integer, varchar) as " +
                        positional(SEARCH_SQL),
                )
                val plan =
                    statement
                        .executeQuery(
                            "explain execute range_page('Page_테스트', '$viewer', 'Page!_테스트%', -1, " +
                                "'00000000-0000-0000-0000-000000000000', 21, 'Page_테스틀')",
                        ).use { result -> generateSequence { result.takeIf { it.next() }?.getString(1) }.toList() }
                assertThat(plan).anyMatch { it.contains("profile_searchable_nickname_idx") }
                assertThat(plan).anyMatch {
                    it.contains("Index Cond") && it.contains("~>=~ (\$1)") && it.contains("~<~ (\$7)")
                }
            }
        }
    }

    private fun paginate(
        query: String,
        pageSize: Int,
        sql: String,
    ): List<UUID> {
        val result = mutableListOf<UUID>()
        var rank = -1
        var id = UUID(0, 0)
        while (true) {
            val page =
                jdbc
                    .sql(sql)
                    .param("viewer", viewer)
                    .param("query", query)
                    .param("upper", requireNotNull(prefixUpperBound(query)))
                    .param("prefix", query.replace("_", "!_") + "%")
                    .param("rank", rank)
                    .param("id", id)
                    .param("size", pageSize + 1)
                    .query { row, _ -> row.getObject("user_id", UUID::class.java) to row.getInt("match_rank") }
                    .list()
            page.take(pageSize).forEach { result += it.first }
            if (page.size <= pageSize) return result
            rank = page[pageSize - 1].second
            id = page[pageSize - 1].first
        }
    }

    private fun insert(
        nickname: String,
        index: Int,
        visibility: Visibility,
        searchable: Boolean,
    ) {
        val userId = if (index < 0) viewer else UUID.fromString("01a22161-fe80-7000-8000-%012d".format(index))
        jdbc
            .sql(
                """
                insert into profile (user_id, nickname, locale, time_zone, level, created_at, updated_at,
                    nickname_visibility, searchable)
                values (:id, :nickname, 'ko', 'Asia/Seoul', 1, now(), now(), :visibility, :searchable)
                """.trimIndent(),
            ).param("id", userId)
            .param("nickname", nickname)
            .param("visibility", visibility.name)
            .param("searchable", searchable)
            .update()
        rows += Row(userId, nickname, searchable && (visibility != Visibility.PRIVATE || userId == viewer))
    }

    private fun positional(sql: String) =
        listOf("query", "viewer", "prefix", "rank", "id", "size", "upper").foldIndexed(sql) { index, text, name ->
            text.replace(":$name", "\$${index + 1}")
        }

    private data class Row(
        val userId: UUID,
        val nickname: String,
        val visible: Boolean,
    )

    companion object {
        private val MAX_KOREAN = "가".repeat(19) + "힣"
        private val MAX_ASCII = "Z".repeat(19) + "_"

        /** Form used before #12, kept to prove the range form did not change results (visibility as of #8). */
        private val LEGACY_SQL =
            """
            select * from (
                select profile.*, case when nickname = :query then 0 else 1 end as match_rank
                from profile
                where searchable and (nickname_visibility in ('PUBLIC', 'FOLLOWERS') or user_id = :viewer)
                    and nickname like :prefix escape '!'
            ) matches
            where (match_rank, user_id) > (:rank, :id)
            order by match_rank, user_id limit :size
            """.trimIndent()

        @Container
        @JvmStatic
        val postgres = PostgreSQLContainer("postgres:17-alpine")
    }
}
