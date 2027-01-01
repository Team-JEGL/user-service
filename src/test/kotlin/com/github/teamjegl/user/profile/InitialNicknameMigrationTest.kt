package com.github.teamjegl.user.profile

import org.assertj.core.api.Assertions.assertThat
import org.flywaydb.core.Flyway
import org.junit.jupiter.api.Test
import org.springframework.jdbc.core.simple.JdbcClient
import org.springframework.jdbc.datasource.DriverManagerDataSource
import org.testcontainers.junit.jupiter.Container
import org.testcontainers.junit.jupiter.Testcontainers
import org.testcontainers.postgresql.PostgreSQLContainer
import java.util.UUID

@Testcontainers
class InitialNicknameMigrationTest {
    @Test
    fun `migration replaces legacy defaults and preserves chosen nicknames and cooldowns`() {
        val dataSource = dataSourceFor("v6_test")
        Flyway
            .configure()
            .dataSource(dataSource)
            .schemas("v6_test")
            .target("5")
            .load()
            .migrate()
        val jdbc = JdbcClient.create(dataSource)
        val legacyId = UUID.randomUUID()
        val chosenId = UUID.randomUUID()
        val historicalId = UUID.randomUUID()
        insertLegacyProfiles(jdbc, legacyId, chosenId, historicalId)
        val chosenQuery = jdbc.sql("select * from profile where user_id = :id").param("id", chosenId)
        val chosenBefore = chosenQuery.query().singleRow()
        val historicalQuery = jdbc.sql("select * from profile where user_id = :id").param("id", historicalId)
        val historicalBefore = historicalQuery.query().singleRow()

        Flyway
            .configure()
            .dataSource(dataSource)
            .schemas("v6_test")
            .target("6")
            .load()
            .migrate()

        val legacy =
            jdbc
                .sql("select * from profile where user_id = :id")
                .param("id", legacyId)
                .query()
                .singleRow()
        assertThat(legacy["nickname"] as String).matches("user_[0-9a-f]{15}").doesNotContain(legacyId.toString())
        assertThat(legacy["revision"]).isEqualTo(1L)
        assertThat(legacy["nickname_changed_at"]).isNull()
        assertThat(chosenQuery.query().singleRow()).isEqualTo(chosenBefore)
        assertThat(historicalQuery.query().singleRow()).isEqualTo(historicalBefore)

        val newId = UUID.randomUUID()
        val nickname =
            jdbc
                .sql(
                    """
                    insert into profile(user_id, locale, time_zone, level, created_at, updated_at)
                    values (:id, 'ko', 'UTC', 0, now(), now())
                    returning nickname
                    """.trimIndent(),
                ).param("id", newId)
                .query(String::class.java)
                .single()
        assertThat(nickname).matches("user_[0-9a-f]{15}").doesNotContain(newId.toString())
    }

    @Test
    fun `V19 migration updates default initial nickname to 10 characters while preserving existing nicknames`() {
        val dataSource = dataSourceFor("v19_test")
        Flyway
            .configure()
            .dataSource(dataSource)
            .schemas("v19_test")
            .target("18")
            .load()
            .migrate()
        val jdbc = JdbcClient.create(dataSource)
        val existingAutoId = UUID.randomUUID()
        val existingLongId = UUID.randomUUID()
        jdbc
            .sql(
                """
                insert into profile(
                    user_id, nickname, locale, time_zone, level, created_at, updated_at,
                    revision, nickname_changed_at
                ) values
                    (:autoId, default, 'ko', 'UTC', 0, now(), now(), 0, null),
                    (:longId, 'legacy_long_15_ch', 'ko', 'UTC', 0, now(), now(), 1, now())
                """.trimIndent(),
            ).param("autoId", existingAutoId)
            .param("longId", existingLongId)
            .update()
        val autoBefore = queryNickname(jdbc, existingAutoId)
        assertThat(autoBefore).matches("user_[0-9a-f]{15}")

        Flyway
            .configure()
            .dataSource(dataSource)
            .schemas("v19_test")
            .target("19")
            .load()
            .migrate()

        assertThat(queryNickname(jdbc, existingAutoId)).isEqualTo(autoBefore)
        assertThat(queryNickname(jdbc, existingLongId)).isEqualTo("legacy_long_15_ch")

        val newId = UUID.randomUUID()
        val newNickname =
            jdbc
                .sql(
                    """
                    insert into profile(user_id, locale, time_zone, level, created_at, updated_at)
                    values (:id, 'ko', 'UTC', 0, now(), now())
                    returning nickname
                    """.trimIndent(),
                ).param("id", newId)
                .query(String::class.java)
                .single()
        assertThat(newNickname).matches("u_[0-9a-f]{8}").hasSize(10)
        assertThat(nicknamePattern.matches(newNickname)).isTrue()
    }

    private fun dataSourceFor(schema: String): DriverManagerDataSource {
        val sep = if ('?' in postgres.jdbcUrl) '&' else '?'
        return DriverManagerDataSource(
            "${postgres.jdbcUrl}${sep}currentSchema=$schema",
            postgres.username,
            postgres.password,
        )
    }

    private fun queryNickname(
        jdbc: JdbcClient,
        userId: UUID,
    ): String =
        jdbc
            .sql("select nickname from profile where user_id = :id")
            .param("id", userId)
            .query(String::class.java)
            .single()

    private fun insertLegacyProfiles(
        jdbc: JdbcClient,
        legacyId: UUID,
        chosenId: UUID,
        historicalId: UUID,
    ) {
        jdbc
            .sql(
                """
                insert into profile(
                    user_id, nickname, locale, time_zone, level, created_at, updated_at,
                    revision, nickname_changed_at
                ) values
                    (:legacyId, :legacyNickname, 'ko', 'UTC', 0, now(), now(), 0, null),
                    (:chosenId, 'chosen_name', 'ko', 'UTC', 0, now(), now(), 4, now()),
                    (:historicalId, :historicalNickname, 'ko', 'UTC', 0, now(), now(), 1, null)
                """.trimIndent(),
            ).param("legacyId", legacyId)
            .param("legacyNickname", "old prefix $legacyId")
            .param("chosenId", chosenId)
            .param("historicalId", historicalId)
            .param("historicalNickname", "chosen-$historicalId")
            .update()
    }

    companion object {
        @Container
        @JvmStatic
        val postgres = PostgreSQLContainer("postgres:17-alpine")
    }
}
