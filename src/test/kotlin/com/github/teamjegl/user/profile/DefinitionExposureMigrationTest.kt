package com.github.teamjegl.user.profile

import org.assertj.core.api.Assertions.assertThat
import org.assertj.core.api.Assertions.assertThatThrownBy
import org.flywaydb.core.Flyway
import org.junit.jupiter.api.Test
import org.springframework.dao.DataIntegrityViolationException
import org.springframework.jdbc.core.simple.JdbcClient
import org.springframework.jdbc.datasource.DriverManagerDataSource
import org.testcontainers.junit.jupiter.Container
import org.testcontainers.junit.jupiter.Testcontainers
import org.testcontainers.postgresql.PostgreSQLContainer
import java.util.UUID

@Testcontainers
class DefinitionExposureMigrationTest {
    @Test
    fun `V18 keeps stored awards, starts without any state and validates every column`() {
        val dataSource = DriverManagerDataSource(postgres.jdbcUrl, postgres.username, postgres.password)
        val jdbc = JdbcClient.create(dataSource)
        migrate(dataSource, "17")
        val awardId = newProfileId()
        jdbc
            .sql(
                """
                insert into profile_badge_ownership(
                    award_id, badge_id, user_id, badge_visibility, award_sequence, source_type, source_id, granted_at
                ) values (:award, :badge, :user, 'PUBLIC', 1, 'ADMIN_GRANT', :source, now())
                """.trimIndent(),
            ).param("award", awardId)
            .param("badge", newProfileId())
            .param("user", newProfileId())
            .param("source", newProfileId())
            .update()

        migrate(dataSource, "18")

        assertThat(jdbc.count("profile_badge_ownership")).isEqualTo(1)
        // Existing definitions get no assumed state: a missing row means unknown.
        assertThat(jdbc.count("profile_definition_exposure")).isZero()

        val id = newProfileId()
        jdbc.insert("'BADGE'", id, "'PUBLIC'", "1")
        jdbc.insert("'TITLE'", id, "'HIDDEN'", "9223372036854775807")
        val rejected =
            listOf(
                listOf("'BADGE'", "'HIDDEN'", "2") to id,
                listOf("'THEME'", "'HIDDEN'", "1") to newProfileId(),
                listOf("'BADGE'", "'UNKNOWN'", "1") to newProfileId(),
                listOf("'BADGE'", "null", "1") to newProfileId(),
                listOf("'BADGE'", "default", "1") to newProfileId(),
                listOf("'BADGE'", "'PUBLIC'", "0") to newProfileId(),
                listOf("'BADGE'", "'PUBLIC'", "default") to newProfileId(),
            )
        for ((values, definitionId) in rejected) {
            assertThatThrownBy { jdbc.insert(values[0], definitionId, values[1], values[2]) }
                .describedAs(values.toString())
                .isInstanceOf(DataIntegrityViolationException::class.java)
        }
    }

    private fun migrate(
        dataSource: DriverManagerDataSource,
        target: String,
    ) {
        Flyway
            .configure()
            .dataSource(dataSource)
            .target(target)
            .load()
            .migrate()
    }

    private fun JdbcClient.count(name: String): Int = sql("select count(*) from $name").query(Int::class.java).single()

    private fun JdbcClient.insert(
        kind: String,
        definitionId: UUID,
        visibility: String,
        version: String,
    ) {
        sql(
            """
            insert into profile_definition_exposure(award_kind, definition_id, visibility, version)
            values ($kind, :id, $visibility, $version)
            """.trimIndent(),
        ).param("id", definitionId).update()
    }

    companion object {
        @Container
        @JvmStatic
        val postgres = PostgreSQLContainer("postgres:17-alpine")
    }
}
