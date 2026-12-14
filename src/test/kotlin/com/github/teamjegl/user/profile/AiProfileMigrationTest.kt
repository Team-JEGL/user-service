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
class AiProfileMigrationTest {
    @Test
    fun `V9 migration preserves V8 data and enforces ai_config_version and actor_kind immutability`() {
        val dataSource = DriverManagerDataSource(postgres.jdbcUrl, postgres.username, postgres.password)
        Flyway
            .configure()
            .dataSource(dataSource)
            .target("8")
            .load()
            .migrate()
        val jdbc = JdbcClient.create(dataSource)
        val humanId = newProfileId()
        val preExistingAiId = newProfileId()
        seedHumanProfile(jdbc, humanId)
        seedV8AiProfile(jdbc, preExistingAiId)
        val before =
            jdbc
                .sql("select * from profile where user_id = :id")
                .param("id", humanId)
                .query()
                .singleRow()

        Flyway
            .configure()
            .dataSource(dataSource)
            .target("9")
            .load()
            .migrate()

        val after =
            jdbc
                .sql("select * from profile where user_id = :id")
                .param("id", humanId)
                .query()
                .singleRow()
        before.forEach { (column, value) -> assertThat(after[column]).isEqualTo(value) }
        assertThat(after["ai_config_version"]).isNull()
        val backfilledVersion =
            jdbc
                .sql("select ai_config_version from profile where user_id = :id")
                .param("id", preExistingAiId)
                .query(Long::class.java)
                .single()
        assertThat(backfilledVersion).isEqualTo(1L)

        verifyHumanConstraints(jdbc, humanId)
        verifyAiInsertConstraints(jdbc)
        verifyAiUpdateConstraints(jdbc)
    }

    private fun seedHumanProfile(
        jdbc: JdbcClient,
        userId: UUID,
    ) {
        jdbc
            .sql(
                """
                insert into profile(user_id, nickname, locale, time_zone, level, created_at, updated_at)
                values (:id, 'HumanSeed', 'ko-KR', 'Asia/Seoul', 1, now(), now())
                """.trimIndent(),
            ).param("id", userId)
            .update()
    }

    private fun seedV8AiProfile(
        jdbc: JdbcClient,
        userId: UUID,
    ) {
        jdbc
            .sql(
                """
                insert into profile(user_id, nickname, locale, time_zone, level, actor_kind, created_at, updated_at)
                values (:id, 'PreV9Ai', 'ko-KR', 'Asia/Seoul', 1, 'AI', now(), now())
                """.trimIndent(),
            ).param("id", userId)
            .update()
    }

    private fun verifyHumanConstraints(
        jdbc: JdbcClient,
        humanId: UUID,
    ) {
        assertThatThrownBy {
            jdbc
                .sql("update profile set ai_config_version = 1 where user_id = :id")
                .param("id", humanId)
                .update()
        }.isInstanceOf(DataIntegrityViolationException::class.java)

        assertThatThrownBy {
            jdbc
                .sql("update profile set actor_kind = 'AI', ai_config_version = 1 where user_id = :id")
                .param("id", humanId)
                .update()
        }.isInstanceOf(DataIntegrityViolationException::class.java)
    }

    private fun verifyAiInsertConstraints(jdbc: JdbcClient) {
        val invalidNullVersionId = newProfileId()
        assertThatThrownBy {
            jdbc
                .sql(
                    """
                    insert into profile(
                        user_id, nickname, locale, time_zone, level, actor_kind, ai_config_version,
                        created_at, updated_at
                    )
                    values (:id, 'AiNullVer', 'ko-KR', 'Asia/Seoul', 1, 'AI', null, now(), now())
                    """.trimIndent(),
                ).param("id", invalidNullVersionId)
                .update()
        }.isInstanceOf(DataIntegrityViolationException::class.java)

        val invalidZeroVersionId = newProfileId()
        assertThatThrownBy {
            jdbc
                .sql(
                    """
                    insert into profile(
                        user_id, nickname, locale, time_zone, level, actor_kind, ai_config_version,
                        created_at, updated_at
                    )
                    values (:id, 'AiZeroVer', 'ko-KR', 'Asia/Seoul', 1, 'AI', 0, now(), now())
                    """.trimIndent(),
                ).param("id", invalidZeroVersionId)
                .update()
        }.isInstanceOf(DataIntegrityViolationException::class.java)
    }

    private fun verifyAiUpdateConstraints(jdbc: JdbcClient) {
        val aiId = newProfileId()
        jdbc
            .sql(
                """
                insert into profile(
                    user_id, nickname, locale, time_zone, level, actor_kind, ai_config_version,
                    created_at, updated_at
                )
                values (:id, 'AiValid', 'ko-KR', 'Asia/Seoul', 1, 'AI', 2, now(), now())
                """.trimIndent(),
            ).param("id", aiId)
            .update()

        assertThatThrownBy {
            jdbc
                .sql("update profile set actor_kind = 'HUMAN', ai_config_version = null where user_id = :id")
                .param("id", aiId)
                .update()
        }.isInstanceOf(DataIntegrityViolationException::class.java)

        assertThatThrownBy {
            jdbc
                .sql("update profile set ai_config_version = 1 where user_id = :id")
                .param("id", aiId)
                .update()
        }.isInstanceOf(DataIntegrityViolationException::class.java)

        jdbc
            .sql("update profile set ai_config_version = 3 where user_id = :id")
            .param("id", aiId)
            .update()
        val version =
            jdbc
                .sql("select ai_config_version from profile where user_id = :id")
                .param("id", aiId)
                .query(Long::class.java)
                .single()
        assertThat(version).isEqualTo(3L)
    }

    companion object {
        @Container
        @JvmStatic
        val postgres = PostgreSQLContainer("postgres:16-alpine")
    }
}
