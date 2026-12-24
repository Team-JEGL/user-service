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
class ActorTagsMigrationTest {
    @Test
    fun `V13 and V14 add and validate actor_tags while enforcing HUMAN and AI tag invariants`() {
        val dataSource = DriverManagerDataSource(postgres.jdbcUrl, postgres.username, postgres.password)
        Flyway
            .configure()
            .dataSource(dataSource)
            .target("12")
            .load()
            .migrate()
        val jdbc = JdbcClient.create(dataSource)
        val humanId = newProfileId()
        val aiId = newProfileId()
        seedPreV13Profiles(jdbc, humanId, aiId)

        Flyway
            .configure()
            .dataSource(dataSource)
            .target("14")
            .load()
            .migrate()

        val validated =
            jdbc
                .sql("select convalidated from pg_constraint where conname = 'profile_actor_tags_check'")
                .query(Boolean::class.java)
                .single()
        assertThat(validated).isTrue()
        assertThat(readActorTags(jdbc, humanId)).isEmpty()
        assertThat(readActorTags(jdbc, aiId)).isEmpty()

        verifyTagConstraints(jdbc, humanId, aiId)
    }

    private fun seedPreV13Profiles(
        jdbc: JdbcClient,
        humanId: UUID,
        aiId: UUID,
    ) {
        jdbc
            .sql(
                """
                insert into profile(user_id, nickname, locale, time_zone, level, created_at, updated_at)
                values (:id, 'HumanPreV13', 'ko-KR', 'Asia/Seoul', 1, now(), now())
                """.trimIndent(),
            ).param("id", humanId)
            .update()
        jdbc
            .sql(
                """
                insert into profile(
                    user_id, nickname, locale, time_zone, level, actor_kind, ai_config_version,
                    created_at, updated_at
                )
                values (:id, 'AiPreV13', 'ko-KR', 'Asia/Seoul', 1, 'AI', 1, now(), now())
                """.trimIndent(),
            ).param("id", aiId)
            .update()
    }

    private fun verifyTagConstraints(
        jdbc: JdbcClient,
        humanId: UUID,
        aiId: UUID,
    ) {
        // HUMAN profiles can never carry actor_tags.
        assertThatThrownBy {
            jdbc
                .sql("update profile set actor_tags = array['GOD']::text[] where user_id = :id")
                .param("id", humanId)
                .update()
        }.isInstanceOf(DataIntegrityViolationException::class.java)

        // AI profiles accept GOD and empty arrays, and reject unknown, duplicate, or null elements.
        jdbc
            .sql("update profile set actor_tags = array['GOD']::text[] where user_id = :id")
            .param("id", aiId)
            .update()
        assertThat(readActorTags(jdbc, aiId)).containsExactly("GOD")

        jdbc
            .sql("update profile set actor_tags = '{}'::text[] where user_id = :id")
            .param("id", aiId)
            .update()
        assertThat(readActorTags(jdbc, aiId)).isEmpty()

        for (invalidExpr in listOf(
            "array['AI']::text[]",
            "array['ADMIN']::text[]",
            "array['GOD','GOD']::text[]",
            "array[null]::text[]",
            "null",
        )) {
            assertThatThrownBy {
                jdbc
                    .sql("update profile set actor_tags = $invalidExpr where user_id = :id")
                    .param("id", aiId)
                    .update()
            }.isInstanceOf(DataIntegrityViolationException::class.java)
        }
    }

    private fun readActorTags(
        jdbc: JdbcClient,
        userId: UUID,
    ): List<String> =
        jdbc
            .sql("select actor_tags from profile where user_id = :id")
            .param("id", userId)
            .query { row, _ ->
                (row.getArray("actor_tags").array as Array<*>).map(Any?::toString)
            }.single()

    companion object {
        @Container
        @JvmStatic
        val postgres = PostgreSQLContainer("postgres:16-alpine")
    }
}
