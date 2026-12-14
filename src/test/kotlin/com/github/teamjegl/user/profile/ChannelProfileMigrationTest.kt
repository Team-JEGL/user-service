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
class ChannelProfileMigrationTest {
    @Test
    fun `V10 migration preserves V9 HUMAN and AI profiles and enforces channel_profile constraints`() {
        val dataSource = DriverManagerDataSource(postgres.jdbcUrl, postgres.username, postgres.password)
        Flyway
            .configure()
            .dataSource(dataSource)
            .target("9")
            .load()
            .migrate()
        val jdbc = JdbcClient.create(dataSource)
        val humanId = newProfileId()
        val aiId = newProfileId()
        seedHumanProfile(jdbc, humanId)
        seedAiProfile(jdbc, aiId)
        val humanBefore = selectProfileRow(jdbc, humanId)
        val aiBefore = selectProfileRow(jdbc, aiId)

        Flyway
            .configure()
            .dataSource(dataSource)
            .target("10")
            .load()
            .migrate()

        assertProfilePreserved(humanBefore, selectProfileRow(jdbc, humanId))
        assertProfilePreserved(aiBefore, selectProfileRow(jdbc, aiId))

        verifyDefaultsCompositePkAndFk(jdbc, humanId, aiId)
        verifyScopeKindConstraints(jdbc, humanId)
        verifyDisplayNameConstraints(jdbc, humanId)
        verifyAvatarConstraints(jdbc, humanId)
        verifyBioConstraints(jdbc, aiId)
        verifyRetentionPolicyKeyAndRevisionConstraints(jdbc, humanId)
    }

    private fun seedHumanProfile(
        jdbc: JdbcClient,
        userId: UUID,
    ) {
        jdbc
            .sql(
                """
                insert into profile(user_id, nickname, locale, time_zone, level, created_at, updated_at)
                values (:id, 'HumanV9Seed', 'ko-KR', 'Asia/Seoul', 1, now(), now())
                """.trimIndent(),
            ).param("id", userId)
            .update()
    }

    private fun seedAiProfile(
        jdbc: JdbcClient,
        userId: UUID,
    ) {
        jdbc
            .sql(
                """
                insert into profile(
                    user_id, nickname, locale, time_zone, level, actor_kind, ai_config_version,
                    created_at, updated_at
                )
                values (:id, 'AiV9Seed', 'ko-KR', 'Asia/Seoul', 1, 'AI', 1, now(), now())
                """.trimIndent(),
            ).param("id", userId)
            .update()
    }

    private fun selectProfileRow(
        jdbc: JdbcClient,
        userId: UUID,
    ): Map<String, Any?> =
        jdbc
            .sql("select * from profile where user_id = :id")
            .param("id", userId)
            .query()
            .singleRow()

    private fun assertProfilePreserved(
        before: Map<String, Any?>,
        after: Map<String, Any?>,
    ) {
        assertThat(after.keys).containsAll(before.keys)
        before.forEach { (column, value) -> assertThat(after[column]).isEqualTo(value) }
    }

    private fun verifyDefaultsCompositePkAndFk(
        jdbc: JdbcClient,
        humanId: UUID,
        aiId: UUID,
    ) {
        val channelId = UUID.randomUUID()
        val secondChannelId = UUID.randomUUID()

        jdbc
            .sql("insert into channel_profile(user_id, channel_id) values (:userId, :channelId)")
            .param("userId", humanId)
            .param("channelId", channelId)
            .update()

        val row =
            jdbc
                .sql("select * from channel_profile where user_id = :userId and channel_id = :channelId")
                .param("userId", humanId)
                .param("channelId", channelId)
                .query()
                .singleRow()
        assertThat(row["scope_kind"]).isEqualTo("CHANNEL")
        assertThat(row["display_name_mode"]).isEqualTo("INHERIT")
        assertThat(row["display_name"]).isNull()
        assertThat(row["display_name_changed_at"]).isNull()
        assertThat(row["avatar_mode"]).isEqualTo("INHERIT")
        assertThat(row["avatar_image_id"]).isNull()
        assertThat(row["bio_mode"]).isEqualTo("INHERIT")
        assertThat(row["bio"]).isNull()
        assertThat(row["retention_policy_key"]).isNull()
        assertThat(row["revision"]).isEqualTo(0L)
        assertThat(row["created_at"]).isNotNull()
        assertThat(row["updated_at"]).isNotNull()

        // Duplicate (user_id, channel_id) violates composite PK
        assertThatThrownBy {
            jdbc
                .sql("insert into channel_profile(user_id, channel_id) values (:userId, :channelId)")
                .param("userId", humanId)
                .param("channelId", channelId)
                .update()
        }.isInstanceOf(DataIntegrityViolationException::class.java)

        // Same user on a different channel and AI user on the same channel are allowed
        jdbc
            .sql("insert into channel_profile(user_id, channel_id) values (:userId, :channelId)")
            .param("userId", humanId)
            .param("channelId", secondChannelId)
            .update()
        jdbc
            .sql("insert into channel_profile(user_id, channel_id) values (:userId, :channelId)")
            .param("userId", aiId)
            .param("channelId", channelId)
            .update()

        // Unknown user_id violates FK to profile(user_id)
        val unknownUserId = newProfileId()
        assertThatThrownBy {
            jdbc
                .sql("insert into channel_profile(user_id, channel_id) values (:userId, :channelId)")
                .param("userId", unknownUserId)
                .param("channelId", UUID.randomUUID())
                .update()
        }.isInstanceOf(DataIntegrityViolationException::class.java)
    }

    private fun verifyScopeKindConstraints(
        jdbc: JdbcClient,
        userId: UUID,
    ) {
        listOf("CREW", "TEAM").forEach { invalidScope ->
            assertThatThrownBy {
                jdbc
                    .sql(
                        """
                        insert into channel_profile(user_id, channel_id, scope_kind)
                        values (:userId, :channelId, :scopeKind)
                        """.trimIndent(),
                    ).param("userId", userId)
                    .param("channelId", UUID.randomUUID())
                    .param("scopeKind", invalidScope)
                    .update()
            }.isInstanceOf(DataIntegrityViolationException::class.java)
        }
    }

    private fun verifyDisplayNameConstraints(
        jdbc: JdbcClient,
        userId: UUID,
    ) {
        // INHERIT with non-null display_name is rejected
        assertThatThrownBy {
            jdbc
                .sql(
                    """
                    insert into channel_profile(user_id, channel_id, display_name_mode, display_name)
                    values (:userId, :channelId, 'INHERIT', 'ShouldFail')
                    """.trimIndent(),
                ).param("userId", userId)
                .param("channelId", UUID.randomUUID())
                .update()
        }.isInstanceOf(DataIntegrityViolationException::class.java)

        // OVERRIDE with null display_name is rejected
        assertThatThrownBy {
            jdbc
                .sql(
                    """
                    insert into channel_profile(user_id, channel_id, display_name_mode, display_name)
                    values (:userId, :channelId, 'OVERRIDE', null)
                    """.trimIndent(),
                ).param("userId", userId)
                .param("channelId", UUID.randomUUID())
                .update()
        }.isInstanceOf(DataIntegrityViolationException::class.java)

        // CLEAR is rejected for display_name_mode
        assertThatThrownBy {
            jdbc
                .sql(
                    """
                    insert into channel_profile(user_id, channel_id, display_name_mode, display_name)
                    values (:userId, :channelId, 'CLEAR', null)
                    """.trimIndent(),
                ).param("userId", userId)
                .param("channelId", UUID.randomUUID())
                .update()
        }.isInstanceOf(DataIntegrityViolationException::class.java)

        // Valid OVERRIDE succeeds
        val validChannelId = UUID.randomUUID()
        jdbc
            .sql(
                """
                insert into channel_profile(user_id, channel_id, display_name_mode, display_name)
                values (:userId, :channelId, 'OVERRIDE', 'ChannelAlias')
                """.trimIndent(),
            ).param("userId", userId)
            .param("channelId", validChannelId)
            .update()
        val stored =
            jdbc
                .sql("select display_name from channel_profile where user_id = :userId and channel_id = :channelId")
                .param("userId", userId)
                .param("channelId", validChannelId)
                .query(String::class.java)
                .single()
        assertThat(stored).isEqualTo("ChannelAlias")
    }

    private fun verifyAvatarConstraints(
        jdbc: JdbcClient,
        userId: UUID,
    ) {
        val imageId = UUID.randomUUID()

        // INHERIT with non-null avatar_image_id is rejected
        assertThatThrownBy {
            jdbc
                .sql(
                    """
                    insert into channel_profile(user_id, channel_id, avatar_mode, avatar_image_id)
                    values (:userId, :channelId, 'INHERIT', :imageId)
                    """.trimIndent(),
                ).param("userId", userId)
                .param("channelId", UUID.randomUUID())
                .param("imageId", imageId)
                .update()
        }.isInstanceOf(DataIntegrityViolationException::class.java)

        // CLEAR with non-null avatar_image_id is rejected
        assertThatThrownBy {
            jdbc
                .sql(
                    """
                    insert into channel_profile(user_id, channel_id, avatar_mode, avatar_image_id)
                    values (:userId, :channelId, 'CLEAR', :imageId)
                    """.trimIndent(),
                ).param("userId", userId)
                .param("channelId", UUID.randomUUID())
                .param("imageId", imageId)
                .update()
        }.isInstanceOf(DataIntegrityViolationException::class.java)

        // OVERRIDE with null avatar_image_id is rejected
        assertThatThrownBy {
            jdbc
                .sql(
                    """
                    insert into channel_profile(user_id, channel_id, avatar_mode, avatar_image_id)
                    values (:userId, :channelId, 'OVERRIDE', null)
                    """.trimIndent(),
                ).param("userId", userId)
                .param("channelId", UUID.randomUUID())
                .update()
        }.isInstanceOf(DataIntegrityViolationException::class.java)

        // Valid OVERRIDE and CLEAR succeed
        jdbc
            .sql(
                """
                insert into channel_profile(user_id, channel_id, avatar_mode, avatar_image_id)
                values (:userId, :channelId, 'OVERRIDE', :imageId)
                """.trimIndent(),
            ).param("userId", userId)
            .param("channelId", UUID.randomUUID())
            .param("imageId", imageId)
            .update()
        jdbc
            .sql(
                """
                insert into channel_profile(user_id, channel_id, avatar_mode, avatar_image_id)
                values (:userId, :channelId, 'CLEAR', null)
                """.trimIndent(),
            ).param("userId", userId)
            .param("channelId", UUID.randomUUID())
            .update()
    }

    private fun verifyBioConstraints(
        jdbc: JdbcClient,
        userId: UUID,
    ) {
        // INHERIT with non-null bio is rejected
        assertThatThrownBy {
            jdbc
                .sql(
                    """
                    insert into channel_profile(user_id, channel_id, bio_mode, bio)
                    values (:userId, :channelId, 'INHERIT', 'ShouldFail')
                    """.trimIndent(),
                ).param("userId", userId)
                .param("channelId", UUID.randomUUID())
                .update()
        }.isInstanceOf(DataIntegrityViolationException::class.java)

        // CLEAR with non-null bio is rejected
        assertThatThrownBy {
            jdbc
                .sql(
                    """
                    insert into channel_profile(user_id, channel_id, bio_mode, bio)
                    values (:userId, :channelId, 'CLEAR', 'ShouldFail')
                    """.trimIndent(),
                ).param("userId", userId)
                .param("channelId", UUID.randomUUID())
                .update()
        }.isInstanceOf(DataIntegrityViolationException::class.java)

        // OVERRIDE with null bio is rejected
        assertThatThrownBy {
            jdbc
                .sql(
                    """
                    insert into channel_profile(user_id, channel_id, bio_mode, bio)
                    values (:userId, :channelId, 'OVERRIDE', null)
                    """.trimIndent(),
                ).param("userId", userId)
                .param("channelId", UUID.randomUUID())
                .update()
        }.isInstanceOf(DataIntegrityViolationException::class.java)

        // Valid OVERRIDE and CLEAR succeed
        jdbc
            .sql(
                """
                insert into channel_profile(user_id, channel_id, bio_mode, bio)
                values (:userId, :channelId, 'OVERRIDE', 'Channel-specific AI bio')
                """.trimIndent(),
            ).param("userId", userId)
            .param("channelId", UUID.randomUUID())
            .update()
        jdbc
            .sql(
                """
                insert into channel_profile(user_id, channel_id, bio_mode, bio)
                values (:userId, :channelId, 'CLEAR', null)
                """.trimIndent(),
            ).param("userId", userId)
            .param("channelId", UUID.randomUUID())
            .update()
    }

    private fun verifyRetentionPolicyKeyAndRevisionConstraints(
        jdbc: JdbcClient,
        userId: UUID,
    ) {
        // Blank retention_policy_key values are rejected
        listOf("", "   ").forEach { blankKey ->
            assertThatThrownBy {
                jdbc
                    .sql(
                        """
                        insert into channel_profile(user_id, channel_id, retention_policy_key)
                        values (:userId, :channelId, :policyKey)
                        """.trimIndent(),
                    ).param("userId", userId)
                    .param("channelId", UUID.randomUUID())
                    .param("policyKey", blankKey)
                    .update()
            }.isInstanceOf(DataIntegrityViolationException::class.java)
        }

        // Non-blank retention_policy_key is accepted
        val policyChannelId = UUID.randomUUID()
        jdbc
            .sql(
                """
                insert into channel_profile(user_id, channel_id, retention_policy_key)
                values (:userId, :channelId, 'c1-p02-archive')
                """.trimIndent(),
            ).param("userId", userId)
            .param("channelId", policyChannelId)
            .update()
        val storedPolicyKey =
            jdbc
                .sql(
                    """
                    select retention_policy_key
                    from channel_profile
                    where user_id = :userId and channel_id = :channelId
                    """.trimIndent(),
                ).param("userId", userId)
                .param("channelId", policyChannelId)
                .query(String::class.java)
                .single()
        assertThat(storedPolicyKey).isEqualTo("c1-p02-archive")

        // Negative revision is rejected
        assertThatThrownBy {
            jdbc
                .sql(
                    """
                    insert into channel_profile(user_id, channel_id, revision)
                    values (:userId, :channelId, -1)
                    """.trimIndent(),
                ).param("userId", userId)
                .param("channelId", UUID.randomUUID())
                .update()
        }.isInstanceOf(DataIntegrityViolationException::class.java)

        // Positive revision succeeds
        jdbc
            .sql(
                """
                insert into channel_profile(user_id, channel_id, revision)
                values (:userId, :channelId, 1)
                """.trimIndent(),
            ).param("userId", userId)
            .param("channelId", UUID.randomUUID())
            .update()
    }

    companion object {
        @Container
        @JvmStatic
        val postgres = PostgreSQLContainer("postgres:16-alpine")
    }
}
