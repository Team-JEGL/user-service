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
class BadgeEquipmentMigrationTest {
    @Test
    fun `V7 migration preserves existing profiles, sets defaults, and enforces slot constraints`() {
        val dataSource = DriverManagerDataSource(postgres.jdbcUrl, postgres.username, postgres.password)
        Flyway
            .configure()
            .dataSource(dataSource)
            .target("6")
            .load()
            .migrate()
        val jdbc = JdbcClient.create(dataSource)
        val existingId = newProfileId()
        jdbc
            .sql(
                """
                insert into profile(user_id, nickname, locale, time_zone, level, created_at, updated_at, revision)
                values (:id, 'legacy_user', 'ko-KR', 'Asia/Seoul', 3, now(), now(), 2)
                """.trimIndent(),
            ).param("id", existingId)
            .update()
        val before =
            jdbc
                .sql("select * from profile where user_id = :id")
                .param("id", existingId)
                .query()
                .singleRow()

        Flyway
            .configure()
            .dataSource(dataSource)
            .target("7")
            .load()
            .migrate()

        val after =
            jdbc
                .sql("select * from profile where user_id = :id")
                .param("id", existingId)
                .query()
                .singleRow()
        before.forEach { (column, value) -> assertThat(after[column]).isEqualTo(value) }
        assertThat(after["appearance_mode"]).isEqualTo("SYSTEM")
        assertThat(after["actor_kind"]).isEqualTo("HUMAN")

        verifyDefaultAndCheckConstraints(jdbc, existingId)
        verifyEquipmentSchemaConstraints(jdbc, existingId)
    }

    private fun verifyDefaultAndCheckConstraints(
        jdbc: JdbcClient,
        existingId: UUID,
    ) {
        val insertedId = newProfileId()
        val defaults =
            jdbc
                .sql(
                    """
                    insert into profile(user_id, locale, time_zone, level, created_at, updated_at)
                    values (:id, 'en-US', 'UTC', 1, now(), now())
                    returning appearance_mode, actor_kind
                    """.trimIndent(),
                ).param("id", insertedId)
                .query()
                .singleRow()
        assertThat(defaults["appearance_mode"]).isEqualTo("SYSTEM")
        assertThat(defaults["actor_kind"]).isEqualTo("HUMAN")

        assertThatThrownBy {
            jdbc
                .sql("update profile set appearance_mode = 'AUTO' where user_id = :id")
                .param("id", existingId)
                .update()
        }.isInstanceOf(DataIntegrityViolationException::class.java)

        assertThatThrownBy {
            jdbc
                .sql("update profile set actor_kind = 'BOT' where user_id = :id")
                .param("id", existingId)
                .update()
        }.isInstanceOf(DataIntegrityViolationException::class.java)
    }

    private fun verifyEquipmentSchemaConstraints(
        jdbc: JdbcClient,
        userId: UUID,
    ) {
        val award1 = newProfileId()
        val award2 = newProfileId()
        val badgeId = newProfileId()
        val longTier = "tier-" + "a".repeat(65)
        val largeSeq = Int.MAX_VALUE.toLong() + 1L
        jdbc.insertOwnershipRow(userId, badgeId, award1, tier = null, sequence = 1L)
        jdbc.insertOwnershipRow(userId, badgeId, award2, tier = longTier, sequence = largeSeq)

        val persisted =
            jdbc
                .sql("select tier, award_sequence from profile_badge_ownership where award_id = :id")
                .param("id", award2)
                .query()
                .singleRow()
        assertThat(persisted["tier"]).isEqualTo(longTier)
        assertThat(persisted["award_sequence"]).isEqualTo(largeSeq)

        val equipmentId = newProfileId()
        jdbc
            .sql("insert into profile_equipment(equipment_id, user_id) values (:eid, :uid)")
            .param("eid", equipmentId)
            .param("uid", userId)
            .update()

        jdbc
            .sql(
                """
                insert into profile_badge_slot(equipment_id, slot_index, award_id, badge_id)
                values (:eid, 0, :awardId, :badgeId)
                """.trimIndent(),
            ).param("eid", equipmentId)
            .param("awardId", award1)
            .param("badgeId", badgeId)
            .update()

        // 2nd slot (slot_index = 1) is rejected at DB schema level too (U-02 cap = 1).
        assertThatThrownBy {
            jdbc
                .sql(
                    """
                    insert into profile_badge_slot(equipment_id, slot_index, award_id, badge_id)
                    values (:eid, 1, :awardId, :badgeId)
                    """.trimIndent(),
                ).param("eid", equipmentId)
                .param("awardId", award2)
                .param("badgeId", newProfileId())
                .update()
        }.isInstanceOf(DataIntegrityViolationException::class.java)
    }

    private fun JdbcClient.insertOwnershipRow(
        userId: UUID,
        badgeId: UUID,
        awardId: UUID,
        tier: String?,
        sequence: Long,
    ) {
        sql(
            """
            insert into profile_badge_ownership(
                award_id, badge_id, user_id, tier, badge_visibility,
                award_sequence, source_type, source_id, status, granted_at
            ) values (
                :awardId, :badgeId, :userId, :tier, 'PUBLIC',
                :seq, 'ADMIN_GRANT', :sourceId, 'ACTIVE', now()
            )
            """.trimIndent(),
        ).param("awardId", awardId)
            .param("badgeId", badgeId)
            .param("userId", userId)
            .param("tier", tier)
            .param("seq", sequence)
            .param("sourceId", newProfileId())
            .update()
    }

    companion object {
        @Container
        @JvmStatic
        val postgres = PostgreSQLContainer("postgres:17-alpine")
    }
}
