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
class TitleEquipmentMigrationTest {
    @Test
    fun `V8 migration preserves V7 data, adds representative badge visibility, and enforces title ownership FK`() {
        val dataSource = DriverManagerDataSource(postgres.jdbcUrl, postgres.username, postgres.password)
        Flyway
            .configure()
            .dataSource(dataSource)
            .target("7")
            .load()
            .migrate()
        val jdbc = JdbcClient.create(dataSource)
        val userId = newProfileId()
        val otherUserId = newProfileId()
        val equipmentId = seedV7Data(jdbc, userId, otherUserId)
        val profileBefore =
            jdbc
                .sql("select * from profile where user_id = :id")
                .param("id", userId)
                .query()
                .singleRow()

        Flyway
            .configure()
            .dataSource(dataSource)
            .target("8")
            .load()
            .migrate()

        val profileAfter =
            jdbc
                .sql("select * from profile where user_id = :id")
                .param("id", userId)
                .query()
                .singleRow()
        profileBefore.forEach { (column, value) -> assertThat(profileAfter[column]).isEqualTo(value) }
        assertThat(profileAfter["representative_badge_visibility"]).isEqualTo("PUBLIC")

        verifyPrivacyConstraint(jdbc, userId)
        verifyTitleOwnershipAndEquipmentConstraints(jdbc, userId, otherUserId, equipmentId)
    }

    private fun seedV7Data(
        jdbc: JdbcClient,
        userId: UUID,
        otherUserId: UUID,
    ): UUID {
        for (id in listOf(userId, otherUserId)) {
            jdbc
                .sql(
                    """
                    insert into profile(user_id, locale, time_zone, level, created_at, updated_at, revision)
                    values (:id, 'ko-KR', 'Asia/Seoul', 2, now(), now(), 1)
                    """.trimIndent(),
                ).param("id", id)
                .update()
        }
        val equipmentId = newProfileId()
        jdbc
            .sql("insert into profile_equipment(equipment_id, user_id) values (:eid, :uid)")
            .param("eid", equipmentId)
            .param("uid", userId)
            .update()
        return equipmentId
    }

    private fun verifyPrivacyConstraint(
        jdbc: JdbcClient,
        userId: UUID,
    ) {
        assertThatThrownBy {
            jdbc
                .sql("update profile set representative_badge_visibility = 'FRIENDS' where user_id = :id")
                .param("id", userId)
                .update()
        }.isInstanceOf(DataIntegrityViolationException::class.java)
    }

    private fun verifyTitleOwnershipAndEquipmentConstraints(
        jdbc: JdbcClient,
        userId: UUID,
        otherUserId: UUID,
        equipmentId: UUID,
    ) {
        val ownAward = newProfileId()
        val ownTitle = newProfileId()
        val otherAward = newProfileId()
        val otherTitle = newProfileId()
        val largeVersion = Int.MAX_VALUE.toLong() + 1L

        jdbc.insertTitleAward(ownAward, ownTitle, userId, largeVersion)
        jdbc.insertTitleAward(otherAward, otherTitle, otherUserId, 1L)

        val persistedVersion =
            jdbc
                .sql("select event_version from profile_title_ownership where award_id = :id")
                .param("id", ownAward)
                .query(Long::class.java)
                .single()
        assertThat(persistedVersion).isEqualTo(largeVersion)

        // Valid owned title pair succeeds.
        jdbc
            .sql(
                """
                update profile_equipment
                set equipped_title_award_id = :awardId, equipped_title_id = :titleId
                where equipment_id = :eid
                """.trimIndent(),
            ).param("awardId", ownAward)
            .param("titleId", ownTitle)
            .param("eid", equipmentId)
            .update()

        verifyInvalidTitleEquipConstraints(jdbc, equipmentId, ownAward, otherAward, otherTitle)
    }

    private fun verifyInvalidTitleEquipConstraints(
        jdbc: JdbcClient,
        equipmentId: UUID,
        ownAward: UUID,
        otherAward: UUID,
        otherTitle: UUID,
    ) {
        // Half-null pair violates CHECK constraint.
        assertThatThrownBy {
            jdbc
                .sql(
                    """
                    update profile_equipment
                    set equipped_title_award_id = :awardId, equipped_title_id = null
                    where equipment_id = :eid
                    """.trimIndent(),
                ).param("awardId", ownAward)
                .param("eid", equipmentId)
                .update()
        }.isInstanceOf(DataIntegrityViolationException::class.java)

        // Mismatched title_id or cross-user award violates composite FK.
        assertThatThrownBy {
            jdbc
                .sql(
                    """
                    update profile_equipment
                    set equipped_title_award_id = :awardId, equipped_title_id = :wrongTitle
                    where equipment_id = :eid
                    """.trimIndent(),
                ).param("awardId", ownAward)
                .param("wrongTitle", newProfileId())
                .param("eid", equipmentId)
                .update()
        }.isInstanceOf(DataIntegrityViolationException::class.java)

        assertThatThrownBy {
            jdbc
                .sql(
                    """
                    update profile_equipment
                    set equipped_title_award_id = :otherAward, equipped_title_id = :otherTitle
                    where equipment_id = :eid
                    """.trimIndent(),
                ).param("otherAward", otherAward)
                .param("otherTitle", otherTitle)
                .param("eid", equipmentId)
                .update()
        }.isInstanceOf(DataIntegrityViolationException::class.java)
    }

    private fun JdbcClient.insertTitleAward(
        awardId: UUID,
        titleId: UUID,
        userId: UUID,
        version: Long,
    ) {
        sql(
            """
            insert into profile_title_ownership(award_id, title_id, user_id, event_version, status, granted_at)
            values (:awardId, :titleId, :userId, :version, 'ACTIVE', now())
            """.trimIndent(),
        ).param("awardId", awardId)
            .param("titleId", titleId)
            .param("userId", userId)
            .param("version", version)
            .update()
    }

    companion object {
        @Container
        @JvmStatic
        val postgres = PostgreSQLContainer("postgres:17-alpine")
    }
}
