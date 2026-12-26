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
class BadgeRevocationMigrationTest {
    @Test
    fun `V15 to V17 migrations preserve existing data and validate badge version and tombstone checks`() {
        val dataSource = DriverManagerDataSource(postgres.jdbcUrl, postgres.username, postgres.password)
        Flyway
            .configure()
            .dataSource(dataSource)
            .target("14")
            .load()
            .migrate()
        val jdbc = JdbcClient.create(dataSource)
        val badgeAwardId = newProfileId()
        val titleTombstoneWithSubject = newProfileId()
        val titleTombstoneWithoutSubject = newProfileId()
        seedV14Data(jdbc, badgeAwardId, titleTombstoneWithSubject, titleTombstoneWithoutSubject)

        Flyway
            .configure()
            .dataSource(dataSource)
            .target("17")
            .load()
            .migrate()

        val version =
            jdbc
                .sql("select event_version from profile_badge_ownership where award_id = :id")
                .param("id", badgeAwardId)
                .query(Long::class.java)
                .single()
        assertThat(version).isEqualTo(1L)

        val validated =
            jdbc
                .sql(
                    """
                    select conname, convalidated
                    from pg_constraint
                    where conname in (
                        'profile_badge_ownership_event_version_check',
                        'profile_award_tombstone_subject_check'
                    )
                    """.trimIndent(),
                ).query { rs, _ -> rs.getString("conname") to rs.getBoolean("convalidated") }
                .list()
                .toMap()
        assertThat(validated).containsExactlyInAnyOrderEntriesOf(
            mapOf(
                "profile_badge_ownership_event_version_check" to true,
                "profile_award_tombstone_subject_check" to true,
            ),
        )

        verifyBadgeVersionConstraint(jdbc, badgeAwardId)
        verifyTombstoneSubjectConstraints(jdbc)
    }

    private fun seedV14Data(
        jdbc: JdbcClient,
        badgeAwardId: UUID,
        titleTombstoneWithSubject: UUID,
        titleTombstoneWithoutSubject: UUID,
    ) {
        jdbc
            .sql(
                """
                insert into profile_badge_ownership(
                    award_id, badge_id, user_id, tier, badge_visibility,
                    award_sequence, source_type, source_id, status, granted_at
                ) values (
                    :awardId, :badgeId, :userId, null, 'PUBLIC',
                    1, 'ADMIN_GRANT', :sourceId, 'ACTIVE', now()
                )
                """.trimIndent(),
            ).param("awardId", badgeAwardId)
            .param("badgeId", newProfileId())
            .param("userId", newProfileId())
            .param("sourceId", newProfileId())
            .update()
        jdbc
            .sql(
                """
                insert into profile_award_tombstone(
                    award_kind, award_id, status, event_version, user_id, title_id
                ) values ('TITLE', :awardId, 'REVOKED', 2, :userId, :titleId)
                """.trimIndent(),
            ).param("awardId", titleTombstoneWithSubject)
            .param("userId", newProfileId())
            .param("titleId", newProfileId())
            .update()
        jdbc
            .sql(
                """
                insert into profile_award_tombstone(award_kind, award_id, status)
                values ('TITLE', :awardId, 'REVOKED')
                """.trimIndent(),
            ).param("awardId", titleTombstoneWithoutSubject)
            .update()
    }

    private fun verifyBadgeVersionConstraint(
        jdbc: JdbcClient,
        badgeAwardId: UUID,
    ) {
        assertThatThrownBy {
            jdbc
                .sql("update profile_badge_ownership set event_version = 0 where award_id = :id")
                .param("id", badgeAwardId)
                .update()
        }.isInstanceOf(DataIntegrityViolationException::class.java)
    }

    private fun verifyTombstoneSubjectConstraints(jdbc: JdbcClient) {
        // Valid BADGE tombstones (with and without subject) succeed.
        jdbc
            .sql(
                """
                insert into profile_award_tombstone(
                    award_kind, award_id, status, event_version, user_id, badge_id
                ) values ('BADGE', :awardId, 'REVOKED', 2, :userId, :badgeId)
                """.trimIndent(),
            ).param("awardId", newProfileId())
            .param("userId", newProfileId())
            .param("badgeId", newProfileId())
            .update()
        jdbc
            .sql(
                """
                insert into profile_award_tombstone(award_kind, award_id, status)
                values ('BADGE', :awardId, 'REVOKED')
                """.trimIndent(),
            ).param("awardId", newProfileId())
            .update()

        // Half-null BADGE subject or cross-kind subject columns are rejected.
        val invalidInserts =
            listOf(
                """
                insert into profile_award_tombstone(award_kind, award_id, status, user_id, badge_id)
                values ('BADGE', :awardId, 'REVOKED', :first, null)
                """,
                """
                insert into profile_award_tombstone(award_kind, award_id, status, user_id, title_id)
                values ('BADGE', :awardId, 'REVOKED', :first, :second)
                """,
                """
                insert into profile_award_tombstone(award_kind, award_id, status, user_id, badge_id)
                values ('TITLE', :awardId, 'REVOKED', :first, :second)
                """,
            )
        for (sql in invalidInserts) {
            assertThatThrownBy {
                jdbc
                    .sql(sql.trimIndent())
                    .param("awardId", newProfileId())
                    .param("first", newProfileId())
                    .param("second", newProfileId())
                    .update()
            }.isInstanceOf(DataIntegrityViolationException::class.java)
        }
    }

    companion object {
        @Container
        @JvmStatic
        val postgres = PostgreSQLContainer("postgres:17-alpine")
    }
}
