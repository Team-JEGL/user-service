package com.github.teamjegl.user.profile

import com.github.teamjegl.user.storage.UserServiceApplication
import org.apache.kafka.clients.consumer.ConsumerConfig
import org.apache.kafka.clients.consumer.KafkaConsumer
import org.apache.kafka.common.serialization.StringDeserializer
import org.assertj.core.api.Assertions.assertThat
import org.awaitility.Awaitility.await
import org.junit.jupiter.api.Test
import org.springframework.beans.factory.annotation.Autowired
import org.springframework.boot.test.context.SpringBootTest
import org.springframework.jdbc.core.simple.JdbcClient
import org.springframework.kafka.config.KafkaListenerEndpointRegistry
import org.springframework.kafka.core.KafkaTemplate
import org.springframework.security.oauth2.jwt.JwtDecoder
import org.springframework.test.context.DynamicPropertyRegistry
import org.springframework.test.context.DynamicPropertySource
import org.springframework.test.context.bean.override.mockito.MockitoBean
import org.testcontainers.junit.jupiter.Container
import org.testcontainers.junit.jupiter.Testcontainers
import org.testcontainers.kafka.KafkaContainer
import org.testcontainers.postgresql.PostgreSQLContainer
import java.time.Duration
import java.time.Instant
import java.util.UUID
import java.util.concurrent.TimeUnit

/**
 * Verifies badge-grant-OFF + badge-revocation-ON + title-OFF: badge revocation still runs on `user-service-badge`
 * while badge grants are ignored without writing ownership rows or sending to DLT, and the `user-service-title`
 * listener stays stopped so no title events are consumed or committed.
 */
@SpringBootTest(
    classes = [UserServiceApplication::class],
    properties = [
        "spring.security.oauth2.resourceserver.jwt.issuer-uri=https://issuer.invalid",
        "spring.security.oauth2.resourceserver.jwt.jwk-set-uri=https://issuer.invalid/jwks",
        "user.profile.initial-locale=ko-KR",
        "user.profile.initial-time-zone=Asia/Seoul",
        "user.profile.initial-level=1",
        "user.profile.dead-letter-topic=auth.account.events.grant-off-revoke-on-test-dlt",
        "user.profile.retry-interval=PT1M",
        "user.profile.retry-attempts=2",
        "user.badge-award.consumer.enabled=false",
        "user.title-award.consumer.enabled=false",
        "user.badge-revocation.consumer.enabled=true",
        "storage.profile-images.endpoint=http://127.0.0.1:9",
        "storage.profile-images.region=us-east-1",
        "storage.profile-images.bucket=test-bucket",
        "storage.profile-images.access-key=test-access",
        "storage.profile-images.secret-key=test-secret",
        "storage.profile-images.presign-ttl=PT1M",
    ],
)
@Testcontainers
class AwardConsumerGrantOffRevocationOnIntegrationTest {
    @Autowired
    private lateinit var profiles: Profiles

    @Autowired
    private lateinit var badgeOwnership: BadgeOwnership

    @Autowired
    private lateinit var titleOwnership: TitleOwnership

    @Autowired
    private lateinit var kafka: KafkaTemplate<String, String>

    @Autowired
    private lateinit var jdbc: JdbcClient

    @Autowired
    private lateinit var listenerRegistry: KafkaListenerEndpointRegistry

    @MockitoBean
    @Suppress("UnusedPrivateProperty")
    private lateinit var decoder: JwtDecoder

    @Test
    fun `when badge grant is OFF badge revocation is ON and title is OFF only badge revocation runs`() {
        assertListenerStates()

        val seeded = seedOwnedAwards()
        val skippedBadgeGrantEventId = newProfileId()
        val skippedBadgeAwardId = newProfileId()
        val skippedTitleGrantEventId = newProfileId()
        val skippedTitleAwardId = newProfileId()
        val skippedTitleRevokeEventId = newProfileId()

        sendEvents(
            seeded,
            skippedBadgeGrantEventId,
            skippedBadgeAwardId,
            skippedTitleGrantEventId,
            skippedTitleAwardId,
            skippedTitleRevokeEventId,
        )

        await().atMost(TIMEOUT).untilAsserted {
            assertThat(badgeStatus(seeded.badgeAwardId)).isEqualTo("REVOKED")
        }

        assertOnlyBadgeRevocationApplied(
            seeded,
            skippedBadgeGrantEventId,
            skippedBadgeAwardId,
            skippedTitleGrantEventId,
            skippedTitleAwardId,
            skippedTitleRevokeEventId,
        )
    }

    private fun assertListenerStates() {
        val badgeContainer = requireNotNull(listenerRegistry.getListenerContainer(BADGE_AWARD_LISTENER_ID))
        val titleContainer = requireNotNull(listenerRegistry.getListenerContainer(TITLE_AWARD_LISTENER_ID))
        assertThat(badgeContainer.isRunning).isTrue()
        assertThat(badgeContainer.groupId).isEqualTo("user-service-badge")
        assertThat(titleContainer.isRunning).isFalse()
    }

    @Suppress("LongParameterList")
    private fun sendEvents(
        seeded: SeededAwards,
        skippedBadgeGrantEventId: UUID,
        skippedBadgeAwardId: UUID,
        skippedTitleGrantEventId: UUID,
        skippedTitleAwardId: UUID,
        skippedTitleRevokeEventId: UUID,
    ) {
        // Send valid and malformed badge grants first, then badge revocation to prove consumer progressed past grants.
        val badgeGrant = badgeGrantEvent(skippedBadgeGrantEventId, skippedBadgeAwardId, seeded.badgeId, seeded.userId)
        val badBadgeGrant =
            badgeGrantEvent(newProfileId(), skippedBadgeAwardId, seeded.badgeId, seeded.userId)
                .replace("\"awardSequence\":1", "\"awardSequence\":0")
        send(BADGE_AWARD_TOPIC, skippedBadgeAwardId, badgeGrant)
        send(BADGE_AWARD_TOPIC, skippedBadgeAwardId, badBadgeGrant)
        // Definition exposure follows the grant flag, so valid and malformed state events are skipped as well.
        send(BADGE_AWARD_TOPIC, seeded.badgeId, badgeExposureEvent(seeded.badgeId, version = 1))
        send(BADGE_AWARD_TOPIC, seeded.badgeId, badgeExposureEvent(seeded.badgeId, version = 0))
        send(
            BADGE_AWARD_TOPIC,
            seeded.badgeAwardId,
            badgeRevokedEvent(newProfileId(), seeded.badgeAwardId, seeded.badgeId, seeded.userId),
        )

        // Title listener is stopped, so title grants, revocations and malformed records must remain untouched.
        send(
            TITLE_AWARD_TOPIC,
            skippedTitleAwardId,
            titleGrantEvent(skippedTitleGrantEventId, skippedTitleAwardId, seeded.titleId, seeded.userId),
        )
        send(
            TITLE_AWARD_TOPIC,
            seeded.titleAwardId,
            titleRevokedEvent(skippedTitleRevokeEventId, seeded.titleAwardId, seeded.titleId, seeded.userId),
        )
        send(TITLE_AWARD_TOPIC, newProfileId(), "{not-json")
    }

    @Suppress("LongParameterList")
    private fun assertOnlyBadgeRevocationApplied(
        seeded: SeededAwards,
        skippedBadgeGrantEventId: UUID,
        skippedBadgeAwardId: UUID,
        skippedTitleGrantEventId: UUID,
        skippedTitleAwardId: UUID,
        skippedTitleRevokeEventId: UUID,
    ) {
        assertThat(badgeOwnership.findActiveAward(seeded.userId, seeded.badgeAwardId)).isNull()
        assertThat(badgeStatus(skippedBadgeAwardId)).isNull()
        assertThat(
            count("select count(*) from profile_badge_inbox where event_id = :id", skippedBadgeGrantEventId),
        ).isZero()

        assertThat(count("select count(*) from profile_badge_inbox where event_id = :id", EXPOSURE_EVENT_ID)).isZero()
        assertThat(
            count("select count(*) from profile_definition_exposure where definition_id = :id", seeded.badgeId),
        ).isZero()

        assertThat(titleOwnership.findActiveAward(seeded.userId, seeded.titleAwardId)).isNotNull()
        assertThat(titleStatus(skippedTitleAwardId)).isNull()
        assertThat(
            count("select count(*) from profile_title_inbox where event_id = :id", skippedTitleGrantEventId),
        ).isZero()
        assertThat(
            count("select count(*) from profile_title_inbox where event_id = :id", skippedTitleRevokeEventId),
        ).isZero()
        assertThat(
            jdbc
                .sql("select count(*) from profile_award_tombstone where award_id = :id")
                .param("id", seeded.titleAwardId)
                .query(Int::class.java)
                .single(),
        ).isZero()
        assertThat(
            pollDlts(listOf("$BADGE_AWARD_TOPIC.user-service.dlt", "$TITLE_AWARD_TOPIC.user-service.dlt")),
        ).isEmpty()
    }

    private fun seedOwnedAwards(): SeededAwards {
        val userId = newProfileId()
        profiles.create(newProfileId(), userId)
        val badgeAwardId = newProfileId()
        val badgeId = newProfileId()
        val titleAwardId = newProfileId()
        val titleId = newProfileId()
        val grantedAt = Instant.parse("2026-12-14T08:00:00Z")
        badgeOwnership.recordGrant(
            BadgeAwardGrant(
                eventId = newProfileId(),
                awardId = badgeAwardId,
                badgeId = badgeId,
                userId = userId,
                tier = null,
                visibility = BadgeOwnershipVisibility.PUBLIC,
                awardSequence = 1L,
                sourceType = "ADMIN_GRANT",
                sourceId = newProfileId(),
                grantedAt = grantedAt,
            ),
        )
        titleOwnership.recordGrant(
            TitleAwardGrant(
                eventId = newProfileId(),
                awardId = titleAwardId,
                titleId = titleId,
                userId = userId,
                version = 1L,
                grantedAt = grantedAt,
            ),
        )
        return SeededAwards(userId, badgeAwardId, badgeId, titleAwardId, titleId)
    }

    private data class SeededAwards(
        val userId: UUID,
        val badgeAwardId: UUID,
        val badgeId: UUID,
        val titleAwardId: UUID,
        val titleId: UUID,
    )

    private fun send(
        topic: String,
        awardId: UUID,
        body: String,
    ) {
        kafka.send(topic, awardId.toString(), body).get(10, TimeUnit.SECONDS)
    }

    private fun badgeStatus(awardId: UUID): String? =
        jdbc
            .sql("select status from profile_badge_ownership where award_id = :awardId")
            .param("awardId", awardId)
            .query(String::class.java)
            .optional()
            .orElse(null)

    private fun titleStatus(awardId: UUID): String? =
        jdbc
            .sql("select status from profile_title_ownership where award_id = :awardId")
            .param("awardId", awardId)
            .query(String::class.java)
            .optional()
            .orElse(null)

    private fun count(
        sql: String,
        id: UUID,
    ): Int =
        jdbc
            .sql(sql)
            .param("id", id)
            .query(Int::class.java)
            .single()

    private fun pollDlts(topics: List<String>): List<Pair<String?, String?>> {
        val config =
            mapOf(
                ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG to broker.bootstrapServers,
                ConsumerConfig.GROUP_ID_CONFIG to "grant-off-revoke-on-dlt-check-${newProfileId()}",
                ConsumerConfig.AUTO_OFFSET_RESET_CONFIG to "earliest",
            )
        KafkaConsumer(config, StringDeserializer(), StringDeserializer()).use { consumer ->
            consumer.subscribe(topics)
            val records = mutableListOf<Pair<String?, String?>>()
            repeat(4) {
                consumer.poll(Duration.ofMillis(400)).forEach { records += it.key() to it.value() }
            }
            return records
        }
    }

    private fun badgeExposureEvent(
        badgeId: UUID,
        version: Long,
    ): String =
        """
        {
          "specversion":"1.0",
          "id":"$EXPOSURE_EVENT_ID",
          "source":"/badge-service",
          "type":"badge.award.definition-exposure-changed.v1",
          "subject":"badge-definition/$badgeId",
          "time":"2026-12-30T00:00:00Z",
          "datacontenttype":"application/json",
          "dataschema":"urn:team-jegl:contracts:badge-service:event:badge.award.definition-exposure-changed.v1",
          "partitionkey":"$badgeId",
          "data":{"badgeId":"$badgeId","visibility":"PUBLIC","version":$version,"changedAt":"2026-12-30T00:00:00Z"}
        }
        """.trimIndent()

    private fun badgeGrantEvent(
        eventId: UUID,
        awardId: UUID,
        badgeId: UUID,
        userId: UUID,
    ): String =
        """
        {
          "specversion":"1.0",
          "id":"$eventId",
          "source":"/badge-service",
          "type":"badge.award.granted.v1",
          "subject":"award/$awardId",
          "time":"2026-12-14T08:00:00Z",
          "datacontenttype":"application/json",
          "dataschema":"urn:team-jegl:contracts:badge-service:event:badge.award.granted.v1",
          "partitionkey":"$awardId",
          "data":{
            "awardId":"$awardId",
            "badgeId":"$badgeId",
            "userId":"$userId",
            "tier":null,
            "badgeVisibility":"PUBLIC",
            "awardSequence":1,
            "source":{"type":"ADMIN_GRANT","id":"${newProfileId()}"},
            "grantedAt":"2026-12-14T08:00:00Z"
          }
        }
        """.trimIndent()

    private fun badgeRevokedEvent(
        eventId: UUID,
        awardId: UUID,
        badgeId: UUID,
        userId: UUID,
    ): String =
        """
        {
          "specversion":"1.0",
          "id":"$eventId",
          "source":"/badge-service",
          "type":"badge.award.revoked.v1",
          "subject":"award/$awardId",
          "time":"2026-12-20T00:00:00Z",
          "datacontenttype":"application/json",
          "dataschema":"urn:team-jegl:contracts:badge-service:event:badge.award.revoked.v1",
          "partitionkey":"$awardId",
          "data":{
            "awardId":"$awardId",
            "badgeId":"$badgeId",
            "userId":"$userId",
            "version":2,
            "revocationId":"${newProfileId()}",
            "reasonCode":"OPERATOR_REVOKED",
            "revokedAt":"2026-12-20T00:00:00Z"
          }
        }
        """.trimIndent()

    private fun titleGrantEvent(
        eventId: UUID,
        awardId: UUID,
        titleId: UUID,
        userId: UUID,
    ): String =
        """
        {
          "specversion":"1.0",
          "id":"$eventId",
          "source":"/reward-service",
          "type":"title.award.granted.v1",
          "subject":"title-award/$awardId",
          "time":"2026-12-14T08:00:00Z",
          "datacontenttype":"application/json",
          "dataschema":"urn:team-jegl:contracts:reward-service:event:title.award.granted.v1",
          "partitionkey":"$awardId",
          "data":{
            "awardId":"$awardId",
            "titleId":"$titleId",
            "userId":"$userId",
            "version":1,
            "grantedAt":"2026-12-14T08:00:00Z"
          }
        }
        """.trimIndent()

    private fun titleRevokedEvent(
        eventId: UUID,
        awardId: UUID,
        titleId: UUID,
        userId: UUID,
    ): String =
        """
        {
          "specversion":"1.0",
          "id":"$eventId",
          "source":"/reward-service",
          "type":"title.award.revoked.v1",
          "subject":"title-award/$awardId",
          "time":"2026-12-20T00:00:00Z",
          "datacontenttype":"application/json",
          "dataschema":"urn:team-jegl:contracts:reward-service:event:title.award.revoked.v1",
          "partitionkey":"$awardId",
          "data":{
            "awardId":"$awardId",
            "titleId":"$titleId",
            "userId":"$userId",
            "version":2,
            "revocationId":"${newProfileId()}",
            "reasonCode":"OPERATOR_REVOKED",
            "revokedAt":"2026-12-20T00:00:00Z"
          }
        }
        """.trimIndent()

    companion object {
        private val EXPOSURE_EVENT_ID: UUID = newProfileId()
        private val TIMEOUT: Duration = Duration.ofSeconds(30)

        @Container
        @JvmStatic
        val postgres = PostgreSQLContainer("postgres:17-alpine")

        @Container
        @JvmStatic
        val broker = KafkaContainer("apache/kafka:3.9.2")

        @DynamicPropertySource
        @JvmStatic
        fun properties(registry: DynamicPropertyRegistry) {
            registry.add("spring.datasource.url", postgres::getJdbcUrl)
            registry.add("spring.datasource.username", postgres::getUsername)
            registry.add("spring.datasource.password", postgres::getPassword)
            registry.add("spring.kafka.bootstrap-servers", broker::getBootstrapServers)
        }
    }
}
