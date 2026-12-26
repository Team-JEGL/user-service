package com.github.teamjegl.user.profile

import com.github.teamjegl.user.storage.UserServiceApplication
import org.apache.kafka.clients.consumer.ConsumerConfig
import org.apache.kafka.clients.consumer.KafkaConsumer
import org.apache.kafka.common.serialization.StringDeserializer
import org.assertj.core.api.Assertions.assertThat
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

/** Verifies neither badge nor title award events are consumed when grant and revocation flags are all OFF. */
@SpringBootTest(
    classes = [UserServiceApplication::class],
    properties = [
        "spring.security.oauth2.resourceserver.jwt.issuer-uri=https://issuer.invalid",
        "spring.security.oauth2.resourceserver.jwt.jwk-set-uri=https://issuer.invalid/jwks",
        "user.profile.initial-locale=ko-KR",
        "user.profile.initial-time-zone=Asia/Seoul",
        "user.profile.initial-level=1",
        "user.profile.dead-letter-topic=auth.account.events.flag-off-test-dlt",
        "user.profile.retry-interval=PT1M",
        "user.profile.retry-attempts=2",
        "user.badge-award.consumer.enabled=false",
        "user.badge-revocation.consumer.enabled=false",
        "user.title-award.consumer.enabled=false",
        "storage.profile-images.endpoint=http://127.0.0.1:9",
        "storage.profile-images.region=us-east-1",
        "storage.profile-images.bucket=test-bucket",
        "storage.profile-images.access-key=test-access",
        "storage.profile-images.secret-key=test-secret",
        "storage.profile-images.presign-ttl=PT1M",
    ],
)
@Testcontainers
class AwardConsumerFlagOffIntegrationTest {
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
    fun `when consumer flags are OFF badge and title revocation events are not consumed`() {
        val badgeContainer = requireNotNull(listenerRegistry.getListenerContainer(BADGE_AWARD_LISTENER_ID))
        val titleContainer = requireNotNull(listenerRegistry.getListenerContainer(TITLE_AWARD_LISTENER_ID))
        assertThat(badgeContainer.isRunning).isFalse()
        assertThat(titleContainer.isRunning).isFalse()

        val seeded = seedOwnedAwards()
        val badgeGrantEventId = newProfileId()
        val skippedBadgeAwardId = newProfileId()
        val badgeRevokeEventId = newProfileId()
        val titleGrantEventId = newProfileId()
        val skippedTitleAwardId = newProfileId()
        val titleRevokeEventId = newProfileId()
        val badgeGrantBody = badgeGrantEvent(badgeGrantEventId, skippedBadgeAwardId, seeded.badgeId, seeded.userId)
        val badgeRevokeBody = badgeRevokedEvent(badgeRevokeEventId, seeded.badgeAwardId, seeded.badgeId, seeded.userId)
        val titleGrantBody = titleGrantEvent(titleGrantEventId, skippedTitleAwardId, seeded.titleId, seeded.userId)
        val titleRevokeBody = titleRevokedEvent(titleRevokeEventId, seeded.titleAwardId, seeded.titleId, seeded.userId)

        kafka.send(BADGE_AWARD_TOPIC, skippedBadgeAwardId.toString(), badgeGrantBody).get(10, TimeUnit.SECONDS)
        kafka.send(BADGE_AWARD_TOPIC, seeded.badgeAwardId.toString(), badgeRevokeBody).get(10, TimeUnit.SECONDS)
        kafka.send(BADGE_AWARD_TOPIC, newProfileId().toString(), "{not-json").get(10, TimeUnit.SECONDS)
        kafka.send(TITLE_AWARD_TOPIC, skippedTitleAwardId.toString(), titleGrantBody).get(10, TimeUnit.SECONDS)
        kafka.send(TITLE_AWARD_TOPIC, seeded.titleAwardId.toString(), titleRevokeBody).get(10, TimeUnit.SECONDS)
        kafka.send(TITLE_AWARD_TOPIC, newProfileId().toString(), "{not-json").get(10, TimeUnit.SECONDS)

        val dltRecords =
            pollDlts(
                listOf(
                    "$BADGE_AWARD_TOPIC.user-service.dlt",
                    "$TITLE_AWARD_TOPIC.user-service.dlt",
                ),
            )
        assertThat(dltRecords).isEmpty()
        assertThat(badgeOwnership.findActiveAward(seeded.userId, seeded.badgeAwardId)).isNotNull()
        assertThat(badgeOwnership.findActiveAward(seeded.userId, skippedBadgeAwardId)).isNull()
        assertThat(titleOwnership.findActiveAward(seeded.userId, seeded.titleAwardId)).isNotNull()
        assertThat(titleOwnership.findActiveAward(seeded.userId, skippedTitleAwardId)).isNull()
        assertThat(count("select count(*) from profile_badge_inbox where event_id = :id", badgeGrantEventId)).isZero()
        assertThat(count("select count(*) from profile_badge_inbox where event_id = :id", badgeRevokeEventId)).isZero()
        assertThat(count("select count(*) from profile_title_inbox where event_id = :id", titleGrantEventId)).isZero()
        assertThat(count("select count(*) from profile_title_inbox where event_id = :id", titleRevokeEventId)).isZero()
        assertThat(
            jdbc
                .sql("select count(*) from profile_award_tombstone where award_id in (:ids)")
                .param("ids", listOf(seeded.badgeAwardId, seeded.titleAwardId))
                .query(Int::class.java)
                .single(),
        ).isZero()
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

    private fun pollDlts(topics: List<String>): List<Pair<String?, String?>> {
        val config =
            mapOf(
                ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG to broker.bootstrapServers,
                ConsumerConfig.GROUP_ID_CONFIG to "flag-off-dlt-check-${newProfileId()}",
                ConsumerConfig.AUTO_OFFSET_RESET_CONFIG to "earliest",
            )
        KafkaConsumer(config, StringDeserializer(), StringDeserializer()).use { consumer ->
            consumer.subscribe(topics)
            val records = mutableListOf<Pair<String?, String?>>()
            repeat(4) {
                consumer.poll(Duration.ofMillis(500)).forEach { records += it.key() to it.value() }
            }
            return records
        }
    }

    private fun count(
        sql: String,
        id: UUID,
    ): Int =
        jdbc
            .sql(sql)
            .param("id", id)
            .query(Int::class.java)
            .single()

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
