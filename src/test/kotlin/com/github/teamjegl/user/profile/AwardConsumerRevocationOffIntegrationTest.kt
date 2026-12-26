package com.github.teamjegl.user.profile

import com.github.teamjegl.user.storage.UserServiceApplication
import org.apache.kafka.clients.consumer.ConsumerConfig
import org.apache.kafka.clients.consumer.KafkaConsumer
import org.apache.kafka.common.serialization.StringDeserializer
import org.assertj.core.api.Assertions.assertThat
import org.awaitility.Awaitility.await
import org.junit.jupiter.api.Test
import org.springframework.beans.factory.annotation.Autowired
import org.springframework.beans.factory.annotation.Value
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
import java.util.UUID
import java.util.concurrent.TimeUnit

/**
 * Verifies the default badge-revocation-OFF configuration (badge grant defaults to true, badge revocation defaults
 * to false) alongside title consumer ON: badge grant consumption continues on `user-service-badge` while badge
 * revocation events are ignored without sending to DLT, and title grant/revocation both apply normally under
 * `USER_TITLE_AWARD_CONSUMER_ENABLED=true`.
 */
@SpringBootTest(
    classes = [UserServiceApplication::class],
    properties = [
        "spring.security.oauth2.resourceserver.jwt.issuer-uri=https://issuer.invalid",
        "spring.security.oauth2.resourceserver.jwt.jwk-set-uri=https://issuer.invalid/jwks",
        "user.profile.initial-locale=ko-KR",
        "user.profile.initial-time-zone=Asia/Seoul",
        "user.profile.initial-level=1",
        "user.profile.dead-letter-topic=auth.account.events.revocation-off-test-dlt",
        "user.profile.retry-interval=PT1M",
        "user.profile.retry-attempts=2",
        "user.title-award.consumer.enabled=true",
        "storage.profile-images.endpoint=http://127.0.0.1:9",
        "storage.profile-images.region=us-east-1",
        "storage.profile-images.bucket=test-bucket",
        "storage.profile-images.access-key=test-access",
        "storage.profile-images.secret-key=test-secret",
        "storage.profile-images.presign-ttl=PT1M",
    ],
)
@Testcontainers
class AwardConsumerRevocationOffIntegrationTest {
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

    @Value("\${user.badge-revocation.consumer.enabled:false}")
    private var badgeRevocationEnabled: Boolean = true

    @MockitoBean
    @Suppress("UnusedPrivateProperty")
    private lateinit var decoder: JwtDecoder

    @Test
    fun `when badge revocation flag is OFF badge grants keep consuming and badge revocations are ignored`() {
        assertListenersRunningOnExistingGroups()
        assertThat(badgeRevocationEnabled).isFalse()

        val userId = newProfileId()
        profiles.create(newProfileId(), userId)
        val badgeAward1 = newProfileId()
        val badgeId = newProfileId()
        send(BADGE_AWARD_TOPIC, badgeAward1, badgeGrantEvent(newProfileId(), badgeAward1, badgeId, userId, 1L))
        await().atMost(TIMEOUT).untilAsserted {
            assertThat(badgeOwnership.findActiveAward(userId, badgeAward1)).isNotNull()
        }

        // Send valid and malformed badge revocations, then a second grant to confirm consumer progression.
        val badgeRevokeEventId = newProfileId()
        val badgeAward2 = newProfileId()
        val badgeRevoked = badgeRevokedEvent(badgeRevokeEventId, badgeAward1, badgeId, userId)
        val badBadgeRevoked =
            badgeRevokedEvent(newProfileId(), badgeAward1, badgeId, userId).replace("\"version\":2", "\"version\":1")
        send(BADGE_AWARD_TOPIC, badgeAward1, badgeRevoked)
        send(BADGE_AWARD_TOPIC, badgeAward1, badBadgeRevoked)
        send(BADGE_AWARD_TOPIC, badgeAward2, badgeGrantEvent(newProfileId(), badgeAward2, badgeId, userId, 2L))

        await().atMost(TIMEOUT).untilAsserted {
            assertThat(badgeOwnership.findActiveAward(userId, badgeAward2)).isNotNull()
        }

        assertThat(badgeOwnership.findActiveAward(userId, badgeAward1)).isNotNull()
        assertThat(count("select count(*) from profile_badge_inbox where event_id = :id", badgeRevokeEventId)).isZero()
        assertThat(
            jdbc
                .sql("select count(*) from profile_award_tombstone where award_id = :id")
                .param("id", badgeAward1)
                .query(Int::class.java)
                .single(),
        ).isZero()
        assertThat(pollDlts(listOf("$BADGE_AWARD_TOPIC.user-service.dlt"))).isEmpty()
    }

    @Test
    fun `when title flag is ON and badge revocation flag is OFF title revocation is applied normally`() {
        assertListenersRunningOnExistingGroups()
        assertThat(badgeRevocationEnabled).isFalse()

        val userId = newProfileId()
        profiles.create(newProfileId(), userId)
        val titleAward1 = newProfileId()
        val titleId = newProfileId()
        send(TITLE_AWARD_TOPIC, titleAward1, titleGrantEvent(newProfileId(), titleAward1, titleId, userId))
        await().atMost(TIMEOUT).untilAsserted {
            assertThat(titleOwnership.findActiveAward(userId, titleAward1)).isNotNull()
        }

        val titleRevokeEventId = newProfileId()
        val titleAward2 = newProfileId()
        send(TITLE_AWARD_TOPIC, titleAward1, titleRevokedEvent(titleRevokeEventId, titleAward1, titleId, userId))
        send(TITLE_AWARD_TOPIC, titleAward2, titleGrantEvent(newProfileId(), titleAward2, titleId, userId))

        await().atMost(TIMEOUT).untilAsserted {
            assertThat(titleStatus(titleAward1)).isEqualTo("REVOKED")
            assertThat(titleOwnership.findActiveAward(userId, titleAward2)).isNotNull()
        }

        assertThat(titleOwnership.findActiveAward(userId, titleAward1)).isNull()
        assertThat(titleVersion(titleAward1)).isEqualTo(2L)
        assertThat(
            count("select count(*) from profile_title_inbox where event_id = :id", titleRevokeEventId),
        ).isEqualTo(1)
        assertThat(pollDlts(listOf("$TITLE_AWARD_TOPIC.user-service.dlt"))).isEmpty()
    }

    private fun assertListenersRunningOnExistingGroups() {
        val badgeContainer = requireNotNull(listenerRegistry.getListenerContainer(BADGE_AWARD_LISTENER_ID))
        val titleContainer = requireNotNull(listenerRegistry.getListenerContainer(TITLE_AWARD_LISTENER_ID))
        assertThat(badgeContainer.isRunning).isTrue()
        assertThat(badgeContainer.groupId).isEqualTo("user-service-badge")
        assertThat(titleContainer.isRunning).isTrue()
        assertThat(titleContainer.groupId).isEqualTo("user-service-title")
    }

    private fun send(
        topic: String,
        awardId: UUID,
        body: String,
    ) {
        kafka.send(topic, awardId.toString(), body).get(10, TimeUnit.SECONDS)
    }

    private fun titleStatus(awardId: UUID): String? =
        jdbc
            .sql("select status from profile_title_ownership where award_id = :awardId")
            .param("awardId", awardId)
            .query(String::class.java)
            .optional()
            .orElse(null)

    private fun titleVersion(awardId: UUID): Long? =
        jdbc
            .sql("select event_version from profile_title_ownership where award_id = :awardId")
            .param("awardId", awardId)
            .query(Long::class.java)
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
                ConsumerConfig.GROUP_ID_CONFIG to "revocation-off-dlt-check-${newProfileId()}",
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

    private fun badgeGrantEvent(
        eventId: UUID,
        awardId: UUID,
        badgeId: UUID,
        userId: UUID,
        sequence: Long,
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
            "awardSequence":$sequence,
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
