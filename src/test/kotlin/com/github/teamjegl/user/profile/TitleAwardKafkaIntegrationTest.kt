package com.github.teamjegl.user.profile

import com.github.teamjegl.user.storage.UserServiceApplication
import org.apache.kafka.clients.consumer.ConsumerConfig
import org.apache.kafka.clients.consumer.KafkaConsumer
import org.apache.kafka.common.serialization.StringDeserializer
import org.assertj.core.api.Assertions.assertThat
import org.awaitility.Awaitility.await
import org.junit.jupiter.api.Test
import org.mockito.Mockito.`when`
import org.springframework.beans.factory.annotation.Autowired
import org.springframework.boot.test.context.SpringBootTest
import org.springframework.boot.webmvc.test.autoconfigure.AutoConfigureMockMvc
import org.springframework.http.HttpHeaders
import org.springframework.http.MediaType
import org.springframework.jdbc.core.simple.JdbcClient
import org.springframework.kafka.config.KafkaListenerEndpointRegistry
import org.springframework.kafka.core.KafkaTemplate
import org.springframework.security.oauth2.jwt.Jwt
import org.springframework.security.oauth2.jwt.JwtDecoder
import org.springframework.test.context.DynamicPropertyRegistry
import org.springframework.test.context.DynamicPropertySource
import org.springframework.test.context.bean.override.mockito.MockitoBean
import org.springframework.test.web.servlet.MockMvc
import org.springframework.test.web.servlet.get
import org.springframework.test.web.servlet.patch
import org.testcontainers.junit.jupiter.Container
import org.testcontainers.junit.jupiter.Testcontainers
import org.testcontainers.kafka.KafkaContainer
import org.testcontainers.postgresql.PostgreSQLContainer
import java.time.Duration
import java.time.Instant
import java.time.OffsetDateTime
import java.util.UUID
import java.util.concurrent.CountDownLatch
import java.util.concurrent.Executors
import java.util.concurrent.TimeUnit

/** Consumes `title.award.events` from a real broker into a real PostgreSQL read model. */
@SpringBootTest(
    classes = [UserServiceApplication::class],
    properties = [
        "spring.security.oauth2.resourceserver.jwt.issuer-uri=https://issuer.invalid",
        "spring.security.oauth2.resourceserver.jwt.jwk-set-uri=https://issuer.invalid/jwks",
        "user.profile.initial-locale=ko-KR",
        "user.profile.initial-time-zone=Asia/Seoul",
        "user.profile.initial-level=1",
        "user.profile.dead-letter-topic=auth.account.events.title-test-dlt",
        "user.profile.retry-interval=PT1M",
        "user.profile.retry-attempts=2",
        "user.title-award.consumer.enabled=true",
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
@AutoConfigureMockMvc
class TitleAwardKafkaIntegrationTest {
    @Autowired
    private lateinit var profiles: Profiles

    @Autowired
    private lateinit var titleOwnership: TitleOwnership

    @Autowired
    private lateinit var kafka: KafkaTemplate<String, String>

    @Autowired
    private lateinit var jdbc: JdbcClient

    @Autowired
    private lateinit var listenerRegistry: KafkaListenerEndpointRegistry

    @Autowired
    private lateinit var mvc: MockMvc

    @MockitoBean
    private lateinit var decoder: JwtDecoder

    @Test
    fun `listener uses the configured group when enabled`() {
        val container = requireNotNull(listenerRegistry.getListenerContainer(TITLE_AWARD_LISTENER_ID))
        assertThat(container.isRunning).isTrue()
        assertThat(container.groupId).isEqualTo("user-service-title")
        assertThat(container.containerProperties.topics).containsExactly(TITLE_AWARD_TOPIC)
    }

    @Test
    fun `duplicate deliveries and replays with a new event id are idempotent`() {
        val userId = newProfileId()
        profiles.create(newProfileId(), userId)
        val awardId = newProfileId()
        val titleId = newProfileId()
        val firstEventId = newProfileId()
        val event = titleAwardEvent(firstEventId, awardId, titleId, userId)

        send(awardId, event)
        await().atMost(TIMEOUT).untilAsserted { assertThat(status(awardId)).isEqualTo("ACTIVE") }
        val etag = profiles.get(userId).etag()

        // Same event id twice, then a re-publication of the same award with a new event id.
        val replayEventId = newProfileId()
        send(awardId, event)
        send(awardId, titleAwardEvent(replayEventId, awardId, titleId, userId))
        await().atMost(TIMEOUT).untilAsserted { assertThat(inboxed(replayEventId)).isTrue() }

        assertThat(titleOwnership.countActive(userId)).isEqualTo(1)
        assertThat(ownershipRows(awardId)).isEqualTo(1)
        assertThat(profiles.get(userId).etag()).isEqualTo(etag)
    }

    @Test
    fun `revocation that arrives before the grant keeps the title revoked`() {
        val userId = newProfileId()
        profiles.create(newProfileId(), userId)
        val awardId = newProfileId()
        val titleId = newProfileId()

        // Nothing to deactivate yet: a tombstone is recorded instead.
        assertThat(titleOwnership.deactivateAward(awardId, TitleOwnershipStatus.REVOKED)).isFalse()
        assertThat(titleOwnership.deactivateAward(awardId, TitleOwnershipStatus.REVOKED)).isFalse()
        val etag = profiles.get(userId).etag()

        val eventId = newProfileId()
        send(awardId, titleAwardEvent(eventId, awardId, titleId, userId))
        await().atMost(TIMEOUT).untilAsserted { assertThat(inboxed(eventId)).isTrue() }

        assertThat(status(awardId)).isEqualTo("REVOKED")
        assertThat(titleOwnership.countActive(userId)).isZero()
        assertThat(titleOwnership.findActiveAward(userId, awardId)).isNull()
        assertThat(profiles.get(userId).etag()).isEqualTo(etag)

        val token = "title-reverse-$userId"
        stubToken(token, userId)
        patchEquipment(token, """{"equippedTitleAwardId":"$awardId"}""").andExpect {
            status { isConflict() }
            jsonPath("$.code") { value("USER_TITLE_NOT_OWNED") }
        }
    }

    @Test
    fun `revoking an equipped title unequips it and only a new award grants it again`() {
        val userId = newProfileId()
        profiles.create(newProfileId(), userId)
        val awardId = newProfileId()
        val titleId = newProfileId()
        send(awardId, titleAwardEvent(newProfileId(), awardId, titleId, userId))
        await().atMost(TIMEOUT).untilAsserted { assertThat(status(awardId)).isEqualTo("ACTIVE") }

        val token = "title-regrant-$userId"
        stubToken(token, userId)
        patchEquipment(token, """{"equippedTitleAwardId":"$awardId"}""").andExpect { status { isOk() } }
        assertThat(
            profiles
                .get(userId)
                .equipment.equippedTitle
                ?.awardId,
        ).isEqualTo(awardId)

        assertThat(titleOwnership.deactivateAward(awardId, TitleOwnershipStatus.REVOKED)).isTrue()
        assertThat(profiles.get(userId).equipment.equippedTitle).isNull()

        // A late re-publication of the revoked award does not bring it back.
        val replayEventId = newProfileId()
        send(awardId, titleAwardEvent(replayEventId, awardId, titleId, userId))
        await().atMost(TIMEOUT).untilAsserted { assertThat(inboxed(replayEventId)).isTrue() }
        assertThat(status(awardId)).isEqualTo("REVOKED")

        // Re-granting the same title is a new award with its own id.
        val newAwardId = newProfileId()
        send(newAwardId, titleAwardEvent(newProfileId(), newAwardId, titleId, userId))
        await().atMost(TIMEOUT).untilAsserted { assertThat(status(newAwardId)).isEqualTo("ACTIVE") }
        assertThat(status(awardId)).isEqualTo("REVOKED")
        assertThat(titleOwnership.countActive(userId)).isEqualTo(1)
        patchEquipment(token, """{"equippedTitleAwardId":"$newAwardId"}""").andExpect { status { isOk() } }
    }

    @Test
    fun `concurrent grant and revocation of the same award never leave it active`() {
        val userId = newProfileId()
        profiles.create(newProfileId(), userId)
        val pool = Executors.newFixedThreadPool(2)
        try {
            repeat(RACE_ROUNDS) {
                val awardId = newProfileId()
                val grant =
                    TitleAwardGrant(
                        eventId = newProfileId(),
                        awardId = awardId,
                        titleId = newProfileId(),
                        userId = userId,
                        version = 1L,
                        grantedAt = Instant.parse("2026-12-14T08:00:00Z"),
                    )
                val start = CountDownLatch(1)
                val granted = pool.submit<Boolean> { start.await().let { titleOwnership.recordGrant(grant) } }
                val revoked =
                    pool.submit<Boolean> {
                        start.await().let { titleOwnership.deactivateAward(awardId, TitleOwnershipStatus.REVOKED) }
                    }
                start.countDown()
                granted.get(10, TimeUnit.SECONDS)
                revoked.get(10, TimeUnit.SECONDS)
                assertThat(status(awardId)).isEqualTo("REVOKED")
            }
        } finally {
            pool.shutdownNow()
        }
        assertThat(titleOwnership.countActive(userId)).isZero()
    }

    @Test
    fun `invalid envelopes and null records go to the title dead letter topic without retries`() {
        val userId = newProfileId()
        val badSourceAward = newProfileId()
        val badSource =
            titleAwardEvent(newProfileId(), badSourceAward, newProfileId(), userId)
                .replace("\"/reward-service\"", "\"/title-service\"")
        val wrongKeyAward = newProfileId()
        val wrongKey = titleAwardEvent(newProfileId(), wrongKeyAward, newProfileId(), userId)
        val notJsonKey = newProfileId().toString()
        val nullKey = newProfileId().toString()
        val config =
            mapOf(
                ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG to broker.bootstrapServers,
                ConsumerConfig.GROUP_ID_CONFIG to "title-dlt-test",
                ConsumerConfig.AUTO_OFFSET_RESET_CONFIG to "earliest",
            )
        KafkaConsumer(config, StringDeserializer(), StringDeserializer()).use { consumer ->
            consumer.subscribe(listOf("title.award.events.user-service.dlt"))
            send(badSourceAward, badSource)
            kafka.send(TITLE_AWARD_TOPIC, newProfileId().toString(), wrongKey).get(10, TimeUnit.SECONDS)
            kafka.send(TITLE_AWARD_TOPIC, notJsonKey, "{not-json").get(10, TimeUnit.SECONDS)
            kafka.send(TITLE_AWARD_TOPIC, nullKey, null).get(10, TimeUnit.SECONDS)

            val received = mutableListOf<Pair<String?, String?>>()
            // The retry interval is one minute, so arrival within the timeout proves no retry happened.
            await().atMost(TIMEOUT).untilAsserted {
                consumer.poll(Duration.ofMillis(500)).forEach { received += it.key() to it.value() }
                assertThat(received).contains(
                    badSourceAward.toString() to badSource,
                    notJsonKey to "{not-json",
                    nullKey to null,
                )
                assertThat(received.map { it.second }).contains(wrongKey)
            }
        }
        assertThat(ownershipRows(badSourceAward)).isZero()
        assertThat(ownershipRows(wrongKeyAward)).isZero()
    }

    @Test
    fun `revocation event after the grant ends ownership with version 2 and is applied once`() {
        val userId = newProfileId()
        profiles.create(newProfileId(), userId)
        val awardId = newProfileId()
        val titleId = newProfileId()
        send(awardId, titleAwardEvent(newProfileId(), awardId, titleId, userId))
        await().atMost(TIMEOUT).untilAsserted { assertThat(status(awardId)).isEqualTo("ACTIVE") }

        // An unknown reason code is still a revocation.
        val revocationEventId = newProfileId()
        val revocation = revokedEvent(revocationEventId, awardId, titleId, userId, reasonCode = "FUTURE_REASON")
        send(awardId, revocation)
        await().atMost(TIMEOUT).untilAsserted { assertThat(status(awardId)).isEqualTo("REVOKED") }
        assertThat(version(awardId)).isEqualTo(2L)
        assertThat(statusUpdatedAt(awardId)).isEqualTo(REVOKED_AT)
        assertThat(titleOwnership.countActive(userId)).isZero()
        val etag = profiles.get(userId).etag()

        // Same event id again, a re-publication with a new event id, and a late grant replay change nothing.
        val replayEventId = newProfileId()
        val lateGrantEventId = newProfileId()
        send(awardId, revocation)
        send(awardId, revokedEvent(replayEventId, awardId, titleId, userId, reasonCode = "DEFINITION_DEACTIVATED"))
        send(awardId, titleAwardEvent(lateGrantEventId, awardId, titleId, userId))
        await().atMost(TIMEOUT).untilAsserted {
            assertThat(inboxed(replayEventId)).isTrue()
            assertThat(inboxed(lateGrantEventId)).isTrue()
        }
        assertThat(status(awardId)).isEqualTo("REVOKED")
        assertThat(version(awardId)).isEqualTo(2L)
        assertThat(ownershipRows(awardId)).isEqualTo(1)
        assertThat(profiles.get(userId).etag()).isEqualTo(etag)
    }

    @Test
    fun `revocation event before the grant leaves a versioned tombstone and the late grant stays revoked`() {
        val userId = newProfileId()
        profiles.create(newProfileId(), userId)
        val awardId = newProfileId()
        val titleId = newProfileId()

        val revocationEventId = newProfileId()
        send(awardId, revokedEvent(revocationEventId, awardId, titleId, userId, "DEFINITION_DEACTIVATED"))
        await().atMost(TIMEOUT).untilAsserted { assertThat(inboxed(revocationEventId)).isTrue() }
        assertThat(ownershipRows(awardId)).isZero()
        assertThat(tombstone(awardId)).isEqualTo(
            listOf("INACTIVE", 2L, REVOKED_AT, userId, titleId),
        )
        val etag = profiles.get(userId).etag()

        val grantEventId = newProfileId()
        send(awardId, titleAwardEvent(grantEventId, awardId, titleId, userId))
        await().atMost(TIMEOUT).untilAsserted { assertThat(inboxed(grantEventId)).isTrue() }
        assertThat(status(awardId)).isEqualTo("INACTIVE")
        assertThat(version(awardId)).isEqualTo(2L)
        assertThat(statusUpdatedAt(awardId)).isEqualTo(REVOKED_AT)
        assertThat(titleOwnership.countActive(userId)).isZero()
        assertThat(profiles.get(userId).etag()).isEqualTo(etag)

        val token = "title-revoked-first-$userId"
        stubToken(token, userId)
        patchEquipment(token, """{"equippedTitleAwardId":"$awardId"}""").andExpect {
            status { isConflict() }
            jsonPath("$.code") { value("USER_TITLE_NOT_OWNED") }
        }
    }

    @Test
    fun `revocation event unequips the representative title and a new award can be owned again`() {
        val userId = newProfileId()
        profiles.create(newProfileId(), userId)
        val awardId = newProfileId()
        val titleId = newProfileId()
        send(awardId, titleAwardEvent(newProfileId(), awardId, titleId, userId))
        await().atMost(TIMEOUT).untilAsserted { assertThat(status(awardId)).isEqualTo("ACTIVE") }

        val token = "title-revoked-equipped-$userId"
        stubToken(token, userId)
        patchEquipment(token, """{"equippedTitleAwardId":"$awardId"}""").andExpect { status { isOk() } }
        assertThat(
            profiles
                .get(userId)
                .equipment.equippedTitle
                ?.awardId,
        ).isEqualTo(awardId)
        val etag = profiles.get(userId).etag()

        val viewerId = newProfileId()
        profiles.create(newProfileId(), viewerId)
        val viewerToken = "title-revoked-viewer-$viewerId"
        stubToken(viewerToken, viewerId, "user.profile.public:read")

        send(awardId, revokedEvent(newProfileId(), awardId, titleId, userId))
        await().atMost(TIMEOUT).untilAsserted { assertThat(status(awardId)).isEqualTo("REVOKED") }
        assertThat(profiles.get(userId).equipment.equippedTitle).isNull()
        assertThat(profiles.get(userId).etag()).isNotEqualTo(etag)
        mvc.get("$PROFILE_COLLECTION/$userId") { header(HttpHeaders.AUTHORIZATION, "Bearer $viewerToken") }.andExpect {
            status { isOk() }
            jsonPath("$.equipment.equippedTitle") { isEmpty() }
            jsonPath("$.appearance.titleStyleAwardId") { isEmpty() }
        }

        // Re-granting the same title to the same user comes with a new award id and is owned normally.
        val newAwardId = newProfileId()
        send(newAwardId, titleAwardEvent(newProfileId(), newAwardId, titleId, userId))
        await().atMost(TIMEOUT).untilAsserted { assertThat(status(newAwardId)).isEqualTo("ACTIVE") }
        assertThat(version(newAwardId)).isEqualTo(1L)
        assertThat(status(awardId)).isEqualTo("REVOKED")
        assertThat(titleOwnership.countActive(userId)).isEqualTo(1)
        patchEquipment(token, """{"equippedTitleAwardId":"$newAwardId"}""").andExpect { status { isOk() } }
    }

    @Test
    fun `user or title mismatch between grant and revocation goes to the dead letter topic`() {
        val userId = newProfileId()
        profiles.create(newProfileId(), userId)
        val otherUser = newProfileId()

        // Grant first, then a revocation for another user.
        val grantedAward = newProfileId()
        val grantedTitle = newProfileId()
        send(grantedAward, titleAwardEvent(newProfileId(), grantedAward, grantedTitle, userId))
        await().atMost(TIMEOUT).untilAsserted { assertThat(status(grantedAward)).isEqualTo("ACTIVE") }
        val badRevocationId = newProfileId()
        val badRevocation = revokedEvent(badRevocationId, grantedAward, grantedTitle, otherUser)

        // Revocation first, then a grant of another title.
        val revokedAward = newProfileId()
        val revokedTitle = newProfileId()
        val revocationEventId = newProfileId()
        send(revokedAward, revokedEvent(revocationEventId, revokedAward, revokedTitle, userId))
        await().atMost(TIMEOUT).untilAsserted { assertThat(inboxed(revocationEventId)).isTrue() }
        val badGrantId = newProfileId()
        val badGrant = titleAwardEvent(badGrantId, revokedAward, newProfileId(), userId)

        val config =
            mapOf(
                ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG to broker.bootstrapServers,
                ConsumerConfig.GROUP_ID_CONFIG to "title-mismatch-dlt-test",
                ConsumerConfig.AUTO_OFFSET_RESET_CONFIG to "earliest",
            )
        KafkaConsumer(config, StringDeserializer(), StringDeserializer()).use { consumer ->
            consumer.subscribe(listOf("title.award.events.user-service.dlt"))
            send(grantedAward, badRevocation)
            send(revokedAward, badGrant)

            val received = mutableListOf<Pair<String?, String?>>()
            // The retry interval is one minute, so arrival within the timeout proves no retry happened.
            await().atMost(TIMEOUT).untilAsserted {
                consumer.poll(Duration.ofMillis(500)).forEach { received += it.key() to it.value() }
                assertThat(received).contains(
                    grantedAward.toString() to badRevocation,
                    revokedAward.toString() to badGrant,
                )
            }
        }
        // Nothing was applied, and the rejected events were not marked processed.
        assertThat(status(grantedAward)).isEqualTo("ACTIVE")
        assertThat(version(grantedAward)).isEqualTo(1L)
        assertThat(ownershipRows(revokedAward)).isZero()
        assertThat(inboxed(badRevocationId)).isFalse()
        assertThat(inboxed(badGrantId)).isFalse()
    }

    private fun send(
        awardId: UUID,
        body: String,
    ) {
        kafka.send(TITLE_AWARD_TOPIC, awardId.toString(), body).get(10, TimeUnit.SECONDS)
    }

    private fun status(awardId: UUID): String? =
        jdbc
            .sql("select status from profile_title_ownership where award_id = :awardId")
            .param("awardId", awardId)
            .query(String::class.java)
            .optional()
            .orElse(null)

    private fun version(awardId: UUID): Long? =
        jdbc
            .sql("select event_version from profile_title_ownership where award_id = :awardId")
            .param("awardId", awardId)
            .query(Long::class.java)
            .optional()
            .orElse(null)

    private fun statusUpdatedAt(awardId: UUID): Instant? =
        jdbc
            .sql("select status_updated_at from profile_title_ownership where award_id = :awardId")
            .param("awardId", awardId)
            .query { rs, _ -> rs.getObject(1, OffsetDateTime::class.java).toInstant() }
            .optional()
            .orElse(null)

    private fun tombstone(awardId: UUID): List<Any?> =
        jdbc
            .sql(
                """
                select status, event_version, occurred_at, user_id, title_id
                from profile_award_tombstone
                where award_kind = 'TITLE' and award_id = :awardId
                """.trimIndent(),
            ).param("awardId", awardId)
            .query { rs, _ ->
                listOf(
                    rs.getString("status"),
                    rs.getLong("event_version"),
                    rs.getObject("occurred_at", OffsetDateTime::class.java).toInstant(),
                    rs.getObject("user_id", UUID::class.java),
                    rs.getObject("title_id", UUID::class.java),
                )
            }.single()

    private fun ownershipRows(awardId: UUID): Int =
        jdbc
            .sql("select count(*) from profile_title_ownership where award_id = :awardId")
            .param("awardId", awardId)
            .query(Int::class.java)
            .single()

    private fun inboxed(eventId: UUID): Boolean =
        jdbc
            .sql("select count(*) from profile_title_inbox where event_id = :eventId")
            .param("eventId", eventId)
            .query(Int::class.java)
            .single() == 1

    private fun patchEquipment(
        token: String,
        body: String,
    ) = mvc.patch(MY_EQUIPMENT) {
        header(HttpHeaders.AUTHORIZATION, "Bearer $token")
        header(HttpHeaders.IF_MATCH, "*")
        contentType = MediaType.valueOf("application/merge-patch+json")
        content = body
    }

    private fun stubToken(
        token: String,
        userId: UUID,
        scope: String = "user.profile:read user.profile:write",
    ) {
        val now = Instant.now()
        `when`(decoder.decode(token)).thenReturn(
            Jwt(
                token,
                now,
                now.plusSeconds(300),
                mapOf("alg" to "RS256", "kid" to "test-key"),
                mapOf(
                    "sub" to userId.toString(),
                    "aud" to listOf("user-service"),
                    "scope" to scope,
                ),
            ),
        )
    }

    private fun titleAwardEvent(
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

    private fun revokedEvent(
        eventId: UUID,
        awardId: UUID,
        titleId: UUID,
        userId: UUID,
        reasonCode: String = "OPERATOR_REVOKED",
    ): String =
        """
        {
          "specversion":"1.0",
          "id":"$eventId",
          "source":"/reward-service",
          "type":"title.award.revoked.v1",
          "subject":"title-award/$awardId",
          "time":"$REVOKED_AT",
          "datacontenttype":"application/json",
          "dataschema":"urn:team-jegl:contracts:reward-service:event:title.award.revoked.v1",
          "partitionkey":"$awardId",
          "data":{
            "awardId":"$awardId",
            "titleId":"$titleId",
            "userId":"$userId",
            "version":2,
            "revocationId":"${newProfileId()}",
            "reasonCode":"$reasonCode",
            "revokedAt":"$REVOKED_AT"
          }
        }
        """.trimIndent()

    companion object {
        private val TIMEOUT: Duration = Duration.ofSeconds(30)
        private const val RACE_ROUNDS = 20
        private val REVOKED_AT: Instant = Instant.parse("2026-12-20T00:00:00Z")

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
