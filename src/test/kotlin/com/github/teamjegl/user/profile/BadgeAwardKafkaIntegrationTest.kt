package com.github.teamjegl.user.profile

import ch.qos.logback.classic.Logger
import ch.qos.logback.classic.spi.ILoggingEvent
import ch.qos.logback.core.read.ListAppender
import com.github.teamjegl.user.storage.UserServiceApplication
import io.micrometer.core.instrument.Metrics
import io.micrometer.core.instrument.simple.SimpleMeterRegistry
import org.apache.kafka.clients.consumer.ConsumerConfig
import org.apache.kafka.clients.consumer.ConsumerRecord
import org.apache.kafka.clients.consumer.KafkaConsumer
import org.apache.kafka.common.serialization.StringDeserializer
import org.assertj.core.api.Assertions.assertThat
import org.awaitility.Awaitility.await
import org.junit.jupiter.api.Test
import org.mockito.Mockito.`when`
import org.slf4j.LoggerFactory
import org.springframework.beans.factory.annotation.Autowired
import org.springframework.boot.test.context.SpringBootTest
import org.springframework.boot.webmvc.test.autoconfigure.AutoConfigureMockMvc
import org.springframework.http.HttpHeaders
import org.springframework.http.MediaType
import org.springframework.jdbc.core.simple.JdbcClient
import org.springframework.kafka.config.KafkaListenerEndpointRegistry
import org.springframework.kafka.core.KafkaTemplate
import org.springframework.kafka.support.KafkaHeaders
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

/** End-to-end tests for `badge.award.revoked.v1` against real Kafka and PostgreSQL. */
@Suppress("TooManyFunctions")
@SpringBootTest(
    classes = [UserServiceApplication::class],
    properties = [
        "spring.security.oauth2.resourceserver.jwt.issuer-uri=https://issuer.invalid",
        "spring.security.oauth2.resourceserver.jwt.jwk-set-uri=https://issuer.invalid/jwks",
        "user.profile.initial-locale=ko-KR",
        "user.profile.initial-time-zone=Asia/Seoul",
        "user.profile.initial-level=1",
        "user.profile.dead-letter-topic=auth.account.events.badge-revoke-test-dlt",
        "user.profile.retry-interval=PT1M",
        "user.profile.retry-attempts=2",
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
class BadgeAwardKafkaIntegrationTest {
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

    @Autowired
    private lateinit var mvc: MockMvc

    @MockitoBean
    private lateinit var decoder: JwtDecoder

    @Test
    fun `badge listener runs by default with configured group and topic`() {
        val container = requireNotNull(listenerRegistry.getListenerContainer(BADGE_AWARD_LISTENER_ID))
        assertThat(container.isRunning).isTrue()
        assertThat(container.groupId).isEqualTo("user-service-badge")
        assertThat(container.containerProperties.topics).containsExactly(BADGE_AWARD_TOPIC)
    }

    @Test
    fun `revocation after grant updates ownership once and duplicate deliveries are idempotent`() {
        val userId = newProfileId()
        profiles.create(newProfileId(), userId)
        val awardId = newProfileId()
        val badgeId = newProfileId()
        send(awardId, grantEvent(newProfileId(), awardId, badgeId, userId))
        await().atMost(TIMEOUT).untilAsserted { assertThat(status(awardId)).isEqualTo("ACTIVE") }

        // Unknown reason codes are still treated as revocations (consumer rule 7).
        val revocationEventId = newProfileId()
        val revocation = revokedEvent(revocationEventId, awardId, badgeId, userId, reasonCode = "FUTURE_REASON")
        send(awardId, revocation)
        await().atMost(TIMEOUT).untilAsserted { assertThat(status(awardId)).isEqualTo("REVOKED") }
        assertThat(version(awardId)).isEqualTo(2L)
        assertThat(statusUpdatedAt(awardId)).isEqualTo(REVOKED_AT)
        assertThat(badgeOwnership.countActive(userId)).isZero()
        val etag = profiles.get(userId).etag()

        // Same eventId duplicate, new eventId replay with another reasonCode, and late grant replay change nothing.
        val replayEventId = newProfileId()
        val lateGrantEventId = newProfileId()
        send(awardId, revocation)
        send(awardId, revokedEvent(replayEventId, awardId, badgeId, userId, reasonCode = "DEFINITION_DEACTIVATED"))
        send(awardId, grantEvent(lateGrantEventId, awardId, badgeId, userId))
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
    fun `revocation arriving before grant records tombstone and keeps late grant revoked`() {
        val userId = newProfileId()
        profiles.create(newProfileId(), userId)
        val awardId = newProfileId()
        val badgeId = newProfileId()

        val revocationEventId = newProfileId()
        send(awardId, revokedEvent(revocationEventId, awardId, badgeId, userId, "DEFINITION_DEACTIVATED"))
        await().atMost(TIMEOUT).untilAsserted { assertThat(inboxed(revocationEventId)).isTrue() }
        assertThat(ownershipRows(awardId)).isZero()
        assertThat(tombstone(awardId)).isEqualTo(listOf("INACTIVE", 2L, REVOKED_AT, userId, badgeId))
        val etag = profiles.get(userId).etag()

        val grantEventId = newProfileId()
        send(awardId, grantEvent(grantEventId, awardId, badgeId, userId))
        await().atMost(TIMEOUT).untilAsserted { assertThat(inboxed(grantEventId)).isTrue() }
        assertThat(status(awardId)).isEqualTo("INACTIVE")
        assertThat(version(awardId)).isEqualTo(2L)
        assertThat(statusUpdatedAt(awardId)).isEqualTo(REVOKED_AT)
        assertThat(badgeOwnership.countActive(userId)).isZero()
        assertThat(profiles.get(userId).etag()).isEqualTo(etag)

        val token = "badge-revoked-first-$userId"
        stubToken(token, userId, "user.profile:read user.profile:write")
        patchEquipment(token, """{"badgeSlots":[{"slotIndex":0,"awardId":"$awardId"}]}""").andExpect {
            status { isConflict() }
            jsonPath("$.code") { value("USER_REPRESENTATIVE_BADGE_NOT_OWNED") }
        }
    }

    @Test
    fun `revocation unequips representative badge on own and public profiles while keeping title and re-grants`() {
        val ownerId = newProfileId()
        val viewerId = newProfileId()
        profiles.create(newProfileId(), ownerId)
        profiles.create(newProfileId(), viewerId)
        val badgeId = newProfileId()
        val award1 = newProfileId()
        val titleAward = newProfileId()
        val titleId = newProfileId()
        send(award1, grantEvent(newProfileId(), award1, badgeId, ownerId, sequence = 1L))
        titleOwnership.recordGrant(
            TitleAwardGrant(newProfileId(), titleAward, titleId, ownerId, 1L, GRANTED_AT),
        )
        await().atMost(TIMEOUT).untilAsserted { assertThat(status(award1)).isEqualTo("ACTIVE") }

        val ownerToken = "badge-unequip-owner-$ownerId"
        val viewerToken = "badge-unequip-viewer-$viewerId"
        stubToken(ownerToken, ownerId, "user.profile:read user.profile:write")
        stubToken(viewerToken, viewerId, "user.profile.public:read")
        patchEquipment(
            ownerToken,
            """{"badgeSlots":[{"slotIndex":0,"awardId":"$award1"}],"equippedTitleAwardId":"$titleAward"}""",
        ).andExpect { status { isOk() } }

        mvc.get("$PROFILE_COLLECTION/$ownerId") { header(HttpHeaders.AUTHORIZATION, "Bearer $viewerToken") }.andExpect {
            status { isOk() }
            jsonPath("$.representativeBadgeId") { value(badgeId.toString()) }
            jsonPath("$.equipment.badgeSlots[0].awardId") { value(award1.toString()) }
            jsonPath("$.appearance.themeSource") { value("REPRESENTATIVE_BADGE") }
        }
        val etagBefore = profiles.get(ownerId).etag()

        send(award1, revokedEvent(newProfileId(), award1, badgeId, ownerId, "POLICY_VIOLATION"))
        await().atMost(TIMEOUT).untilAsserted { assertThat(status(award1)).isEqualTo("REVOKED") }
        assertThat(profiles.get(ownerId).etag()).isNotEqualTo(etagBefore)

        // Immediately gone from /me, /me/equipment, and public profile, while equipped title stays intact.
        mvc.get(MY_PROFILE) { header(HttpHeaders.AUTHORIZATION, "Bearer $ownerToken") }.andExpect {
            status { isOk() }
            jsonPath("$.representativeBadgeId") { isEmpty() }
            jsonPath("$.badgeCount") { value(0) }
            jsonPath("$.equipment.badgeSlots") { isEmpty() }
            jsonPath("$.equipment.equippedTitle.awardId") { value(titleAward.toString()) }
            jsonPath("$.appearance.themeSource") { value("DEFAULT") }
            jsonPath("$.appearance.themeBadgeAwardId") { isEmpty() }
        }
        mvc.get("$PROFILE_COLLECTION/$ownerId") { header(HttpHeaders.AUTHORIZATION, "Bearer $viewerToken") }.andExpect {
            status { isOk() }
            jsonPath("$.representativeBadgeId") { isEmpty() }
            jsonPath("$.equipment.badgeSlots") { isEmpty() }
            jsonPath("$.equipment.equippedTitle.awardId") { value(titleAward.toString()) }
            jsonPath("$.appearance.themeSource") { value("DEFAULT") }
            jsonPath("$.appearance.themeBadgeAwardId") { isEmpty() }
        }

        verifyRegrantAndSiblingIsolation(ownerId, ownerToken, viewerToken, badgeId, award1)
    }

    private fun verifyRegrantAndSiblingIsolation(
        ownerId: UUID,
        ownerToken: String,
        viewerToken: String,
        badgeId: UUID,
        revokedAward1: UUID,
    ) {
        // Re-granting the same badge uses a new awardId and can be equipped again.
        val award2 = newProfileId()
        val award3 = newProfileId()
        send(award2, grantEvent(newProfileId(), award2, badgeId, ownerId, sequence = 2L))
        send(award3, grantEvent(newProfileId(), award3, badgeId, ownerId, sequence = 3L))
        await().atMost(TIMEOUT).untilAsserted {
            assertThat(status(award2)).isEqualTo("ACTIVE")
            assertThat(status(award3)).isEqualTo("ACTIVE")
        }
        patchEquipment(ownerToken, """{"badgeSlots":[{"slotIndex":0,"awardId":"$award2"}]}""").andExpect {
            status { isOk() }
        }

        // Replaying award1's revocation and revoking sibling award3 do not touch equipped award2.
        val replayEventId = newProfileId()
        send(revokedAward1, revokedEvent(replayEventId, revokedAward1, badgeId, ownerId))
        send(award3, revokedEvent(newProfileId(), award3, badgeId, ownerId))
        await().atMost(TIMEOUT).untilAsserted {
            assertThat(inboxed(replayEventId)).isTrue()
            assertThat(status(award3)).isEqualTo("REVOKED")
        }

        assertThat(status(award2)).isEqualTo("ACTIVE")
        assertThat(badgeOwnership.countActive(ownerId)).isEqualTo(1)
        mvc.get("$PROFILE_COLLECTION/$ownerId") { header(HttpHeaders.AUTHORIZATION, "Bearer $viewerToken") }.andExpect {
            status { isOk() }
            jsonPath("$.representativeBadgeId") { value(badgeId.toString()) }
            jsonPath("$.equipment.badgeSlots[0].awardId") { value(award2.toString()) }
            jsonPath("$.appearance.themeSource") { value("REPRESENTATIVE_BADGE") }
        }
    }

    @Test
    fun `hidden badge revocation unequips cleanly and logs only awardId and status`() {
        val logger = LoggerFactory.getLogger(BadgeOwnership::class.java) as Logger
        val appender = ListAppender<ILoggingEvent>().apply { start() }
        logger.addAppender(appender)
        try {
            val userId = newProfileId()
            profiles.create(newProfileId(), userId)
            val awardId = newProfileId()
            val badgeId = newProfileId()
            send(awardId, hiddenGrantEvent(newProfileId(), awardId, badgeId, userId))
            await().atMost(TIMEOUT).untilAsserted { assertThat(status(awardId)).isEqualTo("ACTIVE") }

            val token = "hidden-revoke-owner-$userId"
            stubToken(token, userId, "user.profile:read user.profile:write")
            patchEquipment(token, """{"badgeSlots":[{"slotIndex":0,"awardId":"$awardId"}]}""").andExpect {
                status { isOk() }
            }

            val earlyAwardId = newProfileId()
            val earlyEventId = newProfileId()
            send(awardId, revokedEvent(newProfileId(), awardId, badgeId, userId))
            send(earlyAwardId, revokedEvent(earlyEventId, earlyAwardId, newProfileId(), userId))
            await().atMost(TIMEOUT).untilAsserted {
                assertThat(status(awardId)).isEqualTo("REVOKED")
                assertThat(inboxed(earlyEventId)).isTrue()
            }

            assertThat(profiles.get(userId).equipment.badgeSlots).isEmpty()
            val messages = appender.list.map { it.formattedMessage }
            assertThat(messages).anySatisfy { assertThat(it).contains(awardId.toString()) }
            assertThat(messages).anySatisfy { assertThat(it).contains(earlyAwardId.toString()) }
            for (message in messages) {
                assertThat(message).doesNotContainIgnoringCase("hidden")
                assertThat(message).doesNotContainIgnoringCase("public")
                assertThat(message).doesNotContainIgnoringCase("visibility")
                assertThat(message).doesNotContainIgnoringCase("condition")
                assertThat(message).doesNotContainIgnoringCase("code")
            }
        } finally {
            logger.detachAppender(appender)
        }
    }

    @Test
    fun `concurrent grant and revocation of the same badge award never leave it active`() {
        val userId = newProfileId()
        profiles.create(newProfileId(), userId)
        val pool = Executors.newFixedThreadPool(2)
        try {
            repeat(RACE_ROUNDS) {
                val awardId = newProfileId()
                val badgeId = newProfileId()
                val grant =
                    BadgeAwardGrant(
                        eventId = newProfileId(),
                        awardId = awardId,
                        badgeId = badgeId,
                        userId = userId,
                        tier = null,
                        visibility = BadgeOwnershipVisibility.PUBLIC,
                        awardSequence = 1L,
                        sourceType = "ADMIN_GRANT",
                        sourceId = newProfileId(),
                        grantedAt = GRANTED_AT,
                    )
                val revocation =
                    BadgeAwardRevocation(
                        eventId = newProfileId(),
                        awardId = awardId,
                        badgeId = badgeId,
                        userId = userId,
                        version = 2L,
                        status = BadgeOwnershipStatus.REVOKED,
                        revokedAt = REVOKED_AT,
                    )
                val start = CountDownLatch(1)
                val granted = pool.submit<Boolean> { start.await().let { badgeOwnership.recordGrant(grant) } }
                val revoked = pool.submit<Boolean> { start.await().let { badgeOwnership.recordRevocation(revocation) } }
                start.countDown()
                granted.get(10, TimeUnit.SECONDS)
                revoked.get(10, TimeUnit.SECONDS)
                assertThat(status(awardId)).isEqualTo("REVOKED")
                assertThat(version(awardId)).isEqualTo(2L)
            }
        } finally {
            pool.shutdownNow()
        }
        assertThat(badgeOwnership.countActive(userId)).isZero()
    }

    @Test
    fun `schema violations null records and subject mismatches go to DLT without retries or sensitive headers`() {
        val registry = SimpleMeterRegistry()
        Metrics.addRegistry(registry)
        try {
            verifyDltRoutingAndMetrics(registry)
        } finally {
            Metrics.removeRegistry(registry)
        }
    }

    private fun verifyDltRoutingAndMetrics(registry: SimpleMeterRegistry) {
        val userId = newProfileId()
        profiles.create(newProfileId(), userId)

        val grantedAward = newProfileId()
        val grantedBadge = newProfileId()
        send(grantedAward, grantEvent(newProfileId(), grantedAward, grantedBadge, userId))
        await().atMost(TIMEOUT).untilAsserted { assertThat(status(grantedAward)).isEqualTo("ACTIVE") }

        val revokedAward = newProfileId()
        val revokedBadge = newProfileId()
        val earlyRevocationId = newProfileId()
        send(revokedAward, revokedEvent(earlyRevocationId, revokedAward, revokedBadge, userId))
        await().atMost(TIMEOUT).untilAsserted { assertThat(inboxed(earlyRevocationId)).isTrue() }

        val badSourceAward = newProfileId()
        val badSource =
            revokedEvent(newProfileId(), badSourceAward, newProfileId(), userId)
                .replace("\"/badge-service\"", "\"/reward-service\"")
        val badSubjectAward = newProfileId()
        val badSubject =
            revokedEvent(newProfileId(), badSubjectAward, newProfileId(), userId)
                .replace("\"award/$badSubjectAward\"", "\"badge-award/$badSubjectAward\"")
        val badVersionAward = newProfileId()
        val badVersion =
            revokedEvent(newProfileId(), badVersionAward, newProfileId(), userId)
                .replace("\"version\":2", "\"version\":1")
        val badRevocationId = newProfileId()
        val badRevocation = revokedEvent(badRevocationId, grantedAward, grantedBadge, newProfileId())
        val badGrantId = newProfileId()
        val badGrant = grantEvent(badGrantId, revokedAward, newProfileId(), userId)
        val nullKey = newProfileId().toString()

        val dltRecords =
            collectDltRecords(expectedCount = 6) {
                send(badSourceAward, badSource)
                send(badSubjectAward, badSubject)
                send(badVersionAward, badVersion)
                send(grantedAward, badRevocation)
                send(revokedAward, badGrant)
                kafka.send(BADGE_AWARD_TOPIC, nullKey, null).get(10, TimeUnit.SECONDS)
            }

        assertThat(dltRecords.map { it.key() to it.value() }).contains(
            badSourceAward.toString() to badSource,
            badSubjectAward.toString() to badSubject,
            badVersionAward.toString() to badVersion,
            grantedAward.toString() to badRevocation,
            revokedAward.toString() to badGrant,
            nullKey to null,
        )
        assertThat(status(grantedAward)).isEqualTo("ACTIVE")
        assertThat(version(grantedAward)).isEqualTo(1L)
        assertThat(ownershipRows(revokedAward)).isZero()
        assertThat(inboxed(badRevocationId)).isFalse()
        assertThat(inboxed(badGrantId)).isFalse()
        assertDltSanitizedAndMeasured(registry, dltRecords)
    }

    private fun assertDltSanitizedAndMeasured(
        registry: SimpleMeterRegistry,
        dltRecords: List<ConsumerRecord<String, String>>,
    ) {
        for (record in dltRecords) {
            assertThat(record.headers().lastHeader(KafkaHeaders.DLT_EXCEPTION_MESSAGE)).isNull()
            assertThat(record.headers().lastHeader(KafkaHeaders.DLT_EXCEPTION_STACKTRACE)).isNull()
        }
        val counter =
            registry
                .find(KAFKA_DLT_METRIC)
                .tag("topic", BADGE_AWARD_TOPIC)
                .tag("exception", InvalidBadgeAwardEvent::class.java.simpleName)
                .counter()
        assertThat(counter).isNotNull()
        assertThat(counter!!.count()).isGreaterThanOrEqualTo(6.0)
        assertThat(counter.id.tags.map { it.key }).containsExactlyInAnyOrder("topic", "exception")
    }

    private fun collectDltRecords(
        expectedCount: Int,
        sendAll: () -> Unit,
    ): List<ConsumerRecord<String, String>> {
        val config =
            mapOf(
                ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG to broker.bootstrapServers,
                ConsumerConfig.GROUP_ID_CONFIG to "badge-revocation-dlt-${newProfileId()}",
                ConsumerConfig.AUTO_OFFSET_RESET_CONFIG to "earliest",
            )
        KafkaConsumer(config, StringDeserializer(), StringDeserializer()).use { consumer ->
            consumer.subscribe(listOf("$BADGE_AWARD_TOPIC.user-service.dlt"))
            sendAll()
            val received = mutableListOf<ConsumerRecord<String, String>>()
            // Retry interval is one minute, so arrival within TIMEOUT proves zero retries occurred.
            await().atMost(TIMEOUT).untilAsserted {
                consumer.poll(Duration.ofMillis(500)).forEach { received += it }
                assertThat(received.size).isGreaterThanOrEqualTo(expectedCount)
            }
            return received
        }
    }

    private fun send(
        awardId: UUID,
        body: String,
    ) {
        kafka.send(BADGE_AWARD_TOPIC, awardId.toString(), body).get(10, TimeUnit.SECONDS)
    }

    private fun status(awardId: UUID): String? =
        jdbc
            .sql("select status from profile_badge_ownership where award_id = :awardId")
            .param("awardId", awardId)
            .query(String::class.java)
            .optional()
            .orElse(null)

    private fun version(awardId: UUID): Long? =
        jdbc
            .sql("select event_version from profile_badge_ownership where award_id = :awardId")
            .param("awardId", awardId)
            .query(Long::class.java)
            .optional()
            .orElse(null)

    private fun statusUpdatedAt(awardId: UUID): Instant? =
        jdbc
            .sql("select status_updated_at from profile_badge_ownership where award_id = :awardId")
            .param("awardId", awardId)
            .query { rs, _ -> rs.getObject(1, OffsetDateTime::class.java).toInstant() }
            .optional()
            .orElse(null)

    private fun tombstone(awardId: UUID): List<Any?> =
        jdbc
            .sql(
                """
                select status, event_version, occurred_at, user_id, badge_id
                from profile_award_tombstone
                where award_kind = 'BADGE' and award_id = :awardId
                """.trimIndent(),
            ).param("awardId", awardId)
            .query { rs, _ ->
                listOf(
                    rs.getString("status"),
                    rs.getLong("event_version"),
                    rs.getObject("occurred_at", OffsetDateTime::class.java).toInstant(),
                    rs.getObject("user_id", UUID::class.java),
                    rs.getObject("badge_id", UUID::class.java),
                )
            }.single()

    private fun ownershipRows(awardId: UUID): Int =
        jdbc
            .sql("select count(*) from profile_badge_ownership where award_id = :awardId")
            .param("awardId", awardId)
            .query(Int::class.java)
            .single()

    private fun inboxed(eventId: UUID): Boolean =
        jdbc
            .sql("select count(*) from profile_badge_inbox where event_id = :eventId")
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
        scope: String,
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

    private fun hiddenGrantEvent(
        eventId: UUID,
        awardId: UUID,
        badgeId: UUID,
        userId: UUID,
    ): String = grantEvent(eventId, awardId, badgeId, userId).replace("\"PUBLIC\"", "\"HIDDEN\"")

    private fun grantEvent(
        eventId: UUID,
        awardId: UUID,
        badgeId: UUID,
        userId: UUID,
        sequence: Long = 1L,
    ): String =
        """
        {
          "specversion":"1.0",
          "id":"$eventId",
          "source":"/badge-service",
          "type":"badge.award.granted.v1",
          "subject":"award/$awardId",
          "time":"$GRANTED_AT",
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
            "grantedAt":"$GRANTED_AT"
          }
        }
        """.trimIndent()

    private fun revokedEvent(
        eventId: UUID,
        awardId: UUID,
        badgeId: UUID,
        userId: UUID,
        reasonCode: String = "OPERATOR_REVOKED",
    ): String =
        """
        {
          "specversion":"1.0",
          "id":"$eventId",
          "source":"/badge-service",
          "type":"badge.award.revoked.v1",
          "subject":"award/$awardId",
          "time":"$REVOKED_AT",
          "datacontenttype":"application/json",
          "dataschema":"urn:team-jegl:contracts:badge-service:event:badge.award.revoked.v1",
          "partitionkey":"$awardId",
          "data":{
            "awardId":"$awardId",
            "badgeId":"$badgeId",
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
        private val GRANTED_AT: Instant = Instant.parse("2026-12-14T08:00:00Z")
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
