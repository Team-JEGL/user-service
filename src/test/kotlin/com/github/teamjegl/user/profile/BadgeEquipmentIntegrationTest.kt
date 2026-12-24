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
import tools.jackson.databind.json.JsonMapper
import java.time.Duration
import java.util.UUID
import java.util.concurrent.CountDownLatch
import java.util.concurrent.Executors
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicBoolean
import java.util.concurrent.atomic.AtomicReference

@SpringBootTest(
    classes = [UserServiceApplication::class],
    properties = [
        "spring.security.oauth2.resourceserver.jwt.issuer-uri=https://issuer.invalid",
        "spring.security.oauth2.resourceserver.jwt.jwk-set-uri=https://issuer.invalid/jwks",
        "user.profile.initial-locale=ko-KR",
        "user.profile.initial-time-zone=Asia/Seoul",
        "user.profile.initial-level=1",
        "user.profile.dead-letter-topic=auth.account.events.test-dlt",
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
class BadgeEquipmentIntegrationTest {
    @Autowired
    private lateinit var kafka: KafkaTemplate<String, String>

    @Autowired
    private lateinit var profiles: Profiles

    @Autowired
    private lateinit var ownership: BadgeOwnership

    @Autowired
    private lateinit var consumer: BadgeAwardConsumer

    @Autowired
    private lateinit var jdbc: JdbcClient

    @Autowired
    private lateinit var mvc: MockMvc

    @Autowired
    private lateinit var json: JsonMapper

    @MockitoBean
    private lateinit var decoder: JwtDecoder

    @Test
    fun `duplicate badge award events are idempotent by event id and award id`() {
        val userId = newProfileId()
        val badgeId = newProfileId()
        val awardId = newProfileId()
        val eventId1 = newProfileId()
        val eventId2 = newProfileId()
        profiles.create(newProfileId(), userId)

        val firstEvent = badgeAwardEvent(BadgeEventFixture(eventId1, awardId, badgeId, userId))
        sendBadgeEvent(awardId, firstEvent)
        await().atMost(Duration.ofSeconds(30)).untilAsserted {
            assertThat(badgeInboxCount(eventId1)).isEqualTo(1)
        }
        val afterFirst = profiles.get(userId)
        assertThat(afterFirst.badgeCount).isEqualTo(1)

        // Exact duplicate delivery (same eventId) and replay with new eventId (same awardId).
        consumer.receive(awardId.toString(), firstEvent)
        consumer.receive(awardId.toString(), badgeAwardEvent(BadgeEventFixture(eventId2, awardId, badgeId, userId)))

        val afterReplay = profiles.get(userId)
        assertThat(afterReplay.badgeCount).isEqualTo(1)
        assertThat(afterReplay.etag()).isEqualTo(afterFirst.etag())
        assertThat(badgeInboxCount(eventId1, eventId2)).isEqualTo(2)
    }

    @Test
    fun `out-of-order badge grants survive early arrival before profile and reversed award sequence`() {
        val userId = newProfileId()
        val badgeId = newProfileId()
        val award1 = newProfileId()
        val award2 = newProfileId()
        val event2 = newProfileId()
        val event1 = newProfileId()

        // Award #2 arrives BEFORE profile creation and BEFORE award #1 (partitionkey = awardId).
        sendBadgeEvent(
            award2,
            badgeAwardEvent(
                BadgeEventFixture(
                    eventId = event2,
                    awardId = award2,
                    badgeId = badgeId,
                    userId = userId,
                    sequence = 2,
                    grantedAt = "2026-12-14T09:05:00Z",
                    sourceType = "ADMIN_GRANT",
                    causationId = null,
                ),
            ),
        )
        sendBadgeEvent(
            award1,
            badgeAwardEvent(
                BadgeEventFixture(
                    eventId = event1,
                    awardId = award1,
                    badgeId = badgeId,
                    userId = userId,
                    sequence = 1,
                    grantedAt = "2026-12-14T09:00:00Z",
                ),
            ),
        )
        await().atMost(Duration.ofSeconds(30)).untilAsserted {
            assertThat(badgeInboxCount(event1, event2)).isEqualTo(2)
        }

        // Profile arrives later via activation.
        profiles.create(newProfileId(), userId)
        val token = "ooo-user"
        stubToken(token, userId.toString(), "user.profile:read user.profile:write")

        // Legacy representativeBadgeId with badgeId deterministically resolves to latest active award (#2).
        patchProfile(token, "*", """{"representativeBadgeId":"$badgeId"}""").andExpect {
            status { isOk() }
            jsonPath("$.badgeCount") { value(2) }
            jsonPath("$.representativeBadgeId") { value(badgeId.toString()) }
            jsonPath("$.equipment.version") { value(1) }
            jsonPath("$.equipment.badgeSlotCount") { value(1) }
            jsonPath("$.equipment.primarySlotIndex") { value(0) }
            jsonPath("$.equipment.badgeSlots[0].slotIndex") { value(0) }
            jsonPath("$.equipment.badgeSlots[0].awardId") { value(award2.toString()) }
            jsonPath("$.equipment.badgeSlots[0].badgeId") { value(badgeId.toString()) }
        }
    }

    @Test
    fun `legacy representativeBadgeId accepts an active awardId directly`() {
        val userId = newProfileId()
        val badgeId = newProfileId()
        val award1 = newProfileId()
        val award2 = newProfileId()
        profiles.create(newProfileId(), userId)
        consumer.receive(
            award1.toString(),
            badgeAwardEvent(BadgeEventFixture(newProfileId(), award1, badgeId, userId, sequence = 1L)),
        )
        consumer.receive(
            award2.toString(),
            badgeAwardEvent(BadgeEventFixture(newProfileId(), award2, badgeId, userId, sequence = 2L)),
        )
        val token = "legacy-award-id-user"
        stubToken(token, userId.toString(), "user.profile:read user.profile:write")

        // Passing an active awardId equips that exact award rather than defaulting to the latest sequence.
        patchProfile(token, "*", """{"representativeBadgeId":"$award1"}""").andExpect {
            status { isOk() }
            jsonPath("$.representativeBadgeId") { value(badgeId.toString()) }
            jsonPath("$.equipment.version") { value(1) }
            jsonPath("$.equipment.badgeSlots[0].awardId") { value(award1.toString()) }
            jsonPath("$.equipment.badgeSlots[0].badgeId") { value(badgeId.toString()) }
        }
    }

    @Test
    fun `badge awards accept long tiers and 64-bit award sequences end to end`() {
        val userId = newProfileId()
        val badgeId = newProfileId()
        val awardLow = newProfileId()
        val awardHigh = newProfileId()
        val longTier = "season-2026-" + "a".repeat(60)
        val seqLow = Int.MAX_VALUE.toLong() + 1L
        val seqHigh = Int.MAX_VALUE.toLong() + 2L
        profiles.create(newProfileId(), userId)

        val eventLow = newProfileId()
        val eventHigh = newProfileId()
        sendBadgeEvent(
            awardLow,
            badgeAwardEvent(
                BadgeEventFixture(
                    eventId = eventLow,
                    awardId = awardLow,
                    badgeId = badgeId,
                    userId = userId,
                    sequence = seqLow,
                    tier = longTier,
                    sourceType = "ADMIN_GRANT",
                    causationId = null,
                ),
            ),
        )
        sendBadgeEvent(
            awardHigh,
            badgeAwardEvent(
                BadgeEventFixture(
                    eventId = eventHigh,
                    awardId = awardHigh,
                    badgeId = badgeId,
                    userId = userId,
                    sequence = seqHigh,
                    tier = "$longTier-max",
                    sourceType = "ADMIN_GRANT",
                    causationId = null,
                ),
            ),
        )
        await().atMost(Duration.ofSeconds(30)).untilAsserted {
            assertThat(badgeInboxCount(eventLow, eventHigh)).isEqualTo(2)
        }
        assertThat(ownership.findActiveAward(userId, awardLow)?.tier).isEqualTo(longTier)
        assertThat(ownership.resolveForRepresentativeBadge(userId, badgeId)?.awardId).isEqualTo(awardHigh)
    }

    @Test
    fun `concurrent equipment GET and PATCH always return a matching ETag and body snapshot`() {
        val userId = newProfileId()
        val awardA = newProfileId()
        val awardB = newProfileId()
        profiles.create(newProfileId(), userId)
        grantDirect(awardA, newProfileId(), userId)
        grantDirect(awardB, newProfileId(), userId)
        val initialRevision = profiles.get(userId).revision
        val token = "concurrent-equipment-user"
        stubToken(token, userId.toString(), "user.profile:read user.profile:write")

        val start = CountDownLatch(1)
        val writerDone = AtomicBoolean(false)
        val failure = AtomicReference<Throwable?>()
        val observedVersions = mutableSetOf<Long>()
        val pool = Executors.newFixedThreadPool(3)
        try {
            val writer =
                pool.submit {
                    runConcurrentStep(start, failure) {
                        for (step in 1..CONCURRENT_PATCH_ITERATIONS) {
                            val award = if (step % 2 == 1) awardA else awardB
                            patchEquipment(token, "*", """{"badgeSlots":[{"slotIndex":0,"awardId":"$award"}]}""")
                                .andExpect { status { isOk() } }
                        }
                    }
                    writerDone.set(true)
                }
            val readers =
                List(2) {
                    pool.submit {
                        runConcurrentStep(start, failure) {
                            while (!writerDone.get() && failure.get() == null) {
                                val version = assertEquipmentSnapshot(token, userId, initialRevision, awardA, awardB)
                                synchronized(observedVersions) { observedVersions.add(version) }
                            }
                            assertEquipmentSnapshot(token, userId, initialRevision, awardA, awardB)
                        }
                    }
                }
            start.countDown()
            writer.get(30, TimeUnit.SECONDS)
            readers.forEach { it.get(30, TimeUnit.SECONDS) }
        } finally {
            pool.shutdownNow()
        }
        assertThat(failure.get()).isNull()
        assertThat(observedVersions.size).isGreaterThan(1)
        assertThat(profiles.getEquipment(userId).equipment.version).isEqualTo(CONCURRENT_PATCH_ITERATIONS.toLong())
    }

    private fun runConcurrentStep(
        start: CountDownLatch,
        failure: AtomicReference<Throwable?>,
        action: () -> Unit,
    ) {
        start.await(10, TimeUnit.SECONDS)
        runCatching(action).onFailure { failure.compareAndSet(null, it) }
    }

    private fun assertEquipmentSnapshot(
        token: String,
        userId: UUID,
        initialRevision: Long,
        awardA: UUID,
        awardB: UUID,
    ): Long {
        val result =
            mvc
                .get(MY_EQUIPMENT) { header(HttpHeaders.AUTHORIZATION, "Bearer $token") }
                .andExpect { status { isOk() } }
                .andReturn()
        val etag = requireNotNull(result.response.getHeader(HttpHeaders.ETAG))
        val revision = etag.removeSurrounding("\"").removePrefix("$userId-").toLong()
        val body = json.readTree(result.response.contentAsByteArray)
        val version = body.path("version").asLong()
        assertThat(revision - initialRevision).isEqualTo(version)
        val slots = body.path("badgeSlots")
        if (version == 0L) {
            assertThat(slots).isEmpty()
        } else {
            val expectedAward = if (version % 2L == 1L) awardA else awardB
            assertThat(slots.size()).isEqualTo(1)
            assertThat(slots[0].path("awardId").asString()).isEqualTo(expectedAward.toString())
        }
        return version
    }

    @Test
    fun `unowned and foreign badges are rejected while owned badge equip and clear succeed`() {
        val owner = newProfileId()
        val other = newProfileId()
        val ownedBadge = newProfileId()
        val ownedAward = newProfileId()
        val foreignBadge = newProfileId()
        val foreignAward = newProfileId()
        profiles.create(newProfileId(), owner)
        profiles.create(newProfileId(), other)
        grantDirect(ownedAward, ownedBadge, owner)
        grantDirect(foreignAward, foreignBadge, other)

        val ownerToken = "equip-owner"
        stubToken(ownerToken, owner.toString(), "user.profile:read user.profile:write")
        verifyUnownedBadgeRejections(ownerToken, ownedBadge, foreignAward, foreignBadge)

        val initialEtag = profiles.get(owner).etag()
        val equippedResult =
            patchEquipment(
                ownerToken,
                initialEtag,
                """{"badgeSlots":[{"slotIndex":0,"awardId":"$ownedAward"}]}""",
            ).andExpect {
                status { isOk() }
                header { string(HttpHeaders.CACHE_CONTROL, "no-store") }
                jsonPath("$.version") { value(1) }
                jsonPath("$.badgeSlots[0].awardId") { value(ownedAward.toString()) }
                jsonPath("$.badgeSlots[0].badgeId") { value(ownedBadge.toString()) }
            }.andReturn()
        val equippedEtag = requireNotNull(equippedResult.response.getHeader(HttpHeaders.ETAG))
        assertThat(equippedEtag).isNotEqualTo(initialEtag)

        patchEquipment(ownerToken, initialEtag, """{"badgeSlots":[]}""").andExpect {
            status { isPreconditionFailed() }
            jsonPath("$.code") { value("PRECONDITION_FAILED") }
        }
        patchEquipment(
            ownerToken,
            equippedEtag,
            """{"badgeSlots":[{"slotIndex":0,"awardId":"$ownedAward"}]}""",
        ).andExpect {
            status { isOk() }
            header { string(HttpHeaders.ETAG, equippedEtag) }
            jsonPath("$.version") { value(1) }
        }
        patchProfile(ownerToken, equippedEtag, """{"representativeBadgeId":null}""").andExpect {
            status { isOk() }
            jsonPath("$.representativeBadgeId") { isEmpty() }
            jsonPath("$.badgeCount") { value(1) }
            jsonPath("$.equipment.badgeSlots") { isEmpty() }
        }
        assertThat(ownership.findActiveAward(owner, ownedAward)).isNotNull()
    }

    private fun verifyUnownedBadgeRejections(
        ownerToken: String,
        ownedBadge: UUID,
        foreignAward: UUID,
        foreignBadge: UUID,
    ) {
        for (candidate in listOf(newProfileId(), foreignAward, foreignBadge)) {
            patchProfile(ownerToken, "*", """{"representativeBadgeId":"$candidate"}""").andExpect {
                status { isConflict() }
                jsonPath("$.code") { value("USER_REPRESENTATIVE_BADGE_NOT_OWNED") }
            }
            patchEquipment(ownerToken, "*", """{"badgeSlots":[{"slotIndex":0,"awardId":"$candidate"}]}""").andExpect {
                status { isConflict() }
                jsonPath("$.code") { value("USER_REPRESENTATIVE_BADGE_NOT_OWNED") }
            }
        }
        // Canonical /equipment strictly requires awardId, rejecting raw badgeId with 409.
        patchEquipment(ownerToken, "*", """{"badgeSlots":[{"slotIndex":0,"awardId":"$ownedBadge"}]}""").andExpect {
            status { isConflict() }
            jsonPath("$.code") { value("USER_REPRESENTATIVE_BADGE_NOT_OWNED") }
        }
    }

    @Test
    fun `second badge slot is rejected and equipment endpoints validate payloads and scopes`() {
        val userId = newProfileId()
        val award1 = newProfileId()
        val award2 = newProfileId()
        profiles.create(newProfileId(), userId)
        grantDirect(award1, newProfileId(), userId)
        grantDirect(award2, newProfileId(), userId)

        val writer = "slot-writer"
        val reader = "slot-reader"
        stubToken(writer, userId.toString(), "user.profile:read user.profile:write")
        stubToken(reader, userId.toString(), "user.profile:read")

        // 2nd slot rejected (two slots or index 1).
        patchEquipment(
            writer,
            "*",
            """{"badgeSlots":[{"slotIndex":0,"awardId":"$award1"},{"slotIndex":1,"awardId":"$award2"}]}""",
        ).andExpect {
            status { isConflict() }
            jsonPath("$.code") { value("USER_BADGE_SLOT_LIMIT_EXCEEDED") }
        }
        patchEquipment(
            writer,
            "*",
            """{"badgeSlots":[{"slotIndex":1,"awardId":"$award1"}]}""",
        ).andExpect {
            status { isConflict() }
            jsonPath("$.code") { value("USER_BADGE_SLOT_LIMIT_EXCEEDED") }
        }

        // Scope and validation checks.
        mvc.get(MY_EQUIPMENT) { header(HttpHeaders.AUTHORIZATION, "Bearer $reader") }.andExpect {
            status { isOk() }
            jsonPath("$.badgeSlotCount") { value(1) }
            jsonPath("$.badgeSlots") { isEmpty() }
        }
        patchEquipment(reader, "*", """{"badgeSlots":[]}""").andExpect {
            status { isForbidden() }
            jsonPath("$.code") { value("AUTH_INSUFFICIENT_SCOPE") }
        }
        for (invalidBody in listOf(
            """{}""",
            """{"badgeSlots":null}""",
            """{"badgeSlots":[{"slotIndex":-1,"awardId":"$award1"}]}""",
            """{"badgeSlots":[{"slotIndex":0,"awardId":"not-a-uuid"}]}""",
            """{"badgeSlots":[{"slotIndex":0,"awardId":"$award1"},{"slotIndex":0,"awardId":"$award2"}]}""",
        )) {
            patchEquipment(writer, "*", invalidBody).andExpect {
                status { isBadRequest() }
                jsonPath("$.code") { value("VALIDATION_FAILED") }
            }
        }
    }

    @Test
    fun `deactivating an equipped award automatically unequips and hidden badge falls back for others`() {
        val userId = newProfileId()
        val badgeId = newProfileId()
        val awardId = newProfileId()
        profiles.create(newProfileId(), userId)
        consumer.receive(
            awardId.toString(),
            badgeAwardEvent(BadgeEventFixture(newProfileId(), awardId, badgeId, userId, visibility = "HIDDEN")),
        )
        val token = "hidden-owner"
        stubToken(token, userId.toString(), "user.profile:read user.profile:write")

        patchEquipment(token, "*", """{"badgeSlots":[{"slotIndex":0,"awardId":"$awardId"}]}""").andExpect {
            status { isOk() }
            jsonPath("$.badgeSlots[0].awardId") { value(awardId.toString()) }
        }
        val equipped = profiles.get(userId)
        val ownerView = equipped.equipment.visibleTo(owner = true)
        val otherView = equipped.equipment.visibleTo(owner = false)
        assertThat(ownerView.primarySlot()?.awardId).isEqualTo(awardId)
        assertThat(otherView.badgeSlots).isEmpty()
        assertThat(otherView.primarySlot()).isNull()

        // Internal U-04 auto-unequip on REVOKED (and idempotent repeat + late grant replay blocked).
        assertThat(ownership.deactivateAward(awardId, BadgeOwnershipStatus.REVOKED)).isTrue()
        assertThat(ownership.deactivateAward(awardId, BadgeOwnershipStatus.REVOKED)).isFalse()

        val afterRevoke = profiles.get(userId)
        assertThat(afterRevoke.representativeBadgeId).isNull()
        assertThat(afterRevoke.equipment.badgeSlots).isEmpty()
        assertThat(afterRevoke.equipment.version).isEqualTo(2)
        assertThat(afterRevoke.badgeCount).isZero()

        // Late replayed grant with new eventId must not resurrect revoked award.
        grantDirect(awardId, badgeId, userId)
        assertThat(ownership.findActiveAward(userId, awardId)).isNull()
        patchProfile(token, "*", """{"representativeBadgeId":"$awardId"}""").andExpect {
            status { isConflict() }
            jsonPath("$.code") { value("USER_REPRESENTATIVE_BADGE_NOT_OWNED") }
        }
    }

    @Test
    fun `appearanceMode saves and reads via preferences while rejecting invalid values and actorKind patches`() {
        val userId = newProfileId()
        profiles.create(newProfileId(), userId)
        val token = "appearance-owner"
        stubToken(token, userId.toString(), "user.profile:read user.profile:write")

        val initial =
            mvc
                .get(MY_PROFILE) { header(HttpHeaders.AUTHORIZATION, "Bearer $token") }
                .andExpect {
                    status { isOk() }
                    jsonPath("$.preferences.appearanceMode") { value("SYSTEM") }
                    jsonPath("$.actorKind") { value("HUMAN") }
                    jsonPath("$.actorTags.length()") { value(0) }
                }.andReturn()
        val initialEtag = requireNotNull(initial.response.getHeader(HttpHeaders.ETAG))

        val dark =
            patchProfile(token, initialEtag, """{"preferences":{"appearanceMode":"DARK"}}""")
                .andExpect {
                    status { isOk() }
                    jsonPath("$.preferences.appearanceMode") { value("DARK") }
                    jsonPath("$.preferences.locale") { value("ko-KR") }
                    jsonPath("$.preferences.timeZone") { value("Asia/Seoul") }
                }.andReturn()
        val darkEtag = requireNotNull(dark.response.getHeader(HttpHeaders.ETAG))
        assertThat(darkEtag).isNotEqualTo(initialEtag)

        patchProfile(token, darkEtag, """{"preferences":{"appearanceMode":"LIGHT"}}""").andExpect {
            status { isOk() }
            jsonPath("$.preferences.appearanceMode") { value("LIGHT") }
        }
        mvc.get(MY_PROFILE) { header(HttpHeaders.AUTHORIZATION, "Bearer $token") }.andExpect {
            status { isOk() }
            jsonPath("$.preferences.appearanceMode") { value("LIGHT") }
        }

        // Invalid appearanceMode, manual theme override (U-05), and actorKind/actorTags mutation are rejected.
        for (invalidBody in listOf(
            """{"preferences":{"appearanceMode":null}}""",
            """{"preferences":{"appearanceMode":"AUTO"}}""",
            """{"preferences":{"themeKey":"sky"}}""",
            """{"actorKind":"AI"}""",
            """{"actorTags":["GOD"]}""",
        )) {
            patchProfile(token, "*", invalidBody).andExpect {
                status { isBadRequest() }
                jsonPath("$.code") { value("VALIDATION_FAILED") }
            }
        }
        assertThat(profiles.get(userId).preferences.appearanceMode).isEqualTo(AppearanceMode.LIGHT)
        assertThat(profiles.get(userId).actorKind).isEqualTo(ActorKind.HUMAN)
        assertThat(profiles.get(userId).actorTags).isEmpty()
    }

    @Test
    fun `invalid badge award envelopes move directly to the badge dead letter topic`() {
        val awardId = newProfileId()
        val userId = newProfileId()
        val invalidWithoutCausation =
            badgeAwardEvent(
                BadgeEventFixture(
                    eventId = newProfileId(),
                    awardId = awardId,
                    badgeId = newProfileId(),
                    userId = userId,
                    sourceType = "LEVEL_INCREASE",
                    causationId = null,
                ),
            )
        val config =
            mapOf(
                ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG to broker.bootstrapServers,
                ConsumerConfig.GROUP_ID_CONFIG to "badge-dlt-test",
                ConsumerConfig.AUTO_OFFSET_RESET_CONFIG to "earliest",
            )
        KafkaConsumer(config, StringDeserializer(), StringDeserializer()).use { dltConsumer ->
            dltConsumer.subscribe(listOf("$BADGE_AWARD_TOPIC.user-service.dlt"))
            sendBadgeEvent(awardId, invalidWithoutCausation)
            await().atMost(Duration.ofSeconds(30)).untilAsserted {
                val records = dltConsumer.poll(Duration.ofMillis(500))
                assertThat(records.any { it.key() == awardId.toString() && it.value() == invalidWithoutCausation })
                    .isTrue()
            }
        }
        assertThat(ownership.findActiveAward(userId, awardId)).isNull()
    }

    private fun badgeInboxCount(vararg eventIds: UUID): Int =
        jdbc
            .sql("select count(*) from profile_badge_inbox where event_id in (:ids)")
            .param("ids", eventIds.toList())
            .query(Int::class.java)
            .single()

    private fun sendBadgeEvent(
        awardId: UUID,
        body: String,
    ) {
        kafka.send(BADGE_AWARD_TOPIC, awardId.toString(), body).get(10, TimeUnit.SECONDS)
    }

    private fun grantDirect(
        awardId: UUID,
        badgeId: UUID,
        userId: UUID,
    ) {
        val body = badgeAwardEvent(BadgeEventFixture(newProfileId(), awardId, badgeId, userId))
        consumer.receive(awardId.toString(), body)
    }

    private fun badgeAwardEvent(fixture: BadgeEventFixture): String {
        val causationField = fixture.causationId?.let { """"causationid":"$it",""" }.orEmpty()
        val tierField = fixture.tier?.let { """"$it"""" } ?: "null"
        return """
            {
              "specversion":"1.0",
              "id":"${fixture.eventId}",
              "source":"/badge-service",
              "type":"badge.award.granted.v1",
              "subject":"award/${fixture.awardId}",
              "time":"${fixture.grantedAt}",
              "datacontenttype":"application/json",
              "dataschema":"urn:team-jegl:contracts:badge-service:event:badge.award.granted.v1",
              "partitionkey":"${fixture.awardId}",
              $causationField
              "data":{
                "awardId":"${fixture.awardId}",
                "badgeId":"${fixture.badgeId}",
                "userId":"${fixture.userId}",
                "tier":$tierField,
                "badgeVisibility":"${fixture.visibility}",
                "awardSequence":${fixture.sequence},
                "source":{"type":"${fixture.sourceType}","id":"${newProfileId()}"},
                "grantedAt":"${fixture.grantedAt}"
              }
            }
            """.trimIndent()
    }

    private data class BadgeEventFixture(
        val eventId: UUID,
        val awardId: UUID,
        val badgeId: UUID,
        val userId: UUID,
        val sequence: Long = 1L,
        val tier: String? = null,
        val visibility: String = "PUBLIC",
        val sourceType: String = "CHALLENGE_COMPLETION",
        val causationId: UUID? = newProfileId(),
        val grantedAt: String = "2026-12-14T08:00:00Z",
    )

    private fun patchProfile(
        token: String,
        etag: String,
        body: String,
    ) = mvc.patch(MY_PROFILE) {
        header(HttpHeaders.AUTHORIZATION, "Bearer $token")
        header(HttpHeaders.IF_MATCH, etag)
        contentType = MediaType.valueOf("application/merge-patch+json")
        content = body
    }

    private fun patchEquipment(
        token: String,
        etag: String,
        body: String,
    ) = mvc.patch(MY_EQUIPMENT) {
        header(HttpHeaders.AUTHORIZATION, "Bearer $token")
        header(HttpHeaders.IF_MATCH, etag)
        contentType = MediaType.valueOf("application/merge-patch+json")
        content = body
    }

    private fun stubToken(
        token: String,
        subject: String,
        scope: String,
    ) {
        val jwt =
            Jwt
                .withTokenValue(token)
                .header("alg", "RS256")
                .subject(subject)
                .claim("scope", scope)
                .build()
        `when`(decoder.decode(token)).thenReturn(jwt)
    }

    companion object {
        private const val CONCURRENT_PATCH_ITERATIONS = 40

        @Container
        @JvmStatic
        val broker = KafkaContainer("apache/kafka-native:3.9.1")

        @Container
        @JvmStatic
        val postgres = PostgreSQLContainer("postgres:17-alpine")

        @DynamicPropertySource
        @JvmStatic
        fun properties(registry: DynamicPropertyRegistry) {
            registry.add("spring.kafka.bootstrap-servers", broker::getBootstrapServers)
            registry.add("spring.datasource.url", postgres::getJdbcUrl)
            registry.add("spring.datasource.username", postgres::getUsername)
            registry.add("spring.datasource.password", postgres::getPassword)
        }
    }
}
