package com.github.teamjegl.user.profile

import com.github.teamjegl.user.storage.ProfileImageId
import com.github.teamjegl.user.storage.ProfileImageStorage
import com.github.teamjegl.user.storage.S3ProfileImageStorageTest
import com.github.teamjegl.user.storage.UserServiceApplication
import com.github.teamjegl.user.storage.jpegFixture
import com.github.teamjegl.user.storage.progressiveJpegFixture
import org.apache.kafka.clients.consumer.ConsumerConfig
import org.apache.kafka.clients.consumer.ConsumerRecord
import org.apache.kafka.clients.consumer.KafkaConsumer
import org.apache.kafka.common.serialization.StringDeserializer
import org.assertj.core.api.Assertions.assertThat
import org.awaitility.Awaitility.await
import org.junit.jupiter.api.Test
import org.mockito.Mockito.`when`
import org.springframework.beans.factory.annotation.Autowired
import org.springframework.boot.test.context.SpringBootTest
import org.springframework.boot.webmvc.test.autoconfigure.AutoConfigureMockMvc
import org.springframework.context.ApplicationContext
import org.springframework.http.HttpHeaders
import org.springframework.http.MediaType
import org.springframework.jdbc.core.simple.JdbcClient
import org.springframework.kafka.core.KafkaTemplate
import org.springframework.security.oauth2.jwt.Jwt
import org.springframework.security.oauth2.jwt.JwtDecoder
import org.springframework.test.context.DynamicPropertyRegistry
import org.springframework.test.context.DynamicPropertySource
import org.springframework.test.context.bean.override.mockito.MockitoBean
import org.springframework.test.web.servlet.MockHttpServletRequestDsl
import org.springframework.test.web.servlet.MockMvc
import org.springframework.test.web.servlet.get
import org.springframework.test.web.servlet.patch
import org.springframework.test.web.servlet.put
import org.springframework.web.filter.FormContentFilter
import org.testcontainers.junit.jupiter.Container
import org.testcontainers.junit.jupiter.Testcontainers
import org.testcontainers.kafka.KafkaContainer
import org.testcontainers.postgresql.PostgreSQLContainer
import tools.jackson.databind.json.JsonMapper
import java.time.Duration
import java.util.Base64
import java.util.UUID
import java.util.concurrent.TimeUnit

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
        "storage.profile-images.region=us-east-1",
        "storage.profile-images.presign-ttl=PT1M",
    ],
)
@Testcontainers
@AutoConfigureMockMvc
// Share the PostgreSQL, Kafka and storage fixtures across profile integration scenarios.
@Suppress("LargeClass")
class ProfileIntegrationTest {
    @Autowired
    private lateinit var kafka: KafkaTemplate<String, String>

    @Autowired
    private lateinit var profiles: Profiles

    @Autowired
    private lateinit var jdbc: JdbcClient

    @Autowired
    private lateinit var json: JsonMapper

    @Autowired
    private lateinit var mvc: MockMvc

    @Autowired
    private lateinit var context: ApplicationContext

    @MockitoBean
    private lateinit var decoder: JwtDecoder

    @Test
    fun `activation replay preserves a profile that the user edited`() {
        val account = "01a22161-fe80-7000-8000-00000000a001"
        val event = "01a22161-fe80-7000-8000-0000000ee002"
        val body = activation(account, event)
        send(account, body.replace("auth.account.activated.v1", "auth.account.registered.v1"))
        send(account, body)
        val id = UUID.fromString(account)
        await().atMost(Duration.ofSeconds(30)).untilAsserted {
            assertThat(hasProfile(account)).isTrue()
        }
        val previous = profiles.get(id)
        assertThat(previous.nickname).matches("u_[0-9a-f]{8}")
        profiles.patch(id, previous.etag(), json.readTree("""{"nickname":"updated"}"""))
        send(account, body)
        val replayId = "01a22161-fe80-7000-8000-0000000ee003"
        send(account, body.replace(event, replayId))
        await().atMost(Duration.ofSeconds(30)).untilAsserted {
            assertThat(inboxCount(event, replayId)).isEqualTo(2)
        }
        assertThat(profiles.get(id).nickname).isEqualTo("updated")
        verifyApi(account)
    }

    @Test
    fun `preferences merge and remain private to the token subject`() {
        val owner = "01a22161-fe80-7000-8000-00000000a030"
        val other = "01a22161-fe80-7000-8000-00000000a031"
        profiles.create(UUID.fromString("01a22161-fe80-7000-8000-00000000ee30"), UUID.fromString(owner))
        profiles.create(UUID.fromString("01a22161-fe80-7000-8000-00000000ee31"), UUID.fromString(other))
        stubToken("preferences-owner", owner, "user.profile:read user.profile:write")
        stubToken("preferences-other", other, "user.profile:read user.profile:write")

        val initial = getPreferences("preferences-owner", owner, "ko-KR", "Asia/Seoul")
        patch("preferences-owner", initial, """{"preferences":{"locale":"en-US"}}""").andExpect {
            status { isOk() }
            jsonPath("$.preferences.timeZone") { value("Asia/Seoul") }
        }
        val changed = getPreferences("preferences-owner", owner, "en-US", "Asia/Seoul")
        assertThat(changed).isNotEqualTo(initial)
        getPreferences("preferences-other", other, "ko-KR", "Asia/Seoul")
        patch("preferences-other", changed, """{"preferences":{"timeZone":"Europe/Paris"}}""").andExpect {
            status { isPreconditionFailed() }
        }
        patch("preferences-owner", changed, """{"preferences":{"timeZone":"Europe/Paris"}}""").andExpect {
            status { isOk() }
            jsonPath("$.preferences.locale") { value("en-US") }
        }
        val latest = getPreferences("preferences-owner", owner, "en-US", "Europe/Paris")

        val invalidPatches =
            listOf(
                """{"preferences":null}""",
                """{"preferences":{"locale":"en-us"}}""",
                """{"preferences":{"timeZone":"+09:00"}}""",
                """{"preferences":{"timeZone":null}}""",
                """{"preferences":{"userId":"$other"}}""",
            )
        for (body in invalidPatches) {
            patch("preferences-owner", latest, body).andExpect {
                status { isBadRequest() }
                jsonPath("$.code") { value("VALIDATION_FAILED") }
            }
        }
        assertThat(getPreferences("preferences-owner", owner, "en-US", "Europe/Paris")).isEqualTo(latest)
        getPreferences("preferences-other", other, "ko-KR", "Asia/Seoul")
    }

    @Test
    fun `activation accepts social and future reasons and ignores unknown fields`() {
        val social = "01a22161-fe80-7000-8000-00000000a010"
        val future = "01a22161-fe80-7000-8000-00000000a011"
        val socialBody = activation(social, "01a22161-fe80-7000-8000-00000000ee10", "SOCIAL_SIGNUP_COMPLETED")
        val futureBody =
            activation(future, "01a22161-fe80-7000-8000-00000000ee11", "FUTURE_REASON")
                .replace("\"data\":{", "\"futureEnvelopeField\":true,\"data\":{\"futureDataField\":42,")
        send(social, socialBody)
        send(future, futureBody)
        await().atMost(Duration.ofSeconds(30)).untilAsserted {
            assertThat(hasProfile(social)).isTrue()
            assertThat(hasProfile(future)).isTrue()
        }
    }

    @Test
    fun `invalid envelope moves to dead letter before the retry interval`() {
        val account = "01a22161-fe80-7000-8000-00000000a020"
        val event = "01a22161-fe80-7000-8000-00000000ee20"
        val body = activation(account, event).replace("account/$account", "other/$account")
        val config =
            mapOf(
                ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG to broker.bootstrapServers,
                ConsumerConfig.GROUP_ID_CONFIG to "profile-dlt-test",
                ConsumerConfig.AUTO_OFFSET_RESET_CONFIG to "earliest",
            )
        KafkaConsumer(config, StringDeserializer(), StringDeserializer()).use { consumer ->
            consumer.subscribe(listOf("auth.account.events.test-dlt"))
            send(account, body)
            await().atMost(Duration.ofSeconds(30)).untilAsserted {
                val records = consumer.poll(Duration.ofMillis(500))
                assertThat(records.any { it.key() == account && it.value() == body }).isTrue()
            }
        }
        assertThat(hasProfile(account)).isFalse()
        assertThat(inboxCount(event)).isZero()
    }

    @Test
    fun `profile lifecycle publishes only identifiers and timestamps`() {
        val account = "01a22161-fe80-7000-8000-00000000a040"
        val event = "01a22161-fe80-7000-8000-00000000ee40"
        val id = UUID.fromString(account)
        val config =
            mapOf(
                ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG to broker.bootstrapServers,
                ConsumerConfig.GROUP_ID_CONFIG to "profile-outbox-test",
                ConsumerConfig.AUTO_OFFSET_RESET_CONFIG to "earliest",
            )
        KafkaConsumer(config, StringDeserializer(), StringDeserializer()).use { consumer ->
            consumer.subscribe(listOf("user.profile.events"))
            send(account, activation(account, event))
            await().atMost(Duration.ofSeconds(30)).until { hasProfile(account) }
            val patch = json.readTree("""{"nickname":"priv_name","bio":"private-bio"}""")
            profiles.patch(id, null, patch)
            profiles.patch(id, null, patch)
            val records = mutableListOf<ConsumerRecord<String, String>>()
            await().atMost(Duration.ofSeconds(30)).until {
                records.addAll(consumer.poll(Duration.ofMillis(500)).filter { it.key() == account })
                records.size >= 2
            }
            assertThat(records.map { json.readTree(it.value()).path("type").asString() })
                .containsExactly("user.profile.created.v1", "user.profile.updated.v1")
            records.forEach { record ->
                val envelope = json.readTree(record.value())
                val type = envelope.path("type").asString()
                assertThat(envelope.path("source").asString()).isEqualTo("/user-service")
                assertThat(envelope.path("subject").asString()).isEqualTo("profile/$account")
                assertThat(envelope.path("dataschema").asString())
                    .isEqualTo("urn:team-jegl:contracts:user-service:event:$type")
                assertThat(envelope.path("partitionkey").asString()).isEqualTo(account)
                assertThat(envelope.path("id").asString()).matches(uuid7.pattern)
                assertThat(envelope.path("correlationid").asString()).isNotBlank()
                val timestamp = if (type.endsWith("created.v1")) "createdAt" else "updatedAt"
                assertThat(envelope.path("data").propertyNames()).containsExactlyInAnyOrder("userId", timestamp)
                assertThat(envelope.path("data").path("userId").asString()).isEqualTo(account)
            }
            assertThat(json.readTree(records.first().value()).path("causationid").asString()).isEqualTo(event)
            assertThat(
                jdbc
                    .sql("select count(*) from profile_outbox where partition_key = :key")
                    .param("key", account)
                    .query(Int::class.java)
                    .single(),
            ).isEqualTo(2)
        }
    }

    @Test
    fun `reward snapshots survive early arrival replays and reversed ordering`() {
        val account = "01a22161-fe80-7000-8000-00000000a045"
        val id = UUID.fromString(account)
        val consumer = context.getBean(RewardGrowthConsumer::class.java)
        val newer = rewardSnapshot(account, "01a22161-fe80-7000-8000-00000000ee41", 310, null)
        val level = rewardSnapshot(account, "01a22161-fe80-7000-8000-00000000ee42", 110, 2)
        kafka.send(EXPERIENCE_TOPIC, account, newer).get(10, TimeUnit.SECONDS)
        await().atMost(Duration.ofSeconds(30)).untilAsserted {
            assertThat(rewardInboxCount(newer)).isEqualTo(1)
        }
        kafka.send(LEVEL_TOPIC, account, level).get(10, TimeUnit.SECONDS)
        await().atMost(Duration.ofSeconds(30)).untilAsserted {
            assertThat(rewardInboxCount(level)).isEqualTo(1)
        }
        assertThat(hasProfile(account)).isFalse()
        profiles.create(UUID.randomUUID(), id)
        val initial = profiles.get(id)
        assertThat(initial.growth).isEqualTo(Growth(2, 310))

        consumer.receive("reward.level.events", account, level)
        consumer.receive("reward.experience.events", account, newer)
        consumer.receive(
            "reward.level.events",
            account,
            rewardSnapshot(account, "01a22161-fe80-7000-8000-00000000ee43", 10, 1),
        )
        assertThat(profiles.get(id).etag()).isEqualTo(initial.etag())
        assertThat(profiles.get(id).growth).isEqualTo(initial.growth)
        assertThat(rewardInboxCount(newer, level)).isEqualTo(2)
    }

    private fun rewardInboxCount(vararg bodies: String): Int =
        jdbc
            .sql("select count(*) from profile_reward_inbox where event_id in (:ids)")
            .param("ids", bodies.map { UUID.fromString(json.readTree(it).path("id").asString()) })
            .query(Int::class.java)
            .single()

    private fun rewardSnapshot(
        account: String,
        id: String,
        experience: Long,
        level: Int?,
    ): String {
        val type = if (level == null) "reward.experience.granted.v1" else "reward.level.increased.v1"
        val subject = if (level == null) "experience-account" else "user-level"
        val time = "2026-11-28T10:00:02Z"
        val ledger = "01a22161-fe80-7000-8000-00000000e001"
        val details =
            if (level == null) {
                """
                "amount":10,"ledgerEntryId":"$ledger","grantedAt":"$time",
                "source":{"type":"CHALLENGE_COMPLETION","id":"$ledger"}
                """.trimIndent()
            } else {
                """
                "newLevel":$level,"previousLevel":${level - 1},"levelPolicyVersion":1,
                "triggeringLedgerEntryId":"$ledger","increasedAt":"$time"
                """.trimIndent()
            }
        return """
            {"specversion":"1.0","id":"$id","type":"$type","source":"/reward-service",
             "subject":"$subject/$account","time":"$time","datacontenttype":"application/json",
             "dataschema":"urn:team-jegl:contracts:reward-service:event:$type","partitionkey":"$account",
             "correlationid":"$ledger","causationid":"$ledger",
             "data":{"userId":"$account","totalExperience":$experience,$details}}
            """.trimIndent()
    }

    private fun hasProfile(account: String): Boolean =
        jdbc
            .sql("select exists (select 1 from profile where user_id = :id)")
            .param("id", UUID.fromString(account))
            .query(Boolean::class.java)
            .single()

    private fun inboxCount(vararg events: String): Int =
        jdbc
            .sql("select count(*) from profile_inbox where event_id in (:ids)")
            .param("ids", events.map(UUID::fromString))
            .query(Int::class.java)
            .single()

    private fun activation(
        account: String,
        event: String,
        reason: String = "EMAIL_VERIFIED",
    ): String =
        """
        {
          "specversion":"1.0",
          "id":"$event",
          "source":"/auth-service",
          "type":"auth.account.activated.v1",
          "subject":"account/$account",
          "time":"2026-11-28T09:05:00Z",
          "datacontenttype":"application/json",
          "dataschema":"urn:team-jegl:contracts:auth-service:event:auth.account.activated.v1",
          "partitionkey":"$account",
          "data":{"accountId":"$account","activationReason":"$reason","activatedAt":"2026-11-28T09:05:00Z"}
        }
        """.trimIndent()

    @Test
    fun `profile discovery and privacy endpoints require their own scopes`() {
        val account = newProfileId()
        stubToken("profile-scope", account.toString(), "user.profile:read user.profile:write")

        for (path in listOf(PROFILE_COLLECTION, "$PROFILE_COLLECTION/$account", MY_PRIVACY)) {
            mvc
                .get(path) {
                    header(HttpHeaders.AUTHORIZATION, "Bearer profile-scope")
                    if (path == PROFILE_COLLECTION) param("query", "Scope")
                }.andExpect {
                    status { isForbidden() }
                    jsonPath("$.code") { value("AUTH_INSUFFICIENT_SCOPE") }
                }
        }
        mvc
            .patch(MY_PRIVACY) {
                header(HttpHeaders.AUTHORIZATION, "Bearer profile-scope")
                contentType = MediaType.valueOf("application/merge-patch+json")
                content = """{"searchable":false}"""
            }.andExpect {
                status { isForbidden() }
                jsonPath("$.code") { value("AUTH_INSUFFICIENT_SCOPE") }
            }
    }

    @Test
    fun `profile privacy applies to direct lookup search and images`() {
        val account = "01a22161-fe80-7000-8000-00000000e101"
        val viewer = "01a22161-fe80-7000-8000-00000000e102"
        profiles.create(UUID.randomUUID(), UUID.fromString(account))
        stubToken(
            "privacy-owner",
            account,
            "user.privacy:read user.privacy:write user.profile:write user.profile.public:read",
        )
        stubToken("privacy-viewer", viewer, "user.profile.public:read user.profile:read")
        patch("privacy-owner", "*", """{"nickname":"E1_테스트","bio":"hidden"}""").andExpect { status { isOk() } }
        patch("privacy-owner", "*", """{"nickname":"E1_second"}""").andExpect {
            status { isConflict() }
            jsonPath("$.code") { value("USER_NICKNAME_CHANGE_TOO_SOON") }
            jsonPath("$.nicknameChangeAvailableAt") { isString() }
        }
        profiles.setImage(UUID.fromString(account), newProfileId())
        val base = "/api/v1/profiles"
        mvc.get("$base/$account").andExpect { status { isUnauthorized() } }
        mvc.get("$base/$account") { header(HttpHeaders.AUTHORIZATION, "Bearer privacy-viewer") }.andExpect {
            status { isOk() }
            jsonPath("$.nickname") { value("E1_테스트") }
            jsonPath("$.bio") { value("hidden") }
        }
        mvc
            .patch("$base/me/privacy") {
                header(HttpHeaders.AUTHORIZATION, "Bearer privacy-owner")
                contentType = MediaType.valueOf("application/merge-patch+json")
                content =
                    """
                    {"fields":{"bio":"FOLLOWERS","image":"PRIVATE","nickname":"PRIVATE","level":"PRIVATE"},"searchable":false}
                    """.trimIndent()
            }.andExpect { status { isOk() } }
        verifyDirectProfilePrivacy("$base/$account")
        mvc
            .get(base) {
                header(HttpHeaders.AUTHORIZATION, "Bearer privacy-viewer")
                param("query", "E1_")
            }.andExpect {
                status { isOk() }
                jsonPath("$.items") { isEmpty() }
            }
        mvc.get("$base/$account/image") { header(HttpHeaders.AUTHORIZATION, "Bearer privacy-viewer") }.andExpect {
            status { isNotFound() }
            jsonPath("$.code") { value("PROFILE_IMAGE_NOT_FOUND") }
        }
    }

    @Test
    fun `FOLLOWERS fields reach the owner and followers only and fail closed when social fails`() {
        val owner = UUID.fromString("01a22161-fe80-7000-8000-00000000e401")
        val follower = UUID.fromString("01a22161-fe80-7000-8000-00000000e402")
        val stranger = UUID.fromString("01a22161-fe80-7000-8000-00000000e403")
        val blocked = UUID.fromString("01a22161-fe80-7000-8000-00000000e404")
        social.reset()
        profiles.create(UUID.randomUUID(), owner)
        profiles.patch(owner, null, json.readTree("""{"nickname":"Fw_테스트","bio":"followers only"}"""))
        val fields = """{"nickname":"FOLLOWERS","bio":"FOLLOWERS","level":"PRIVATE"}"""
        profiles.patchPrivacy(owner, null, json.readTree("""{"fields":$fields,"searchable":true}"""))
        social.follow(follower, owner)
        social.block(blocked, owner)
        mapOf("fw-owner" to owner, "fw-follower" to follower, "fw-stranger" to stranger, "fw-blocked" to blocked)
            .forEach { (token, subject) -> stubToken(token, subject.toString(), "user.profile.public:read") }
        val path = "$PROFILE_COLLECTION/$owner"

        for (token in listOf("fw-owner", "fw-follower")) verifyFollowersVisible(path, token)
        mvc.get(path) { header(HttpHeaders.AUTHORIZATION, "Bearer fw-follower") }.andExpect {
            jsonPath("$.level") { doesNotHaveJsonPath() }
        }
        // The owner never needs social; non-owners are looked up as svc-user.
        assertThat(social.lookups.map { it.viewerId }.toSet()).containsExactly(follower.toString())
        assertThat(social.lookups.map { it.authorization }).allMatch { it!!.startsWith("Bearer token-") }

        verifyFollowersHidden(path, "fw-stranger")
        // A blocked user gets the missing-user answer instead (D-V41-104).
        mvc.get(path) { header(HttpHeaders.AUTHORIZATION, "Bearer fw-blocked") }.andExpect {
            status { isNotFound() }
            jsonPath("$.code") { value("USER_PROFILE_NOT_FOUND") }
        }

        for (mode in listOf(SocialStub.Mode.ERROR_503, SocialStub.Mode.FORBIDDEN, SocialStub.Mode.SLOW)) {
            social.mode = mode
            verifyFollowersHidden(path, "fw-follower")
            mvc.get(path) { header(HttpHeaders.AUTHORIZATION, "Bearer fw-owner") }.andExpect {
                jsonPath("$.bio") { value("followers only") }
            }
        }
        social.mode = SocialStub.Mode.OK
        verifyFollowersVisible(path, "fw-follower")
    }

    @Test
    fun `a block in either direction answers exactly like a missing user for lookup, image and search`() {
        val blocker = UUID.fromString("01a22161-fe80-7000-8000-00000000e501")
        val target = UUID.fromString("01a22161-fe80-7000-8000-00000000e502")
        val stranger = UUID.fromString("01a22161-fe80-7000-8000-00000000e503")
        val missing = UUID.fromString("01a22161-fe80-7000-8000-00000000e5ff")
        social.reset()
        for (user in listOf(blocker, target)) {
            profiles.create(UUID.randomUUID(), user)
            profiles.setImage(user, newProfileId())
        }
        profiles.patch(blocker, null, json.readTree("""{"nickname":"Bk_blocker"}"""))
        profiles.patch(target, null, json.readTree("""{"nickname":"Bk_target"}"""))
        social.blockBetween(blocker, target)
        val scope = "user.profile.public:read user.profile:read"
        mapOf("bk-blocker" to blocker, "bk-target" to target, "bk-stranger" to stranger)
            .forEach { (token, subject) -> stubToken(token, subject.toString(), scope) }

        // Both sides of the block, for both resources, match a missing user except for traceId and instance.
        for ((token, other) in listOf("bk-blocker" to target, "bk-target" to blocker)) {
            for (suffix in listOf("", "/image")) {
                val absent = exchange(token, "$PROFILE_COLLECTION/$missing$suffix")
                val blocked = exchange(token, "$PROFILE_COLLECTION/$other$suffix")
                assertThat(blocked).describedAs("%s %s", token, suffix).isEqualTo(absent)
                assertThat(absent.status).isEqualTo(404)
                assertThat(absent.body).containsEntry("code", "USER_PROFILE_NOT_FOUND")
                assertThat(absent.headers).containsEntry(HttpHeaders.CACHE_CONTROL, listOf("no-store"))
            }
            val hit = exchange(token, PROFILE_COLLECTION, "Bk_")
            assertThat(hit.body["items"] as List<*>).hasSize(1)
            assertThat(hit.headers).containsEntry(HttpHeaders.CACHE_CONTROL, listOf("no-store"))
            assertThat(exchange(token, PROFILE_COLLECTION, "Bk_${if (other == target) "t" else "b"}"))
                .isEqualTo(exchange(token, PROFILE_COLLECTION, "Bk_none"))
        }
        // The block changes nothing for the owner or for third parties.
        for (user in listOf(blocker, target)) {
            assertThat(exchange("bk-stranger", "$PROFILE_COLLECTION/$user").status).isEqualTo(200)
        }
        assertThat(exchange("bk-blocker", "$PROFILE_COLLECTION/$blocker").status).isEqualTo(200)
        assertThat(exchange("bk-stranger", PROFILE_COLLECTION, "Bk_").body["items"] as List<*>).hasSize(2)
        assertThat(social.lookups.map { it.viewerId }).doesNotContain(missing.toString())
        assertThat(social.lookups.flatMap { it.authorIds }).doesNotContain(missing.toString())
    }

    @Test
    fun `a social outage keeps PUBLIC profiles visible to blocked users and hides FOLLOWERS fields`() {
        val owner = UUID.fromString("01a22161-fe80-7000-8000-00000000e601")
        val viewer = UUID.fromString("01a22161-fe80-7000-8000-00000000e602")
        social.reset()
        profiles.create(UUID.randomUUID(), owner)
        profiles.patch(owner, null, json.readTree("""{"nickname":"Out_owner","bio":"for followers"}"""))
        profiles.patchPrivacy(owner, null, json.readTree("""{"fields":{"bio":"FOLLOWERS"}}"""))
        social.follow(viewer, owner)
        stubToken("out-viewer", viewer.toString(), "user.profile.public:read user.profile:read")
        val path = "$PROFILE_COLLECTION/$owner"
        assertThat(exchange("out-viewer", path).body).containsEntry("bio", "for followers")

        social.blockBetween(owner, viewer)
        social.mode = SocialStub.Mode.ERROR_503
        // Known limit (D-V41-104): during an outage the block is unknown, so PUBLIC fields stay visible.
        val outage = exchange("out-viewer", path)
        assertThat(outage.status).isEqualTo(200)
        assertThat(outage.body).containsEntry("nickname", "Out_owner").doesNotContainKey("bio")
        assertThat(exchange("out-viewer", PROFILE_COLLECTION, "Out_").body["items"] as List<*>).hasSize(1)

        social.mode = SocialStub.Mode.OK
        assertThat(exchange("out-viewer", path).status).isEqualTo(404)
    }

    /** Status, headers and body of one GET, without the per-request `traceId` and `instance` values. */
    private data class Exchange(
        val status: Int,
        val headers: Map<String, List<String>>,
        val body: Map<String, Any?>,
    )

    private fun exchange(
        token: String,
        path: String,
        query: String? = null,
    ): Exchange {
        val response =
            mvc
                .get(path) {
                    header(HttpHeaders.AUTHORIZATION, "Bearer $token")
                    query?.let { param("query", it) }
                }.andReturn()
                .response
        val body =
            if (response.contentType?.contains("json") == true) {
                @Suppress("UNCHECKED_CAST")
                val problem = json.readValue(response.contentAsByteArray, Map::class.java) as Map<String, Any?>
                problem - "traceId" - "instance"
            } else {
                mapOf("bytes" to response.contentAsByteArray.size)
            }
        return Exchange(
            response.status,
            response.headerNames.associateWith { response.getHeaders(it) },
            body,
        )
    }

    private fun verifyFollowersVisible(
        path: String,
        token: String,
    ) {
        mvc.get(path) { header(HttpHeaders.AUTHORIZATION, "Bearer $token") }.andExpect {
            status { isOk() }
            jsonPath("$.nickname") { value("Fw_테스트") }
            jsonPath("$.bio") { value("followers only") }
        }
        mvc.get(PROFILE_COLLECTION) { searchAs(token, "Fw_") }.andExpect {
            status { isOk() }
            jsonPath("$.items.length()") { value(1) }
            jsonPath("$.items[0].nickname") { value("Fw_테스트") }
        }
    }

    /** Returns the direct-lookup body so callers can compare responses across viewers. */
    private fun verifyFollowersHidden(
        path: String,
        token: String,
    ): String {
        val body =
            mvc
                .get(path) { header(HttpHeaders.AUTHORIZATION, "Bearer $token") }
                .andExpect {
                    status { isOk() }
                    jsonPath("$.userId") { value(path.substringAfterLast('/')) }
                    jsonPath("$.nickname") { doesNotHaveJsonPath() }
                    jsonPath("$.bio") { doesNotHaveJsonPath() }
                }.andReturn()
                .response.contentAsString
        mvc.get(PROFILE_COLLECTION) { searchAs(token, "Fw_") }.andExpect {
            status { isOk() }
            jsonPath("$.items") { isEmpty() }
            jsonPath("$.hasNext") { value(false) }
        }
        return body
    }

    private fun MockHttpServletRequestDsl.searchAs(
        token: String,
        query: String,
    ) {
        header(HttpHeaders.AUTHORIZATION, "Bearer $token")
        param("query", query)
    }

    private fun verifyDirectProfilePrivacy(profilePath: String) {
        mvc.get(profilePath) { header(HttpHeaders.AUTHORIZATION, "Bearer privacy-viewer") }.andExpect {
            status { isOk() }
            header { string(HttpHeaders.CACHE_CONTROL, "no-store") }
            jsonPath("$.bio") { doesNotHaveJsonPath() }
            jsonPath("$.imageUrl") { doesNotHaveJsonPath() }
            jsonPath("$.nickname") { doesNotHaveJsonPath() }
            jsonPath("$.level") { doesNotHaveJsonPath() }
        }
        mvc.get(profilePath) { header(HttpHeaders.AUTHORIZATION, "Bearer privacy-owner") }.andExpect {
            status { isOk() }
            jsonPath("$.bio") { value("hidden") }
            jsonPath("$.nickname") { value("E1_테스트") }
            jsonPath("$.level") { value(1) }
        }
    }

    @Test
    fun `search rejects a one-character prefix`() {
        stubToken("short-query-viewer", newProfileId().toString(), "user.profile.public:read")

        // Empty, one-character and over-maximum prefixes never reach the range query (#12).
        for (query in listOf("", "L", "가".repeat(21))) {
            nicknameSearch("short-query-viewer", query).andExpect {
                status { isBadRequest() }
                jsonPath("$.code") { value("VALIDATION_FAILED") }
                jsonPath("$.errors[0].pointer") { value("#/query/query") }
            }
        }
    }

    @Test
    fun `search matches maximum-length Korean nicknames by prefix and exactly`() {
        val prefix = "01a22161-fe80-7000-8000-00000000e51"
        val nickname = "검".repeat(9) + "힣"
        val ids = (0..1).map { UUID.fromString("$prefix$it") }
        ids.forEachIndexed { index, id ->
            profiles.create(UUID.randomUUID(), id)
            val value = if (index == 0) nickname else nickname.dropLast(1) + "가"
            profiles.patch(id, null, json.readTree("""{"nickname":"$value"}"""))
        }
        stubToken("max-length-viewer", "${prefix}9", "user.profile.public:read")
        nicknameSearch("max-length-viewer", nickname).andExpect {
            status { isOk() }
            jsonPath("$.items.length()") { value(1) }
            jsonPath("$.items[0].userId") { value(ids[0].toString()) }
        }
        nicknameSearch("max-length-viewer", nickname.dropLast(1)).andExpect {
            status { isOk() }
            jsonPath("$.items.length()") { value(2) }
            jsonPath("$.items[0].userId") { value(ids[0].toString()) }
            jsonPath("$.items[1].userId") { value(ids[1].toString()) }
        }
    }

    @Test
    fun `search validates limit before cursor`() {
        stubToken("limit-viewer", newProfileId().toString(), "user.profile.public:read")
        for (limit in listOf("0", "101", "abc")) {
            mvc
                .get(PROFILE_COLLECTION) {
                    header(HttpHeaders.AUTHORIZATION, "Bearer limit-viewer")
                    param("query", "Page")
                    param("limit", limit)
                    param("cursor", "!")
                }.andExpect {
                    status { isBadRequest() }
                    jsonPath("$.code") { value("VALIDATION_FAILED") }
                    jsonPath("$.errors[0].pointer") { value("#/query/limit") }
                }
        }
    }

    @Test
    fun `search limits requests independently by account and remote address`() {
        val account = newProfileId()
        stubToken("budget-viewer", account.toString(), "user.profile.public:read")
        stubToken("budget-viewer-renewed", account.toString(), "user.profile.public:read")
        val other = newProfileId()
        stubToken("budget-other", other.toString(), "user.profile.public:read")
        nicknameSearch("budget-viewer", "Search", "192.0.2.9").andExpect { status { isOk() } }
        seedSearchBudget("user:$account", 60)
        seedSearchBudget("ip:192.0.2.7", 120)
        seedSearchBudget("ip:192.0.2.8", 119)
        seedSearchBudget("user:$other", 59)

        nicknameSearch("budget-viewer-renewed", "Search", "192.0.2.8").andExpect {
            status { isTooManyRequests() }
            header { string(HttpHeaders.RETRY_AFTER, "60") }
            jsonPath("$.code") { value("RATE_LIMIT_EXCEEDED") }
        }
        nicknameSearch("budget-other", "Search", "192.0.2.7").andExpect { status { isTooManyRequests() } }
        nicknameSearch("budget-other", "Search", "192.0.2.8").andExpect { status { isOk() } }
    }

    private fun seedSearchBudget(
        subject: String,
        requests: Int,
    ) {
        jdbc
            .sql(
                """
                insert into profile_search_budget (window_start, subject, requests)
                select date_trunc('minute', statement_timestamp()) + offset_time, :subject, :requests
                from (values (interval '0 seconds'), (interval '1 minute')) as windows(offset_time)
                on conflict (window_start, subject) do update set requests = excluded.requests
                """.trimIndent(),
            ).param("subject", subject)
            .param("requests", requests)
            .update()
    }

    private fun nicknameSearch(
        token: String,
        query: String,
        address: String = "127.0.0.1",
    ) = mvc.get(PROFILE_COLLECTION) {
        with { request -> request.apply { remoteAddr = address } }
        header(HttpHeaders.AUTHORIZATION, "Bearer $token")
        param("query", query)
    }

    @Test
    fun `search ranks exact matches first and paginates duplicate nicknames`() {
        val prefix = "01a22161-fe80-7000-8000-00000000e20"
        val viewer = "${prefix}9"
        val nicknames = listOf("Page_테스트1", "Page_테스트", "Page_테스트", "PageX테스트")
        nicknames.forEachIndexed { index, nickname ->
            val id = UUID.fromString("$prefix$index")
            profiles.create(UUID.randomUUID(), id)
            profiles.patch(id, null, json.readTree("""{"nickname":"$nickname"}"""))
        }
        listOf(Visibility.PRIVATE, Visibility.FOLLOWERS).forEachIndexed { index, visibility ->
            val hidden = UUID.fromString("$prefix${index + 4}")
            profiles.create(UUID.randomUUID(), hidden)
            profiles.patch(hidden, null, json.readTree("""{"nickname":"Page_테스트"}"""))
            profiles.patchPrivacy(
                hidden,
                null,
                json.readTree("""{"fields":{"nickname":"$visibility"},"searchable":true}"""),
            )
        }
        stubToken("page-viewer", viewer, "user.profile.public:read")
        // Scan order: exact matches 1, 2, 5 (FOLLOWERS, hidden from this non-follower), then the prefix match 0.
        // Each request scans one candidate, so the hidden row costs a short (empty) page with hasNext=true.
        val pages = listOf(listOf("${prefix}1"), listOf("${prefix}2"), emptyList(), listOf("${prefix}0"))
        var cursor: String? = null
        pages.forEachIndexed { index, expected ->
            val page =
                mvc
                    .get(PROFILE_COLLECTION) {
                        header(HttpHeaders.AUTHORIZATION, "Bearer page-viewer")
                        param("query", "Page_테스트")
                        param("limit", "1")
                        cursor?.let { param("cursor", it) }
                    }.andExpect {
                        status { isOk() }
                        header { string(HttpHeaders.CACHE_CONTROL, "no-store") }
                        jsonPath("$.hasNext") { value(index < pages.lastIndex) }
                    }.andReturn()
            val body = json.readTree(page.response.contentAsByteArray)
            assertThat(body.get("items").toList().map { it.get("userId").asString() }).isEqualTo(expected)
            val next = body.get("nextCursor")
            cursor = next.takeUnless { it.isNull }?.asString()
            if (index == 0) verifyInvalidSearchCursors(requireNotNull(cursor))
        }
        assertThat(cursor).isNull()
    }

    private fun verifyInvalidSearchCursors(cursor: String) {
        fun encode(value: String) = Base64.getUrlEncoder().withoutPadding().encodeToString(value.encodeToByteArray())

        val queryText = "Page_테스트"
        val middle = cursor.length / 2
        val tampered = cursor.replaceRange(middle, middle + 1, if (cursor[middle] == 'A') "B" else "A")
        stubToken("page-other", "01a22161-fe80-7000-8000-00000000e2f0", "user.profile.public:read")
        val invalidRequests =
            listOf(
                queryText to "",
                queryText to "A".repeat(512),
                queryText to "A".repeat(513),
                queryText to "$cursor!",
                queryText to tampered,
                queryText to "A".repeat(cursor.length),
                // The former plaintext format is no longer accepted.
                queryText to encode("$queryText:0:01a22161-fe80-7000-8000-00000000e301"),
                "Page_다른검색" to cursor,
            ).map { (query, invalidCursor) -> Triple("page-viewer", query, invalidCursor) } +
                // Another viewer cannot reuse the cursor.
                Triple("page-other", queryText, cursor)
        for ((token, query, invalidCursor) in invalidRequests) {
            mvc
                .get(PROFILE_COLLECTION) {
                    header(HttpHeaders.AUTHORIZATION, "Bearer $token")
                    param("query", query)
                    param("limit", "1")
                    param("cursor", invalidCursor)
                }.andExpect {
                    status { isBadRequest() }
                    jsonPath("$.code") { value("PAGINATION_CURSOR_INVALID") }
                    jsonPath("$.errors[0].pointer") { value("#/query/cursor") }
                }
        }
    }

    @Test
    fun `resending a retained legacy nickname updates only the bio`() {
        val id = UUID.fromString("01a22161-fe80-7000-8000-00000000e302")
        profiles.create(UUID.randomUUID(), id)
        val nickname = "user_$id"
        jdbc
            .sql("update profile set nickname = :nickname, revision = 1 where user_id = :id")
            .param("nickname", nickname)
            .param("id", id)
            .update()
        stubToken("legacy-editor", id.toString(), "user.profile:write")
        val other = "user_${UUID.randomUUID()}"
        val invalidInputs = listOf(null, 123, true, other, "$nickname ", nickname.uppercase())
        for (input in invalidInputs) {
            val body = json.writeValueAsString(mapOf("nickname" to input, "bio" to "rejected"))
            patch("legacy-editor", "*", body).andExpect {
                status { isBadRequest() }
                jsonPath("$.errors[0].pointer") { value("/nickname") }
            }
        }
        assertThat(profiles.get(id).bio).isNull()
        patch("legacy-editor", "*", """{"nickname":"$nickname","bio":"updated"}""").andExpect {
            status { isOk() }
            jsonPath("$.bio") { value("updated") }
            jsonPath("$.nickname") { value(nickname) }
        }
        assertThat(profiles.get(id).nicknameChangedAt).isNull()
    }

    @Test
    fun `nickname changes validate characters and allow a change after the cooldown`() {
        val account = "01a22161-fe80-7000-8000-00000000e301"
        val id = UUID.fromString(account)
        profiles.create(UUID.randomUUID(), id)
        stubToken("nickname-editor", account, "user.profile:write")
        for (nickname in listOf("a", "ㄱ나", "hy-phen", "a".repeat(11))) {
            patch("nickname-editor", "*", """{"nickname":"$nickname"}""").andExpect {
                status { isBadRequest() }
                jsonPath("$.errors[0].pointer") { value("/nickname") }
            }
        }
        patch("nickname-editor", "*", """{"nickname":"가1"}""").andExpect { status { isOk() } }
        val first = profiles.get(id)
        patch("nickname-editor", "*", """{"nickname":"가1"}""").andExpect {
            status { isOk() }
            header { string(HttpHeaders.ETAG, first.etag()) }
        }
        patch("nickname-editor", "*", """{"nickname":"가1","bio":"updated"}""").andExpect { status { isOk() } }
        assertThat(profiles.get(id).nicknameChangedAt).isEqualTo(first.nicknameChangedAt)
        jdbc
            .sql(
                """
                update profile
                set nickname_changed_at = clock_timestamp() - interval '30 days' + interval '5 seconds'
                where user_id = :id
                """.trimIndent(),
            ).param("id", id)
            .update()
        patch("nickname-editor", "*", """{"nickname":"나1"}""").andExpect {
            status { isConflict() }
            jsonPath("$.code") { value("USER_NICKNAME_CHANGE_TOO_SOON") }
        }
        jdbc
            .sql("update profile set nickname_changed_at = clock_timestamp() - interval '30 days' where user_id = :id")
            .param("id", id)
            .update()
        val maxLengthNickname = "나".repeat(10)
        patch("nickname-editor", "*", """{"nickname":"$maxLengthNickname"}""").andExpect {
            status { isOk() }
            jsonPath("$.nickname") { value(maxLengthNickname) }
        }
    }

    @Test
    fun `legacy over-10-char nicknames remain readable, searchable, and preserved across unrelated updates`() {
        val account = "01a22161-fe80-7000-8000-00000000e303"
        val id = UUID.fromString(account)
        profiles.create(UUID.randomUUID(), id)
        val legacyLong = "legacy_nick_20_chars"
        jdbc
            .sql("update profile set nickname = :nickname, revision = 1 where user_id = :id")
            .param("nickname", legacyLong)
            .param("id", id)
            .update()
        stubToken("legacy-long-user", account, "user.profile:read user.profile:write user.profile.public:read")

        mvc
            .get(MY_PROFILE) { header(HttpHeaders.AUTHORIZATION, "Bearer legacy-long-user") }
            .andExpect {
                status { isOk() }
                jsonPath("$.nickname") { value(legacyLong) }
            }
        mvc
            .get("$PROFILE_COLLECTION/$account") {
                header(HttpHeaders.AUTHORIZATION, "Bearer legacy-long-user")
            }.andExpect {
                status { isOk() }
                jsonPath("$.nickname") { value(legacyLong) }
            }
        mvc
            .get("$PROFILE_COLLECTION?query=$legacyLong") {
                header(HttpHeaders.AUTHORIZATION, "Bearer legacy-long-user")
            }.andExpect {
                status { isOk() }
                jsonPath("$.items[0].userId") { value(account) }
                jsonPath("$.items[0].nickname") { value(legacyLong) }
            }

        patch("legacy-long-user", "*", """{"bio":"unrelated edit","preferences":{"locale":"en-US"}}""").andExpect {
            status { isOk() }
            jsonPath("$.nickname") { value(legacyLong) }
            jsonPath("$.bio") { value("unrelated edit") }
            jsonPath("$.preferences.locale") { value("en-US") }
        }
        assertThat(profiles.get(id).nicknameChangedAt).isNull()

        patch("legacy-long-user", "*", """{"nickname":"${"a".repeat(11)}"}""").andExpect {
            status { isBadRequest() }
            jsonPath("$.errors[0].pointer") { value("/nickname") }
        }
        val tenChars = "a".repeat(10)
        patch("legacy-long-user", "*", """{"nickname":"$tenChars"}""").andExpect {
            status { isOk() }
            jsonPath("$.nickname") { value(tenChars) }
        }
    }

    private fun verifyApi(account: String) {
        stubToken("reader", account, "user.profile:read")
        stubToken("editor", account, "user.profile:read user.profile:write")
        stubToken("other", "01a22161-fe80-7000-8000-00000000a002", "user.profile:read")
        mvc.get(MY_PROFILE).andExpect {
            status { isUnauthorized() }
            header { string(HttpHeaders.WWW_AUTHENTICATE, "Bearer") }
            jsonPath("$.code") { value("AUTH_UNAUTHENTICATED") }
        }
        mvc.get(MY_PROFILE) { header(HttpHeaders.AUTHORIZATION, "Bearer other") }.andExpect {
            status { isNotFound() }
            jsonPath("$.code") { value("USER_PROFILE_NOT_FOUND") }
        }
        val get =
            mvc
                .get(MY_PROFILE) { header(HttpHeaders.AUTHORIZATION, "Bearer reader") }
                .andExpect {
                    status { isOk() }
                    jsonPath("$.userId") { value(account) }
                    jsonPath("$.nickname") { value("updated") }
                    jsonPath("$.growth.level") { value(1) }
                    jsonPath("$.growth.totalExperience") { value(0) }
                    jsonPath("$.revision") { doesNotExist() }
                }.andReturn()
        val etag = requireNotNull(get.response.getHeader(HttpHeaders.ETAG))
        mvc
            .patch(MY_PROFILE) {
                header(HttpHeaders.AUTHORIZATION, "Bearer editor")
                contentType = MediaType.APPLICATION_JSON
                content = """{"bio":"hello"}"""
            }.andExpect {
                status { isUnsupportedMediaType() }
                jsonPath("$.status") { value(415) }
                jsonPath("$.code") { value("VALIDATION_FAILED") }
                jsonPath("$.traceId") { isString() }
            }
        patch("reader", etag, """{"bio":"hello"}""").andExpect {
            status { isForbidden() }
            jsonPath("$.code") { value("AUTH_INSUFFICIENT_SCOPE") }
        }
        patch("editor", etag, """{"bio":"hello"}""").andExpect {
            status { isOk() }
            jsonPath("$.bio") { value("hello") }
        }
        patch("editor", etag, """{"bio":null}""").andExpect {
            status { isPreconditionFailed() }
            jsonPath("$.code") { value("PRECONDITION_FAILED") }
        }
        patch("editor", "*", """{"nickname":null}""").andExpect {
            status { isBadRequest() }
            jsonPath("$.code") { value("VALIDATION_FAILED") }
        }
        patch("editor", "*", """{"bio":null}""").andExpect {
            status { isOk() }
            jsonPath("$.bio") { isEmpty() }
        }
    }

    @Test
    fun `authenticated image upload and replacement use private SeaweedFS storage`() {
        val owner = "01a22161-fe80-7000-8000-00000000a041"
        val viewer = "01a22161-fe80-7000-8000-00000000a042"
        profiles.create(UUID.randomUUID(), UUID.fromString(owner))
        stubToken("image-owner", owner, "user.profile:write user.profile:read")
        stubToken("image-viewer", viewer, "user.profile:read")
        val uploadPath = "$MY_PROFILE/image"
        val imagePath = "/api/v1/profiles/$owner/image"
        val png = Base64.getDecoder().decode(S3ProfileImageStorageTest.PNG)
        val webp = Base64.getDecoder().decode("UklGRiIAAABXRUJQVlA4IBYAAAAwAQCdASoBAAEAAUAmJaQAA3AA/vuU")

        mvc.get(imagePath).andExpect { status { isUnauthorized() } }
        mvc
            .get(imagePath) { header(HttpHeaders.AUTHORIZATION, "Bearer image-viewer") }
            .andExpect { status { isNotFound() } }
        upload(imagePath, "image-owner", png).andExpect { status { isForbidden() } }
        upload(uploadPath, "image-viewer", png).andExpect { status { isForbidden() } }
        upload(uploadPath, "image-owner", ByteArray(5 * 1024 * 1024 + 1))
            .andExpect { status { isContentTooLarge() } }
        upload(uploadPath, "image-owner", "<svg/>".toByteArray())
            .andExpect { status { isUnsupportedMediaType() } }
        upload(uploadPath, "image-owner", png).andExpect { status { isNoContent() } }
        verifyImage(imagePath, png, "image/png")
        val ownerId = UUID.fromString(owner)
        val firstId = requireNotNull(profiles.get(ownerId).imageId)
        upload(uploadPath, "image-owner", webp).andExpect { status { isNoContent() } }
        verifyImage(imagePath, webp, "image/webp")
        val replacementId = requireNotNull(profiles.get(ownerId).imageId)
        assertThat(replacementId).isNotEqualTo(firstId)
        verifyImageOutbox(owner, profiles.get(ownerId))
        profiles.setImage(ownerId, UUID.fromString("01a22161-fe80-7000-8000-00000000ffff"))
        mvc
            .get(imagePath) { header(HttpHeaders.AUTHORIZATION, "Bearer image-viewer") }
            .andExpect {
                status { isServiceUnavailable() }
                jsonPath("$.code") { value("PROFILE_IMAGE_UNAVAILABLE") }
            }
        profiles.setImage(ownerId, firstId)
        verifyImage(imagePath, png, "image/png")
        profiles.setImage(ownerId, replacementId)

        mvc
            .get(MY_PROFILE) { header(HttpHeaders.AUTHORIZATION, "Bearer image-owner") }
            .andExpect { jsonPath("$.imageUrl") { value(imagePath) } }
    }

    @Test
    fun `oversized form PUT is subject to authentication and the upload limit`() {
        assertThat(context.getBeansOfType(FormContentFilter::class.java)).isEmpty()
        val owner = "01a22161-fe80-7000-8000-00000000a043"
        stubToken("form-image-owner", owner, "user.profile:write")
        val payload = "image=" + "x".repeat(PROFILE_IMAGE_MAX_BYTES)
        val path = "$MY_PROFILE/image"

        mvc
            .put(path) {
                contentType = MediaType.APPLICATION_FORM_URLENCODED
                content = payload
            }.andExpect { status { isUnauthorized() } }
        mvc
            .put(path) {
                header(HttpHeaders.AUTHORIZATION, "Bearer form-image-owner")
                contentType = MediaType.APPLICATION_FORM_URLENCODED
                content = payload
            }.andExpect {
                status { isContentTooLarge() }
                jsonPath("$.code") { value("PROFILE_IMAGE_TOO_LARGE") }
            }
    }

    @Test
    fun `JPEG upload stores and serves only the first image while limiting the original body`() {
        val owner = "01a22161-fe80-7000-8000-00000000a044"
        val ownerId = UUID.fromString(owner)
        val token = "jpeg-owner"
        val jpeg = jpegFixture()
        profiles.create(UUID.randomUUID(), ownerId)
        stubToken(token, owner, "user.profile:write user.profile:read")

        upload(MY_PROFILE_IMAGE, token, jpeg.copyOf(PROFILE_IMAGE_MAX_BYTES + 1))
            .andExpect { status { isContentTooLarge() } }
        upload(MY_PROFILE_IMAGE, token, jpeg.copyOf(jpeg.size - 2))
            .andExpect { status { isUnsupportedMediaType() } }

        val storage = context.getBean(ProfileImageStorage::class.java)
        for (tail in listOf("<html>metadata</html>".toByteArray(), progressiveJpegFixture())) {
            upload(MY_PROFILE_IMAGE, token, jpeg + tail).andExpect { status { isNoContent() } }
            val imageId = requireNotNull(profiles.get(ownerId).imageId)
            val stored = requireNotNull(storage.read(ProfileImageId(owner, imageId.toString())))
            assertThat(stored.bytes).isEqualTo(jpeg)
            mvc
                .get("/api/v1/profiles/$owner/image") { header(HttpHeaders.AUTHORIZATION, "Bearer $token") }
                .andExpect {
                    status { isOk() }
                    header { string(HttpHeaders.CONTENT_LENGTH, jpeg.size.toString()) }
                    content { bytes(jpeg) }
                }
        }
    }

    private fun verifyImageOutbox(
        owner: String,
        profile: Profile,
    ) {
        val events =
            jdbc
                .sql("select payload from profile_outbox where partition_key = :key order by sequence_number")
                .param("key", owner)
                .query(String::class.java)
                .list()
                .map(json::readTree)
        assertThat(events.map { it.path("type").asString() })
            .containsExactly("user.profile.created.v1", "user.profile.updated.v1", "user.profile.updated.v1")
        val data = events.last().path("data")
        assertThat(data.propertyNames()).containsExactlyInAnyOrder("userId", "updatedAt")
        assertThat(data.path("userId").asString()).isEqualTo(owner)
        assertThat(data.path("updatedAt").asString()).isEqualTo(profile.updatedAt.toString())
    }

    private fun upload(
        path: String,
        token: String,
        bytes: ByteArray,
    ) = mvc.put(path) {
        header(HttpHeaders.AUTHORIZATION, "Bearer $token")
        contentType = MediaType.IMAGE_JPEG
        content = bytes
    }

    private fun verifyImage(
        path: String,
        bytes: ByteArray,
        mediaType: String,
    ) {
        mvc
            .get(path) { header(HttpHeaders.AUTHORIZATION, "Bearer image-viewer") }
            .andExpect {
                status { isOk() }
                content {
                    contentType(mediaType)
                    bytes(bytes)
                }
                header {
                    string(HttpHeaders.CACHE_CONTROL, "no-store")
                    string("X-Content-Type-Options", "nosniff")
                }
            }
    }

    private fun getPreferences(
        token: String,
        account: String,
        locale: String,
        timeZone: String,
    ): String {
        val result =
            mvc
                .get(MY_PROFILE) { header(HttpHeaders.AUTHORIZATION, "Bearer $token") }
                .andExpect {
                    status { isOk() }
                    jsonPath("$.userId") { value(account) }
                    jsonPath("$.preferences.locale") { value(locale) }
                    jsonPath("$.preferences.timeZone") { value(timeZone) }
                }.andReturn()
        return requireNotNull(result.response.getHeader(HttpHeaders.ETAG))
    }

    private fun patch(
        token: String,
        etag: String,
        body: String,
    ) = mvc.patch(MY_PROFILE) {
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

    private fun send(
        account: String,
        body: String,
    ) {
        kafka.send("auth.account.events", account, body).get(10, TimeUnit.SECONDS)
    }

    companion object {
        @Container
        @JvmStatic
        val broker = KafkaContainer("apache/kafka-native:3.9.1")

        @Container
        @JvmStatic
        val postgres = PostgreSQLContainer("postgres:17-alpine")

        @Container
        @JvmStatic
        val seaweed = S3ProfileImageStorageTest.newSeaweed()

        val social = SocialStub()

        @DynamicPropertySource
        @JvmStatic
        fun database(properties: DynamicPropertyRegistry) {
            properties.add("user.social.relation.base-url") { social.baseUrl }
            properties.add("user.social.relation.token-url") { social.tokenUrl }
            properties.add("user.social.relation.client-key") { social.key.toJSONString() }
            S3ProfileImageStorageTest.registerStorage(seaweed, properties)
            properties.add("spring.kafka.bootstrap-servers", broker::getBootstrapServers)
            properties.add("spring.datasource.url", postgres::getJdbcUrl)
            properties.add("spring.datasource.username", postgres::getUsername)
            properties.add("spring.datasource.password", postgres::getPassword)
        }
    }
}
