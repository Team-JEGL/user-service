package com.github.teamjegl.user.profile

import com.github.teamjegl.user.storage.UserServiceApplication
import com.nimbusds.jose.JOSEObjectType
import com.nimbusds.jose.JWSAlgorithm
import com.nimbusds.jose.JWSHeader
import com.nimbusds.jose.crypto.RSASSASigner
import com.nimbusds.jose.jwk.JWKSet
import com.nimbusds.jose.jwk.gen.RSAKeyGenerator
import com.nimbusds.jwt.JWTClaimsSet
import com.nimbusds.jwt.SignedJWT
import com.sun.net.httpserver.HttpServer
import org.apache.kafka.clients.consumer.ConsumerConfig
import org.apache.kafka.clients.consumer.ConsumerRecord
import org.apache.kafka.clients.consumer.KafkaConsumer
import org.apache.kafka.common.serialization.StringDeserializer
import org.assertj.core.api.Assertions.assertThat
import org.awaitility.Awaitility.await
import org.hamcrest.Matchers.containsString
import org.junit.jupiter.api.AfterAll
import org.junit.jupiter.api.Test
import org.springframework.beans.factory.annotation.Autowired
import org.springframework.boot.test.context.SpringBootTest
import org.springframework.boot.webmvc.test.autoconfigure.AutoConfigureMockMvc
import org.springframework.http.HttpHeaders
import org.springframework.http.MediaType
import org.springframework.jdbc.core.simple.JdbcClient
import org.springframework.kafka.core.KafkaTemplate
import org.springframework.test.context.DynamicPropertyRegistry
import org.springframework.test.context.DynamicPropertySource
import org.springframework.test.web.servlet.MockMvc
import org.springframework.test.web.servlet.delete
import org.springframework.test.web.servlet.get
import org.springframework.test.web.servlet.put
import org.testcontainers.junit.jupiter.Container
import org.testcontainers.junit.jupiter.Testcontainers
import org.testcontainers.kafka.KafkaContainer
import org.testcontainers.postgresql.PostgreSQLContainer
import tools.jackson.databind.json.JsonMapper
import java.net.InetSocketAddress
import java.time.Duration
import java.time.Instant
import java.util.Date
import java.util.UUID
import java.util.concurrent.CountDownLatch
import java.util.concurrent.Executors
import java.util.concurrent.TimeUnit

@SpringBootTest(
    classes = [UserServiceApplication::class],
    properties = [
        "spring.security.oauth2.resourceserver.jwt.issuer-uri=https://issuer.invalid",
        "user.profile.initial-locale=ko-KR",
        "user.profile.initial-time-zone=Asia/Seoul",
        "user.profile.initial-level=1",
        "user.profile.dead-letter-topic=auth.account.events.ai-test-dlt",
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
class AiProfileIntegrationTest {
    @Autowired
    private lateinit var mvc: MockMvc

    @Autowired
    private lateinit var profiles: Profiles

    @Autowired
    private lateinit var rewardGrowth: RewardGrowth

    @Autowired
    private lateinit var kafka: KafkaTemplate<String, String>

    @Autowired
    private lateinit var jdbc: JdbcClient

    @Autowired
    private lateinit var json: JsonMapper

    @Test
    fun `ai profile supports sync provisioning, idempotent retry, and versioned updates without cooldown`() {
        val aiUserId = newProfileId()
        val correlationId = newProfileId()
        val serviceToken = signToken(audiences = listOf("user-service"))

        mvc
            .get("$INTERNAL_AI_PROFILES/$aiUserId") {
                header(HttpHeaders.AUTHORIZATION, "Bearer $serviceToken")
            }.andExpect {
                status { isNotFound() }
                jsonPath("$.code") { value("USER_PROFILE_NOT_FOUND") }
            }

        val v1Body =
            """
            {
              "approvedConfigVersion": 1,
              "nickname": "MiraGuide",
              "bio": "Season AI companion",
              "preferences": {"locale": "en-US", "timeZone": "UTC", "appearanceMode": "DARK"}
            }
            """.trimIndent()
        val v1Etag = provisionAiProfile(aiUserId, serviceToken, v1Body, correlationId)
        assertThat(outboxCount(aiUserId)).isEqualTo(1)
        verifyReadinessAndIdempotency(aiUserId, serviceToken, v1Body, v1Etag)
        verifyVersionedUpgradeAndConflicts(aiUserId, serviceToken, v1Body, v1Etag)
        verifyCreatedOutboxEvent(aiUserId, correlationId)
    }

    @Test
    fun `provisioned ai profile uses the exact same public profile card and search contracts`() {
        val aiUserId = newProfileId()
        val viewerId = newProfileId()
        val serviceToken = signToken(audiences = listOf("user-service"))
        val viewerToken =
            signToken(
                audiences = listOf("user-service"),
                subject = viewerId.toString(),
                clientId = "web-bff",
                scope = "user.profile.public:read user.profile:read",
                extraClaims = mapOf("roles" to listOf("USER"), "sid" to "viewer-session"),
            )

        provisionAiProfile(
            aiUserId,
            serviceToken,
            """{"approvedConfigVersion":1,"nickname":"PublicAiOne","bio":"Hello world"}""",
        )

        mvc
            .get("$PROFILE_COLLECTION/$aiUserId") {
                header(HttpHeaders.AUTHORIZATION, "Bearer $viewerToken")
            }.andExpect {
                status { isOk() }
                jsonPath("$.userId") { value(aiUserId.toString()) }
                jsonPath("$.actorKind") { value("AI") }
                jsonPath("$.actorTags.length()") { value(0) }
                jsonPath("$.nickname") { value("PublicAiOne") }
                jsonPath("$.bio") { value("Hello world") }
                jsonPath("$.approvedConfigVersion") { doesNotExist() }
            }
        mvc
            .get(PROFILE_COLLECTION) {
                header(HttpHeaders.AUTHORIZATION, "Bearer $viewerToken")
                param("query", "PublicAi")
            }.andExpect {
                status { isOk() }
                jsonPath("$.items[0].userId") { value(aiUserId.toString()) }
                jsonPath("$.items[0].actorKind") { value("AI") }
                jsonPath("$.items[0].actorTags.length()") { value(0) }
                jsonPath("$.items[0].nickname") { value("PublicAiOne") }
            }
    }

    @Test
    fun `ai profile supports GOD auxiliary tag on internal, public, and search APIs while keeping actorKind AI`() {
        val aiUserId = newProfileId()
        val viewerId = newProfileId()
        val serviceToken = signToken(audiences = listOf("user-service"))
        val viewerToken =
            signToken(
                audiences = listOf("user-service"),
                subject = viewerId.toString(),
                clientId = "web-bff",
                scope = "user.profile.public:read user.profile:read",
                extraClaims = mapOf("roles" to listOf("USER"), "sid" to "god-viewer-session"),
            )

        val v1Body = """{"approvedConfigVersion":1,"nickname":"GodTagAiOne","bio":"Lore keeper","actorTags":["GOD"]}"""
        val v1Etag = provisionAiProfile(aiUserId, serviceToken, v1Body)
        verifyGodTagInternal(mvc, aiUserId, serviceToken, v1Body, v1Etag)
        assertThat(outboxCount(aiUserId)).isEqualTo(1)
        verifyGodTagPublicAndUpgrade(mvc, aiUserId, serviceToken, viewerToken, v1Etag)
        assertThat(outboxCount(aiUserId)).isEqualTo(2)
    }

    @Test
    fun `internal ai endpoints isolate human profiles and activation consumer rejects AI_PROVISIONED`() {
        val humanId = newProfileId()
        profiles.create(newProfileId(), humanId)
        val serviceToken = signToken(audiences = listOf("user-service"))

        mvc
            .get("$INTERNAL_AI_PROFILES/$humanId") {
                header(HttpHeaders.AUTHORIZATION, "Bearer $serviceToken")
            }.andExpect {
                status { isNotFound() }
                jsonPath("$.code") { value("USER_PROFILE_NOT_FOUND") }
            }
        mvc
            .put("$INTERNAL_AI_PROFILES/$humanId") {
                header(HttpHeaders.AUTHORIZATION, "Bearer $serviceToken")
                contentType = MediaType.APPLICATION_JSON
                content = """{"approvedConfigVersion":1,"nickname":"HijackAi"}"""
            }.andExpect {
                status { isConflict() }
                jsonPath("$.code") { value("USER_ACTOR_KIND_CONFLICT") }
            }
        assertThat(profiles.get(humanId).actorKind).isEqualTo(ActorKind.HUMAN)

        val rogueAiId = newProfileId()
        val rogueEventId = newProfileId()
        kafka.send("auth.account.events", rogueAiId.toString(), aiProvisionedEvent(rogueAiId, rogueEventId)).get()
        assertThat(readDeadLetters("auth.account.events.ai-test-dlt", rogueAiId.toString())).isNotEmpty()
        assertThat(hasProfile(rogueAiId)).isFalse()
    }

    @Test
    fun `internal ai security chain enforces 401 and 403 verification order and isolates chains`() {
        val path = "$INTERNAL_AI_PROFILES/${newProfileId()}"
        val body = """{"approvedConfigVersion":1,"nickname":"SecAgent"}"""

        verifyUnauthenticatedResponses(path)
        verifyForbiddenResponses(path, body)

        val validService = signToken(audiences = listOf("user-service"))
        mvc
            .delete(path) { header(HttpHeaders.AUTHORIZATION, "Bearer $validService") }
            .andExpect {
                status { isForbidden() }
                jsonPath("$.code") { value("AUTH_FORBIDDEN") }
            }
        mvc
            .get(MY_PROFILE) { header(HttpHeaders.AUTHORIZATION, "Bearer $validService") }
            .andExpect {
                status { isUnauthorized() }
                jsonPath("$.code") { value("AUTH_UNAUTHENTICATED") }
            }
    }

    @Test
    fun `internal ai endpoints reject invalid path ids, payloads, and missing-resource If-Match`() {
        val serviceToken = signToken(audiences = listOf("user-service"))
        val validId = newProfileId()

        mvc
            .get("$INTERNAL_AI_PROFILES/not-a-uuid7") {
                header(HttpHeaders.AUTHORIZATION, "Bearer $serviceToken")
            }.andExpect {
                status { isBadRequest() }
                jsonPath("$.code") { value("VALIDATION_FAILED") }
            }

        val badPayloads =
            listOf(
                """{}""",
                """{"approvedConfigVersion":0,"nickname":"ValidName"}""",
                """{"approvedConfigVersion":1.5,"nickname":"ValidName"}""",
                """{"approvedConfigVersion":"1","nickname":"ValidName"}""",
                """{"approvedConfigVersion":1,"nickname":"x"}""",
                """{"approvedConfigVersion":1,"nickname":"ValidName","bio":123}""",
                """{"approvedConfigVersion":1,"nickname":"ValidName","bio":"hi\u0000there"}""",
                """{"approvedConfigVersion":1,"nickname":"ValidName","searchable":"yes"}""",
                """{"approvedConfigVersion":1,"nickname":"ValidName","preferences":{"locale":"invalid_locale"}}""",
                """{"approvedConfigVersion":1,"nickname":"ValidName","preferences":{"timeZone":"Mars/Phobos"}}""",
                """{"approvedConfigVersion":1,"nickname":"ValidName","preferences":{"appearanceMode":"AUTO"}}""",
                """{"approvedConfigVersion":1,"nickname":"ValidName","actorKind":"HUMAN"}""",
                """{"approvedConfigVersion":1,"nickname":"ValidName","actorTags":null}""",
                """{"approvedConfigVersion":1,"nickname":"ValidName","actorTags":"GOD"}""",
                """{"approvedConfigVersion":1,"nickname":"ValidName","actorTags":["AI"]}""",
                """{"approvedConfigVersion":1,"nickname":"ValidName","actorTags":["ADMIN"]}""",
                """{"approvedConfigVersion":1,"nickname":"ValidName","actorTags":[123]}""",
                """{"approvedConfigVersion":1,"nickname":"ValidName","actorTags":["GOD","GOD"]}""",
            )
        badPayloads.forEach { payload ->
            mvc
                .put("$INTERNAL_AI_PROFILES/$validId") {
                    header(HttpHeaders.AUTHORIZATION, "Bearer $serviceToken")
                    contentType = MediaType.APPLICATION_JSON
                    content = payload
                }.andExpect {
                    status { isBadRequest() }
                    jsonPath("$.code") { value("VALIDATION_FAILED") }
                }
        }

        mvc
            .put("$INTERNAL_AI_PROFILES/$validId") {
                header(HttpHeaders.AUTHORIZATION, "Bearer $serviceToken")
                header(HttpHeaders.IF_MATCH, "*")
                contentType = MediaType.APPLICATION_JSON
                content = """{"approvedConfigVersion":1,"nickname":"ValidName"}"""
            }.andExpect {
                status { isPreconditionFailed() }
                jsonPath("$.code") { value("PRECONDITION_FAILED") }
            }
    }

    @Test
    fun `non-string scope or scp arrays return 403 AUTH_INSUFFICIENT_SCOPE instead of 500`() {
        val path = "$INTERNAL_AI_PROFILES/${newProfileId()}"
        val malformedScope =
            signToken(
                audiences = listOf("user-service"),
                scope = null,
                extraClaims = mapOf("scope" to listOf(123), "scp" to listOf(456)),
            )
        mvc
            .get(path) { header(HttpHeaders.AUTHORIZATION, "Bearer $malformedScope") }
            .andExpect {
                status { isForbidden() }
                header { string(HttpHeaders.WWW_AUTHENTICATE, containsString("scope=\"$AI_PROFILE_WRITE_SCOPE\"")) }
                jsonPath("$.code") { value("AUTH_INSUFFICIENT_SCOPE") }
            }
    }

    @Test
    fun `concurrent identical PUTs serialize cleanly and preserve pre-arrived reward growth`() {
        val aiUserId = newProfileId()
        rewardGrowth.apply(newProfileId(), aiUserId, experience = 250L, level = 3)
        val serviceToken = signToken(audiences = listOf("user-service"))
        val body = """{"approvedConfigVersion":1,"nickname":"ConcurrentAi"}"""
        val start = CountDownLatch(1)
        val pool = Executors.newFixedThreadPool(4)
        try {
            val futures =
                (1..4).map {
                    pool.submit<Int> {
                        assertThat(start.await(10, TimeUnit.SECONDS)).isTrue()
                        mvc
                            .put("$INTERNAL_AI_PROFILES/$aiUserId") {
                                header(HttpHeaders.AUTHORIZATION, "Bearer $serviceToken")
                                contentType = MediaType.APPLICATION_JSON
                                content = body
                            }.andReturn()
                            .response
                            .status
                    }
                }
            start.countDown()
            val statuses = futures.map { it.get(30, TimeUnit.SECONDS) }
            assertThat(statuses.count { it == 201 }).isEqualTo(1)
            assertThat(statuses.count { it == 200 }).isEqualTo(3)
        } finally {
            pool.shutdownNow()
        }
        assertThat(outboxCount(aiUserId)).isEqualTo(1)
        val persisted = profiles.get(aiUserId)
        assertThat(persisted.growth).isEqualTo(Growth(level = 3, totalExperience = 250L))
    }

    private fun provisionAiProfile(
        aiUserId: UUID,
        serviceToken: String,
        body: String,
        correlationId: UUID? = null,
    ): String {
        val result =
            mvc
                .put("$INTERNAL_AI_PROFILES/$aiUserId") {
                    header(HttpHeaders.AUTHORIZATION, "Bearer $serviceToken")
                    if (correlationId != null) header("X-Correlation-Id", correlationId.toString())
                    contentType = MediaType.APPLICATION_JSON
                    content = body
                }.andExpect {
                    status { isCreated() }
                    header { string(HttpHeaders.LOCATION, "$INTERNAL_AI_PROFILES/$aiUserId") }
                    header { string(HttpHeaders.CACHE_CONTROL, "no-store") }
                    header { exists(HttpHeaders.ETAG) }
                    jsonPath("$.userId") { value(aiUserId.toString()) }
                    jsonPath("$.actorKind") { value("AI") }
                    jsonPath("$.ready") { value(true) }
                    jsonPath("$.approvedConfigVersion") { value(1) }
                }.andReturn()
        return requireNotNull(result.response.getHeader(HttpHeaders.ETAG))
    }

    private fun verifyReadinessAndIdempotency(
        aiUserId: UUID,
        serviceToken: String,
        v1Body: String,
        v1Etag: String,
    ) {
        mvc
            .get("$INTERNAL_AI_PROFILES/$aiUserId") {
                header(HttpHeaders.AUTHORIZATION, "Bearer $serviceToken")
            }.andExpect {
                status { isOk() }
                header { string(HttpHeaders.ETAG, v1Etag) }
                header { string(HttpHeaders.CACHE_CONTROL, "no-store") }
                jsonPath("$.ready") { value(true) }
                jsonPath("$.preferences.appearanceMode") { value("DARK") }
            }
        mvc
            .put("$INTERNAL_AI_PROFILES/$aiUserId") {
                header(HttpHeaders.AUTHORIZATION, "Bearer $serviceToken")
                contentType = MediaType.APPLICATION_JSON
                content = v1Body
            }.andExpect {
                status { isOk() }
                header { string(HttpHeaders.ETAG, v1Etag) }
                jsonPath("$.approvedConfigVersion") { value(1) }
            }
        assertThat(outboxCount(aiUserId)).isEqualTo(1)
        mvc
            .put("$INTERNAL_AI_PROFILES/$aiUserId") {
                header(HttpHeaders.AUTHORIZATION, "Bearer $serviceToken")
                contentType = MediaType.APPLICATION_JSON
                content = """{"approvedConfigVersion":1,"nickname":"MiraDrift"}"""
            }.andExpect {
                status { isConflict() }
                jsonPath("$.code") { value("USER_AI_CONFIG_VERSION_CONFLICT") }
                jsonPath("$.currentApprovedConfigVersion") { value(1) }
            }
    }

    private fun verifyVersionedUpgradeAndConflicts(
        aiUserId: UUID,
        serviceToken: String,
        v1Body: String,
        v1Etag: String,
    ) {
        val v2 =
            mvc
                .put("$INTERNAL_AI_PROFILES/$aiUserId") {
                    header(HttpHeaders.AUTHORIZATION, "Bearer $serviceToken")
                    header(HttpHeaders.IF_MATCH, v1Etag)
                    contentType = MediaType.APPLICATION_JSON
                    content = """{"approvedConfigVersion":2,"nickname":"MiraRenamed","bio":"Updated"}"""
                }.andExpect {
                    status { isOk() }
                    jsonPath("$.approvedConfigVersion") { value(2) }
                    jsonPath("$.nickname") { value("MiraRenamed") }
                    jsonPath("$.bio") { value("Updated") }
                    jsonPath("$.preferences.locale") { value("ko-KR") }
                    jsonPath("$.preferences.appearanceMode") { value("SYSTEM") }
                }.andReturn()
        assertThat(v2.response.getHeader(HttpHeaders.ETAG)).isNotEqualTo(v1Etag)
        assertThat(outboxCount(aiUserId)).isEqualTo(2)

        mvc
            .put("$INTERNAL_AI_PROFILES/$aiUserId") {
                header(HttpHeaders.AUTHORIZATION, "Bearer $serviceToken")
                contentType = MediaType.APPLICATION_JSON
                content = v1Body
            }.andExpect {
                status { isConflict() }
                jsonPath("$.code") { value("USER_AI_CONFIG_VERSION_STALE") }
                jsonPath("$.currentApprovedConfigVersion") { value(2) }
            }
        mvc
            .put("$INTERNAL_AI_PROFILES/$aiUserId") {
                header(HttpHeaders.AUTHORIZATION, "Bearer $serviceToken")
                header(HttpHeaders.IF_MATCH, v1Etag)
                contentType = MediaType.APPLICATION_JSON
                content = """{"approvedConfigVersion":3,"nickname":"MiraThree"}"""
            }.andExpect {
                status { isPreconditionFailed() }
                jsonPath("$.code") { value("PRECONDITION_FAILED") }
            }
    }

    private fun verifyCreatedOutboxEvent(
        aiUserId: UUID,
        correlationId: UUID,
    ) {
        val payload =
            jdbc
                .sql("select payload from profile_outbox where partition_key = :key order by sequence_number limit 1")
                .param("key", aiUserId.toString())
                .query(String::class.java)
                .single()
                .let(json::readTree)
        assertThat(payload.path("type").asString()).isEqualTo("user.profile.created.v1")
        assertThat(payload.path("correlationid").asString()).isEqualTo(correlationId.toString())
        assertThat(payload.has("causationid")).isFalse()
        assertThat(payload.path("data").propertyNames()).containsExactlyInAnyOrder("userId", "createdAt")
    }

    private fun verifyUnauthenticatedResponses(path: String) {
        mvc.get(path).andExpect {
            status { isUnauthorized() }
            header { string(HttpHeaders.WWW_AUTHENTICATE, "Bearer") }
            jsonPath("$.code") { value("AUTH_UNAUTHENTICATED") }
        }
        val wrongAud = signToken(audiences = listOf("auth-service"))
        mvc
            .get(path) { header(HttpHeaders.AUTHORIZATION, "Bearer $wrongAud") }
            .andExpect {
                status { isUnauthorized() }
                header { string(HttpHeaders.WWW_AUTHENTICATE, "Bearer error=\"invalid_token\"") }
                jsonPath("$.code") { value("AUTH_UNAUTHENTICATED") }
            }
        val missingIat = signToken(audiences = listOf("user-service"), includeIssuedAt = false)
        mvc
            .get(path) { header(HttpHeaders.AUTHORIZATION, "Bearer $missingIat") }
            .andExpect {
                status { isUnauthorized() }
                jsonPath("$.code") { value("AUTH_UNAUTHENTICATED") }
            }
    }

    private fun verifyForbiddenResponses(
        path: String,
        body: String,
    ) {
        val missingScope = signToken(audiences = listOf("user-service"), scope = "user.profile:read")
        mvc
            .put(path) {
                header(HttpHeaders.AUTHORIZATION, "Bearer $missingScope")
                contentType = MediaType.APPLICATION_JSON
                content = body
            }.andExpect {
                status { isForbidden() }
                header { string(HttpHeaders.WWW_AUTHENTICATE, containsString("scope=\"$AI_PROFILE_WRITE_SCOPE\"")) }
                jsonPath("$.code") { value("AUTH_INSUFFICIENT_SCOPE") }
            }
        val userWithScope =
            signToken(
                audiences = listOf("user-service"),
                subject = newProfileId().toString(),
                clientId = "web-bff",
                scope = AI_PROFILE_WRITE_SCOPE,
                extraClaims = mapOf("roles" to listOf("ADMIN"), "sid" to "user-sid"),
            )
        mvc
            .put(path) {
                header(HttpHeaders.AUTHORIZATION, "Bearer $userWithScope")
                contentType = MediaType.APPLICATION_JSON
                content = body
            }.andExpect {
                status { isForbidden() }
                header { doesNotExist(HttpHeaders.WWW_AUTHENTICATE) }
                jsonPath("$.code") { value("AUTH_FORBIDDEN") }
            }
        val otherService =
            signToken(
                audiences = listOf("user-service"),
                subject = "svc-ai-gateway",
                clientId = "svc-ai-gateway",
                scope = AI_PROFILE_WRITE_SCOPE,
            )
        mvc
            .put(path) {
                header(HttpHeaders.AUTHORIZATION, "Bearer $otherService")
                contentType = MediaType.APPLICATION_JSON
                content = body
            }.andExpect {
                status { isForbidden() }
                jsonPath("$.code") { value("AUTH_FORBIDDEN") }
            }
    }

    private fun aiProvisionedEvent(
        accountId: UUID,
        eventId: UUID,
    ): String =
        """
        {
          "specversion":"1.0",
          "id":"$eventId",
          "source":"/auth-service",
          "type":"auth.account.activated.v1",
          "subject":"account/$accountId",
          "time":"2026-12-14T09:00:00Z",
          "datacontenttype":"application/json",
          "dataschema":"urn:team-jegl:contracts:auth-service:event:auth.account.activated.v1",
          "partitionkey":"$accountId",
          "data":{
            "accountId":"$accountId",
            "activationReason":"AI_PROVISIONED",
            "activatedAt":"2026-12-14T09:00:00Z"
          }
        }
        """.trimIndent()

    private fun outboxCount(userId: UUID): Int =
        jdbc
            .sql("select count(*) from profile_outbox where partition_key = :key")
            .param("key", userId.toString())
            .query(Int::class.java)
            .single()

    private fun hasProfile(userId: UUID): Boolean =
        jdbc
            .sql("select exists(select 1 from profile where user_id = :id)")
            .param("id", userId)
            .query(Boolean::class.java)
            .single()

    private fun readDeadLetters(
        topic: String,
        expectedKey: String,
    ): List<ConsumerRecord<String, String>> {
        val props =
            mapOf(
                ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG to kafkaBroker.bootstrapServers,
                ConsumerConfig.GROUP_ID_CONFIG to "ai-dlt-check-${UUID.randomUUID()}",
                ConsumerConfig.AUTO_OFFSET_RESET_CONFIG to "earliest",
                ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG to StringDeserializer::class.java,
                ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG to StringDeserializer::class.java,
            )
        val matched = mutableListOf<ConsumerRecord<String, String>>()
        KafkaConsumer<String, String>(props).use { consumer ->
            consumer.subscribe(listOf(topic))
            await().atMost(Duration.ofSeconds(30)).untilAsserted {
                consumer.poll(Duration.ofMillis(250)).forEach { record ->
                    if (record.key() == expectedKey) matched += record
                }
                assertThat(matched).isNotEmpty()
            }
        }
        return matched
    }

    @Suppress("LongParameterList")
    private fun signToken(
        audiences: List<String>,
        subject: String = AI_AGENT_CLIENT_ID,
        clientId: String = AI_AGENT_CLIENT_ID,
        scope: String? = AI_PROFILE_WRITE_SCOPE,
        includeIssuedAt: Boolean = true,
        extraClaims: Map<String, Any> = emptyMap(),
    ): String {
        val now = Instant.now()
        val builder =
            JWTClaimsSet
                .Builder()
                .issuer(ISSUER)
                .subject(subject)
                .audience(audiences)
                .expirationTime(Date.from(now.plusSeconds(300)))
                .jwtID(newProfileId().toString())
                .claim("client_id", clientId)
        if (scope != null) builder.claim("scope", scope)
        if (includeIssuedAt) builder.issueTime(Date.from(now.minusSeconds(10)))
        extraClaims.forEach { (name, value) -> builder.claim(name, value) }
        val header =
            JWSHeader
                .Builder(JWSAlgorithm.RS256)
                .type(JOSEObjectType("at+jwt"))
                .keyID(signingKey.keyID)
                .build()
        return SignedJWT(header, builder.build())
            .apply { sign(RSASSASigner(signingKey)) }
            .serialize()
    }

    companion object {
        private const val ISSUER = "https://issuer.invalid"
        private val signingKey = RSAKeyGenerator(2048).keyID("ai-integration-test").generate()
        private val jwksServer: HttpServer =
            HttpServer.create(InetSocketAddress("127.0.0.1", 0), 0).apply {
                createContext("/jwks") { exchange ->
                    val payload = JWKSet(signingKey.toPublicJWK()).toString().toByteArray()
                    exchange.responseHeaders.set("Content-Type", "application/json")
                    exchange.sendResponseHeaders(200, payload.size.toLong())
                    exchange.responseBody.use { it.write(payload) }
                }
                start()
            }

        @Container
        @JvmStatic
        val postgres = PostgreSQLContainer("postgres:16-alpine")

        @Container
        @JvmStatic
        val kafkaBroker = KafkaContainer("apache/kafka-native:3.8.0")

        @JvmStatic
        @DynamicPropertySource
        fun properties(registry: DynamicPropertyRegistry) {
            registry.add("spring.datasource.url", postgres::getJdbcUrl)
            registry.add("spring.datasource.username", postgres::getUsername)
            registry.add("spring.datasource.password", postgres::getPassword)
            registry.add("spring.kafka.bootstrap-servers", kafkaBroker::getBootstrapServers)
            registry.add("spring.security.oauth2.resourceserver.jwt.jwk-set-uri") {
                "http://127.0.0.1:${jwksServer.address.port}/jwks"
            }
        }

        @JvmStatic
        @AfterAll
        fun stopJwksServer() {
            jwksServer.stop(0)
        }
    }
}

private fun verifyGodTagInternal(
    mvc: MockMvc,
    aiUserId: UUID,
    serviceToken: String,
    v1Body: String,
    v1Etag: String,
) {
    mvc
        .get("$INTERNAL_AI_PROFILES/$aiUserId") {
            header(HttpHeaders.AUTHORIZATION, "Bearer $serviceToken")
        }.andExpect {
            status { isOk() }
            jsonPath("$.actorKind") { value("AI") }
            jsonPath("$.actorTags.length()") { value(1) }
            jsonPath("$.actorTags[0]") { value("GOD") }
        }
    mvc
        .put("$INTERNAL_AI_PROFILES/$aiUserId") {
            header(HttpHeaders.AUTHORIZATION, "Bearer $serviceToken")
            contentType = MediaType.APPLICATION_JSON
            content = v1Body
        }.andExpect {
            status { isOk() }
            header { string(HttpHeaders.ETAG, v1Etag) }
            jsonPath("$.actorTags[0]") { value("GOD") }
        }
    mvc
        .put("$INTERNAL_AI_PROFILES/$aiUserId") {
            header(HttpHeaders.AUTHORIZATION, "Bearer $serviceToken")
            contentType = MediaType.APPLICATION_JSON
            content = """{"approvedConfigVersion":1,"nickname":"GodTagAiOne","bio":"Lore keeper","actorTags":[]}"""
        }.andExpect {
            status { isConflict() }
            jsonPath("$.code") { value("USER_AI_CONFIG_VERSION_CONFLICT") }
            jsonPath("$.currentApprovedConfigVersion") { value(1) }
        }
}

private fun verifyGodTagPublicAndUpgrade(
    mvc: MockMvc,
    aiUserId: UUID,
    serviceToken: String,
    viewerToken: String,
    v1Etag: String,
) {
    mvc
        .get("$PROFILE_COLLECTION/$aiUserId") {
            header(HttpHeaders.AUTHORIZATION, "Bearer $viewerToken")
        }.andExpect {
            status { isOk() }
            jsonPath("$.actorKind") { value("AI") }
            jsonPath("$.actorTags.length()") { value(1) }
            jsonPath("$.actorTags[0]") { value("GOD") }
        }
    mvc
        .get(PROFILE_COLLECTION) {
            header(HttpHeaders.AUTHORIZATION, "Bearer $viewerToken")
            param("query", "GodTagAi")
        }.andExpect {
            status { isOk() }
            jsonPath("$.items[0].userId") { value(aiUserId.toString()) }
            jsonPath("$.items[0].actorKind") { value("AI") }
            jsonPath("$.items[0].actorTags.length()") { value(1) }
            jsonPath("$.items[0].actorTags[0]") { value("GOD") }
        }
    mvc
        .put("$INTERNAL_AI_PROFILES/$aiUserId") {
            header(HttpHeaders.AUTHORIZATION, "Bearer $serviceToken")
            header(HttpHeaders.IF_MATCH, v1Etag)
            contentType = MediaType.APPLICATION_JSON
            content = """{"approvedConfigVersion":2,"nickname":"GodTagAiOne","bio":"Lore keeper","actorTags":[]}"""
        }.andExpect {
            status { isOk() }
            jsonPath("$.actorKind") { value("AI") }
            jsonPath("$.actorTags.length()") { value(0) }
            jsonPath("$.approvedConfigVersion") { value(2) }
        }
    mvc
        .get("$PROFILE_COLLECTION/$aiUserId") {
            header(HttpHeaders.AUTHORIZATION, "Bearer $viewerToken")
        }.andExpect {
            status { isOk() }
            jsonPath("$.actorKind") { value("AI") }
            jsonPath("$.actorTags.length()") { value(0) }
        }
}
