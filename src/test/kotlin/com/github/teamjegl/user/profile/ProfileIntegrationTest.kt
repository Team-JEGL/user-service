package com.github.teamjegl.user.profile

import com.github.teamjegl.user.storage.UserServiceApplication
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
import java.util.concurrent.TimeUnit

@SpringBootTest(
    classes = [UserServiceApplication::class],
    properties = [
        "spring.security.oauth2.resourceserver.jwt.issuer-uri=https://issuer.invalid",
        "spring.security.oauth2.resourceserver.jwt.jwk-set-uri=https://issuer.invalid/jwks",
        "user.profile.initial-nickname-prefix=test-",
        "user.profile.initial-locale=ko-KR",
        "user.profile.initial-time-zone=Asia/Seoul",
        "user.profile.initial-level=1",
        "user.profile.dead-letter-topic=auth.account.events.test-dlt",
        "user.profile.retry-interval=PT0S",
        "user.profile.retry-attempts=0",
        "storage.profile-images.endpoint=https://images.invalid",
        "storage.profile-images.region=us-east-1",
        "storage.profile-images.bucket=test-images",
        "storage.profile-images.access-key=test-access",
        "storage.profile-images.secret-key=test-secret",
        "storage.profile-images.max-bytes=1024",
        "storage.profile-images.formats=PNG",
        "storage.profile-images.presign-ttl=PT1M",
    ],
)
@Testcontainers
@AutoConfigureMockMvc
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

    @MockitoBean
    private lateinit var decoder: JwtDecoder

    @Test
    fun `activation replay preserves a profile that the user edited`() {
        val account = "01a22161-fe80-7000-8000-00000000a001"
        val event = "01a22161-fe80-7000-8000-0000000ee002"
        val body =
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
              "data":{"accountId":"$account","activationReason":"EMAIL_VERIFIED","activatedAt":"2026-11-28T09:05:00Z"}
            }
            """.trimIndent()
        send(account, body.replace("auth.account.activated.v1", "auth.account.registered.v1"))
        send(account, body)
        val id = UUID.fromString(account)
        await().atMost(Duration.ofSeconds(30)).untilAsserted {
            assertThat(jdbc.sql("select count(*) from profile").query(Int::class.java).single()).isEqualTo(1)
        }
        val previous = profiles.get(id)
        assertThat(previous.nickname).isEqualTo("test-$account")
        profiles.patch(id, previous.etag(), json.readTree("""{"nickname":"updated"}"""))
        send(account, body)
        send(account, body.replace(event, "01a22161-fe80-7000-8000-0000000ee003"))
        await().atMost(Duration.ofSeconds(30)).untilAsserted {
            assertThat(jdbc.sql("select count(*) from profile_inbox").query(Int::class.java).single()).isEqualTo(2)
        }
        assertThat(profiles.get(id).nickname).isEqualTo("updated")
        verifyApi(account)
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

        @DynamicPropertySource
        @JvmStatic
        fun database(properties: DynamicPropertyRegistry) {
            properties.add("spring.kafka.bootstrap-servers", broker::getBootstrapServers)
            properties.add("spring.datasource.url", postgres::getJdbcUrl)
            properties.add("spring.datasource.username", postgres::getUsername)
            properties.add("spring.datasource.password", postgres::getPassword)
        }
    }
}
