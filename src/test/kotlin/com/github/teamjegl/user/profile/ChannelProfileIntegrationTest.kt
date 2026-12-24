package com.github.teamjegl.user.profile

import com.github.teamjegl.user.storage.ProfileImageFormat
import com.github.teamjegl.user.storage.ProfileImageId
import com.github.teamjegl.user.storage.ProfileImageStorage
import com.github.teamjegl.user.storage.S3ProfileImageStorageTest
import com.github.teamjegl.user.storage.StoredProfileImage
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
import org.assertj.core.api.Assertions.assertThat
import org.hamcrest.Matchers.containsString
import org.junit.jupiter.api.AfterAll
import org.junit.jupiter.api.BeforeEach
import org.junit.jupiter.api.Test
import org.springframework.beans.factory.annotation.Autowired
import org.springframework.boot.test.context.SpringBootTest
import org.springframework.boot.test.context.TestConfiguration
import org.springframework.boot.webmvc.test.autoconfigure.AutoConfigureMockMvc
import org.springframework.context.annotation.Bean
import org.springframework.context.annotation.Import
import org.springframework.context.annotation.Primary
import org.springframework.http.HttpHeaders
import org.springframework.http.MediaType
import org.springframework.jdbc.core.simple.JdbcClient
import org.springframework.test.context.DynamicPropertyRegistry
import org.springframework.test.context.DynamicPropertySource
import org.springframework.test.web.servlet.MockMvc
import org.springframework.test.web.servlet.ResultActionsDsl
import org.springframework.test.web.servlet.get
import org.springframework.test.web.servlet.patch
import org.springframework.test.web.servlet.put
import org.testcontainers.junit.jupiter.Container
import org.testcontainers.junit.jupiter.Testcontainers
import org.testcontainers.kafka.KafkaContainer
import org.testcontainers.postgresql.PostgreSQLContainer
import software.amazon.awssdk.core.exception.SdkClientException
import tools.jackson.databind.json.JsonMapper
import java.net.InetSocketAddress
import java.net.URI
import java.time.Instant
import java.util.Base64
import java.util.Date
import java.util.UUID
import java.util.concurrent.ConcurrentHashMap

@SpringBootTest(
    classes = [UserServiceApplication::class],
    properties = [
        "spring.security.oauth2.resourceserver.jwt.issuer-uri=https://issuer.invalid",
        "user.profile.initial-locale=ko-KR",
        "user.profile.initial-time-zone=Asia/Seoul",
        "user.profile.initial-level=1",
        "user.profile.dead-letter-topic=auth.account.events.channel-test-dlt",
        "user.profile.retry-interval=PT1M",
        "user.profile.retry-attempts=2",
        "storage.profile-images.endpoint=http://127.0.0.1:9",
        "storage.profile-images.region=us-east-1",
        "storage.profile-images.bucket=test-bucket",
        "storage.profile-images.access-key=test-access",
        "storage.profile-images.secret-key=test-secret",
        "storage.profile-images.presign-ttl=PT1M",
        "user.channel-profile.space-access.provider=community-service",
    ],
)
@Testcontainers
@AutoConfigureMockMvc
@Import(ChannelProfileTestPorts::class)
class ChannelProfileIntegrationTest {
    @Autowired
    private lateinit var mvc: MockMvc

    @Autowired
    private lateinit var profiles: Profiles

    @Autowired
    private lateinit var jdbc: JdbcClient

    @Autowired
    private lateinit var json: JsonMapper

    @Autowired
    private lateinit var spaceAccessPort: StubSpaceAccessPort

    @Autowired
    private lateinit var storage: InMemoryProfileImageStorage

    private val pngBytes = Base64.getDecoder().decode(S3ProfileImageStorageTest.PNG)

    @BeforeEach
    fun resetStubs() {
        spaceAccessPort.resetFailClosed()
        storage.reset()
    }

    @Test
    fun `default fail-closed space access denies channel writes and reads unless access is confirmed`() {
        val userId = createHumanProfile("FailClosedUser", "Global bio")
        val viewerId = createHumanProfile("ViewerUser", null)
        val channelId = newProfileId()
        val ownerToken = userToken(userId)
        val viewerToken = userToken(viewerId)

        patchOwnChannel(ownerToken, channelId, """{"bio":{"mode":"CLEAR"}}""").expectAccessDenied()
        putOwnChannelImage(ownerToken, channelId, pngBytes).expectAccessDenied()
        getOwnChannel(ownerToken, channelId).expectAccessDenied()
        getResolvedChannel(viewerToken, userId, channelId).expectAccessDenied()
        getChannelImage(viewerToken, userId, channelId).expectAccessDenied()

        spaceAccessPort.failWith(IllegalStateException("community timeout"))
        patchOwnChannel(ownerToken, channelId, """{"bio":{"mode":"CLEAR"}}""").expectAccessDenied()
        assertThat(channelRowCount(userId, channelId)).isZero()
    }

    @Test
    fun `channel profile resolves INHERIT, OVERRIDE, and CLEAR for displayName, avatar, and bio`() {
        allowAccess(SpaceVisibilityCeiling.PUBLIC)
        val userId = createHumanProfile("GlobalNick", "Global bio text")
        val viewerId = createHumanProfile("OtherMember", null)
        val channelId = newProfileId()
        val ownerToken = userToken(userId)
        val viewerToken = userToken(viewerId)
        uploadGlobalImage(ownerToken, pngBytes)

        val initialEtag = verifyInitialInheritState(userId, channelId, ownerToken, viewerToken)
        val clearedEtag = verifyOverrideAndClearState(userId, channelId, ownerToken, viewerToken, initialEtag)
        val imageEtag = verifyChannelAvatarOverride(userId, channelId, ownerToken, viewerToken, clearedEtag)
        verifyRevertToInheritState(userId, channelId, ownerToken, viewerToken, imageEtag)
    }

    @Test
    fun `channel displayName applies Q-05 30-day cooldown per channel without blocking other channels or global`() {
        allowAccess(SpaceVisibilityCeiling.PUBLIC)
        val userId = createHumanProfile("GlobalMain", null)
        val channelA = newProfileId()
        val channelB = newProfileId()
        val ownerToken = userToken(userId)

        patchOwnChannel(ownerToken, channelA, """{"displayName":{"mode":"OVERRIDE","value":"ChanA_One"}}""").andExpect {
            status { isOk() }
            jsonPath("$.resolved.displayName") { value("ChanA_One") }
        }
        patchOwnChannel(ownerToken, channelA, """{"displayName":{"mode":"OVERRIDE","value":"ChanA_Two"}}""").andExpect {
            status { isConflict() }
            jsonPath("$.code") { value("USER_NICKNAME_CHANGE_TOO_SOON") }
            jsonPath("$.nicknameChangeAvailableAt") { isNotEmpty() }
        }
        patchOwnChannel(ownerToken, channelB, """{"displayName":{"mode":"OVERRIDE","value":"ChanB_One"}}""").andExpect {
            status { isOk() }
            jsonPath("$.resolved.displayName") { value("ChanB_One") }
        }
        mvc
            .patch("/api/v1/profiles/me") {
                header(HttpHeaders.AUTHORIZATION, "Bearer $ownerToken")
                contentType = MERGE_PATCH
                content = """{"nickname":"GlobalNew"}"""
            }.andExpect { status { isOk() } }

        patchOwnChannel(ownerToken, channelA, """{"displayName":{"mode":"INHERIT"}}""").andExpect {
            status { isOk() }
            jsonPath("$.resolved.displayName") { value("GlobalNew") }
        }
        patchOwnChannel(ownerToken, channelA, """{"displayName":{"mode":"OVERRIDE","value":"BypassTry"}}""").andExpect {
            status { isConflict() }
            jsonPath("$.code") { value("USER_NICKNAME_CHANGE_TOO_SOON") }
        }
        backdateDisplayNameChange(userId, channelA, days = 31)
        patchOwnChannel(ownerToken, channelA, """{"displayName":{"mode":"OVERRIDE","value":"ChanA_31"}}""").andExpect {
            status { isOk() }
            jsonPath("$.resolved.displayName") { value("ChanA_31") }
        }
    }

    @Test
    fun `etag precondition, no-op idempotency, and PII-free outbox follow P1-03 P1-05 P1-07a patterns`() {
        allowAccess(SpaceVisibilityCeiling.PUBLIC)
        val userId = createHumanProfile("EtagOwner", "Base bio")
        val channelId = newProfileId()
        val ownerToken = userToken(userId)
        val initialOutbox = outboxCount(userId)

        val initialEtag =
            getOwnChannel(ownerToken, channelId)
                .andExpect { status { isOk() } }
                .andReturn()
                .response
                .getHeader(HttpHeaders.ETAG)!!

        patchOwnChannel(ownerToken, channelId, """{"bio":{"mode":"CLEAR"}}""", "\"stale-etag\"").andExpect {
            status { isPreconditionFailed() }
            jsonPath("$.code") { value("PRECONDITION_FAILED") }
        }
        patchOwnChannel(ownerToken, channelId, """{"bio":{"mode":"INHERIT"}}""", initialEtag).andExpect {
            status { isOk() }
            jsonPath("$.revision") { value(0) }
        }
        assertThat(channelRowCount(userId, channelId)).isZero()
        assertThat(outboxCount(userId)).isEqualTo(initialOutbox)

        val firstEtag =
            patchOwnChannel(
                ownerToken,
                channelId,
                """{"bio":{"mode":"OVERRIDE","value":"Secret channel bio"}}""",
                initialEtag,
            ).andExpect { status { isOk() } }
                .andReturn()
                .response
                .getHeader(HttpHeaders.ETAG)!!
        assertThat(firstEtag).isNotEqualTo(initialEtag)
        assertThat(outboxCount(userId)).isEqualTo(initialOutbox + 1)

        val latestPayload = latestOutboxPayload(userId)
        assertThat(latestPayload).contains("user.profile.updated.v1").doesNotContain("Secret channel bio")
        assertThat(json.readTree(latestPayload).get("data").propertyNames())
            .containsExactlyInAnyOrder("userId", "updatedAt")

        patchOwnChannel(
            ownerToken,
            channelId,
            """{"bio":{"mode":"OVERRIDE","value":"Secret channel bio"}}""",
            firstEtag,
        ).andExpect {
            status { isOk() }
            jsonPath("$.revision") { value(1) }
        }
        assertThat(outboxCount(userId)).isEqualTo(initialOutbox + 1)

        verifyGlobalMutationInvalidatesOwnerEtag(ownerToken, channelId, initialEtag, firstEtag)
        assertThat(storage.objects).isEmpty()
    }

    private fun verifyGlobalMutationInvalidatesOwnerEtag(
        ownerToken: String,
        channelId: UUID,
        initialEtag: String,
        firstEtag: String,
    ) {
        patchOwnChannel(ownerToken, channelId, """{"bio":{"mode":"CLEAR"}}""", initialEtag).andExpect {
            status { isPreconditionFailed() }
            jsonPath("$.code") { value("PRECONDITION_FAILED") }
        }
        mvc
            .patch("/api/v1/profiles/me") {
                header(HttpHeaders.AUTHORIZATION, "Bearer $ownerToken")
                contentType = MERGE_PATCH
                content = """{"nickname":"UpdatedBaseNick"}"""
            }.andExpect { status { isOk() } }
        patchOwnChannel(ownerToken, channelId, """{"bio":{"mode":"CLEAR"}}""", firstEtag).andExpect {
            status { isPreconditionFailed() }
            jsonPath("$.code") { value("PRECONDITION_FAILED") }
        }
        putOwnChannelImage(ownerToken, channelId, pngBytes, firstEtag).andExpect {
            status { isPreconditionFailed() }
            jsonPath("$.code") { value("PRECONDITION_FAILED") }
        }
    }

    @Test
    fun `resolved profile enforces visibilityCeiling fail-closed and user privacy without leaking sources`() {
        val ownerId = createHumanProfile("VisibleOwner", "Private bio")
        val viewerId = createHumanProfile("ChannelPeer", null)
        val channelId = newProfileId()
        val ownerToken = userToken(ownerId)
        val viewerToken = userToken(viewerId)

        allowAccess(SpaceVisibilityCeiling.PUBLIC)
        uploadGlobalImage(ownerToken, pngBytes)
        mvc
            .patch("/api/v1/profiles/me/privacy") {
                header(HttpHeaders.AUTHORIZATION, "Bearer $ownerToken")
                contentType = MERGE_PATCH
                content = """{"fields":{"bio":"PRIVATE"}}"""
            }.andExpect { status { isOk() } }
        patchOwnChannel(
            ownerToken,
            channelId,
            """{"displayName":{"mode":"OVERRIDE","value":"ChanPeerName"},"bio":{"mode":"CLEAR"}}""",
        ).andExpect { status { isOk() } }

        verifyHiddenMutationKeepsViewerEtag(ownerId, channelId, ownerToken, viewerToken)
        verifyFailClosedCeiling(ownerId, channelId, ownerToken, viewerToken, SpaceVisibilityCeiling.PRIVATE)
        verifyFailClosedCeiling(ownerId, channelId, ownerToken, viewerToken, visibilityCeiling = null)
    }

    private fun verifyHiddenMutationKeepsViewerEtag(
        ownerId: UUID,
        channelId: UUID,
        ownerToken: String,
        viewerToken: String,
    ) {
        val viewerEtagBefore =
            getResolvedChannel(viewerToken, ownerId, channelId)
                .andExpect {
                    status { isOk() }
                    jsonPath("$.displayName") { value("ChanPeerName") }
                    jsonPath("$.bio") { doesNotExist() }
                    jsonPath("$.sources.displayName") { value("OVERRIDE") }
                    jsonPath("$.sources.bio") { doesNotExist() }
                }.andReturn()
                .response
                .getHeader(HttpHeaders.ETAG)!!
        val ownerEtag =
            getResolvedChannel(ownerToken, ownerId, channelId)
                .andExpect { status { isOk() } }
                .andReturn()
                .response
                .getHeader(HttpHeaders.ETAG)!!
        assertThat(viewerEtagBefore).isNotEqualTo(ownerEtag)

        patchOwnChannel(ownerToken, channelId, """{"bio":{"mode":"OVERRIDE","value":"Hidden bio"}}""")
            .andExpect { status { isOk() } }
        val viewerEtagAfter =
            getResolvedChannel(viewerToken, ownerId, channelId)
                .andExpect { status { isOk() } }
                .andReturn()
                .response
                .getHeader(HttpHeaders.ETAG)!!
        assertThat(viewerEtagAfter).isEqualTo(viewerEtagBefore)
    }

    @Test
    fun `ai users use the same channel profile override and resolved query contract`() {
        val aiUserId = newProfileId()
        val humanUserId = createHumanProfile("HumanTarget", "Human bio")
        val viewerId = createHumanProfile("AiViewer", null)
        val channelId = newProfileId()
        val serviceToken = aiServiceToken()
        val viewerToken = userToken(viewerId)

        provisionAiProfile(aiUserId, serviceToken)
        patchAiChannel(serviceToken, aiUserId, channelId, """{"displayName":{"mode":"OVERRIDE","value":"BotChan"}}""")
            .expectAccessDenied()

        allowAccess(SpaceVisibilityCeiling.PUBLIC)
        patchAiChannel(
            serviceToken,
            aiUserId,
            channelId,
            """{"displayName":{"mode":"OVERRIDE","value":"BotChan"},"bio":{"mode":"CLEAR"}}""",
        ).andExpect {
            status { isOk() }
            jsonPath("$.actorKind") { value("AI") }
            jsonPath("$.actorTags.length()") { value(0) }
            jsonPath("$.resolved.displayName") { value("BotChan") }
            jsonPath("$.resolved.bio") { value(null) }
            jsonPath("$.resolved.sources.bio") { value("CLEAR") }
        }
        mvc
            .put("$INTERNAL_AI_PROFILES/$aiUserId/channels/$channelId/image") {
                header(HttpHeaders.AUTHORIZATION, "Bearer $serviceToken")
                content = pngBytes
            }.andExpect { status { isNoContent() } }

        getResolvedChannel(viewerToken, aiUserId, channelId).andExpect {
            status { isOk() }
            jsonPath("$.actorKind") { value("AI") }
            jsonPath("$.actorTags.length()") { value(0) }
            jsonPath("$.displayName") { value("BotChan") }
            jsonPath("$.imageUrl") { value("/api/v1/profiles/$aiUserId/channels/$channelId/image") }
            jsonPath("$.bio") { value(null) }
        }
        mvc
            .put("$INTERNAL_AI_PROFILES/$aiUserId") {
                header(HttpHeaders.AUTHORIZATION, "Bearer $serviceToken")
                contentType = MediaType.APPLICATION_JSON
                content = """{"approvedConfigVersion":2,"nickname":"AiChan","bio":"AI base bio","actorTags":["GOD"]}"""
            }.andExpect { status { isOk() } }
        getResolvedChannel(viewerToken, aiUserId, channelId).andExpect {
            status { isOk() }
            jsonPath("$.actorKind") { value("AI") }
            jsonPath("$.actorTags.length()") { value(1) }
            jsonPath("$.actorTags[0]") { value("GOD") }
        }
        mvc
            .get("$INTERNAL_AI_PROFILES/$humanUserId/channels/$channelId") {
                header(HttpHeaders.AUTHORIZATION, "Bearer $serviceToken")
            }.andExpect { status { isNotFound() } }
        patchAiChannel(serviceToken, humanUserId, channelId, """{"bio":{"mode":"CLEAR"}}""").andExpect {
            status { isConflict() }
            jsonPath("$.code") { value("USER_ACTOR_KIND_CONFLICT") }
        }
    }

    @Test
    fun `contract limits, security scopes, and image storage errors are enforced`() {
        allowAccess(SpaceVisibilityCeiling.PUBLIC)
        val userId = createHumanProfile("LimitUser", null)
        val channelId = newProfileId()
        val ownerToken = userToken(userId)
        val readOnlyToken = userToken(userId, scope = "user.profile:read")

        listOf(
            "{}",
            """{"unknown":{}}""",
            """{"displayName":{"mode":"CLEAR"}}""",
            """{"displayName":{"mode":"INHERIT","value":"Nope"}}""",
            """{"displayName":{"mode":"OVERRIDE","value":"a"}}""",
            """{"avatar":{"mode":"OVERRIDE"}}""",
            """{"bio":{"mode":"CLEAR","value":"extra"}}""",
            """{"bio":{"mode":"OVERRIDE","value":"${"x".repeat(1001)}"}}""",
        ).forEach { payload ->
            patchOwnChannel(ownerToken, channelId, payload).andExpect {
                status { isBadRequest() }
                jsonPath("$.code") { value("VALIDATION_FAILED") }
            }
        }

        patchOwnChannel(readOnlyToken, channelId, """{"bio":{"mode":"CLEAR"}}""").andExpect {
            status { isForbidden() }
            header { string(HttpHeaders.WWW_AUTHENTICATE, containsString("scope=\"user.profile:write\"")) }
            jsonPath("$.code") { value("AUTH_INSUFFICIENT_SCOPE") }
        }
        putOwnChannelImage(ownerToken, channelId, "not-an-image".toByteArray()).andExpect {
            status { isUnsupportedMediaType() }
            jsonPath("$.code") { value("PROFILE_IMAGE_UNSUPPORTED_FORMAT") }
        }
        putOwnChannelImage(ownerToken, channelId, ByteArray(PROFILE_IMAGE_MAX_BYTES + 1)).andExpect {
            status { isContentTooLarge() }
            jsonPath("$.code") { value("PROFILE_IMAGE_TOO_LARGE") }
        }
        storage.uploadFailure = SdkClientException.create("s3 down")
        putOwnChannelImage(ownerToken, channelId, pngBytes).andExpect {
            status { isServiceUnavailable() }
            jsonPath("$.code") { value("PROFILE_IMAGE_UNAVAILABLE") }
        }
    }

    private fun verifyFailClosedCeiling(
        ownerId: UUID,
        channelId: UUID,
        ownerToken: String,
        viewerToken: String,
        visibilityCeiling: SpaceVisibilityCeiling?,
    ) {
        val expectedReason =
            if (visibilityCeiling == null) {
                SpaceAccessReasonCode.UNDETERMINED.name
            } else {
                SpaceAccessReasonCode.PERMISSION_MISSING.name
            }
        val missingUserId = newProfileId()
        allowAccess(visibilityCeiling)
        listOf(ownerId, missingUserId).forEach { targetId ->
            getResolvedChannel(viewerToken, targetId, channelId).andExpect {
                status { isForbidden() }
                jsonPath("$.code") { value("CHANNEL_ACCESS_DENIED") }
                jsonPath("$.reasonCode") { value(expectedReason) }
            }
            getChannelImage(viewerToken, targetId, channelId).andExpect {
                status { isForbidden() }
                jsonPath("$.code") { value("CHANNEL_ACCESS_DENIED") }
                jsonPath("$.reasonCode") { value(expectedReason) }
            }
        }
        getResolvedChannel(ownerToken, ownerId, channelId).andExpect {
            status { isOk() }
            jsonPath("$.displayName") { value("ChanPeerName") }
            jsonPath("$.bio") { value("Hidden bio") }
            jsonPath("$.sources.bio") { value("OVERRIDE") }
        }
    }

    private fun verifyInitialInheritState(
        userId: UUID,
        channelId: UUID,
        ownerToken: String,
        viewerToken: String,
    ): String {
        val ownerEtag =
            getOwnChannel(ownerToken, channelId)
                .andExpect {
                    status { isOk() }
                    header { string(HttpHeaders.CACHE_CONTROL, containsString("no-store")) }
                    jsonPath("$.revision") { value(0) }
                    jsonPath("$.scopeKind") { value("CHANNEL") }
                    jsonPath("$.retentionPolicyKey") { value(null) }
                    jsonPath("$.resolved.displayName") { value("GlobalNick") }
                    jsonPath("$.resolved.imageUrl") { value("/api/v1/profiles/$userId/image") }
                    jsonPath("$.resolved.bio") { value("Global bio text") }
                    jsonPath("$.resolved.sources.avatar") { value("INHERIT") }
                }.andReturn()
                .response
                .getHeader(HttpHeaders.ETAG)!!
        getResolvedChannel(viewerToken, userId, channelId).andExpect {
            status { isOk() }
            header { exists(HttpHeaders.ETAG) }
            jsonPath("$.displayName") { value("GlobalNick") }
            jsonPath("$.imageUrl") { value("/api/v1/profiles/$userId/image") }
            jsonPath("$.bio") { value("Global bio text") }
            jsonPath("$.sources.bio") { value("INHERIT") }
        }
        return ownerEtag
    }

    private fun verifyOverrideAndClearState(
        userId: UUID,
        channelId: UUID,
        ownerToken: String,
        viewerToken: String,
        initialEtag: String,
    ): String {
        val payload =
            """
            {"displayName":{"mode":"OVERRIDE","value":"ChanAlias"},
            "avatar":{"mode":"CLEAR"},"bio":{"mode":"CLEAR"}}
            """.trimIndent()
        val etag =
            patchOwnChannel(ownerToken, channelId, payload, initialEtag)
                .andExpect {
                    status { isOk() }
                    jsonPath("$.revision") { value(1) }
                    jsonPath("$.resolved.displayName") { value("ChanAlias") }
                    jsonPath("$.resolved.imageUrl") { value(null) }
                    jsonPath("$.resolved.bio") { value(null) }
                }.andReturn()
                .response
                .getHeader(HttpHeaders.ETAG)!!
        getResolvedChannel(viewerToken, userId, channelId).andExpect {
            status { isOk() }
            jsonPath("$.displayName") { value("ChanAlias") }
            jsonPath("$.imageUrl") { value(null) }
            jsonPath("$.bio") { value(null) }
            jsonPath("$.sources.avatar") { value("CLEAR") }
            jsonPath("$.sources.bio") { value("CLEAR") }
        }
        getChannelImage(viewerToken, userId, channelId).andExpect { status { isNotFound() } }
        return etag
    }

    private fun verifyChannelAvatarOverride(
        userId: UUID,
        channelId: UUID,
        ownerToken: String,
        viewerToken: String,
        ifMatch: String,
    ): String {
        val imageEtag =
            putOwnChannelImage(ownerToken, channelId, pngBytes, ifMatch)
                .andExpect {
                    status { isNoContent() }
                    header { exists(HttpHeaders.ETAG) }
                }.andReturn()
                .response
                .getHeader(HttpHeaders.ETAG)!!
        getResolvedChannel(viewerToken, userId, channelId).andExpect {
            status { isOk() }
            jsonPath("$.imageUrl") { value("/api/v1/profiles/$userId/channels/$channelId/image") }
            jsonPath("$.sources.avatar") { value("OVERRIDE") }
        }
        getChannelImage(viewerToken, userId, channelId).andExpect {
            status { isOk() }
            header { string(HttpHeaders.CONTENT_TYPE, ProfileImageFormat.PNG.contentType) }
            header { string("X-Content-Type-Options", "nosniff") }
            content { bytes(pngBytes) }
        }
        return imageEtag
    }

    private fun verifyRevertToInheritState(
        userId: UUID,
        channelId: UUID,
        ownerToken: String,
        viewerToken: String,
        ifMatch: String,
    ) {
        val revert = """{"displayName":{"mode":"INHERIT"},"avatar":{"mode":"INHERIT"},"bio":{"mode":"INHERIT"}}"""
        patchOwnChannel(ownerToken, channelId, revert, ifMatch).andExpect {
            status { isOk() }
            jsonPath("$.resolved.displayName") { value("GlobalNick") }
            jsonPath("$.resolved.imageUrl") { value("/api/v1/profiles/$userId/image") }
            jsonPath("$.resolved.bio") { value("Global bio text") }
        }
        getChannelImage(viewerToken, userId, channelId).andExpect {
            status { isOk() }
            content { bytes(pngBytes) }
        }
    }

    private fun getOwnChannel(
        token: String,
        channelId: UUID,
    ): ResultActionsDsl = mvc.getOwnChannel(token, channelId)

    private fun patchOwnChannel(
        token: String,
        channelId: UUID,
        body: String,
        ifMatch: String? = null,
    ): ResultActionsDsl = mvc.patchOwnChannel(token, channelId, body, ifMatch)

    private fun putOwnChannelImage(
        token: String,
        channelId: UUID,
        bytes: ByteArray,
        ifMatch: String? = null,
    ): ResultActionsDsl = mvc.putOwnChannelImage(token, channelId, bytes, ifMatch)

    private fun getResolvedChannel(
        token: String,
        userId: UUID,
        channelId: UUID,
    ): ResultActionsDsl = mvc.getResolvedChannel(token, userId, channelId)

    private fun getChannelImage(
        token: String,
        userId: UUID,
        channelId: UUID,
    ): ResultActionsDsl = mvc.getChannelImage(token, userId, channelId)

    private fun patchAiChannel(
        serviceToken: String,
        userId: UUID,
        channelId: UUID,
        body: String,
    ): ResultActionsDsl = mvc.patchAiChannel(serviceToken, userId, channelId, body)

    private fun provisionAiProfile(
        aiUserId: UUID,
        serviceToken: String,
    ) {
        mvc
            .put("$INTERNAL_AI_PROFILES/$aiUserId") {
                header(HttpHeaders.AUTHORIZATION, "Bearer $serviceToken")
                contentType = MediaType.APPLICATION_JSON
                content = """{"approvedConfigVersion":1,"nickname":"BotGlobal","bio":"Global bot bio"}"""
            }.andExpect { status { isCreated() } }
    }

    private fun allowAccess(visibilityCeiling: SpaceVisibilityCeiling?) {
        spaceAccessPort.allow(visibilityCeiling)
    }

    private fun uploadGlobalImage(
        ownerToken: String,
        bytes: ByteArray,
    ) {
        mvc
            .put("/api/v1/profiles/me/image") {
                header(HttpHeaders.AUTHORIZATION, "Bearer $ownerToken")
                content = bytes
            }.andExpect { status { isNoContent() } }
    }

    private fun createHumanProfile(
        nickname: String,
        bio: String?,
    ): UUID {
        val userId = newProfileId()
        profiles.create(newProfileId(), userId)
        jdbc
            .sql("update profile set nickname = :nickname, bio = :bio where user_id = :id")
            .param("nickname", nickname)
            .param("bio", bio)
            .param("id", userId)
            .update()
        return userId
    }

    private fun backdateDisplayNameChange(
        userId: UUID,
        channelId: UUID,
        days: Long,
    ) = jdbc.backdateChannelDisplayName(userId, channelId, days)

    private fun channelRowCount(
        userId: UUID,
        channelId: UUID,
    ): Int = jdbc.channelRowCount(userId, channelId)

    private fun outboxCount(userId: UUID): Int = jdbc.outboxCount(userId)

    private fun latestOutboxPayload(userId: UUID): String = jdbc.latestOutboxPayload(userId)

    companion object {
        internal val MERGE_PATCH: MediaType = MediaType.parseMediaType("application/merge-patch+json")
        internal val signingKey = RSAKeyGenerator(2048).keyID("channel-test-key").generate()
        private val jwksServer =
            HttpServer.create(InetSocketAddress("127.0.0.1", 0), 0).apply {
                val payload = JWKSet(signingKey.toPublicJWK()).toString().toByteArray()
                createContext("/jwks") { exchange ->
                    exchange.responseHeaders.add("Content-Type", "application/json")
                    exchange.sendResponseHeaders(200, payload.size.toLong())
                    exchange.responseBody.use { it.write(payload) }
                }
                start()
            }

        @Container
        @JvmStatic
        val postgres: PostgreSQLContainer = PostgreSQLContainer("postgres:18.3")

        @Container
        @JvmStatic
        val kafka: KafkaContainer = KafkaContainer("apache/kafka:4.1.1")

        @JvmStatic
        @DynamicPropertySource
        fun properties(registry: DynamicPropertyRegistry) {
            registry.add("spring.datasource.url", postgres::getJdbcUrl)
            registry.add("spring.datasource.username", postgres::getUsername)
            registry.add("spring.datasource.password", postgres::getPassword)
            registry.add("spring.kafka.bootstrap-servers", kafka::getBootstrapServers)
            registry.add("spring.security.oauth2.resourceserver.jwt.jwk-set-uri") {
                "http://127.0.0.1:${jwksServer.address.port}/jwks"
            }
        }

        @AfterAll
        @JvmStatic
        fun stopJwks() {
            jwksServer.stop(0)
        }
    }
}

private fun MockMvc.getOwnChannel(
    token: String,
    channelId: UUID,
): ResultActionsDsl =
    get("/api/v1/profiles/me/channels/$channelId") {
        header(HttpHeaders.AUTHORIZATION, "Bearer $token")
    }

private fun MockMvc.patchOwnChannel(
    token: String,
    channelId: UUID,
    body: String,
    ifMatch: String? = null,
): ResultActionsDsl =
    patch("/api/v1/profiles/me/channels/$channelId") {
        header(HttpHeaders.AUTHORIZATION, "Bearer $token")
        ifMatch?.let { header(HttpHeaders.IF_MATCH, it) }
        contentType = ChannelProfileIntegrationTest.MERGE_PATCH
        content = body
    }

private fun MockMvc.putOwnChannelImage(
    token: String,
    channelId: UUID,
    bytes: ByteArray,
    ifMatch: String? = null,
): ResultActionsDsl =
    put("/api/v1/profiles/me/channels/$channelId/image") {
        header(HttpHeaders.AUTHORIZATION, "Bearer $token")
        ifMatch?.let { header(HttpHeaders.IF_MATCH, it) }
        content = bytes
    }

private fun MockMvc.getResolvedChannel(
    token: String,
    userId: UUID,
    channelId: UUID,
): ResultActionsDsl =
    get("/api/v1/profiles/$userId/channels/$channelId") {
        header(HttpHeaders.AUTHORIZATION, "Bearer $token")
    }

private fun MockMvc.getChannelImage(
    token: String,
    userId: UUID,
    channelId: UUID,
): ResultActionsDsl =
    get("/api/v1/profiles/$userId/channels/$channelId/image") {
        header(HttpHeaders.AUTHORIZATION, "Bearer $token")
    }

private fun MockMvc.patchAiChannel(
    serviceToken: String,
    userId: UUID,
    channelId: UUID,
    body: String,
): ResultActionsDsl =
    patch("$INTERNAL_AI_PROFILES/$userId/channels/$channelId") {
        header(HttpHeaders.AUTHORIZATION, "Bearer $serviceToken")
        contentType = ChannelProfileIntegrationTest.MERGE_PATCH
        content = body
    }

private fun ResultActionsDsl.expectAccessDenied() =
    andExpect {
        status { isForbidden() }
        jsonPath("$.code") { value("CHANNEL_ACCESS_DENIED") }
        jsonPath("$.reasonCode") { value("UNDETERMINED") }
    }

private fun JdbcClient.backdateChannelDisplayName(
    userId: UUID,
    channelId: UUID,
    days: Long,
) {
    sql(
        """
        update channel_profile
        set display_name_changed_at = current_timestamp - (:days * interval '1 day')
        where user_id = :userId and channel_id = :channelId
        """.trimIndent(),
    ).param("days", days)
        .param("userId", userId)
        .param("channelId", channelId)
        .update()
}

private fun JdbcClient.channelRowCount(
    userId: UUID,
    channelId: UUID,
): Int =
    sql("select count(*) from channel_profile where user_id = :userId and channel_id = :channelId")
        .param("userId", userId)
        .param("channelId", channelId)
        .query(Int::class.java)
        .single()

private fun JdbcClient.outboxCount(userId: UUID): Int =
    sql("select count(*) from profile_outbox where partition_key = :key")
        .param("key", userId.toString())
        .query(Int::class.java)
        .single()

private fun JdbcClient.latestOutboxPayload(userId: UUID): String =
    sql("select payload from profile_outbox where partition_key = :key order by sequence_number desc limit 1")
        .param("key", userId.toString())
        .query(String::class.java)
        .single()

private fun userToken(
    userId: UUID,
    scope: String = "user.profile:read user.profile:write user.profile.public:read user.privacy:write",
): String =
    signChannelTestToken(
        subject = userId.toString(),
        clientId = "web-bff",
        scope = scope,
        extraClaims = mapOf("roles" to listOf("USER"), "sid" to "sess-${userId.toString().take(8)}"),
    )

private fun aiServiceToken(scope: String = AI_PROFILE_WRITE_SCOPE): String =
    signChannelTestToken(
        subject = AI_AGENT_CLIENT_ID,
        clientId = AI_AGENT_CLIENT_ID,
        scope = scope,
        extraClaims = emptyMap(),
    )

private fun signChannelTestToken(
    subject: String,
    clientId: String,
    scope: String,
    extraClaims: Map<String, Any>,
): String {
    val now = Instant.now()
    val builder =
        JWTClaimsSet
            .Builder()
            .issuer("https://issuer.invalid")
            .subject(subject)
            .audience(listOf("user-service"))
            .issueTime(Date.from(now.minusSeconds(5)))
            .expirationTime(Date.from(now.plusSeconds(300)))
            .jwtID(newProfileId().toString())
            .claim("client_id", clientId)
            .claim("scope", scope)
    extraClaims.forEach { (key, value) -> builder.claim(key, value) }
    val signed =
        SignedJWT(
            JWSHeader
                .Builder(JWSAlgorithm.RS256)
                .type(JOSEObjectType("at+jwt"))
                .keyID(ChannelProfileIntegrationTest.signingKey.keyID)
                .build(),
            builder.build(),
        )
    signed.sign(RSASSASigner(ChannelProfileIntegrationTest.signingKey))
    return signed.serialize()
}

@TestConfiguration(proxyBeanMethods = false)
internal class ChannelProfileTestPorts {
    @Bean
    fun stubSpaceAccessPort(): StubSpaceAccessPort = StubSpaceAccessPort()

    @Bean
    @Primary
    fun inMemoryProfileImageStorage(): InMemoryProfileImageStorage = InMemoryProfileImageStorage()
}

internal class StubSpaceAccessPort : CommunitySpaceAccessClient {
    private val failClosed = FailClosedSpaceAccessPort()

    @Volatile
    private var delegate: (SpaceAccessRequest) -> SpaceAccessResult = failClosed::decideSpaceAccess

    override fun decideSpaceAccess(request: SpaceAccessRequest): SpaceAccessResult = delegate(request)

    fun resetFailClosed() {
        delegate = failClosed::decideSpaceAccess
    }

    fun allow(visibilityCeiling: SpaceVisibilityCeiling?) {
        delegate = {
            SpaceAccessResult(
                decision = SpaceAccessDecision.ALLOW,
                reasonCode = SpaceAccessReasonCode.MEMBER_PERMITTED,
                visibilityCeiling = visibilityCeiling,
                membershipVersion = 1,
                policyVersion = 1,
            )
        }
    }

    fun failWith(error: RuntimeException) {
        delegate = { throw error }
    }
}

internal class InMemoryProfileImageStorage : ProfileImageStorage {
    val objects = ConcurrentHashMap<ProfileImageId, StoredProfileImage>()

    @Volatile
    var uploadFailure: RuntimeException? = null

    fun reset() {
        objects.clear()
        uploadFailure = null
    }

    override fun upload(
        id: ProfileImageId,
        format: ProfileImageFormat,
        bytes: ByteArray,
    ) {
        uploadFailure?.let { throw it }
        objects[id] = StoredProfileImage(bytes.copyOf(), format.contentType)
    }

    override fun read(id: ProfileImageId): StoredProfileImage? = objects[id]

    override fun delete(id: ProfileImageId) {
        objects.remove(id)
    }

    override fun presignRead(id: ProfileImageId): URI = URI.create("https://storage.invalid/${id.userId}/${id.imageId}")
}
