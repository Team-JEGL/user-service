package com.github.teamjegl.user.profile

import ch.qos.logback.classic.Logger
import ch.qos.logback.classic.spi.ILoggingEvent
import ch.qos.logback.core.read.ListAppender
import com.nimbusds.jwt.SignedJWT
import org.assertj.core.api.Assertions.assertThat
import org.junit.jupiter.api.AfterEach
import org.junit.jupiter.api.Test
import org.junit.jupiter.params.ParameterizedTest
import org.junit.jupiter.params.provider.EnumSource
import org.junit.jupiter.params.provider.ValueSource
import org.slf4j.LoggerFactory
import java.net.Authenticator
import java.net.CookieHandler
import java.net.ProxySelector
import java.net.http.HttpClient
import java.net.http.HttpRequest
import java.net.http.HttpResponse
import java.time.Clock
import java.time.Duration
import java.util.Optional
import java.util.UUID
import java.util.concurrent.CompletableFuture
import java.util.concurrent.ExecutionException
import java.util.concurrent.Executor
import javax.net.ssl.SSLContext
import javax.net.ssl.SSLParameters

class SocialViewerRelationsTest {
    private val social = SocialStub()
    private val relations = SocialViewerRelations(social.settings(), Clock.systemUTC())
    private val viewer = newProfileId()
    private val followed = newProfileId()
    private val stranger = newProfileId()
    private val blocked = newProfileId()

    init {
        social.follow(viewer, followed)
        social.block(viewer, blocked)
    }

    @AfterEach
    fun stop() = social.close()

    @Test
    fun `confirms only ACTIVE follows without a block and authenticates as svc-user`() {
        val owners = listOf(followed, stranger, blocked)

        assertThat(relations.relations(viewer, owners)).containsExactlyInAnyOrderEntriesOf(
            mapOf(
                followed to ViewerRelation.FOLLOWING,
                stranger to ViewerRelation.NONE,
                blocked to ViewerRelation.BLOCKED,
            ),
        )
        assertThat(relations.isFollower(followed, viewer)).isTrue()
        assertThat(relations.isFollower(stranger, viewer)).isFalse()
        assertThat(relations.isFollower(blocked, viewer)).isFalse()

        val lookup = social.lookups.first()
        assertThat(lookup.viewerId).isEqualTo(viewer.toString())
        assertThat(lookup.authorIds).containsExactly(followed.toString(), stranger.toString(), blocked.toString())
        assertThat(lookup.authorization).isEqualTo("Bearer token-1")
        // The token is cached across calls.
        assertThat(social.lookups.map { it.authorization }).containsOnly("Bearer token-1")
        assertThat(social.tokenRequests).hasSize(1)
        val form = social.tokenRequests.single()
        assertThat(form["scope"]).isEqualTo("social.relationship.internal:read")
        assertThat(form["client_assertion_type"]).isEqualTo("urn:ietf:params:oauth:client-assertion-type:jwt-bearer")
        val assertion = SignedJWT.parse(form["client_assertion"]).jwtClaimsSet
        assertThat(assertion.issuer).isEqualTo("svc-user")
        assertThat(assertion.audience).containsExactly(social.tokenUrl)
        // The private key never leaves the service.
        assertThat(form.values.joinToString()).doesNotContain(social.key.privateExponent.toString())
    }

    @Test
    fun `a follow combined with a block is a block`() {
        social.set(viewer, stranger, SocialStub.Relation(following = true, blocked = true))

        assertThat(relations.relation(viewer, stranger)).isEqualTo(ViewerRelation.BLOCKED)
    }

    @Test
    fun `the viewer is never sent and an empty request skips social`() {
        assertThat(relations.relations(viewer, listOf(viewer))).isEmpty()
        assertThat(relations.isFollower(viewer, viewer)).isFalse()
        assertThat(social.lookups).isEmpty()

        relations.relations(viewer, listOf(viewer, followed, followed))
        assertThat(social.lookups.single().authorIds).containsExactly(followed.toString())
    }

    @Test
    fun `more than 100 owners are split into contract-sized chunks`() {
        val owners = List(150) { newProfileId() } + followed

        assertThat(followees(owners)).containsExactly(followed)
        assertThat(social.lookups.map { it.authorIds.size }).containsExactly(100, 51)
    }

    @Test
    fun `a failed chunk leaves only its owners unknown and the remaining chunks are still called`() {
        val first = List(99) { newProfileId() } + followed
        val second = List(50) { newProfileId() } + blocked
        social.failingCalls = setOf(1)

        val result = relations.relations(viewer, first + second)

        assertThat(social.lookups).hasSize(2)
        assertThat(result.keys).containsExactlyInAnyOrderElementsOf(second)
        assertThat(result[blocked]).isEqualTo(ViewerRelation.BLOCKED)
        assertThat(relations.relation(viewer, followed)).isEqualTo(ViewerRelation.FOLLOWING)
    }

    @Test
    fun `the number of calls depends only on the number of owners`() {
        val owners = List(250) { newProfileId() }
        relations.relations(viewer, owners)
        val unblocked = social.lookups.map { it.authorIds.size }
        social.lookups.clear()
        owners.forEach { social.block(viewer, it) }

        assertThat(relations.relations(viewer, owners).values).containsOnly(ViewerRelation.BLOCKED)
        assertThat(social.lookups.map { it.authorIds.size }).isEqualTo(unblocked).containsExactly(100, 100, 50)
    }

    @Test
    fun `ids outside the uuid v7 contract fail closed without a call`() {
        assertThat(relations.relations(viewer, listOf(UUID.randomUUID()))).isEmpty()
        assertThat(relations.relations(UUID.randomUUID(), listOf(followed))).isEmpty()
        assertThat(social.lookups).isEmpty()
    }

    @ParameterizedTest
    @EnumSource(
        SocialStub.Mode::class,
        names = [
            "ERROR_500", "ERROR_503", "UNAUTHORIZED", "FORBIDDEN", "MALFORMED", "MISSING_ITEM", "REORDERED",
            "HTML", "OVERSIZED", "TOKEN_FAILS", "WRONG_TYPE", "MISSING_FIELD",
        ],
    )
    fun `failures leave every owner unknown so FOLLOWERS stays hidden`(mode: SocialStub.Mode) {
        social.mode = mode

        assertThat(relations.relations(viewer, listOf(followed, stranger, blocked))).isEmpty()
        // A single-item list cannot be out of order, so the single-owner check skips REORDERED.
        if (mode != SocialStub.Mode.REORDERED) assertThat(relations.isFollower(followed, viewer)).isFalse()

        social.mode = SocialStub.Mode.OK
        assertThat(followees(listOf(followed))).containsExactly(followed)
    }

    @Test
    fun `unknown response fields are ignored while the item list stays strict`() {
        social.mode = SocialStub.Mode.EXTRA_FIELD

        assertThat(relations.relations(viewer, listOf(followed, stranger, blocked)))
            .containsEntry(followed, ViewerRelation.FOLLOWING)
            .containsEntry(stranger, ViewerRelation.NONE)
            .containsEntry(blocked, ViewerRelation.BLOCKED)
    }

    @ParameterizedTest
    @ValueSource(booleans = [true, false])
    fun `an Error or a missing cause from the HTTP client still fails closed`(withError: Boolean) {
        val failure = ExecutionException(if (withError) StackOverflowError() else null)
        val broken = SocialViewerRelations(social.settings(), Clock.systemUTC(), FailingHttpClient(failure))

        assertThat(broken.relations(viewer, listOf(followed))).isEmpty()
    }

    @Test
    fun `a 401 drops the cached token so the next call gets a new one`() {
        relations.relations(viewer, listOf(followed))
        social.mode = SocialStub.Mode.UNAUTHORIZED
        assertThat(relations.relations(viewer, listOf(followed))).isEmpty()
        social.mode = SocialStub.Mode.OK

        assertThat(followees(listOf(followed))).containsExactly(followed)
        assertThat(social.lookups.last().authorization).isEqualTo("Bearer token-2")
    }

    @Test
    fun `a slow response is cut off at the timeout`() {
        social.mode = SocialStub.Mode.SLOW
        val started = System.nanoTime()

        assertThat(relations.relations(viewer, listOf(followed))).isEmpty()
        assertThat((System.nanoTime() - started) / 1_000_000).isLessThan(1_500)
    }

    @Test
    fun `an unreachable social-service fails closed`() {
        val settings = social.settings()
        social.close()
        val offline = SocialViewerRelations(settings, Clock.systemUTC())

        assertThat(offline.relations(viewer, listOf(followed))).isEmpty()
    }

    @Test
    fun `missing configuration falls back to the fail-closed port and warns that block hiding is disabled`() {
        val logger = LoggerFactory.getLogger(SocialRelationConfiguration::class.java) as Logger
        val appender = ListAppender<ILoggingEvent>().apply { start() }
        logger.addAppender(appender)
        try {
            val port =
                SocialRelationConfiguration().profileViewerRelationPort(social.settings().copy(baseUrl = ""))

            assertThat(port).isInstanceOf(FailClosedProfileViewerRelationPort::class.java)
            assertThat(port.relation(viewer, followed)).isEqualTo(ViewerRelation.UNKNOWN)
            assertThat(port.isFollower(followed, viewer)).isFalse()
            assertThat(appender.list.map { it.formattedMessage })
                .anyMatch { it.contains("block hiding is disabled") && it.contains("FOLLOWERS") }
        } finally {
            logger.detachAppender(appender)
        }
    }

    @Test
    fun `lookup failure warns that block hiding was skipped`() {
        val logger = LoggerFactory.getLogger(SocialViewerRelations::class.java) as Logger
        val appender = ListAppender<ILoggingEvent>().apply { start() }
        logger.addAppender(appender)
        try {
            social.mode = SocialStub.Mode.ERROR_503

            assertThat(relations.relations(viewer, listOf(followed))).isEmpty()
            assertThat(appender.list.map { it.formattedMessage })
                .anyMatch { it.contains("block hiding skipped") && it.contains("FOLLOWERS") }
        } finally {
            logger.detachAppender(appender)
        }
    }

    private fun followees(owners: List<UUID>): Set<UUID> =
        relations.relations(viewer, owners).filterValues { it == ViewerRelation.FOLLOWING }.keys
}

/** An [HttpClient] whose every async exchange fails with [failure] as delivered by `CompletableFuture.get`. */
private class FailingHttpClient(
    private val failure: ExecutionException,
) : HttpClient() {
    override fun cookieHandler(): Optional<CookieHandler> = Optional.empty()

    override fun connectTimeout(): Optional<Duration> = Optional.empty()

    override fun followRedirects(): Redirect = Redirect.NEVER

    override fun proxy(): Optional<ProxySelector> = Optional.empty()

    override fun sslContext(): SSLContext = SSLContext.getDefault()

    override fun sslParameters(): SSLParameters = SSLParameters()

    override fun authenticator(): Optional<Authenticator> = Optional.empty()

    override fun version(): Version = Version.HTTP_1_1

    override fun executor(): Optional<Executor> = Optional.empty()

    override fun <T> send(
        request: HttpRequest,
        handler: HttpResponse.BodyHandler<T>,
    ): HttpResponse<T> = throw UnsupportedOperationException()

    override fun <T> sendAsync(
        request: HttpRequest,
        handler: HttpResponse.BodyHandler<T>,
    ): CompletableFuture<HttpResponse<T>> =
        object : CompletableFuture<HttpResponse<T>>() {
            override fun get(
                timeout: Long,
                unit: java.util.concurrent.TimeUnit,
            ): HttpResponse<T> = throw failure
        }

    override fun <T> sendAsync(
        request: HttpRequest,
        handler: HttpResponse.BodyHandler<T>,
        pushPromiseHandler: HttpResponse.PushPromiseHandler<T>?,
    ): CompletableFuture<HttpResponse<T>> = sendAsync(request, handler)
}
