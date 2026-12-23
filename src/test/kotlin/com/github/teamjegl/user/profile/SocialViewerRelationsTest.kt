package com.github.teamjegl.user.profile

import com.nimbusds.jwt.SignedJWT
import org.assertj.core.api.Assertions.assertThat
import org.junit.jupiter.api.AfterEach
import org.junit.jupiter.api.Test
import org.junit.jupiter.params.ParameterizedTest
import org.junit.jupiter.params.provider.EnumSource
import java.time.Clock
import java.util.UUID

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

        assertThat(relations.confirmedFollowees(viewer, owners)).containsExactly(followed)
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
    fun `a follow combined with a block is still hidden`() {
        social.set(viewer, stranger, SocialStub.Relation(following = true, blocked = true))

        assertThat(relations.confirmedFollowees(viewer, listOf(stranger))).isEmpty()
    }

    @Test
    fun `the viewer is never sent and an empty request skips social`() {
        assertThat(relations.confirmedFollowees(viewer, listOf(viewer))).isEmpty()
        assertThat(relations.isFollower(viewer, viewer)).isFalse()
        assertThat(social.lookups).isEmpty()

        relations.confirmedFollowees(viewer, listOf(viewer, followed, followed))
        assertThat(social.lookups.single().authorIds).containsExactly(followed.toString())
    }

    @Test
    fun `more than 100 owners are split into contract-sized chunks`() {
        val owners = List(150) { newProfileId() } + followed

        assertThat(relations.confirmedFollowees(viewer, owners)).containsExactly(followed)
        assertThat(social.lookups.map { it.authorIds.size }).containsExactly(100, 51)
    }

    @Test
    fun `ids outside the uuid v7 contract fail closed without a call`() {
        assertThat(relations.confirmedFollowees(viewer, listOf(UUID.randomUUID()))).isNull()
        assertThat(relations.confirmedFollowees(UUID.randomUUID(), listOf(followed))).isNull()
        assertThat(social.lookups).isEmpty()
    }

    @ParameterizedTest
    @EnumSource(
        SocialStub.Mode::class,
        names = [
            "ERROR_500", "ERROR_503", "UNAUTHORIZED", "FORBIDDEN", "MALFORMED", "MISSING_ITEM", "REORDERED",
            "EXTRA_FIELD", "HTML", "OVERSIZED", "TOKEN_FAILS",
        ],
    )
    fun `failures return null so FOLLOWERS stays hidden`(mode: SocialStub.Mode) {
        social.mode = mode

        assertThat(relations.confirmedFollowees(viewer, listOf(followed, stranger))).isNull()
        // A single-item list cannot be out of order, so the single-owner check skips REORDERED.
        if (mode != SocialStub.Mode.REORDERED) assertThat(relations.isFollower(followed, viewer)).isFalse()

        social.mode = SocialStub.Mode.OK
        assertThat(relations.confirmedFollowees(viewer, listOf(followed))).containsExactly(followed)
    }

    @Test
    fun `a 401 drops the cached token so the next call gets a new one`() {
        relations.confirmedFollowees(viewer, listOf(followed))
        social.mode = SocialStub.Mode.UNAUTHORIZED
        assertThat(relations.confirmedFollowees(viewer, listOf(followed))).isNull()
        social.mode = SocialStub.Mode.OK

        assertThat(relations.confirmedFollowees(viewer, listOf(followed))).containsExactly(followed)
        assertThat(social.lookups.last().authorization).isEqualTo("Bearer token-2")
    }

    @Test
    fun `a slow response is cut off at the timeout`() {
        social.mode = SocialStub.Mode.SLOW
        val started = System.nanoTime()

        assertThat(relations.confirmedFollowees(viewer, listOf(followed))).isNull()
        assertThat((System.nanoTime() - started) / 1_000_000).isLessThan(1_500)
    }

    @Test
    fun `an unreachable social-service fails closed`() {
        val settings = social.settings()
        social.close()
        val offline = SocialViewerRelations(settings, Clock.systemUTC())

        assertThat(offline.confirmedFollowees(viewer, listOf(followed))).isNull()
    }

    @Test
    fun `missing configuration falls back to the fail-closed port`() {
        val port =
            SocialRelationConfiguration().profileViewerRelationPort(social.settings().copy(baseUrl = ""))

        assertThat(port).isInstanceOf(FailClosedProfileViewerRelationPort::class.java)
        assertThat(port.confirmedFollowees(viewer, listOf(followed))).isNull()
        assertThat(port.isFollower(followed, viewer)).isFalse()
    }
}
