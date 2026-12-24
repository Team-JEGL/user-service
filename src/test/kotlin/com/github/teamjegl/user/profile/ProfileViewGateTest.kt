package com.github.teamjegl.user.profile

import org.assertj.core.api.Assertions.assertThat
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.assertThrows
import org.mockito.Mockito.mock
import org.mockito.Mockito.`when`
import org.springframework.dao.QueryTimeoutException
import org.springframework.http.HttpStatus
import java.time.Duration
import java.util.UUID

/** D-V41-104: missing users and blocks share one exception path, one social call and one time budget. */
class ProfileViewGateTest {
    private val owner = newProfileId()
    private val viewer = newProfileId()
    private val missing = newProfileId()
    private val profiles = mock(Profiles::class.java)
    private val profile = mock(Profile::class.java)
    private val calls = mutableListOf<Pair<UUID, List<UUID>>>()
    private var answer: (UUID) -> ViewerRelation? = { ViewerRelation.NONE }
    private val port =
        ProfileViewerRelationPort { viewerId, ownerIds ->
            calls += viewerId to ownerIds.toList()
            buildMap { ownerIds.forEach { id -> answer(id)?.let { put(id, it) } } }
        }

    // A fake clock: the social call costs 70 ns, sleeping advances the clock.
    private var now = 1_000L
    private val sleeps = mutableListOf<Long>()
    private val gate =
        ProfileViewGate(
            profiles,
            { viewerId, ownerIds -> port.relations(viewerId, ownerIds).also { now += SOCIAL_NANOS } },
            Duration.ofNanos(BUDGET_NANOS),
            { now },
            {
                sleeps += it
                now += it
            },
        )

    init {
        `when`(profile.userId).thenReturn(owner)
        `when`(profiles.get(owner)).thenReturn(profile)
        `when`(profiles.find(owner)).thenReturn(profile)
        `when`(profiles.find(missing)).thenReturn(null)
    }

    @Test
    fun `missing and blocked users fail the same way after one social call and the full budget`() {
        val absent = assertThrows<ProfileProblem> { timed { gate.view(missing, viewer) } }
        val absentCall = calls.single()
        calls.clear()
        answer = { ViewerRelation.BLOCKED }
        val blocked = assertThrows<ProfileProblem> { timed { gate.view(owner, viewer) } }

        for (error in listOf(absent, blocked)) {
            assertThat(error.status).isEqualTo(HttpStatus.NOT_FOUND)
            assertThat(error.code).isEqualTo("USER_PROFILE_NOT_FOUND")
            assertThat(error.extensions).isEmpty()
        }
        // A missing user is looked up as a fresh placeholder, never skipped and never the requested id.
        assertThat(absentCall.first).isEqualTo(viewer)
        assertThat(absentCall.second).hasSize(1).doesNotContain(missing, viewer)
        assertThat(uuid7.matches(absentCall.second.single().toString())).isTrue()
        assertThat(calls.single()).isEqualTo(viewer to listOf(owner))
        assertThat(sleeps).containsExactly(BUDGET_NANOS - SOCIAL_NANOS, BUDGET_NANOS - SOCIAL_NANOS)
    }

    @Test
    fun `visible profiles take the same budget and carry the follower decision`() {
        assertThat(timed { gate.view(owner, viewer) }.follower).isFalse()
        answer = { ViewerRelation.FOLLOWING }
        assertThat(timed { gate.view(owner, viewer) }.follower).isTrue()
    }

    @Test
    fun `an unknown relation keeps the profile with PUBLIC fields only`() {
        answer = { null }
        val view = timed { gate.view(owner, viewer) }

        assertThat(view.profile).isSameAs(profile)
        assertThat(view.follower).isFalse()
        answer = { ViewerRelation.UNKNOWN }
        assertThat(timed { gate.view(owner, viewer) }.follower).isFalse()
    }

    @Test
    fun `the owner skips social and the budget`() {
        assertThat(gate.view(owner, owner).profile).isSameAs(profile)
        `when`(profiles.get(missing)).thenThrow(ProfileProblem(HttpStatus.NOT_FOUND, "USER_PROFILE_NOT_FOUND"))
        assertThrows<ProfileProblem> { gate.view(missing, missing) }

        assertThat(calls).isEmpty()
        assertThat(sleeps).isEmpty()
    }

    @Test
    fun `a slow path never sleeps past the budget and failures still wait for it`() {
        val slow =
            ProfileViewGate(profiles, { _, _ ->
                now += BUDGET_NANOS * 2
                emptyMap()
            }, Duration.ofNanos(BUDGET_NANOS), { now }, {
                sleeps +=
                    it
            })
        slow.view(owner, viewer)
        assertThat(sleeps).isEmpty()

        `when`(profiles.find(owner)).thenThrow(QueryTimeoutException("db"))
        assertThrows<QueryTimeoutException> { gate.view(owner, viewer) }
        assertThat(sleeps).containsExactly(BUDGET_NANOS)
    }

    @Test
    fun `a pre-interrupted thread keeps the outcome, finishes the budget, and restores the flag`() {
        val realSleepGate =
            ProfileViewGate(
                profiles,
                { _, _ ->
                    now += SOCIAL_NANOS
                    Thread.currentThread().interrupt()
                    emptyMap()
                },
                Duration.ofNanos(BUDGET_NANOS),
                { now },
                {
                    assertThat(Thread.currentThread().isInterrupted).isFalse()
                    sleeps += it
                    now += it
                },
            )
        try {
            val view = timed { realSleepGate.view(owner, viewer) }
            assertThat(view.profile).isSameAs(profile)
            assertThat(view.follower).isFalse()
            assertThat(sleeps).containsExactly(BUDGET_NANOS - SOCIAL_NANOS)
            assertThat(Thread.currentThread().isInterrupted).isTrue()
        } finally {
            Thread.interrupted()
        }

        sleeps.clear()
        val missingGate =
            ProfileViewGate(
                profiles,
                { _, _ ->
                    now += SOCIAL_NANOS
                    Thread.currentThread().interrupt()
                    emptyMap()
                },
                Duration.ofNanos(BUDGET_NANOS),
                { now },
                {
                    assertThat(Thread.currentThread().isInterrupted).isFalse()
                    sleeps += it
                    now += it
                },
            )
        try {
            val error = assertThrows<ProfileProblem> { timed { missingGate.view(missing, viewer) } }
            assertThat(error.status).isEqualTo(HttpStatus.NOT_FOUND)
            assertThat(error.code).isEqualTo("USER_PROFILE_NOT_FOUND")
            assertThat(sleeps).containsExactly(BUDGET_NANOS - SOCIAL_NANOS)
            assertThat(Thread.currentThread().isInterrupted).isTrue()
        } finally {
            Thread.interrupted()
        }
    }

    @Test
    fun `an interrupt during sleep retries until the budget elapses and restores the interrupt flag`() {
        var interruptedOnce = false
        val retryingGate =
            ProfileViewGate(
                profiles,
                { viewerId, ownerIds -> port.relations(viewerId, ownerIds).also { now += SOCIAL_NANOS } },
                Duration.ofNanos(BUDGET_NANOS),
                { now },
                { remaining ->
                    sleeps += remaining
                    if (!interruptedOnce) {
                        interruptedOnce = true
                        now += PARTIAL_SLEEP_NANOS
                        throw InterruptedException("stop")
                    }
                    now += remaining
                },
            )
        try {
            val view = timed { retryingGate.view(owner, viewer) }
            assertThat(view.profile).isSameAs(profile)
            assertThat(sleeps).containsExactly(
                BUDGET_NANOS - SOCIAL_NANOS,
                BUDGET_NANOS - SOCIAL_NANOS - PARTIAL_SLEEP_NANOS,
            )
            assertThat(Thread.currentThread().isInterrupted).isTrue()
        } finally {
            Thread.interrupted()
        }
    }

    private fun <T> timed(action: () -> T): T {
        val started = now
        try {
            return action()
        } finally {
            assertThat(now - started).isEqualTo(BUDGET_NANOS)
        }
    }

    private companion object {
        const val BUDGET_NANOS = 1_000L
        const val SOCIAL_NANOS = 70L
        const val PARTIAL_SLEEP_NANOS = 200L
    }
}
