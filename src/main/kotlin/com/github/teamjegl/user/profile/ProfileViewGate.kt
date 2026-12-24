package com.github.teamjegl.user.profile

import org.springframework.boot.context.properties.ConfigurationProperties
import org.springframework.boot.context.properties.EnableConfigurationProperties
import org.springframework.context.annotation.Bean
import org.springframework.context.annotation.Configuration
import org.springframework.http.HttpStatus
import java.time.Duration
import java.util.UUID
import java.util.concurrent.TimeUnit

/**
 * Total response time budget D for looking at another user's profile (D-V41-104).
 *
 * D must cover the whole social lookup (token and request, [SocialRelationSettings.timeout]); startup fails otherwise,
 * because a lookup that outlives D would make blocked and missing users distinguishable by latency.
 */
@ConfigurationProperties("user.profile.view")
data class ProfileViewSettings(
    val responseBudget: Duration = Duration.ofMillis(DEFAULT_BUDGET_MILLIS),
) {
    private companion object {
        const val DEFAULT_BUDGET_MILLIS = 600L
    }
}

@Configuration(proxyBeanMethods = false)
@EnableConfigurationProperties(ProfileViewSettings::class)
class ProfileViewGateConfiguration {
    @Bean
    fun profileViewGate(
        profiles: Profiles,
        relation: ProfileViewerRelationPort,
        settings: ProfileViewSettings,
        social: SocialRelationSettings,
    ): ProfileViewGate {
        require(settings.responseBudget >= social.timeout) {
            "user.profile.view.response-budget (USER_PROFILE_VIEW_RESPONSE_BUDGET) must be at least " +
                "user.social.relation.timeout"
        }
        return ProfileViewGate(profiles, relation, settings.responseBudget)
    }
}

/** A profile as one viewer may see it: [follower] is true only for a confirmed ACTIVE follow without a block. */
data class ProfileView(
    val profile: Profile,
    val follower: Boolean,
)

/**
 * Existence and block check for `getPublicProfile` and `getProfileImage` (D-V41-104).
 *
 * The owner looking at their own profile skips social-service. Anyone else always costs exactly one social lookup —
 * for a missing user the lookup goes to a random placeholder id — and the call does not return before [budget] has
 * passed since it started, so a missing user and a block in either direction cannot be told apart by latency.
 * Both end in the single [profileNotFound] throw, so status, body and headers are the same. When the lookup fails
 * the relation is unknown: the profile stays visible with `PUBLIC` fields only (known limit of D-V41-104).
 */
class ProfileViewGate(
    private val profiles: Profiles,
    private val relation: ProfileViewerRelationPort,
    private val budget: Duration,
    private val ticker: () -> Long = System::nanoTime,
    private val sleeper: (Long) -> Unit = TimeUnit.NANOSECONDS::sleep,
) {
    fun view(
        ownerId: UUID,
        viewerId: UUID,
    ): ProfileView {
        if (ownerId == viewerId) return ProfileView(profiles.get(ownerId), follower = false)
        val deadline = ticker() + budget.toNanos()
        try {
            val profile = profiles.find(ownerId)
            val target = profile?.userId ?: newProfileId()
            val decision = relation.relation(viewerId, target)
            if (profile == null || decision == ViewerRelation.BLOCKED) profileNotFound()
            return ProfileView(profile, decision.follower)
        } finally {
            waitUntil(deadline)
        }
    }

    private fun waitUntil(deadline: Long) {
        if (deadline - ticker() <= 0) return
        var interrupted = Thread.interrupted()
        try {
            while (true) {
                val left = deadline - ticker()
                if (left <= 0) return
                try {
                    sleeper(left)
                } catch (_: InterruptedException) {
                    interrupted = true
                }
            }
        } finally {
            if (interrupted) Thread.currentThread().interrupt()
        }
    }
}

/** The one way a profile lookup reports "no such user", shared by missing users and blocks (D-V41-104). */
internal fun profileNotFound(): Nothing = throw ProfileProblem(HttpStatus.NOT_FOUND, "USER_PROFILE_NOT_FOUND")
