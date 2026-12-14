package com.github.teamjegl.user.profile

import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty
import org.springframework.context.annotation.Bean
import org.springframework.context.annotation.Configuration
import java.util.UUID

/**
 * Scope kind for per-space profile overrides per D-V41-35.
 * CREW and TEAM remain excluded until C1-P01 is finalized.
 */
enum class SpaceScopeKind {
    CHANNEL,
}

enum class SpaceAccessAction {
    CHANNEL_PROFILE_READ,
    CHANNEL_PROFILE_WRITE,
}

enum class SpaceAccessDecision {
    ALLOW,
    DENY,
}

/**
 * Reason codes aligned with community-v0.1.0 decideSpaceAccess (ACCESS_DECISION.md).
 */
enum class SpaceAccessReasonCode {
    MEMBER_PERMITTED,
    UNDETERMINED,
    SPACE_NOT_FOUND,
    SPACE_INACTIVE,
    NOT_MEMBER,
    PERMISSION_MISSING,
}

/**
 * Channel-level public visibility ceiling returned by community-service when connected.
 * When null or PRIVATE, non-owner resolved profile queries fail closed.
 */
enum class SpaceVisibilityCeiling {
    PUBLIC,
    MEMBERS_ONLY,
    PRIVATE,
}

data class SpaceAccessRequest(
    val userId: UUID,
    val channelId: UUID,
    val action: SpaceAccessAction,
    val scopeKind: SpaceScopeKind = SpaceScopeKind.CHANNEL,
)

data class SpaceAccessResult(
    val decision: SpaceAccessDecision,
    val reasonCode: SpaceAccessReasonCode,
    val visibilityCeiling: SpaceVisibilityCeiling? = null,
    val membershipVersion: Long? = null,
    val policyVersion: Long? = null,
) {
    val allowed: Boolean get() = decision == SpaceAccessDecision.ALLOW
}

/**
 * Port for community-service membership and visibility-ceiling verification (P1-08).
 * Until community-service is wired (P1-08 part B), the default implementation fails closed.
 */
fun interface SpaceAccessPort {
    fun decideSpaceAccess(request: SpaceAccessRequest): SpaceAccessResult
}

/**
 * Default fail-closed implementation used while community-service is not connected.
 * Denies every channel write and read with UNDETERMINED unless access is explicitly confirmed.
 */
class FailClosedSpaceAccessPort : SpaceAccessPort {
    override fun decideSpaceAccess(request: SpaceAccessRequest): SpaceAccessResult =
        SpaceAccessResult(
            decision = SpaceAccessDecision.DENY,
            reasonCode = SpaceAccessReasonCode.UNDETERMINED,
            visibilityCeiling = null,
        )
}

/**
 * Placeholder bean activated when `user.channel-profile.space-access.provider=community-service`
 * is configured before a concrete community-service client bean is registered.
 * Continues to fail closed so flipping the flag without a client adapter never fails open.
 */
class UnwiredCommunitySpaceAccessPort : SpaceAccessPort {
    override fun decideSpaceAccess(request: SpaceAccessRequest): SpaceAccessResult =
        SpaceAccessResult(
            decision = SpaceAccessDecision.DENY,
            reasonCode = SpaceAccessReasonCode.UNDETERMINED,
            visibilityCeiling = null,
        )
}

@Configuration(proxyBeanMethods = false)
class SpaceAccessConfiguration {
    @Bean
    @ConditionalOnMissingBean(SpaceAccessPort::class)
    @ConditionalOnProperty(
        prefix = "user.channel-profile.space-access",
        name = ["provider"],
        havingValue = "fail-closed",
        matchIfMissing = true,
    )
    fun failClosedSpaceAccessPort(): SpaceAccessPort = FailClosedSpaceAccessPort()

    @Bean
    @ConditionalOnMissingBean(SpaceAccessPort::class)
    @ConditionalOnProperty(
        prefix = "user.channel-profile.space-access",
        name = ["provider"],
        havingValue = "community-service",
    )
    fun unwiredCommunitySpaceAccessPort(): SpaceAccessPort = UnwiredCommunitySpaceAccessPort()
}
