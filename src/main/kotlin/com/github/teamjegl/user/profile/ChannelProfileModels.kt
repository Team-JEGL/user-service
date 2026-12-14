package com.github.teamjegl.user.profile

import com.fasterxml.jackson.annotation.JsonIgnore
import tools.jackson.databind.JsonNode
import java.sql.ResultSet
import java.time.Instant
import java.time.OffsetDateTime
import java.util.UUID

internal const val MY_CHANNEL_PROFILE = "$MY_PROFILE/channels/{channelId}"
internal const val MY_CHANNEL_PROFILE_IMAGE = "$MY_CHANNEL_PROFILE/image"
internal const val RESOLVED_CHANNEL_PROFILE = "$PUBLIC_PROFILE/channels/{channelId}"
internal const val CHANNEL_PROFILE_IMAGE = "$RESOLVED_CHANNEL_PROFILE/image"
internal const val INTERNAL_AI_CHANNEL_PROFILE = "$INTERNAL_AI_PROFILE/channels/{channelId}"
internal const val INTERNAL_AI_CHANNEL_PROFILE_IMAGE = "$INTERNAL_AI_CHANNEL_PROFILE/image"

enum class DisplayNameOverrideMode {
    INHERIT,
    OVERRIDE,
}

enum class FieldOverrideMode {
    INHERIT,
    OVERRIDE,
    CLEAR,
}

data class DisplayNameOverrideState(
    val mode: DisplayNameOverrideMode = DisplayNameOverrideMode.INHERIT,
    val value: String? = null,
    val changedAt: Instant? = null,
)

data class AvatarOverrideState(
    val mode: FieldOverrideMode = FieldOverrideMode.INHERIT,
    val imageUrl: String? = null,
)

data class BioOverrideState(
    val mode: FieldOverrideMode = FieldOverrideMode.INHERIT,
    val value: String? = null,
)

data class ChannelProfileOverrides(
    val displayName: DisplayNameOverrideState = DisplayNameOverrideState(),
    val avatar: AvatarOverrideState = AvatarOverrideState(),
    val bio: BioOverrideState = BioOverrideState(),
)

data class ChannelProfileFieldSources(
    val displayName: DisplayNameOverrideMode,
    val avatar: FieldOverrideMode,
    val bio: FieldOverrideMode,
)

data class ResolvedOwnerChannelProfile(
    val displayName: String,
    val imageUrl: String?,
    val bio: String?,
    val growth: Growth,
    val representativeBadgeId: UUID?,
    val equipment: ProfileEquipment,
    val appearance: ProfileAppearance,
    val badgeCount: Int,
    val challengeCompletionCount: Int,
    val sources: ChannelProfileFieldSources,
)

data class ChannelProfileSnapshot(
    val userId: UUID,
    val channelId: UUID,
    val scopeKind: SpaceScopeKind = SpaceScopeKind.CHANNEL,
    val actorKind: ActorKind,
    val retentionPolicyKey: String? = null,
    val overrides: ChannelProfileOverrides,
    val resolved: ResolvedOwnerChannelProfile,
    val revision: Long,
    val createdAt: Instant?,
    val updatedAt: Instant?,
) {
    fun etag(): String = channelProfileEtag(userId, channelId, revision)
}

data class ResolvedChannelProfileSnapshot(
    val etag: String,
    val body: Map<String, Any?>,
)

internal data class ChannelProfileRecord(
    val userId: UUID,
    val channelId: UUID,
    val scopeKind: SpaceScopeKind = SpaceScopeKind.CHANNEL,
    val displayNameMode: DisplayNameOverrideMode = DisplayNameOverrideMode.INHERIT,
    val displayName: String? = null,
    val displayNameChangedAt: Instant? = null,
    val avatarMode: FieldOverrideMode = FieldOverrideMode.INHERIT,
    val avatarImageId: UUID? = null,
    val bioMode: FieldOverrideMode = FieldOverrideMode.INHERIT,
    val bio: String? = null,
    val retentionPolicyKey: String? = null,
    val revision: Long = 0,
    val createdAt: Instant? = null,
    val updatedAt: Instant? = null,
    @get:JsonIgnore val persisted: Boolean = false,
) {
    fun etag(): String = channelProfileEtag(userId, channelId, revision)

    fun channelImageUrl(): String? = avatarImageId?.let { channelImagePath(userId, channelId) }

    fun toOwnerSnapshot(profile: Profile): ChannelProfileSnapshot {
        val resolvedImageUrl = resolveImageUrl(profile)
        return ChannelProfileSnapshot(
            userId = userId,
            channelId = channelId,
            scopeKind = scopeKind,
            actorKind = profile.actorKind,
            retentionPolicyKey = retentionPolicyKey,
            overrides =
                ChannelProfileOverrides(
                    displayName = DisplayNameOverrideState(displayNameMode, displayName, displayNameChangedAt),
                    avatar = AvatarOverrideState(avatarMode, channelImageUrl()),
                    bio = BioOverrideState(bioMode, bio),
                ),
            resolved =
                ResolvedOwnerChannelProfile(
                    displayName = resolveDisplayName(profile),
                    imageUrl = resolvedImageUrl,
                    bio = resolveBio(profile),
                    growth = profile.growth,
                    representativeBadgeId = profile.representativeBadgeId,
                    equipment = profile.equipment,
                    appearance = profile.appearance,
                    badgeCount = profile.badgeCount,
                    challengeCompletionCount = profile.challengeCompletionCount,
                    sources = ChannelProfileFieldSources(displayNameMode, avatarMode, bioMode),
                ),
            revision = revision,
            createdAt = createdAt,
            updatedAt = updatedAt,
        )
    }

    fun resolveDisplayName(profile: Profile): String =
        when (displayNameMode) {
            DisplayNameOverrideMode.INHERIT -> profile.nickname
            DisplayNameOverrideMode.OVERRIDE -> requireNotNull(displayName)
        }

    fun resolveImageUrl(profile: Profile): String? =
        when (avatarMode) {
            FieldOverrideMode.INHERIT -> profile.imageUrl
            FieldOverrideMode.OVERRIDE -> channelImageUrl()
            FieldOverrideMode.CLEAR -> null
        }

    fun resolveImageId(profile: Profile): UUID? =
        when (avatarMode) {
            FieldOverrideMode.INHERIT -> profile.imageId
            FieldOverrideMode.OVERRIDE -> avatarImageId
            FieldOverrideMode.CLEAR -> null
        }

    fun resolveBio(profile: Profile): String? =
        when (bioMode) {
            FieldOverrideMode.INHERIT -> profile.bio
            FieldOverrideMode.OVERRIDE -> bio
            FieldOverrideMode.CLEAR -> null
        }

    fun toResolvedPublicSnapshot(
        profile: Profile,
        viewerId: UUID,
        follower: Boolean,
        visibilityCeiling: SpaceVisibilityCeiling?,
    ): ResolvedChannelProfileSnapshot {
        val owner = profile.userId == viewerId
        val ceilingAllowsNonOwner = ceilingAllowsNonOwner(visibilityCeiling)
        val body =
            buildResolvedPublicMap(
                profile = profile,
                owner = owner,
                follower = follower,
                ceilingAllowsNonOwner = ceilingAllowsNonOwner,
            )
        val etag = "\"$userId-$channelId-${profile.revision}-$revision\""
        return ResolvedChannelProfileSnapshot(etag = etag, body = body)
    }

    private fun buildResolvedPublicMap(
        profile: Profile,
        owner: Boolean,
        follower: Boolean,
        ceilingAllowsNonOwner: Boolean,
    ): Map<String, Any?> =
        buildMap {
            val allowField: (Visibility) -> Boolean = { fieldVisibility ->
                owner || (ceilingAllowsNonOwner && fieldVisibility.visibleTo(owner = false, follower = follower))
            }
            val displayNameAllowed = allowField(profile.visibility.nickname)
            val imageAllowed = allowField(profile.visibility.image)
            val bioAllowed = allowField(profile.visibility.bio)
            val levelAllowed = allowField(profile.visibility.level)
            val badgeAllowed = allowField(profile.visibility.representativeBadge)
            val visibleEquipment =
                if (!owner && !ceilingAllowsNonOwner) {
                    ProfileEquipment()
                } else {
                    profile.equipment.visibleTo(owner = owner, includeBadges = badgeAllowed)
                }
            put("userId", profile.userId)
            put("channelId", channelId)
            put("scopeKind", scopeKind)
            put("actorKind", profile.actorKind)
            put("retentionPolicyKey", retentionPolicyKey)
            if (displayNameAllowed) put("displayName", resolveDisplayName(profile))
            if (imageAllowed) put("imageUrl", resolveImageUrl(profile))
            if (bioAllowed) put("bio", resolveBio(profile))
            if (levelAllowed) {
                put("level", profile.growth.level)
                put("growth", profile.growth)
            }
            if (badgeAllowed) put("representativeBadgeId", visibleEquipment.primarySlot()?.badgeId)
            put("equipment", visibleEquipment.publicCardEquipment())
            put("appearance", visibleEquipment.appearance())
            put(
                "sources",
                buildMap {
                    if (displayNameAllowed) put("displayName", displayNameMode.name)
                    if (imageAllowed) put("avatar", avatarMode.name)
                    if (bioAllowed) put("bio", bioMode.name)
                },
            )
        }
}

internal fun ceilingAllowsNonOwner(ceiling: SpaceVisibilityCeiling?): Boolean =
    ceiling == SpaceVisibilityCeiling.PUBLIC || ceiling == SpaceVisibilityCeiling.MEMBERS_ONLY

internal fun channelProfileEtag(
    userId: UUID,
    channelId: UUID,
    revision: Long,
): String = "\"$userId-$channelId-$revision\""

internal fun channelImagePath(
    userId: UUID,
    channelId: UUID,
): String = "/api/v1/profiles/$userId/channels/$channelId/image"

internal fun ResultSet.toChannelProfileRecord(): ChannelProfileRecord =
    ChannelProfileRecord(
        userId = getObject("user_id", UUID::class.java),
        channelId = getObject("channel_id", UUID::class.java),
        scopeKind = SpaceScopeKind.valueOf(getString("scope_kind")),
        displayNameMode = DisplayNameOverrideMode.valueOf(getString("display_name_mode")),
        displayName = getString("display_name"),
        displayNameChangedAt = getObject("display_name_changed_at", OffsetDateTime::class.java)?.toInstant(),
        avatarMode = FieldOverrideMode.valueOf(getString("avatar_mode")),
        avatarImageId = getObject("avatar_image_id", UUID::class.java),
        bioMode = FieldOverrideMode.valueOf(getString("bio_mode")),
        bio = getString("bio"),
        retentionPolicyKey = getString("retention_policy_key"),
        revision = getLong("revision"),
        createdAt = getObject("created_at", OffsetDateTime::class.java)?.toInstant(),
        updatedAt = getObject("updated_at", OffsetDateTime::class.java)?.toInstant(),
        persisted = true,
    )

internal sealed interface DisplayNamePatch {
    data object Unchanged : DisplayNamePatch

    data object Inherit : DisplayNamePatch

    data class Override(
        val value: String,
    ) : DisplayNamePatch
}

internal sealed interface AvatarPatch {
    data object Unchanged : AvatarPatch

    data object Inherit : AvatarPatch

    data object Clear : AvatarPatch
}

internal sealed interface BioPatch {
    data object Unchanged : BioPatch

    data object Inherit : BioPatch

    data object Clear : BioPatch

    data class Override(
        val value: String,
    ) : BioPatch
}

internal data class ChannelProfilePatchRequest(
    val displayName: DisplayNamePatch,
    val avatar: AvatarPatch,
    val bio: BioPatch,
)

internal data class ChannelProfilePatchOutcome(
    val changed: Boolean,
    val displayNameChanged: Boolean,
    val payload: ChannelProfileWritePayload,
)

internal fun ChannelProfileRecord.applyPatch(request: ChannelProfilePatchRequest): ChannelProfilePatchOutcome {
    val (nextDisplayMode, nextDisplayName) = resolveNamePatch(request.displayName)
    val (nextAvatarMode, nextAvatarImageId) = resolveAvatarPatch(request.avatar)
    val (nextBioMode, nextBio) = resolveBioPatch(request.bio)
    val displayNameChanged =
        nextDisplayMode == DisplayNameOverrideMode.OVERRIDE &&
            (displayNameMode != DisplayNameOverrideMode.OVERRIDE || displayName != nextDisplayName)
    val changed =
        listOf(
            nextDisplayMode to displayNameMode,
            nextDisplayName to displayName,
            nextAvatarMode to avatarMode,
            nextAvatarImageId to avatarImageId,
            nextBioMode to bioMode,
            nextBio to bio,
        ).any { (updated, existing) -> updated != existing }
    return ChannelProfilePatchOutcome(
        changed = changed,
        displayNameChanged = displayNameChanged,
        payload =
            ChannelProfileWritePayload(
                userId = userId,
                channelId = channelId,
                displayNameMode = nextDisplayMode,
                displayName = nextDisplayName,
                displayNameChanged = displayNameChanged,
                avatarMode = nextAvatarMode,
                avatarImageId = nextAvatarImageId,
                bioMode = nextBioMode,
                bio = nextBio,
            ),
    )
}

private fun ChannelProfileRecord.resolveNamePatch(patch: DisplayNamePatch): Pair<DisplayNameOverrideMode, String?> =
    when (patch) {
        DisplayNamePatch.Unchanged -> displayNameMode to displayName
        DisplayNamePatch.Inherit -> DisplayNameOverrideMode.INHERIT to null
        is DisplayNamePatch.Override -> DisplayNameOverrideMode.OVERRIDE to patch.value
    }

private fun ChannelProfileRecord.resolveAvatarPatch(patch: AvatarPatch): Pair<FieldOverrideMode, UUID?> =
    when (patch) {
        AvatarPatch.Unchanged -> avatarMode to avatarImageId
        AvatarPatch.Inherit -> FieldOverrideMode.INHERIT to null
        AvatarPatch.Clear -> FieldOverrideMode.CLEAR to null
    }

private fun ChannelProfileRecord.resolveBioPatch(patch: BioPatch): Pair<FieldOverrideMode, String?> =
    when (patch) {
        BioPatch.Unchanged -> bioMode to bio
        BioPatch.Inherit -> FieldOverrideMode.INHERIT to null
        BioPatch.Clear -> FieldOverrideMode.CLEAR to null
        is BioPatch.Override -> FieldOverrideMode.OVERRIDE to patch.value
    }

internal object ChannelProfilePatch {
    private const val BIO_LIMIT = 1000
    private val topLevelFields = setOf("displayName", "avatar", "bio")
    private val modeAndValueFields = setOf("mode", "value")
    private val modeOnlyFields = setOf("mode")

    fun parse(body: JsonNode): ChannelProfilePatchRequest {
        if (!body.isObject || body.isEmpty || body.propertyNames().any { it !in topLevelFields }) invalid()
        return ChannelProfilePatchRequest(
            displayName = parseDisplayName(body.get("displayName")),
            avatar = parseAvatar(body.get("avatar")),
            bio = parseBio(body.get("bio")),
        )
    }

    private fun parseDisplayName(node: JsonNode?): DisplayNamePatch {
        if (node == null) return DisplayNamePatch.Unchanged
        if (!node.isObject || node.propertyNames().any { it !in modeAndValueFields }) invalid("/displayName")
        val mode = requireModeString(node, "/displayName/mode")
        return when (mode) {
            "INHERIT" -> {
                if (node.has("value")) invalid("/displayName/value")
                DisplayNamePatch.Inherit
            }

            "OVERRIDE" -> {
                val value = node.get("value")
                val text =
                    value
                        ?.takeIf { it.isString }
                        ?.asString("")
                        ?.takeIf(nicknamePattern::matches)
                        ?: invalid("/displayName/value")
                DisplayNamePatch.Override(text)
            }

            else -> {
                invalid("/displayName/mode")
            }
        }
    }

    private fun parseAvatar(node: JsonNode?): AvatarPatch {
        if (node == null) return AvatarPatch.Unchanged
        if (!node.isObject || node.propertyNames().any { it !in modeOnlyFields }) invalid("/avatar")
        return when (requireModeString(node, "/avatar/mode")) {
            "INHERIT" -> AvatarPatch.Inherit
            "CLEAR" -> AvatarPatch.Clear
            else -> invalid("/avatar/mode")
        }
    }

    private fun parseBio(node: JsonNode?): BioPatch {
        if (node == null) return BioPatch.Unchanged
        if (!node.isObject || node.propertyNames().any { it !in modeAndValueFields }) invalid("/bio")
        return when (requireModeString(node, "/bio/mode")) {
            "INHERIT" -> {
                if (node.has("value")) invalid("/bio/value")
                BioPatch.Inherit
            }

            "CLEAR" -> {
                if (node.has("value")) invalid("/bio/value")
                BioPatch.Clear
            }

            "OVERRIDE" -> {
                val value = node.get("value")
                if (value == null || !value.isString) invalid("/bio/value")
                val text = value.asString("")
                if (text.codePointCount(0, text.length) > BIO_LIMIT || '\u0000' in text) invalid("/bio/value")
                BioPatch.Override(text)
            }

            else -> {
                invalid("/bio/mode")
            }
        }
    }

    private fun requireModeString(
        node: JsonNode,
        pointer: String,
    ): String = node.get("mode")?.takeIf { it.isString }?.asString("") ?: invalid(pointer)
}
