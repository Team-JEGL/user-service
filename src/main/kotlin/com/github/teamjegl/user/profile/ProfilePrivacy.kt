package com.github.teamjegl.user.profile

import org.springframework.http.HttpStatus
import org.springframework.stereotype.Component
import tools.jackson.databind.JsonNode
import java.time.Instant
import java.util.UUID

/**
 * What social-service confirmed about one owner for one viewer (Issue #8, D-V41-91·104).
 *
 * [BLOCKED] covers a block in either direction; the direction is never known here. [UNKNOWN] means the lookup for
 * that owner failed (outage, timeout, rejected credentials, malformed response): callers keep `PUBLIC` fields and
 * hide `FOLLOWERS` fields, and do not treat the owner as blocked (D-V41-104 known limit).
 */
enum class ViewerRelation {
    FOLLOWING,
    NONE,
    BLOCKED,
    UNKNOWN,
    ;

    val follower: Boolean get() = this == FOLLOWING
}

/**
 * Batch relationship check between a viewer and profile owners.
 *
 * [relations] returns the relation of [viewerId] to each owner. An owner missing from the map is
 * [ViewerRelation.UNKNOWN], so an empty map is the fail-closed answer. The viewer is never looked up (callers handle
 * self views). Implementations never throw and never reveal which side of a block exists.
 */
fun interface ProfileViewerRelationPort {
    fun relations(
        viewerId: UUID,
        ownerIds: Collection<UUID>,
    ): Map<UUID, ViewerRelation>

    fun relation(
        viewerId: UUID,
        ownerId: UUID,
    ): ViewerRelation = relations(viewerId, listOf(ownerId))[ownerId] ?: ViewerRelation.UNKNOWN

    fun isFollower(
        ownerId: UUID,
        viewerId: UUID,
    ): Boolean = ownerId != viewerId && relation(viewerId, ownerId).follower
}

/** Used when social-service is not configured: every relation stays unknown. */
class FailClosedProfileViewerRelationPort : ProfileViewerRelationPort {
    override fun relations(
        viewerId: UUID,
        ownerIds: Collection<UUID>,
    ): Map<UUID, ViewerRelation> = emptyMap()
}

enum class Visibility {
    PUBLIC,
    FOLLOWERS,
    PRIVATE,
    ;

    fun visibleTo(
        owner: Boolean,
        follower: Boolean = false,
    ): Boolean =
        when (this) {
            PUBLIC -> true
            FOLLOWERS -> owner || follower
            PRIVATE -> owner
        }
}

data class ProfileVisibility(
    val nickname: Visibility = Visibility.PUBLIC,
    val image: Visibility = Visibility.PUBLIC,
    val bio: Visibility = Visibility.PUBLIC,
    val level: Visibility = Visibility.PUBLIC,
    val representativeBadge: Visibility = Visibility.PUBLIC,
) {
    /** True when some field depends on the follower relationship, so a social lookup can change the result. */
    val dependsOnFollowers: Boolean
        get() = listOf(nickname, image, bio, level, representativeBadge).any { it == Visibility.FOLLOWERS }
}

/** Follower check that skips social-service when the answer cannot change what [viewer] sees. */
internal fun ProfileViewerRelationPort.followsForView(
    profile: Profile,
    viewer: UUID,
): Boolean = profile.userId != viewer && profile.visibility.dependsOnFollowers && isFollower(profile.userId, viewer)

data class ProfilePrivacy(
    val fields: ProfileVisibility,
    val searchable: Boolean,
    val updatedAt: Instant,
)

data class ProfileSearchPage(
    val items: List<Map<String, Any?>>,
    val nextCursor: String?,
    val hasNext: Boolean,
)

internal fun Profile.publicView(
    viewer: UUID,
    follower: Boolean = false,
): Map<String, Any?> =
    buildMap {
        val owner = userId == viewer
        val badgeAllowed = visibility.representativeBadge.visibleTo(owner, follower)
        val visibleEquipment = equipment.visibleTo(owner = owner, includeBadges = badgeAllowed)
        put("userId", userId)
        put("actorKind", actorKind)
        put("actorTags", actorTags)
        if (visibility.nickname.visibleTo(owner, follower)) put("nickname", nickname)
        if (visibility.image.visibleTo(owner, follower)) put("imageUrl", imageUrl)
        if (visibility.bio.visibleTo(owner, follower)) put("bio", bio)
        if (visibility.level.visibleTo(owner, follower)) {
            put("level", growth.level)
            put("growth", growth)
        }
        if (badgeAllowed) put("representativeBadgeId", visibleEquipment.primarySlot()?.badgeId)
        put("equipment", visibleEquipment.publicCardEquipment())
        put("appearance", visibleEquipment.appearance())
    }

internal object PrivacyPatch {
    private val visibilityFields = setOf("nickname", "image", "bio", "level", "representativeBadge")

    fun apply(
        current: ProfilePrivacy,
        body: JsonNode,
    ): ProfilePrivacy {
        val fields = body.get("fields")
        val searchable = body.get("searchable")
        if (!body.isObject || body.isEmpty || body.propertyNames().any { it !in setOf("fields", "searchable") }) {
            invalid()
        }
        if (searchable != null && !searchable.isBoolean) invalid("/searchable")
        return current.copy(
            fields = fields?.let { visibility(current.fields, it) } ?: current.fields,
            searchable = searchable?.asBoolean() ?: current.searchable,
        )
    }

    private fun visibility(
        current: ProfileVisibility,
        fields: JsonNode,
    ): ProfileVisibility {
        if (!fields.isObject || fields.isEmpty || fields.propertyNames().any { it !in visibilityFields }) {
            invalid("/fields")
        }
        return ProfileVisibility(
            field(fields, "nickname", current.nickname),
            field(fields, "image", current.image),
            field(fields, "bio", current.bio),
            field(fields, "level", current.level),
            field(fields, "representativeBadge", current.representativeBadge),
        )
    }

    private fun field(
        fields: JsonNode,
        name: String,
        current: Visibility,
    ): Visibility {
        val value = fields.get(name) ?: return current
        return Visibility.entries.find { value.isString && it.name == value.asString("") } ?: invalid("/fields/$name")
    }
}

private const val NICKNAME_CHARS = "[가-힣A-Za-z0-9_]"
internal val nicknamePattern = Regex("${NICKNAME_CHARS}{2,10}")

// Search queries, channel displayName overrides, and AI nicknames keep the 2-20 rule separately from human nicknames.
internal val legacyCompatibleNicknamePattern = Regex("${NICKNAME_CHARS}{2,20}")

internal fun invalid(
    pointer: String? = null,
    code: String = "VALIDATION_FAILED",
): Nothing =
    throw ProfileProblem(
        HttpStatus.BAD_REQUEST,
        code,
        pointer?.let { mapOf("errors" to listOf(mapOf("pointer" to it, "code" to "INVALID_VALUE"))) }.orEmpty(),
    )
