package com.github.teamjegl.user.profile

import org.springframework.http.HttpStatus
import org.springframework.stereotype.Component
import tools.jackson.databind.JsonNode
import java.time.Instant
import java.util.UUID

/**
 * Seam for cross-service follower relationship checks (Issue #8).
 * Fails closed until P2-03 connects the social-service relationship lookup/projection.
 */
fun interface ProfileViewerRelationPort {
    fun isFollower(
        ownerId: UUID,
        viewerId: UUID,
    ): Boolean
}

@Component
class DefaultProfileViewerRelationPort : ProfileViewerRelationPort {
    override fun isFollower(
        ownerId: UUID,
        viewerId: UUID,
    ): Boolean = false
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
)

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

internal val nicknamePattern = Regex("[가-힣A-Za-z0-9_]{2,20}")

internal fun invalid(
    pointer: String? = null,
    code: String = "VALIDATION_FAILED",
): Nothing =
    throw ProfileProblem(
        HttpStatus.BAD_REQUEST,
        code,
        pointer?.let { mapOf("errors" to listOf(mapOf("pointer" to it, "code" to "INVALID_VALUE"))) }.orEmpty(),
    )
