package com.github.teamjegl.user.profile

import org.springframework.http.HttpStatus
import tools.jackson.databind.JsonNode
import java.time.Instant
import java.util.UUID

enum class Visibility {
    PUBLIC,
    FOLLOWERS,
    PRIVATE,
    ;

    fun visibleToOwnerOrPublic(owner: Boolean): Boolean = owner || this == PUBLIC
}

data class ProfileVisibility(
    val nickname: Visibility = Visibility.PUBLIC,
    val image: Visibility = Visibility.PUBLIC,
    val bio: Visibility = Visibility.PUBLIC,
    val level: Visibility = Visibility.PUBLIC,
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
    imageBaseUrl: String,
): Map<String, Any?> =
    buildMap {
        val owner = userId == viewer
        put("userId", userId)
        if (visibility.nickname.visibleToOwnerOrPublic(owner)) put("nickname", nickname)
        if (visibility.image.visibleToOwnerOrPublic(owner)) put("imageUrl", imageUrl?.let { imageBaseUrl + it })
        if (visibility.bio.visibleToOwnerOrPublic(owner)) put("bio", bio)
        if (visibility.level.visibleToOwnerOrPublic(owner)) put("level", growth.level)
    }

internal object PrivacyPatch {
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
        if (!fields.isObject || fields.isEmpty ||
            fields.propertyNames().any { it !in setOf("nickname", "image", "bio", "level") }
        ) {
            invalid("/fields")
        }
        return ProfileVisibility(
            field(fields, "nickname", current.nickname),
            field(fields, "image", current.image),
            field(fields, "bio", current.bio),
            field(fields, "level", current.level),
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
internal val nicknameQueryPattern = Regex("[가-힣A-Za-z0-9_]{1,20}")

internal fun invalid(pointer: String? = null): Nothing =
    throw ProfileProblem(
        HttpStatus.BAD_REQUEST,
        "VALIDATION_FAILED",
        pointer?.let { mapOf("errors" to listOf(mapOf("pointer" to it, "code" to "INVALID_VALUE"))) }.orEmpty(),
    )
