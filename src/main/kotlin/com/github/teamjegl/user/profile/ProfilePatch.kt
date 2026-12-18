package com.github.teamjegl.user.profile

import org.springframework.http.HttpStatus
import tools.jackson.databind.JsonNode
import java.util.UUID

internal sealed interface RepresentativeBadgePatch {
    data object Unchanged : RepresentativeBadgePatch

    data object Clear : RepresentativeBadgePatch

    data class Equip(
        val candidateId: UUID,
    ) : RepresentativeBadgePatch
}

internal data class AppliedProfilePatch(
    val profile: Profile,
    val representativeBadge: RepresentativeBadgePatch,
)

internal object ProfilePatch {
    private const val BIO_LIMIT = 1000
    private const val TIME_ZONE_LIMIT = 64
    private val fields = setOf("nickname", "bio", "preferences", "representativeBadgeId")
    private val preferenceFields = setOf("locale", "timeZone", "appearanceMode")

    fun apply(
        current: Profile,
        body: JsonNode,
    ): AppliedProfilePatch {
        if (!body.isObject || body.isEmpty || body.propertyNames().any { it !in fields }) invalid()
        val nickname = body.get("nickname")?.let { nickname(current.nickname, it) }
        val bio = body.get("bio")
        val preferences = body.get("preferences")?.let { preferences(current.preferences, it) }
        val representativeBadge = representativeBadge(body.get("representativeBadgeId"))
        val updated =
            current.copy(
                nickname = nickname ?: current.nickname,
                bio =
                    if (bio == null) {
                        current.bio
                    } else if (bio.isNull) {
                        null
                    } else {
                        text(bio, BIO_LIMIT)
                    },
                preferences = preferences ?: current.preferences,
            )
        return AppliedProfilePatch(updated, representativeBadge)
    }

    private fun nickname(
        current: String,
        node: JsonNode,
    ): String {
        if (!node.isString) invalid("/nickname")
        val value = node.asString("")
        // Retained legacy nicknames can predate the current format rules.
        if (value != current && !nicknamePattern.matches(value)) invalid("/nickname")
        return value
    }

    private fun representativeBadge(node: JsonNode?): RepresentativeBadgePatch =
        when {
            node == null -> {
                RepresentativeBadgePatch.Unchanged
            }

            node.isNull -> {
                RepresentativeBadgePatch.Clear
            }

            node.isString && uuid7.matches(node.asString("")) -> {
                RepresentativeBadgePatch.Equip(UUID.fromString(node.asString("")))
            }

            else -> {
                invalid()
            }
        }

    private fun preferences(
        current: Preferences,
        node: JsonNode,
    ): Preferences {
        if (!node.isObject || node.propertyNames().any { it !in preferenceFields }) invalid()
        val locale = node.get("locale")?.let { text(it, TIME_ZONE_LIMIT) } ?: current.locale
        val zone = node.get("timeZone")?.let { text(it, TIME_ZONE_LIMIT) } ?: current.timeZone
        val mode = node.get("appearanceMode")?.let(::appearanceMode) ?: current.appearanceMode
        if (!localePattern.matches(locale) || zone !in timeZones) invalid()
        return Preferences(locale, zone, mode)
    }

    private fun appearanceMode(node: JsonNode): AppearanceMode {
        val value = node.takeIf { it.isString }?.asString("") ?: invalid("/preferences/appearanceMode")
        return AppearanceMode.entries.find { it.name == value } ?: invalid("/preferences/appearanceMode")
    }

    private fun text(
        node: JsonNode,
        limit: Int,
    ): String {
        if (!node.isString) invalid()
        return node.asString("").also {
            if (it.codePointCount(0, it.length) > limit || '\u0000' in it) invalid()
        }
    }

    private fun invalid(): Nothing = throw ProfileProblem(HttpStatus.BAD_REQUEST, "VALIDATION_FAILED")
}
