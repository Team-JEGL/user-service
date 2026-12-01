package com.github.teamjegl.user.profile

import org.springframework.http.HttpStatus
import tools.jackson.databind.JsonNode

internal object ProfilePatch {
    private const val BIO_LIMIT = 1000
    private const val TIME_ZONE_LIMIT = 64
    private val fields = setOf("nickname", "bio", "preferences", "representativeBadgeId")
    private val preferenceFields = setOf("locale", "timeZone")

    fun apply(
        current: Profile,
        body: JsonNode,
    ): Profile {
        if (!body.isObject || body.isEmpty || body.propertyNames().any { it !in fields }) invalid()
        val nickname = body.get("nickname")?.let(::nickname)
        val bio = body.get("bio")
        val preferences = body.get("preferences")?.let { preferences(current.preferences, it) }
        body.get("representativeBadgeId")?.let(::validateBadge)
        return current.copy(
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
    }

    private fun nickname(node: JsonNode): String =
        node.asString("").takeIf { node.isString && nicknamePattern.matches(it) } ?: invalid("/nickname")

    private fun validateBadge(node: JsonNode) {
        if (node.isNull) return
        if (!node.isString || !uuid7.matches(node.asString(""))) invalid()
        throw ProfileProblem(HttpStatus.CONFLICT, "USER_REPRESENTATIVE_BADGE_NOT_OWNED")
    }

    private fun preferences(
        current: Preferences,
        node: JsonNode,
    ): Preferences {
        if (!node.isObject || node.propertyNames().any { it !in preferenceFields }) invalid()
        val locale = node.get("locale")?.let { text(it, TIME_ZONE_LIMIT) } ?: current.locale
        val zone = node.get("timeZone")?.let { text(it, TIME_ZONE_LIMIT) } ?: current.timeZone
        if (!localePattern.matches(locale) || zone !in timeZones) invalid()
        return Preferences(locale, zone)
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
