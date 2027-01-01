package com.github.teamjegl.user.profile

import org.springframework.beans.factory.annotation.Value
import org.springframework.http.HttpStatus
import org.springframework.jdbc.core.simple.JdbcClient
import org.springframework.stereotype.Service
import org.springframework.transaction.annotation.Isolation
import org.springframework.transaction.annotation.Transactional
import tools.jackson.databind.JsonNode
import java.time.Instant
import java.util.UUID

data class AiProfileUpsertCommand(
    val approvedConfigVersion: Long,
    val nickname: String,
    val bio: String?,
    val preferences: Preferences,
    val searchable: Boolean,
    val actorTags: List<ActorTag> = emptyList(),
)

data class AiProfileUpsertResult(
    val profile: Profile,
    val created: Boolean,
)

data class AiProfileResponse(
    val userId: UUID,
    val actorKind: ActorKind,
    val actorTags: List<ActorTag>,
    val ready: Boolean,
    val approvedConfigVersion: Long,
    val nickname: String,
    val bio: String?,
    val imageUrl: String?,
    val preferences: Preferences,
    val growth: Growth,
    val representativeBadgeId: UUID?,
    val equipment: ProfileEquipment,
    val appearance: ProfileAppearance,
    val badgeCount: Int,
    val challengeCompletionCount: Int,
    val searchable: Boolean,
    val createdAt: Instant,
    val updatedAt: Instant,
)

internal fun Profile.toAiProfileResponse(): AiProfileResponse =
    AiProfileResponse(
        userId = userId,
        actorKind = actorKind,
        actorTags = actorTags,
        ready = true,
        approvedConfigVersion = requireNotNull(aiConfigVersion),
        nickname = nickname,
        bio = bio,
        imageUrl = imageUrl,
        preferences = preferences,
        growth = growth,
        representativeBadgeId = representativeBadgeId,
        equipment = equipment,
        appearance = appearance,
        badgeCount = badgeCount,
        challengeCompletionCount = challengeCompletionCount,
        searchable = searchable,
        createdAt = createdAt,
        updatedAt = updatedAt,
    )

internal object AiProfileUpsertParser {
    private const val BIO_LIMIT = 1000
    private const val PREFERENCE_TEXT_LIMIT = 64
    private val fields = setOf("approvedConfigVersion", "nickname", "bio", "preferences", "searchable", "actorTags")
    private val preferenceFields = setOf("locale", "timeZone", "appearanceMode")

    fun parse(
        body: JsonNode,
        defaultLocale: String,
        defaultTimeZone: String,
    ): AiProfileUpsertCommand {
        if (!body.isObject || body.isEmpty || body.propertyNames().any { it !in fields }) invalid()
        val version = parseApprovedConfigVersion(body.get("approvedConfigVersion"))
        val nickname = parseNickname(body.get("nickname"))
        val bio = parseBio(body.get("bio"))
        val preferences = parsePreferences(body.get("preferences"), defaultLocale, defaultTimeZone)
        val searchable = parseSearchable(body.get("searchable"))
        val actorTags = parseActorTags(body.get("actorTags"))
        return AiProfileUpsertCommand(
            approvedConfigVersion = version,
            nickname = nickname,
            bio = bio,
            preferences = preferences,
            searchable = searchable,
            actorTags = actorTags,
        )
    }

    private fun parseApprovedConfigVersion(node: JsonNode?): Long {
        if (node == null || !node.isIntegralNumber || !node.canConvertToLong()) {
            invalid("/approvedConfigVersion")
        }
        val value = node.asLong()
        if (value < 1L) invalid("/approvedConfigVersion")
        return value
    }

    private fun parseNickname(node: JsonNode?): String =
        node
            ?.takeIf { it.isString }
            ?.asString("")
            ?.takeIf(legacyCompatibleNicknamePattern::matches)
            ?: invalid("/nickname")

    private fun parseBio(node: JsonNode?): String? =
        when {
            node == null || node.isNull -> null
            node.isString -> validatedText(node.asString(""), BIO_LIMIT, "/bio")
            else -> invalid("/bio")
        }

    private fun parsePreferences(
        node: JsonNode?,
        defaultLocale: String,
        defaultTimeZone: String,
    ): Preferences {
        if (node == null) return Preferences(defaultLocale, defaultTimeZone, AppearanceMode.SYSTEM)
        if (!node.isObject || node.propertyNames().any { it !in preferenceFields }) invalid("/preferences")
        val locale = parseLocale(node.get("locale"), defaultLocale)
        val zone = parseTimeZone(node.get("timeZone"), defaultTimeZone)
        val mode = parseAppearanceMode(node.get("appearanceMode"))
        return Preferences(locale, zone, mode)
    }

    private fun parseLocale(
        node: JsonNode?,
        defaultLocale: String,
    ): String {
        if (node == null) return defaultLocale
        val value = node.takeIf { it.isString }?.asString("") ?: invalid("/preferences/locale")
        return validatedText(value, PREFERENCE_TEXT_LIMIT, "/preferences/locale")
            .takeIf(localePattern::matches) ?: invalid("/preferences/locale")
    }

    private fun parseTimeZone(
        node: JsonNode?,
        defaultTimeZone: String,
    ): String {
        if (node == null) return defaultTimeZone
        val value = node.takeIf { it.isString }?.asString("") ?: invalid("/preferences/timeZone")
        return validatedText(value, PREFERENCE_TEXT_LIMIT, "/preferences/timeZone")
            .takeIf { it in timeZones } ?: invalid("/preferences/timeZone")
    }

    private fun parseAppearanceMode(node: JsonNode?): AppearanceMode {
        if (node == null) return AppearanceMode.SYSTEM
        val value = node.takeIf { it.isString }?.asString("") ?: invalid("/preferences/appearanceMode")
        return AppearanceMode.entries.find { it.name == value } ?: invalid("/preferences/appearanceMode")
    }

    private fun parseSearchable(node: JsonNode?): Boolean =
        when {
            node == null -> true
            node.isBoolean -> node.asBoolean()
            else -> invalid("/searchable")
        }

    private fun validatedText(
        value: String,
        limit: Int,
        pointer: String,
    ): String {
        if (value.codePointCount(0, value.length) > limit || '\u0000' in value) invalid(pointer)
        return value
    }
}

private fun parseActorTags(node: JsonNode?): List<ActorTag> {
    if (node == null) return emptyList()
    if (!node.isArray) invalid("/actorTags")
    val seen = linkedSetOf<ActorTag>()
    node.forEachIndexed { index, element ->
        val value = element.takeIf { it.isString }?.asString("") ?: invalid("/actorTags/$index")
        val tag = ActorTag.entries.find { it.name == value } ?: invalid("/actorTags/$index")
        if (!seen.add(tag)) invalid("/actorTags/$index")
    }
    return seen.sortedBy { it.ordinal }
}

@Service
class AiProfiles(
    private val jdbc: JdbcClient,
    private val outbox: ProfileOutbox,
    private val equipmentStore: ProfileEquipmentStore,
    @Value("\${user.profile.initial-locale}") private val defaultLocale: String,
    @Value("\${user.profile.initial-time-zone}") private val defaultTimeZone: String,
    @Value("\${user.profile.initial-level}") private val initialLevel: Int,
) {
    init {
        require(localePattern.matches(defaultLocale) && defaultTimeZone in timeZones && initialLevel >= 0)
    }

    @Transactional(readOnly = true, isolation = Isolation.REPEATABLE_READ)
    fun get(userId: UUID): Profile =
        loadProfile(userId, aiOnly = true, lock = "")
            ?: throw ProfileProblem(HttpStatus.NOT_FOUND, "USER_PROFILE_NOT_FOUND")

    @Transactional
    fun upsert(
        userId: UUID,
        ifMatch: String?,
        correlationId: String?,
        body: JsonNode,
    ): AiProfileUpsertResult {
        val command = AiProfileUpsertParser.parse(body, defaultLocale, defaultTimeZone)
        return upsert(userId, command, ifMatch, correlationId)
    }

    @Transactional
    fun upsert(
        userId: UUID,
        command: AiProfileUpsertCommand,
        ifMatch: String? = null,
        correlationId: String? = null,
    ): AiProfileUpsertResult {
        val growth = lockGrowth(userId)
        val existing = loadProfile(userId, aiOnly = false, lock = " for update")
        return if (existing == null) {
            createAiProfile(userId, growth, command, ifMatch, correlationId)
        } else {
            updateAiProfile(existing, command, ifMatch)
        }
    }

    private fun createAiProfile(
        userId: UUID,
        growth: Growth,
        command: AiProfileUpsertCommand,
        ifMatch: String?,
        correlationId: String?,
    ): AiProfileUpsertResult {
        if (ifMatch != null) throw ProfileProblem(HttpStatus.PRECONDITION_FAILED, "PRECONDITION_FAILED")
        jdbc
            .sql(
                """
                insert into profile(
                    user_id, nickname, bio, locale, time_zone, appearance_mode,
                    level, total_experience, searchable, actor_kind, actor_tags, ai_config_version,
                    created_at, updated_at
                )
                values (
                    :id, :nickname, :bio, :locale, :zone, :appearanceMode,
                    :level, :experience, :searchable, 'AI',
                    coalesce(string_to_array(nullif(:actorTags, ''), ','), '{}'::text[]),
                    :configVersion,
                    clock_timestamp(), clock_timestamp()
                )
                """.trimIndent(),
            ).param("id", userId)
            .param("nickname", command.nickname)
            .param("bio", command.bio)
            .param("locale", command.preferences.locale)
            .param("zone", command.preferences.timeZone)
            .param("appearanceMode", command.preferences.appearanceMode.name)
            .param("level", growth.level)
            .param("experience", growth.totalExperience)
            .param("searchable", command.searchable)
            .param("actorTags", command.actorTags.joinToString(",") { it.name })
            .param("configVersion", command.approvedConfigVersion)
            .update()
        val created = requireNotNull(loadProfile(userId, aiOnly = true, lock = ""))
        outbox.created(created, null, correlationId)
        return AiProfileUpsertResult(created, created = true)
    }

    private fun updateAiProfile(
        current: Profile,
        command: AiProfileUpsertCommand,
        ifMatch: String?,
    ): AiProfileUpsertResult {
        if (current.actorKind != ActorKind.AI) {
            throw ProfileProblem(HttpStatus.CONFLICT, "USER_ACTOR_KIND_CONFLICT")
        }
        requireMatch(ifMatch, current.etag())
        val currentVersion = requireNotNull(current.aiConfigVersion)
        return when {
            command.approvedConfigVersion < currentVersion -> {
                versionConflict("USER_AI_CONFIG_VERSION_STALE", currentVersion)
            }

            command.approvedConfigVersion == currentVersion -> {
                if (!matchesState(current, command)) {
                    versionConflict("USER_AI_CONFIG_VERSION_CONFLICT", currentVersion)
                }
                AiProfileUpsertResult(current, created = false)
            }

            else -> {
                applyApprovedUpgrade(current, command)
            }
        }
    }

    private fun versionConflict(
        code: String,
        currentVersion: Long,
    ): Nothing =
        throw ProfileProblem(
            HttpStatus.CONFLICT,
            code,
            mapOf("currentApprovedConfigVersion" to currentVersion),
        )

    private fun applyApprovedUpgrade(
        current: Profile,
        command: AiProfileUpsertCommand,
    ): AiProfileUpsertResult {
        val nicknameChanged = current.nickname != command.nickname
        jdbc
            .sql(
                """
                update profile
                set nickname = :nickname,
                    bio = :bio,
                    locale = :locale,
                    time_zone = :zone,
                    appearance_mode = :appearanceMode,
                    searchable = :searchable,
                    actor_tags = coalesce(string_to_array(nullif(:actorTags, ''), ','), '{}'::text[]),
                    ai_config_version = :configVersion,
                    nickname_changed_at = case when :nicknameChanged then clock_timestamp() else nickname_changed_at end,
                    revision = revision + 1,
                    updated_at = clock_timestamp()
                where user_id = :id and actor_kind = 'AI'
                """.trimIndent(),
            ).param("id", current.userId)
            .param("nickname", command.nickname)
            .param("bio", command.bio)
            .param("locale", command.preferences.locale)
            .param("zone", command.preferences.timeZone)
            .param("appearanceMode", command.preferences.appearanceMode.name)
            .param("searchable", command.searchable)
            .param("actorTags", command.actorTags.joinToString(",") { it.name })
            .param("configVersion", command.approvedConfigVersion)
            .param("nicknameChanged", nicknameChanged)
            .update()
        val updated = requireNotNull(loadProfile(current.userId, aiOnly = true, lock = ""))
        outbox.updated(updated)
        return AiProfileUpsertResult(updated, created = false)
    }

    private fun matchesState(
        current: Profile,
        command: AiProfileUpsertCommand,
    ): Boolean =
        current.nickname == command.nickname &&
            current.bio == command.bio &&
            current.preferences == command.preferences &&
            current.searchable == command.searchable &&
            current.actorTags == command.actorTags

    private fun lockGrowth(userId: UUID): Growth {
        jdbc
            .sql("insert into profile_growth(user_id, total_experience) values (:id, 0) on conflict do nothing")
            .param("id", userId)
            .update()
        return jdbc
            .sql("select level, total_experience from profile_growth where user_id = :id for update")
            .param("id", userId)
            .query { row, _ ->
                Growth(row.getObject("level", Int::class.javaObjectType) ?: initialLevel, row.getLong(2))
            }.single()
    }

    private fun loadProfile(
        userId: UUID,
        aiOnly: Boolean,
        lock: String,
    ): Profile? {
        val filter = if (aiOnly) " and actor_kind = 'AI'" else ""
        return jdbc
            .sql("select * from profile where user_id = :id$filter$lock")
            .param("id", userId)
            .query { row, _ -> row.toProfile() }
            .optional()
            .map { profile ->
                profile.copy(
                    equipment = equipmentStore.load(profile.userId),
                    badgeCount = equipmentStore.activeBadgeCount(profile.userId),
                )
            }.orElse(null)
    }
}
