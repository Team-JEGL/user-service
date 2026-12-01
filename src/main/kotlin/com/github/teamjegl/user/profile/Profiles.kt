package com.github.teamjegl.user.profile

import com.fasterxml.jackson.annotation.JsonIgnore
import org.springframework.beans.factory.annotation.Value
import org.springframework.http.HttpStatus
import org.springframework.jdbc.core.simple.JdbcClient
import org.springframework.stereotype.Service
import org.springframework.transaction.annotation.Transactional
import tools.jackson.databind.JsonNode
import java.sql.ResultSet
import java.time.Instant
import java.time.OffsetDateTime
import java.time.ZoneId
import java.time.temporal.ChronoUnit
import java.util.UUID

data class Preferences(
    val locale: String,
    val timeZone: String,
)

data class Growth(
    val level: Int,
    val totalExperience: Long,
)

data class Profile(
    val userId: UUID,
    val nickname: String,
    val bio: String?,
    val preferences: Preferences,
    val growth: Growth,
    val createdAt: Instant,
    val updatedAt: Instant,
    @get:JsonIgnore val revision: Long,
    @get:JsonIgnore val imageId: UUID? = null,
    @get:JsonIgnore val visibility: ProfileVisibility = ProfileVisibility(),
    @get:JsonIgnore val searchable: Boolean = true,
    @get:JsonIgnore val privacyUpdatedAt: Instant = createdAt,
    @get:JsonIgnore val nicknameChangedAt: Instant? = null,
) {
    val imageUrl: String? get() = imageId?.let { PROFILE_IMAGE.replace("{userId}", userId.toString()) }
    val representativeBadgeId: UUID? get() = null
    val badgeCount: Int get() = 0
    val challengeCompletionCount: Int get() = 0

    fun privacy(): ProfilePrivacy = ProfilePrivacy(visibility, searchable, privacyUpdatedAt)

    fun etag(): String = "\"$userId-$revision\""
}

internal val localePattern = Regex("[a-z]{2,3}(-[A-Z]{2})?")
internal val timeZones = ZoneId.getAvailableZoneIds()

@Service
class Profiles(
    private val jdbc: JdbcClient,
    private val outbox: ProfileOutbox,
    @Value("\${user.profile.initial-nickname-prefix}") private val nicknamePrefix: String,
    @Value("\${user.profile.initial-locale}") private val locale: String,
    @Value("\${user.profile.initial-time-zone}") private val timeZone: String,
    @Value("\${user.profile.initial-level}") private val initialLevel: Int,
) {
    init {
        val prefixLength = nicknamePrefix.codePointCount(0, nicknamePrefix.length)
        require(prefixLength <= MAX_PREFIX_LENGTH && '\u0000' !in nicknamePrefix)
        require(localePattern.matches(locale) && timeZone in timeZones && initialLevel >= 0)
    }

    @Transactional
    fun create(
        eventId: UUID,
        userId: UUID,
        correlationId: String? = null,
    ) {
        val inserted =
            jdbc
                .sql("insert into profile_inbox(event_id) values (:id) on conflict do nothing")
                .param("id", eventId)
                .update()
        if (inserted == 0) return
        // Serialize activation and reward projection for this user.
        jdbc
            .sql("insert into profile_growth(user_id, total_experience) values (:id, 0) on conflict do nothing")
            .param("id", userId)
            .update()
        val growth =
            jdbc
                .sql("select level, total_experience from profile_growth where user_id = :id for update")
                .param("id", userId)
                .query { row, _ ->
                    Growth(row.getObject("level", Int::class.javaObjectType) ?: initialLevel, row.getLong(2))
                }.single()
        val created =
            jdbc
                .sql(
                    """
                    insert into profile(user_id, nickname, locale, time_zone, level, total_experience, created_at, updated_at)
                    values (:id, :nickname, :locale, :zone, :level, :experience, current_timestamp, current_timestamp)
                    on conflict (user_id) do nothing
                    """.trimIndent(),
                ).param("id", userId)
                .param("nickname", "$nicknamePrefix$userId")
                .param("locale", locale)
                .param("zone", timeZone)
                .param("level", growth.level)
                .param("experience", growth.totalExperience)
                .update()
        if (created == 1) outbox.created(get(userId), eventId, correlationId)
    }

    fun get(userId: UUID): Profile = load(userId, "")

    @Transactional
    fun patch(
        userId: UUID,
        ifMatch: String?,
        body: JsonNode,
    ): Profile {
        val current = load(userId, " for update")
        requireMatch(ifMatch, current.etag())
        val updated = ProfilePatch.apply(current, body)
        val nicknameChanged = current.nickname != updated.nickname
        if (nicknameChanged) checkNicknameCooldown(current.nicknameChangedAt)
        if (current == updated) return current
        jdbc
            .sql(
                """
                update profile set nickname = :nickname, bio = :bio, locale = :locale, time_zone = :zone,
                    nickname_changed_at = case when :nicknameChanged then clock_timestamp() else nickname_changed_at end,
                    revision = revision + 1, updated_at = clock_timestamp()
                where user_id = :id
                """.trimIndent(),
            ).param("id", userId)
            .param("nickname", updated.nickname)
            .param("nicknameChanged", nicknameChanged)
            .param("bio", updated.bio)
            .param("locale", updated.preferences.locale)
            .param("zone", updated.preferences.timeZone)
            .update()
        return get(userId).also(outbox::updated)
    }

    @Transactional
    fun setImage(
        userId: UUID,
        imageId: UUID,
    ) {
        val updated =
            jdbc
                .sql(
                    """
                    update profile set image_id = :imageId, revision = revision + 1, updated_at = clock_timestamp()
                    where user_id = :userId
                    """.trimIndent(),
                ).param("userId", userId)
                .param("imageId", imageId)
                .update()
        if (updated == 0) throw ProfileProblem(HttpStatus.NOT_FOUND, "USER_PROFILE_NOT_FOUND")
        outbox.updated(get(userId))
    }

    private fun load(
        userId: UUID,
        lock: String,
    ): Profile =
        jdbc
            .sql("select * from profile where user_id = :id$lock")
            .param("id", userId)
            .query { row, _ -> row.toProfile() }
            .optional()
            .orElseThrow { ProfileProblem(HttpStatus.NOT_FOUND, "USER_PROFILE_NOT_FOUND") }

    @Transactional
    fun patchPrivacy(
        userId: UUID,
        ifMatch: String?,
        body: JsonNode,
    ): Profile {
        val current = load(userId, " for update")
        requireMatch(ifMatch, current.etag())
        val privacy = PrivacyPatch.apply(current.privacy(), body)
        if (privacy == current.privacy()) return current
        jdbc
            .sql(
                """
                update profile set nickname_visibility = :nickname, image_visibility = :image,
                    bio_visibility = :bio, level_visibility = :level, searchable = :searchable,
                    revision = revision + 1, privacy_updated_at = statement_timestamp(), updated_at = statement_timestamp()
                where user_id = :id
                """.trimIndent(),
            ).param("id", userId)
            .param("nickname", privacy.fields.nickname.name)
            .param("image", privacy.fields.image.name)
            .param("bio", privacy.fields.bio.name)
            .param("level", privacy.fields.level.name)
            .param("searchable", privacy.searchable)
            .update()
        return get(userId).also(outbox::updated)
    }

    private fun requireMatch(
        ifMatch: String?,
        etag: String,
    ) {
        if (ifMatch != null && ifMatch.split(',').none { it.trim() in setOf("*", etag) }) {
            throw ProfileProblem(HttpStatus.PRECONDITION_FAILED, "PRECONDITION_FAILED")
        }
    }

    private fun checkNicknameCooldown(changedAt: Instant?) {
        val availableAt = changedAt?.plus(NICKNAME_COOLDOWN_DAYS, ChronoUnit.DAYS) ?: return
        val now =
            jdbc
                .sql("select clock_timestamp()")
                .query(OffsetDateTime::class.java)
                .single()
                .toInstant()
        if (now.isBefore(availableAt)) {
            throw ProfileProblem(
                HttpStatus.CONFLICT,
                "USER_NICKNAME_CHANGE_TOO_SOON",
                mapOf("nicknameChangeAvailableAt" to availableAt.toString()),
            )
        }
    }

    private companion object {
        const val MAX_PREFIX_LENGTH = 28
        const val NICKNAME_COOLDOWN_DAYS = 30L
    }
}

internal fun ResultSet.toProfile(): Profile {
    val createdAt = requireNotNull(instant("created_at"))
    return Profile(
        getObject("user_id", UUID::class.java),
        getString("nickname"),
        getString("bio"),
        Preferences(getString("locale"), getString("time_zone")),
        Growth(getInt("level"), getLong("total_experience")),
        createdAt,
        requireNotNull(instant("updated_at")),
        getLong("revision"),
        getObject("image_id", UUID::class.java),
        ProfileVisibility(
            Visibility.valueOf(getString("nickname_visibility")),
            Visibility.valueOf(getString("image_visibility")),
            Visibility.valueOf(getString("bio_visibility")),
            Visibility.valueOf(getString("level_visibility")),
        ),
        getBoolean("searchable"),
        instant("privacy_updated_at") ?: createdAt,
        instant("nickname_changed_at"),
    )
}

private fun ResultSet.instant(column: String): Instant? = getObject(column, OffsetDateTime::class.java)?.toInstant()
