package com.github.teamjegl.user.profile

import org.springframework.jdbc.core.simple.JdbcClient
import org.springframework.stereotype.Component
import org.springframework.stereotype.Service
import org.springframework.transaction.annotation.Transactional
import tools.jackson.core.JacksonException
import tools.jackson.databind.JsonNode
import tools.jackson.databind.json.JsonMapper
import java.sql.ResultSet
import java.time.Instant
import java.time.OffsetDateTime
import java.time.ZoneOffset
import java.util.UUID

private const val TITLE_AWARD_GRANTED = "title.award.granted.v1"
private const val TITLE_SERVICE_SOURCE = "/reward-service"
private const val TITLE_AWARD_SCHEMA = "urn:team-jegl:contracts:reward-service:event:$TITLE_AWARD_GRANTED"

internal class InvalidTitleAwardEvent(
    message: String = "Invalid title award event",
) : RuntimeException(message)

enum class TitleOwnershipStatus {
    ACTIVE,
    REVOKED,
    EXPIRED,
    INACTIVE,
}

data class TitleAwardGrant(
    val eventId: UUID,
    val awardId: UUID,
    val titleId: UUID,
    val userId: UUID,
    val version: Long,
    val grantedAt: Instant,
)

data class OwnedTitleAward(
    val awardId: UUID,
    val titleId: UUID,
    val userId: UUID,
    val status: TitleOwnershipStatus,
)

/**
 * Validates and applies Draft `title.award.granted.v1` events into the local ownership Read Model.
 * Intentionally not bound to a live `@KafkaListener` while the shared CloudEvents envelope and
 * `title.award.events` topic registration remain disabled.
 */
@Component
class TitleAwardEventHandler(
    private val json: JsonMapper,
    private val ownership: TitleOwnership,
) {
    fun handle(
        key: String?,
        body: String,
    ): Boolean {
        val event = parseEvent(body)
        if (event.path("type").asString("") != TITLE_AWARD_GRANTED) return false
        val grant = parseGrant(event, key)
        return ownership.recordGrant(grant)
    }

    private fun parseEvent(body: String): JsonNode {
        val event =
            try {
                json.readTree(body)
            } catch (_: JacksonException) {
                invalidTitleEvent("Invalid title award JSON")
            }
        if (!event.isObject || !event.path("type").isString) invalidTitleEvent("Invalid title award event")
        return event
    }

    private fun parseGrant(
        event: JsonNode,
        key: String?,
    ): TitleAwardGrant {
        val data = event.path("data")
        if (!data.isObject) invalidTitleEvent("Missing title award data")
        val eventId = requireUuid7(event.path("id"), "id")
        val awardId = requireUuid7(data.path("awardId"), "awardId")
        val titleId = requireUuid7(data.path("titleId"), "titleId")
        val userId = requireUuid7(data.path("userId"), "userId")
        validateEnvelope(event, awardId.toString(), key)
        val version = parseVersion(data.path("version"))
        val grantedAt = parseInstant(data.path("grantedAt"))
        return TitleAwardGrant(
            eventId = eventId,
            awardId = awardId,
            titleId = titleId,
            userId = userId,
            version = version,
            grantedAt = grantedAt,
        )
    }

    private fun validateEnvelope(
        event: JsonNode,
        awardId: String,
        key: String?,
    ) {
        val valid =
            key == awardId &&
                event.path("partitionkey").asString("") == awardId &&
                event.path("subject").asString("") == "title-award/$awardId" &&
                event.path("source").asString("") == TITLE_SERVICE_SOURCE &&
                event.path("specversion").asString("") == "1.0" &&
                event.path("datacontenttype").asString("") == "application/json" &&
                event.path("dataschema").asString("") == TITLE_AWARD_SCHEMA &&
                isValidTitleInstant(event.path("time"))
        if (!valid) invalidTitleEvent("Invalid title award envelope")
    }

    private fun parseVersion(node: JsonNode): Long {
        if (!node.isIntegralNumber || !node.canConvertToLong() || node.asLong() != 1L) {
            invalidTitleEvent("Invalid version")
        }
        return node.asLong()
    }

    private fun requireUuid7(
        node: JsonNode,
        field: String,
    ): UUID {
        val text = node.takeIf { it.isString }?.asString("") ?: invalidTitleEvent("Invalid $field")
        if (!uuid7.matches(text)) invalidTitleEvent("Invalid $field")
        return UUID.fromString(text)
    }

    private fun parseInstant(node: JsonNode): Instant =
        node
            .takeIf(::isValidTitleInstant)
            ?.let { Instant.parse(it.asString("")) }
            ?: invalidTitleEvent("Invalid timestamp")
}

private fun isValidTitleInstant(node: JsonNode): Boolean =
    node.isString && node.asString("").endsWith('Z') && runCatching { Instant.parse(node.asString("")) }.isSuccess

private fun invalidTitleEvent(message: String): Nothing = throw InvalidTitleAwardEvent(message)

@Service
class TitleOwnership(
    private val jdbc: JdbcClient,
    private val outbox: ProfileOutbox,
) {
    @Transactional
    fun recordGrant(grant: TitleAwardGrant): Boolean {
        val inboxInserted =
            jdbc
                .sql("insert into profile_title_inbox(event_id) values (:id) on conflict do nothing")
                .param("id", grant.eventId)
                .update()
        if (inboxInserted == 0) return false

        val inserted =
            jdbc
                .sql(
                    """
                    insert into profile_title_ownership(
                        award_id, title_id, user_id, event_version, status, granted_at
                    )
                    values (
                        :awardId, :titleId, :userId, :version, 'ACTIVE', :grantedAt
                    )
                    on conflict (award_id) do nothing
                    """.trimIndent(),
                ).param("awardId", grant.awardId)
                .param("titleId", grant.titleId)
                .param("userId", grant.userId)
                .param("version", grant.version)
                .param("grantedAt", OffsetDateTime.ofInstant(grant.grantedAt, ZoneOffset.UTC))
                .update()
        if (inserted == 1) {
            jdbc
                .sql("update profile set revision = revision + 1 where user_id = :userId")
                .param("userId", grant.userId)
                .update()
        }
        return inserted == 1
    }

    fun findActiveAward(
        userId: UUID,
        awardId: UUID,
    ): OwnedTitleAward? =
        jdbc
            .sql(
                """
                select award_id, title_id, user_id, status
                from profile_title_ownership
                where award_id = :awardId and user_id = :userId and status = 'ACTIVE'
                """.trimIndent(),
            ).param("awardId", awardId)
            .param("userId", userId)
            .query { row, _ -> row.toOwnedTitleAward() }
            .optional()
            .orElse(null)

    fun countActive(userId: UUID): Int =
        jdbc
            .sql("select count(*) from profile_title_ownership where user_id = :userId and status = 'ACTIVE'")
            .param("userId", userId)
            .query(Int::class.java)
            .single()

    /**
     * Internal U-04 deactivation hook for revoked/expired/inactive title awards.
     * Automatically unequips the title if currently equipped in any scope.
     */
    @Transactional
    fun deactivateAward(
        awardId: UUID,
        status: TitleOwnershipStatus,
    ): Boolean {
        require(status != TitleOwnershipStatus.ACTIVE) { "Deactivation status must not be ACTIVE" }
        val userId =
            jdbc
                .sql("select user_id from profile_title_ownership where award_id = :awardId")
                .param("awardId", awardId)
                .query(UUID::class.java)
                .optional()
                .orElse(null)
        if (userId == null) return false

        // Serialize with profile/equipment mutations using the same lock order (profile first).
        jdbc
            .sql("select user_id from profile where user_id = :userId for update")
            .param("userId", userId)
            .query(UUID::class.java)
            .optional()

        val deactivated =
            jdbc
                .sql(
                    """
                    update profile_title_ownership
                    set status = :status, status_updated_at = clock_timestamp()
                    where award_id = :awardId and status = 'ACTIVE'
                    """.trimIndent(),
                ).param("awardId", awardId)
                .param("status", status.name)
                .update()
        if (deactivated > 0) {
            val unequipped =
                jdbc
                    .sql(
                        """
                        update profile_equipment
                        set equipped_title_award_id = null,
                            equipped_title_id = null,
                            version = version + 1,
                            updated_at = clock_timestamp()
                        where equipped_title_award_id = :awardId
                        returning equipment_id
                        """.trimIndent(),
                    ).param("awardId", awardId)
                    .query { rs, _ -> rs.getObject(1, UUID::class.java) }
                    .list()
            if (unequipped.isNotEmpty()) {
                notifyUnequip(userId)
            } else {
                jdbc
                    .sql("update profile set revision = revision + 1 where user_id = :userId")
                    .param("userId", userId)
                    .update()
            }
        }
        return deactivated > 0
    }

    private fun notifyUnequip(userId: UUID) {
        val updatedAt =
            jdbc
                .sql(
                    """
                    update profile
                    set revision = revision + 1, updated_at = clock_timestamp()
                    where user_id = :userId
                    returning updated_at
                    """.trimIndent(),
                ).param("userId", userId)
                .query(OffsetDateTime::class.java)
                .optional()
                .orElse(null)
                ?.toInstant()
        if (updatedAt != null) outbox.updated(userId, updatedAt)
    }
}

private fun ResultSet.toOwnedTitleAward(): OwnedTitleAward =
    OwnedTitleAward(
        awardId = getObject("award_id", UUID::class.java),
        titleId = getObject("title_id", UUID::class.java),
        userId = getObject("user_id", UUID::class.java),
        status = TitleOwnershipStatus.valueOf(getString("status")),
    )
