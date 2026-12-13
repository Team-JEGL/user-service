package com.github.teamjegl.user.profile

import org.springframework.jdbc.core.simple.JdbcClient
import org.springframework.kafka.annotation.KafkaListener
import org.springframework.kafka.support.KafkaHeaders
import org.springframework.messaging.handler.annotation.Header
import org.springframework.stereotype.Component
import org.springframework.stereotype.Service
import org.springframework.transaction.annotation.Transactional
import tools.jackson.core.JacksonException
import tools.jackson.databind.JsonNode
import tools.jackson.databind.json.JsonMapper
import java.sql.ResultSet
import java.sql.Types
import java.time.Instant
import java.time.OffsetDateTime
import java.time.ZoneOffset
import java.util.UUID

internal const val BADGE_AWARD_TOPIC = "badge.award.events"
private const val BADGE_AWARD_GRANTED = "badge.award.granted.v1"
private const val BADGE_SERVICE_SOURCE = "/badge-service"
private const val BADGE_AWARD_SCHEMA = "urn:team-jegl:contracts:badge-service:event:$BADGE_AWARD_GRANTED"
private const val MAX_TIER_LENGTH = 64
private val tierPattern = Regex("^[a-z0-9]+(-[a-z0-9]+)*$")
private val allowedBadgeSourceTypes = setOf("CHALLENGE_COMPLETION", "LEVEL_INCREASE", "ADMIN_GRANT")

internal class InvalidBadgeAwardEvent(
    message: String = "Invalid badge award event",
) : RuntimeException(message)

enum class BadgeOwnershipVisibility {
    PUBLIC,
    HIDDEN,
}

enum class BadgeOwnershipStatus {
    ACTIVE,
    REVOKED,
    EXPIRED,
    INACTIVE,
}

data class BadgeAwardGrant(
    val eventId: UUID,
    val awardId: UUID,
    val badgeId: UUID,
    val userId: UUID,
    val tier: String?,
    val visibility: BadgeOwnershipVisibility,
    val awardSequence: Int,
    val sourceType: String,
    val sourceId: UUID,
    val grantedAt: Instant,
)

data class OwnedBadgeAward(
    val awardId: UUID,
    val badgeId: UUID,
    val userId: UUID,
    val tier: String?,
    val visibility: BadgeOwnershipVisibility,
    val status: BadgeOwnershipStatus,
)

@Component
class BadgeAwardConsumer(
    private val json: JsonMapper,
    private val ownership: BadgeOwnership,
) {
    @KafkaListener(topics = [BADGE_AWARD_TOPIC], groupId = "user-service-badge")
    fun receive(
        @Header(name = KafkaHeaders.RECEIVED_KEY, required = false) key: String?,
        body: String,
    ) {
        val event = parseEvent(body)
        if (event.path("type").asString("") != BADGE_AWARD_GRANTED) return
        val grant = parseGrant(event, key)
        ownership.recordGrant(grant)
    }

    private fun parseEvent(body: String): JsonNode {
        val event =
            try {
                json.readTree(body)
            } catch (_: JacksonException) {
                invalidEvent("Invalid badge award JSON")
            }
        if (!event.isObject || !event.path("type").isString) invalidEvent("Invalid badge award event")
        return event
    }

    private fun parseGrant(
        event: JsonNode,
        key: String?,
    ): BadgeAwardGrant {
        val data = event.path("data")
        if (!data.isObject) invalidEvent("Missing badge award data")
        val eventId = requireUuid7(event.path("id"), "id")
        val awardId = requireUuid7(data.path("awardId"), "awardId")
        val badgeId = requireUuid7(data.path("badgeId"), "badgeId")
        val userId = requireUuid7(data.path("userId"), "userId")
        validateEnvelope(event, awardId.toString(), key)
        val tier = parseTier(data)
        val visibility = parseVisibility(data.path("badgeVisibility"))
        val sequence = parseSequence(data.path("awardSequence"))
        val (sourceType, sourceId) = parseSource(event, data.path("source"))
        val grantedAt = parseInstant(data.path("grantedAt"))
        return BadgeAwardGrant(
            eventId = eventId,
            awardId = awardId,
            badgeId = badgeId,
            userId = userId,
            tier = tier,
            visibility = visibility,
            awardSequence = sequence,
            sourceType = sourceType,
            sourceId = sourceId,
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
                event.path("subject").asString("") == "award/$awardId" &&
                event.path("source").asString("") == BADGE_SERVICE_SOURCE &&
                event.path("specversion").asString("") == "1.0" &&
                event.path("datacontenttype").asString("") == "application/json" &&
                event.path("dataschema").asString("") == BADGE_AWARD_SCHEMA &&
                isValidInstant(event.path("time"))
        if (!valid) invalidEvent("Invalid badge award envelope")
    }

    private fun parseTier(data: JsonNode): String? {
        if (!data.has("tier")) invalidEvent("Missing tier")
        val node = data.get("tier")
        return if (node.isNull) {
            null
        } else {
            val value = node.takeIf { it.isString }?.asString("") ?: invalidEvent("Invalid tier")
            if (value.length > MAX_TIER_LENGTH || !tierPattern.matches(value)) invalidEvent("Invalid tier")
            value
        }
    }

    private fun parseVisibility(node: JsonNode): BadgeOwnershipVisibility {
        val value = node.takeIf { it.isString }?.asString("") ?: invalidEvent("Invalid badgeVisibility")
        return BadgeOwnershipVisibility.entries.find { it.name == value } ?: invalidEvent("Invalid badgeVisibility")
    }

    private fun parseSequence(node: JsonNode): Int {
        if (!node.isIntegralNumber || !node.canConvertToInt() || node.asInt() < 1) {
            invalidEvent("Invalid awardSequence")
        }
        return node.asInt()
    }

    private fun parseSource(
        event: JsonNode,
        source: JsonNode,
    ): Pair<String, UUID> {
        if (!source.isObject) invalidEvent("Invalid source")
        val sourceType = source.path("type").takeIf { it.isString }?.asString("") ?: invalidEvent("Invalid source.type")
        if (sourceType !in allowedBadgeSourceTypes) invalidEvent("Unsupported source.type")
        val sourceId = requireUuid7(source.path("id"), "source.id")
        val causation = event.get("causationid")
        val causationPresent = causation != null && !causation.isNull
        if (sourceType != "ADMIN_GRANT" && !causationPresent) invalidEvent("Missing causationid")
        if (causationPresent) requireUuid7(causation, "causationid")
        return sourceType to sourceId
    }

    private fun requireUuid7(
        node: JsonNode,
        field: String,
    ): UUID {
        val text = node.takeIf { it.isString }?.asString("") ?: invalidEvent("Invalid $field")
        if (!uuid7.matches(text)) invalidEvent("Invalid $field")
        return UUID.fromString(text)
    }

    private fun parseInstant(node: JsonNode): Instant =
        node
            .takeIf(::isValidInstant)
            ?.let { Instant.parse(it.asString("")) }
            ?: invalidEvent("Invalid timestamp")
}

private fun isValidInstant(node: JsonNode): Boolean =
    node.isString && node.asString("").endsWith('Z') && runCatching { Instant.parse(node.asString("")) }.isSuccess

private fun invalidEvent(message: String): Nothing = throw InvalidBadgeAwardEvent(message)

@Service
class BadgeOwnership(
    private val jdbc: JdbcClient,
    private val outbox: ProfileOutbox,
) {
    @Transactional
    fun recordGrant(grant: BadgeAwardGrant): Boolean {
        val inboxInserted =
            jdbc
                .sql("insert into profile_badge_inbox(event_id) values (:id) on conflict do nothing")
                .param("id", grant.eventId)
                .update()
        if (inboxInserted == 0) return false

        val inserted =
            jdbc
                .sql(
                    """
                    insert into profile_badge_ownership(
                        award_id, badge_id, user_id, tier, badge_visibility,
                        award_sequence, source_type, source_id, status, granted_at
                    )
                    values (
                        :awardId, :badgeId, :userId, :tier, :visibility,
                        :sequence, :sourceType, :sourceId, 'ACTIVE', :grantedAt
                    )
                    on conflict (award_id) do nothing
                    """.trimIndent(),
                ).param("awardId", grant.awardId)
                .param("badgeId", grant.badgeId)
                .param("userId", grant.userId)
                .param("tier", grant.tier, Types.VARCHAR)
                .param("visibility", grant.visibility.name)
                .param("sequence", grant.awardSequence)
                .param("sourceType", grant.sourceType)
                .param("sourceId", grant.sourceId)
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
    ): OwnedBadgeAward? =
        jdbc
            .sql(
                """
                select award_id, badge_id, user_id, tier, badge_visibility, status
                from profile_badge_ownership
                where award_id = :awardId and user_id = :userId and status = 'ACTIVE'
                """.trimIndent(),
            ).param("awardId", awardId)
            .param("userId", userId)
            .query { row, _ -> row.toOwnedBadgeAward() }
            .optional()
            .orElse(null)

    fun resolveForRepresentativeBadge(
        userId: UUID,
        candidateId: UUID,
    ): OwnedBadgeAward? =
        findActiveAward(userId, candidateId)
            ?: jdbc
                .sql(
                    """
                    select award_id, badge_id, user_id, tier, badge_visibility, status
                    from profile_badge_ownership
                    where user_id = :userId and badge_id = :badgeId and status = 'ACTIVE'
                    order by award_sequence desc, granted_at desc, award_id desc
                    limit 1
                    """.trimIndent(),
                ).param("userId", userId)
                .param("badgeId", candidateId)
                .query { row, _ -> row.toOwnedBadgeAward() }
                .optional()
                .orElse(null)

    fun countActive(userId: UUID): Int =
        jdbc
            .sql("select count(*) from profile_badge_ownership where user_id = :userId and status = 'ACTIVE'")
            .param("userId", userId)
            .query(Int::class.java)
            .single()

    /**
     * Internal U-04 deactivation hook for revoked/expired/inactive badge awards.
     * Automatically unequips any active slot referencing this award (falling back to Default).
     * Not wired to a Kafka consumer until Q-12 defines a revocation event contract.
     */
    @Transactional
    fun deactivateAward(
        awardId: UUID,
        status: BadgeOwnershipStatus,
    ): Boolean {
        require(status != BadgeOwnershipStatus.ACTIVE) { "Deactivation status must not be ACTIVE" }
        val userId =
            jdbc
                .sql("select user_id from profile_badge_ownership where award_id = :awardId")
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
                    update profile_badge_ownership
                    set status = :status, status_updated_at = clock_timestamp()
                    where award_id = :awardId and status = 'ACTIVE'
                    """.trimIndent(),
                ).param("awardId", awardId)
                .param("status", status.name)
                .update()
        if (deactivated > 0) {
            val unequipped =
                jdbc
                    .sql("delete from profile_badge_slot where award_id = :awardId returning equipment_id")
                    .param("awardId", awardId)
                    .query { rs, _ -> rs.getObject(1, UUID::class.java) }
                    .list()
            if (unequipped.isNotEmpty()) {
                unequipAndNotify(userId, unequipped)
            } else {
                jdbc
                    .sql("update profile set revision = revision + 1 where user_id = :userId")
                    .param("userId", userId)
                    .update()
            }
        }
        return deactivated > 0
    }

    private fun unequipAndNotify(
        userId: UUID,
        equipmentIds: List<UUID>,
    ) {
        jdbc
            .sql(
                """
                update profile_equipment
                set version = version + 1, updated_at = clock_timestamp()
                where equipment_id in (:ids)
                """.trimIndent(),
            ).param("ids", equipmentIds)
            .update()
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

private fun ResultSet.toOwnedBadgeAward(): OwnedBadgeAward =
    OwnedBadgeAward(
        awardId = getObject("award_id", UUID::class.java),
        badgeId = getObject("badge_id", UUID::class.java),
        userId = getObject("user_id", UUID::class.java),
        tier = getString("tier"),
        visibility = BadgeOwnershipVisibility.valueOf(getString("badge_visibility")),
        status = BadgeOwnershipStatus.valueOf(getString("status")),
    )
