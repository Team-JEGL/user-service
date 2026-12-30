package com.github.teamjegl.user.profile

import org.slf4j.LoggerFactory
import org.springframework.beans.factory.annotation.Value
import org.springframework.jdbc.core.simple.JdbcClient
import org.springframework.kafka.annotation.KafkaListener
import org.springframework.kafka.support.KafkaHeaders
import org.springframework.messaging.handler.annotation.Header
import org.springframework.messaging.handler.annotation.Payload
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
internal const val BADGE_AWARD_LISTENER_ID = "user-service-badge"
private const val BADGE_AWARD_GRANTED = "badge.award.granted.v1"
private const val BADGE_AWARD_REVOKED = "badge.award.revoked.v1"
private const val BADGE_EXPOSURE_CHANGED = "badge.award.definition-exposure-changed.v1"
private const val BADGE_AWARD_KIND = "BADGE"
private const val BADGE_SERVICE_SOURCE = "/badge-service"
private const val BADGE_SCHEMA_PREFIX = "urn:team-jegl:contracts:badge-service:event:"
private const val BADGE_GRANT_VERSION = 1L
private const val BADGE_REVOCATION_VERSION = 2L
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
    val awardSequence: Long,
    val sourceType: String,
    val sourceId: UUID,
    val grantedAt: Instant,
    /** Exposure of the definition at grant time; null when the event does not carry it. */
    val definitionExposure: DefinitionExposure? = null,
)

data class BadgeAwardRevocation(
    val eventId: UUID,
    val awardId: UUID,
    val badgeId: UUID,
    val userId: UUID,
    val version: Long,
    val status: BadgeOwnershipStatus,
    val revokedAt: Instant,
)

/** Maps a revocation reason code to the terminal status; unknown codes are still revocations. */
internal fun badgeRevocationStatus(reasonCode: String): BadgeOwnershipStatus =
    when (reasonCode) {
        "DEFINITION_DEACTIVATED" -> BadgeOwnershipStatus.INACTIVE
        else -> BadgeOwnershipStatus.REVOKED
    }

data class OwnedBadgeAward(
    val awardId: UUID,
    val badgeId: UUID,
    val userId: UUID,
    val tier: String?,
    val visibility: BadgeOwnershipVisibility,
    val status: BadgeOwnershipStatus,
)

/**
 * Validates and applies `badge.award.granted.v1` and `badge.award.revoked.v1` events
 * (common-contracts 1.7.0) into the local ownership Read Model on the existing
 * `user-service-badge` consumer group, and `badge.award.definition-exposure-changed.v1` (D-V41-132)
 * into the per-definition exposure state. Grant and definition exposure consumption is controlled by
 * `user.badge-award.consumer.enabled` (default true) and revocation consumption by
 * `user.badge-revocation.consumer.enabled` (default false). The listener starts whenever
 * either flag is enabled; invalid envelopes and null-value records are not retried and go
 * to the badge DLT.
 */
@Component
class BadgeAwardConsumer(
    private val json: JsonMapper,
    private val ownership: BadgeOwnership,
    @Value("\${user.badge-award.consumer.enabled:true}")
    private val grantEnabled: Boolean = true,
    @Value("\${user.badge-revocation.consumer.enabled:false}")
    private val revocationEnabled: Boolean = false,
) {
    @KafkaListener(
        id = BADGE_AWARD_LISTENER_ID,
        topics = [BADGE_AWARD_TOPIC],
        groupId = "\${user.badge-award.consumer.group:user-service-badge}",
        autoStartup =
            "#{\${user.badge-award.consumer.enabled:true} or " +
                "\${user.badge-revocation.consumer.enabled:false}}",
    )
    fun receive(
        @Header(name = KafkaHeaders.RECEIVED_KEY, required = false) key: String?,
        @Payload(required = false) body: String?,
    ) {
        // Revocation is its own event type, so a null-value record is never a revocation.
        if (body == null) invalidEvent("Null badge award record")
        handle(key, body, allowGrant = grantEnabled, allowRevocation = revocationEnabled)
    }

    fun handle(
        key: String?,
        body: String,
        allowGrant: Boolean = true,
        allowRevocation: Boolean = true,
    ): Boolean {
        val event = BadgeAwardParser.parseEvent(json, body)
        return when (event.path("type").asString("")) {
            BADGE_AWARD_GRANTED -> {
                allowGrant && ownership.recordGrant(BadgeAwardParser.parseGrant(event, key))
            }

            BADGE_AWARD_REVOKED -> {
                allowRevocation && ownership.recordRevocation(BadgeAwardParser.parseRevocation(event, key))
            }

            // Definition state follows the grant flag: both feed the same per-definition state.
            BADGE_EXPOSURE_CHANGED -> {
                allowGrant && ownership.recordDefinitionExposure(BadgeAwardParser.parseExposureChange(event, key))
            }

            else -> {
                false
            }
        }
    }
}

internal object BadgeAwardParser {
    fun parseEvent(
        json: JsonMapper,
        body: String,
    ): JsonNode {
        val event =
            try {
                json.readTree(body)
            } catch (_: JacksonException) {
                invalidEvent("Invalid badge award JSON")
            }
        if (!event.isObject || !event.path("type").isString) invalidEvent("Invalid badge award event")
        return event
    }

    fun parseGrant(
        event: JsonNode,
        key: String?,
    ): BadgeAwardGrant {
        val data = event.path("data")
        if (!data.isObject) invalidEvent("Missing badge award data")
        val eventId = requireBadgeUuid7(event.path("id"), "id")
        val awardId = requireBadgeUuid7(data.path("awardId"), "awardId")
        val badgeId = requireBadgeUuid7(data.path("badgeId"), "badgeId")
        val userId = requireBadgeUuid7(data.path("userId"), "userId")
        validateEnvelope(event, BADGE_AWARD_GRANTED, "award/$awardId", key)
        val tier = parseTier(data)
        val visibility = parseVisibility(data.path("badgeVisibility"))
        val sequence = parseSequence(data.path("awardSequence"))
        val (sourceType, sourceId) = parseSource(event, data.path("source"))
        val grantedAt = parseBadgeInstant(data.path("grantedAt"))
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
            definitionExposure = parseGrantDefinitionExposure(data, ::invalidEvent),
        )
    }

    fun parseRevocation(
        event: JsonNode,
        key: String?,
    ): BadgeAwardRevocation {
        val data = event.path("data")
        if (!data.isObject) invalidEvent("Missing badge award data")
        val eventId = requireBadgeUuid7(event.path("id"), "id")
        val awardId = requireBadgeUuid7(data.path("awardId"), "awardId")
        val badgeId = requireBadgeUuid7(data.path("badgeId"), "badgeId")
        val userId = requireBadgeUuid7(data.path("userId"), "userId")
        validateEnvelope(event, BADGE_AWARD_REVOKED, "award/$awardId", key)
        val version = parseVersion(data.path("version"), BADGE_REVOCATION_VERSION)
        // Unknown reason codes are a backward-compatible addition and still mean "revoked".
        val reasonCode =
            data
                .path("reasonCode")
                .takeIf { it.isString && it.asString("").isNotBlank() }
                ?.asString("")
                ?: invalidEvent("Invalid reasonCode")
        val revokedAt = parseBadgeInstant(data.path("revokedAt"))
        return BadgeAwardRevocation(
            eventId = eventId,
            awardId = awardId,
            badgeId = badgeId,
            userId = userId,
            version = version,
            status = badgeRevocationStatus(reasonCode),
            revokedAt = revokedAt,
        )
    }

    fun parseExposureChange(
        event: JsonNode,
        key: String?,
    ): DefinitionExposureChange {
        val data = event.path("data")
        if (!data.isObject) invalidEvent("Missing badge definition data")
        val eventId = requireBadgeUuid7(event.path("id"), "id")
        val badgeId = requireBadgeUuid7(data.path("badgeId"), "badgeId")
        validateEnvelope(event, BADGE_EXPOSURE_CHANGED, "badge-definition/$badgeId", key)
        if (parseBadgeInstant(data.path("changedAt")) != parseBadgeInstant(event.path("time"))) {
            invalidEvent("Mismatched changedAt")
        }
        return DefinitionExposureChange(eventId, badgeId, parseDefinitionExposure(data, ::invalidEvent))
    }

    private fun validateEnvelope(
        event: JsonNode,
        type: String,
        subject: String,
        key: String?,
    ) {
        // The partition key is the id the subject names: the award, or the definition for exposure changes.
        val expectedKey = subject.substringAfter('/')
        val valid =
            key == expectedKey &&
                event.path("partitionkey").asString("") == expectedKey &&
                event.path("subject").asString("") == subject &&
                event.path("source").asString("") == BADGE_SERVICE_SOURCE &&
                event.path("specversion").asString("") == "1.0" &&
                event.path("datacontenttype").asString("") == "application/json" &&
                event.path("dataschema").asString("") == BADGE_SCHEMA_PREFIX + type &&
                isValidInstant(event.path("time"))
        if (!valid) invalidEvent("Invalid badge award envelope")
    }

    private fun parseVersion(
        node: JsonNode,
        expected: Long,
    ): Long {
        if (!node.isIntegralNumber || !node.canConvertToLong() || node.asLong() != expected) {
            invalidEvent("Invalid version")
        }
        return node.asLong()
    }

    private fun parseTier(data: JsonNode): String? {
        if (!data.has("tier")) invalidEvent("Missing tier")
        val node = data.get("tier")
        return if (node.isNull) {
            null
        } else {
            val value = node.takeIf { it.isString }?.asString("") ?: invalidEvent("Invalid tier")
            if (!tierPattern.matches(value)) invalidEvent("Invalid tier")
            value
        }
    }

    private fun parseVisibility(node: JsonNode): BadgeOwnershipVisibility {
        val value = node.takeIf { it.isString }?.asString("") ?: invalidEvent("Invalid badgeVisibility")
        return BadgeOwnershipVisibility.entries.find { it.name == value } ?: invalidEvent("Invalid badgeVisibility")
    }

    private fun parseSequence(node: JsonNode): Long {
        if (!node.isIntegralNumber || !node.canConvertToLong() || node.asLong() < 1L) {
            invalidEvent("Invalid awardSequence")
        }
        return node.asLong()
    }

    private fun parseSource(
        event: JsonNode,
        source: JsonNode,
    ): Pair<String, UUID> {
        if (!source.isObject) invalidEvent("Invalid source")
        val sourceType = source.path("type").takeIf { it.isString }?.asString("") ?: invalidEvent("Invalid source.type")
        if (sourceType !in allowedBadgeSourceTypes) invalidEvent("Unsupported source.type")
        val sourceId = requireBadgeUuid7(source.path("id"), "source.id")
        val causation = event.get("causationid")
        val causationPresent = causation != null && !causation.isNull
        if (sourceType != "ADMIN_GRANT" && !causationPresent) invalidEvent("Missing causationid")
        if (causationPresent) requireBadgeUuid7(causation, "causationid")
        return sourceType to sourceId
    }
}

private fun requireBadgeUuid7(
    node: JsonNode,
    field: String,
): UUID {
    val text = node.takeIf { it.isString }?.asString("") ?: invalidEvent("Invalid $field")
    if (!uuid7.matches(text)) invalidEvent("Invalid $field")
    return UUID.fromString(text)
}

private fun parseBadgeInstant(node: JsonNode): Instant =
    node
        .takeIf(::isValidInstant)
        ?.let { Instant.parse(it.asString("")) }
        ?: invalidEvent("Invalid timestamp")

private fun isValidInstant(node: JsonNode): Boolean =
    node.isString && node.asString("").endsWith('Z') && runCatching { Instant.parse(node.asString("")) }.isSuccess

private fun invalidEvent(message: String): Nothing = throw InvalidBadgeAwardEvent(message)

@Suppress("TooManyFunctions")
@Service
class BadgeOwnership(
    private val jdbc: JdbcClient,
    private val outbox: ProfileOutbox,
    private val tombstones: BadgeAwardTombstones,
    private val exposures: DefinitionExposures,
) {
    private val logger = LoggerFactory.getLogger(javaClass)

    /**
     * Applies a grant (version 1). A grant never overwrites a stored state: an existing row already has
     * version >= 1. When a revocation arrived first, the grant is stored in the tombstone's terminal status
     * with the tombstone's version, so a later re-delivery cannot reactivate it. A grant whose user or
     * badge differs from the stored award or tombstone is a contract violation and goes to the DLT.
     *
     * The definition exposure carried by the grant belongs to the definition, not to this award, so it is
     * recorded for every newly inboxed grant, including one whose award is already stored or revoked.
     */
    @Transactional
    fun recordGrant(grant: BadgeAwardGrant): Boolean {
        if (!jdbc.markBadgeEventInboxed(grant.eventId)) return false

        lockAward(grant.awardId)
        val existing = findAward(grant.awardId)
        if (existing != null) {
            requireSameBadgeSubject(existing.userId, existing.badgeId, grant.userId, grant.badgeId)
        }
        val inserted = existing == null && insertGrant(grant)
        grant.definitionExposure?.let { exposures.record(DefinitionKind.BADGE, grant.badgeId, it) }
        return inserted
    }

    /**
     * Applies `badge.award.definition-exposure-changed.v1`. Only the per-definition state changes: awards,
     * profile revisions and profile events are untouched. A re-delivered event id changes nothing.
     */
    @Transactional
    fun recordDefinitionExposure(change: DefinitionExposureChange): Boolean =
        jdbc.markBadgeEventInboxed(change.eventId) &&
            exposures.record(DefinitionKind.BADGE, change.definitionId, change.exposure)

    private fun insertGrant(grant: BadgeAwardGrant): Boolean {
        // A revocation recorded before this grant arrived keeps the award in its terminal status.
        val tombstone = tombstones.find(grant.awardId)
        if (tombstone?.userId != null && tombstone.badgeId != null) {
            requireSameBadgeSubject(tombstone.userId, tombstone.badgeId, grant.userId, grant.badgeId)
        }
        val version = maxOf(BADGE_GRANT_VERSION, tombstone?.version ?: BADGE_GRANT_VERSION)
        val status = tombstone?.status ?: BadgeOwnershipStatus.ACTIVE
        val inserted =
            jdbc
                .sql(
                    """
                    insert into profile_badge_ownership(
                        award_id, badge_id, user_id, tier, badge_visibility,
                        award_sequence, source_type, source_id, event_version, status, granted_at, status_updated_at
                    )
                    values (
                        :awardId, :badgeId, :userId, :tier, :visibility,
                        :sequence, :sourceType, :sourceId, :version, :status, :grantedAt,
                        coalesce(cast(:statusUpdatedAt as timestamptz), clock_timestamp())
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
                .param("version", version)
                .param("status", status.name)
                .param("grantedAt", OffsetDateTime.ofInstant(grant.grantedAt, ZoneOffset.UTC))
                .param("statusUpdatedAt", tombstone?.occurredAt)
                .update()
        if (inserted == 1 && tombstone == null) jdbc.bumpBadgeProfileRevision(grant.userId)
        return inserted == 1
    }

    /**
     * Applies `badge.award.revoked.v1` (version 2). Only an event newer than the stored version is applied.
     * If the grant has not arrived yet, a tombstone with the revocation's version, time, user and badge is
     * recorded and the record is acknowledged. Returns true when an ownership row changed.
     */
    @Transactional
    fun recordRevocation(revocation: BadgeAwardRevocation): Boolean {
        if (!jdbc.markBadgeEventInboxed(revocation.eventId)) return false

        lockAward(revocation.awardId)
        val existing = findAward(revocation.awardId)
        if (existing == null) {
            tombstones.recordRevocation(revocation)
            logger.info(
                "Recorded badge award revocation tombstone awardId={} status={}",
                revocation.awardId,
                revocation.status,
            )
        } else {
            requireSameBadgeSubject(existing.userId, existing.badgeId, revocation.userId, revocation.badgeId)
        }
        // Only an event newer than the stored state is applied (a grant is 1, a revocation 2).
        val applied = existing != null && existing.version < revocation.version
        if (applied) {
            terminate(requireNotNull(existing), revocation.status, revocation.version, revocation.revokedAt)
            logger.info(
                "Applied badge award revocation awardId={} status={}",
                revocation.awardId,
                revocation.status,
            )
        }
        return applied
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
     * If the grant has not arrived yet, records a tombstone so the late grant is stored in [status]
     * instead of ACTIVE; returns false in that case because nothing was active to deactivate.
     */
    @Transactional
    fun deactivateAward(
        awardId: UUID,
        status: BadgeOwnershipStatus,
    ): Boolean {
        require(status != BadgeOwnershipStatus.ACTIVE) { "Deactivation status must not be ACTIVE" }
        lockAward(awardId)
        val existing = findAward(awardId)
        if (existing == null) tombstones.recordDeactivation(awardId, status)
        val active = existing?.status == BadgeOwnershipStatus.ACTIVE
        if (active) terminate(requireNotNull(existing), status, version = null, at = null)
        return active
    }

    /**
     * Moves an award to a terminal [status]. If it was active, unequips any slot referencing it and
     * bumps the profile revision (publishing a profile update when equipment changed).
     */
    private fun terminate(
        award: StoredBadgeAward,
        status: BadgeOwnershipStatus,
        version: Long?,
        at: Instant?,
    ) {
        // Serialize with profile/equipment mutations using the same lock order (profile first).
        jdbc
            .sql("select user_id from profile where user_id = :userId for update")
            .param("userId", award.userId)
            .query(UUID::class.java)
            .optional()

        jdbc
            .sql(
                """
                update profile_badge_ownership
                set status = :status,
                    event_version = coalesce(cast(:version as bigint), event_version),
                    status_updated_at = coalesce(cast(:at as timestamptz), clock_timestamp())
                where award_id = :awardId
                """.trimIndent(),
            ).param("awardId", award.awardId)
            .param("status", status.name)
            .param("version", version)
            .param("at", at?.let { OffsetDateTime.ofInstant(it, ZoneOffset.UTC) })
            .update()
        if (award.status != BadgeOwnershipStatus.ACTIVE) return

        val unequipped =
            jdbc
                .sql("delete from profile_badge_slot where award_id = :awardId returning equipment_id")
                .param("awardId", award.awardId)
                .query { rs, _ -> rs.getObject(1, UUID::class.java) }
                .list()
        if (unequipped.isNotEmpty()) {
            unequipAndNotify(award.userId, unequipped)
        } else {
            jdbc.bumpBadgeProfileRevision(award.userId)
        }
    }

    /**
     * Serializes grant and revocation of the same award so a concurrent revocation cannot miss the
     * grant row (and vice versa). Taken before the profile row lock, matching the order in both paths.
     */
    private fun lockAward(awardId: UUID) {
        jdbc
            .sql("select 1 from (select pg_advisory_xact_lock(hashtextextended(:key, 0))) as award_lock")
            .param("key", "badge-award:$awardId")
            .query(Int::class.java)
            .single()
    }

    private fun findAward(awardId: UUID): StoredBadgeAward? =
        jdbc
            .sql(
                """
                select award_id, badge_id, user_id, status, event_version
                from profile_badge_ownership
                where award_id = :awardId
                """.trimIndent(),
            ).param("awardId", awardId)
            .query { rs, _ ->
                StoredBadgeAward(
                    awardId = rs.getObject("award_id", UUID::class.java),
                    badgeId = rs.getObject("badge_id", UUID::class.java),
                    userId = rs.getObject("user_id", UUID::class.java),
                    status = BadgeOwnershipStatus.valueOf(rs.getString("status")),
                    version = rs.getLong("event_version"),
                )
            }.optional()
            .orElse(null)

    private data class StoredBadgeAward(
        val awardId: UUID,
        val badgeId: UUID,
        val userId: UUID,
        val status: BadgeOwnershipStatus,
        val version: Long,
    )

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

/** Terminal states recorded for badge awards whose grant has not arrived yet (V11, V16). */
@Component
class BadgeAwardTombstones(
    private val jdbc: JdbcClient,
) {
    fun recordDeactivation(
        awardId: UUID,
        status: BadgeOwnershipStatus,
    ) {
        jdbc
            .sql(
                """
                insert into profile_award_tombstone(award_kind, award_id, status)
                values (:kind, :awardId, :status)
                on conflict (award_kind, award_id) do nothing
                """.trimIndent(),
            ).param("kind", BADGE_AWARD_KIND)
            .param("awardId", awardId)
            .param("status", status.name)
            .update()
    }

    /**
     * Records (or upgrades an unversioned) tombstone for a revocation that arrived before its grant.
     * An existing tombstone with an equal or newer version is kept as is.
     */
    fun recordRevocation(revocation: BadgeAwardRevocation) {
        val existing = find(revocation.awardId)
        if (existing?.userId != null && existing.badgeId != null) {
            requireSameBadgeSubject(existing.userId, existing.badgeId, revocation.userId, revocation.badgeId)
        }
        jdbc
            .sql(
                """
                insert into profile_award_tombstone(
                    award_kind, award_id, status, event_version, occurred_at, user_id, badge_id
                )
                values (:kind, :awardId, :status, :version, :occurredAt, :userId, :badgeId)
                on conflict (award_kind, award_id) do update
                set status = excluded.status,
                    event_version = excluded.event_version,
                    occurred_at = excluded.occurred_at,
                    user_id = excluded.user_id,
                    badge_id = excluded.badge_id
                where profile_award_tombstone.event_version is null
                    or profile_award_tombstone.event_version < excluded.event_version
                """.trimIndent(),
            ).param("kind", BADGE_AWARD_KIND)
            .param("awardId", revocation.awardId)
            .param("status", revocation.status.name)
            .param("version", revocation.version)
            .param("occurredAt", OffsetDateTime.ofInstant(revocation.revokedAt, ZoneOffset.UTC))
            .param("userId", revocation.userId)
            .param("badgeId", revocation.badgeId)
            .update()
    }

    fun find(awardId: UUID): BadgeAwardTombstone? =
        jdbc
            .sql(
                """
                select status, event_version, occurred_at, user_id, badge_id
                from profile_award_tombstone
                where award_kind = :kind and award_id = :awardId
                """.trimIndent(),
            ).param("kind", BADGE_AWARD_KIND)
            .param("awardId", awardId)
            .query { rs, _ ->
                BadgeAwardTombstone(
                    status = BadgeOwnershipStatus.valueOf(rs.getString("status")),
                    version = rs.getLong("event_version").takeUnless { rs.wasNull() },
                    occurredAt = rs.getObject("occurred_at", OffsetDateTime::class.java),
                    userId = rs.getObject("user_id", UUID::class.java),
                    badgeId = rs.getObject("badge_id", UUID::class.java),
                )
            }.optional()
            .orElse(null)
}

data class BadgeAwardTombstone(
    val status: BadgeOwnershipStatus,
    val version: Long?,
    val occurredAt: OffsetDateTime,
    val userId: UUID?,
    val badgeId: UUID?,
)

private fun JdbcClient.markBadgeEventInboxed(eventId: UUID): Boolean =
    sql("insert into profile_badge_inbox(event_id) values (:id) on conflict do nothing")
        .param("id", eventId)
        .update() == 1

private fun JdbcClient.bumpBadgeProfileRevision(userId: UUID) {
    sql("update profile set revision = revision + 1 where user_id = :userId")
        .param("userId", userId)
        .update()
}

/** Same awardId with a different user or badge is a contract violation: rolled back and sent to the DLT. */
private fun requireSameBadgeSubject(
    storedUserId: UUID,
    storedBadgeId: UUID,
    userId: UUID,
    badgeId: UUID,
) {
    if (storedUserId != userId || storedBadgeId != badgeId) {
        invalidEvent("Badge award subject mismatch")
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
