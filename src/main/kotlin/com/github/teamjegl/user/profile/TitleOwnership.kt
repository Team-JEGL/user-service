package com.github.teamjegl.user.profile

import org.slf4j.LoggerFactory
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
import java.time.Instant
import java.time.OffsetDateTime
import java.time.ZoneOffset
import java.util.UUID

internal const val TITLE_AWARD_TOPIC = "title.award.events"
internal const val TITLE_AWARD_LISTENER_ID = "user-service-title"
private const val TITLE_AWARD_GRANTED = "title.award.granted.v1"
private const val TITLE_AWARD_REVOKED = "title.award.revoked.v1"
private const val TITLE_EXPOSURE_CHANGED = "title.award.definition-exposure-changed.v1"
private const val TITLE_AWARD_KIND = "TITLE"
private const val TITLE_SERVICE_SOURCE = "/reward-service"
private const val TITLE_SCHEMA_PREFIX = "urn:team-jegl:contracts:reward-service:event:"
private const val TITLE_GRANT_VERSION = 1L
private const val TITLE_REVOCATION_VERSION = 2L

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
    /** Exposure of the definition at grant time; null when the event does not carry it. */
    val definitionExposure: DefinitionExposure? = null,
)

data class TitleAwardRevocation(
    val eventId: UUID,
    val awardId: UUID,
    val titleId: UUID,
    val userId: UUID,
    val version: Long,
    val status: TitleOwnershipStatus,
    val revokedAt: Instant,
)

/** Maps a revocation reason code to the terminal status; unknown codes are still revocations. */
internal fun titleRevocationStatus(reasonCode: String): TitleOwnershipStatus =
    when (reasonCode) {
        "DEFINITION_DEACTIVATED" -> TitleOwnershipStatus.INACTIVE
        else -> TitleOwnershipStatus.REVOKED
    }

data class OwnedTitleAward(
    val awardId: UUID,
    val titleId: UUID,
    val userId: UUID,
    val status: TitleOwnershipStatus,
)

/**
 * Validates and applies `title.award.granted.v1` and `title.award.revoked.v1` events
 * (common-contracts 1.6.0) into the local ownership Read Model, and
 * `title.award.definition-exposure-changed.v1` (D-V41-132) into the per-definition exposure state.
 * The Kafka listener stays stopped unless `user.title-award.consumer.enabled` is true, because the topic,
 * consumer group and DLT are provisioned separately by infrastructure.
 * Invalid envelopes and null-value records are not retried and go to the title DLT.
 */
@Component
class TitleAwardEventHandler(
    private val json: JsonMapper,
    private val ownership: TitleOwnership,
) {
    @KafkaListener(
        id = TITLE_AWARD_LISTENER_ID,
        topics = [TITLE_AWARD_TOPIC],
        groupId = "\${user.title-award.consumer.group:user-service-title}",
        autoStartup = "\${user.title-award.consumer.enabled:false}",
    )
    fun receive(
        @Header(name = KafkaHeaders.RECEIVED_KEY, required = false) key: String?,
        @Payload(required = false) body: String?,
    ) {
        // Revocation is its own event type, so a null-value record is never a revocation.
        if (body == null) invalidTitleEvent("Null title award record")
        handle(key, body)
    }

    fun handle(
        key: String?,
        body: String,
    ): Boolean {
        val event = parseEvent(body)
        return when (event.path("type").asString("")) {
            TITLE_AWARD_GRANTED -> ownership.recordGrant(parseGrant(event, key))
            TITLE_AWARD_REVOKED -> ownership.recordRevocation(parseRevocation(event, key))
            TITLE_EXPOSURE_CHANGED -> ownership.recordDefinitionExposure(parseExposureChange(event, key))
            else -> false
        }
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
        validateEnvelope(event, TITLE_AWARD_GRANTED, "title-award/$awardId", key)
        val version = parseVersion(data.path("version"), TITLE_GRANT_VERSION)
        val grantedAt = parseInstant(data.path("grantedAt"))
        return TitleAwardGrant(
            eventId = eventId,
            awardId = awardId,
            titleId = titleId,
            userId = userId,
            version = version,
            grantedAt = grantedAt,
            definitionExposure = parseGrantDefinitionExposure(data, ::invalidTitleEvent),
        )
    }

    private fun parseRevocation(
        event: JsonNode,
        key: String?,
    ): TitleAwardRevocation {
        val data = event.path("data")
        if (!data.isObject) invalidTitleEvent("Missing title award data")
        val eventId = requireUuid7(event.path("id"), "id")
        val awardId = requireUuid7(data.path("awardId"), "awardId")
        val titleId = requireUuid7(data.path("titleId"), "titleId")
        val userId = requireUuid7(data.path("userId"), "userId")
        validateEnvelope(event, TITLE_AWARD_REVOKED, "title-award/$awardId", key)
        val version = parseVersion(data.path("version"), TITLE_REVOCATION_VERSION)
        // Unknown reason codes are a backward-compatible addition and still mean "revoked".
        val reasonCode =
            data
                .path("reasonCode")
                .takeIf { it.isString && it.asString("").isNotBlank() }
                ?.asString("")
                ?: invalidTitleEvent("Invalid reasonCode")
        val revokedAt = parseInstant(data.path("revokedAt"))
        return TitleAwardRevocation(
            eventId = eventId,
            awardId = awardId,
            titleId = titleId,
            userId = userId,
            version = version,
            status = titleRevocationStatus(reasonCode),
            revokedAt = revokedAt,
        )
    }

    private fun parseExposureChange(
        event: JsonNode,
        key: String?,
    ): DefinitionExposureChange {
        val data = event.path("data")
        if (!data.isObject) invalidTitleEvent("Missing title definition data")
        val eventId = requireUuid7(event.path("id"), "id")
        val titleId = requireUuid7(data.path("titleId"), "titleId")
        validateEnvelope(event, TITLE_EXPOSURE_CHANGED, "title-definition/$titleId", key)
        if (parseInstant(data.path("changedAt")) != parseInstant(event.path("time"))) {
            invalidTitleEvent("Mismatched changedAt")
        }
        return DefinitionExposureChange(eventId, titleId, parseDefinitionExposure(data, ::invalidTitleEvent))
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
                event.path("source").asString("") == TITLE_SERVICE_SOURCE &&
                event.path("specversion").asString("") == "1.0" &&
                event.path("datacontenttype").asString("") == "application/json" &&
                event.path("dataschema").asString("") == TITLE_SCHEMA_PREFIX + type &&
                isValidTitleInstant(event.path("time"))
        if (!valid) invalidTitleEvent("Invalid title award envelope")
    }

    private fun parseVersion(
        node: JsonNode,
        expected: Long,
    ): Long {
        if (!node.isIntegralNumber || !node.canConvertToLong() || node.asLong() != expected) {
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

@Suppress("TooManyFunctions")
@Service
class TitleOwnership(
    private val jdbc: JdbcClient,
    private val outbox: ProfileOutbox,
    private val tombstones: TitleAwardTombstones,
    private val exposures: DefinitionExposures,
) {
    private val logger = LoggerFactory.getLogger(javaClass)

    /**
     * Applies a grant (version 1). A grant never overwrites a stored state: an existing row already has
     * version >= 1. When a revocation arrived first, the grant is stored in the tombstone's terminal status
     * with the tombstone's version, so a later re-delivery cannot reactivate it. A grant whose user or
     * title differs from the stored award or tombstone is a contract violation and goes to the DLT.
     *
     * The definition exposure carried by the grant belongs to the definition, not to this award, so it is
     * recorded for every newly inboxed grant, including one whose award is already stored or revoked.
     */
    @Transactional
    fun recordGrant(grant: TitleAwardGrant): Boolean {
        if (!jdbc.markTitleEventInboxed(grant.eventId)) return false

        lockAward(grant.awardId)
        val existing = findAward(grant.awardId)
        if (existing != null) {
            requireSameSubject(existing.userId, existing.titleId, grant.userId, grant.titleId)
        }
        val inserted = existing == null && insertGrant(grant)
        grant.definitionExposure?.let { exposures.record(DefinitionKind.TITLE, grant.titleId, it) }
        return inserted
    }

    /**
     * Applies `title.award.definition-exposure-changed.v1`. Only the per-definition state changes: awards,
     * profile revisions and profile events are untouched. A re-delivered event id changes nothing.
     */
    @Transactional
    fun recordDefinitionExposure(change: DefinitionExposureChange): Boolean =
        jdbc.markTitleEventInboxed(change.eventId) &&
            exposures.record(DefinitionKind.TITLE, change.definitionId, change.exposure)

    private fun insertGrant(grant: TitleAwardGrant): Boolean {
        // A revocation recorded before this grant arrived keeps the award in its terminal status.
        val tombstone = tombstones.find(grant.awardId)
        if (tombstone?.userId != null && tombstone.titleId != null) {
            requireSameSubject(tombstone.userId, tombstone.titleId, grant.userId, grant.titleId)
        }
        val version = maxOf(grant.version, tombstone?.version ?: grant.version)
        val inserted =
            jdbc
                .sql(
                    """
                    insert into profile_title_ownership(
                        award_id, title_id, user_id, event_version, status, granted_at, status_updated_at
                    )
                    values (
                        :awardId, :titleId, :userId, :version, :status, :grantedAt,
                        coalesce(cast(:statusUpdatedAt as timestamptz), clock_timestamp())
                    )
                    on conflict (award_id) do nothing
                    """.trimIndent(),
                ).param("awardId", grant.awardId)
                .param("titleId", grant.titleId)
                .param("userId", grant.userId)
                .param("version", version)
                .param("status", (tombstone?.status ?: TitleOwnershipStatus.ACTIVE).name)
                .param("grantedAt", OffsetDateTime.ofInstant(grant.grantedAt, ZoneOffset.UTC))
                .param("statusUpdatedAt", tombstone?.occurredAt)
                .update()
        if (inserted == 1 && tombstone == null) jdbc.bumpProfileRevision(grant.userId)
        return inserted == 1
    }

    /**
     * Applies `title.award.revoked.v1` (version 2). Only an event newer than the stored version is applied.
     * If the grant has not arrived yet, a tombstone with the revocation's version, time, user and title is
     * recorded and the record is acknowledged. Returns true when an ownership row changed.
     */
    @Transactional
    fun recordRevocation(revocation: TitleAwardRevocation): Boolean {
        if (!jdbc.markTitleEventInboxed(revocation.eventId)) return false

        lockAward(revocation.awardId)
        val existing = findAward(revocation.awardId)
        if (existing == null) {
            tombstones.recordRevocation(revocation)
            logger.info(
                "Recorded title award revocation tombstone awardId={} status={}",
                revocation.awardId,
                revocation.status,
            )
        } else {
            requireSameSubject(existing.userId, existing.titleId, revocation.userId, revocation.titleId)
        }
        // Only an event newer than the stored state is applied (a grant is 1, a revocation 2).
        val applied = existing != null && existing.version < revocation.version
        if (applied) {
            terminate(requireNotNull(existing), revocation.status, revocation.version, revocation.revokedAt)
            logger.info(
                "Applied title award revocation awardId={} status={}",
                revocation.awardId,
                revocation.status,
            )
        }
        return applied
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
     * Automatically unequips the title if currently equipped in any scope (D-V41-36).
     * If the grant has not arrived yet, records a tombstone so the late grant is stored in [status]
     * instead of ACTIVE; returns false in that case because nothing was active to deactivate.
     */
    @Transactional
    fun deactivateAward(
        awardId: UUID,
        status: TitleOwnershipStatus,
    ): Boolean {
        require(status != TitleOwnershipStatus.ACTIVE) { "Deactivation status must not be ACTIVE" }
        lockAward(awardId)
        val existing = findAward(awardId)
        if (existing == null) tombstones.recordDeactivation(awardId, status)
        val active = existing?.status == TitleOwnershipStatus.ACTIVE
        if (active) terminate(requireNotNull(existing), status, version = null, at = null)
        return active
    }

    /**
     * Moves an award to a terminal [status]. If it was active, unequips it wherever it is equipped and
     * bumps the profile revision (publishing a profile update when equipment changed).
     */
    private fun terminate(
        award: StoredTitleAward,
        status: TitleOwnershipStatus,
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
                update profile_title_ownership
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
        if (award.status != TitleOwnershipStatus.ACTIVE) return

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
                ).param("awardId", award.awardId)
                .query { rs, _ -> rs.getObject(1, UUID::class.java) }
                .list()
        if (unequipped.isNotEmpty()) notifyUnequip(award.userId) else jdbc.bumpProfileRevision(award.userId)
    }

    /**
     * Serializes grant and deactivation of the same award so a concurrent revocation cannot miss the
     * grant row (and vice versa). Taken before the profile row lock, matching the order in both paths.
     */
    private fun lockAward(awardId: UUID) {
        jdbc
            .sql("select 1 from (select pg_advisory_xact_lock(hashtextextended(:key, 0))) as award_lock")
            .param("key", "title-award:$awardId")
            .query(Int::class.java)
            .single()
    }

    private fun findAward(awardId: UUID): StoredTitleAward? =
        jdbc
            .sql(
                """
                select award_id, title_id, user_id, status, event_version
                from profile_title_ownership
                where award_id = :awardId
                """.trimIndent(),
            ).param("awardId", awardId)
            .query { rs, _ ->
                StoredTitleAward(
                    awardId = rs.getObject("award_id", UUID::class.java),
                    titleId = rs.getObject("title_id", UUID::class.java),
                    userId = rs.getObject("user_id", UUID::class.java),
                    status = TitleOwnershipStatus.valueOf(rs.getString("status")),
                    version = rs.getLong("event_version"),
                )
            }.optional()
            .orElse(null)

    private data class StoredTitleAward(
        val awardId: UUID,
        val titleId: UUID,
        val userId: UUID,
        val status: TitleOwnershipStatus,
        val version: Long,
    )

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

/** Terminal states recorded for title awards whose grant has not arrived yet (V11, V12). */
@Component
class TitleAwardTombstones(
    private val jdbc: JdbcClient,
) {
    fun recordDeactivation(
        awardId: UUID,
        status: TitleOwnershipStatus,
    ) {
        jdbc
            .sql(
                """
                insert into profile_award_tombstone(award_kind, award_id, status)
                values (:kind, :awardId, :status)
                on conflict (award_kind, award_id) do nothing
                """.trimIndent(),
            ).param("kind", TITLE_AWARD_KIND)
            .param("awardId", awardId)
            .param("status", status.name)
            .update()
    }

    /**
     * Records (or upgrades an unversioned) tombstone for a revocation that arrived before its grant.
     * An existing tombstone with an equal or newer version is kept as is.
     */
    fun recordRevocation(revocation: TitleAwardRevocation) {
        val existing = find(revocation.awardId)
        if (existing?.userId != null && existing.titleId != null) {
            requireSameSubject(existing.userId, existing.titleId, revocation.userId, revocation.titleId)
        }
        jdbc
            .sql(
                """
                insert into profile_award_tombstone(
                    award_kind, award_id, status, event_version, occurred_at, user_id, title_id
                )
                values (:kind, :awardId, :status, :version, :occurredAt, :userId, :titleId)
                on conflict (award_kind, award_id) do update
                set status = excluded.status,
                    event_version = excluded.event_version,
                    occurred_at = excluded.occurred_at,
                    user_id = excluded.user_id,
                    title_id = excluded.title_id
                where profile_award_tombstone.event_version is null
                    or profile_award_tombstone.event_version < excluded.event_version
                """.trimIndent(),
            ).param("kind", TITLE_AWARD_KIND)
            .param("awardId", revocation.awardId)
            .param("status", revocation.status.name)
            .param("version", revocation.version)
            .param("occurredAt", OffsetDateTime.ofInstant(revocation.revokedAt, ZoneOffset.UTC))
            .param("userId", revocation.userId)
            .param("titleId", revocation.titleId)
            .update()
    }

    fun find(awardId: UUID): AwardTombstone? =
        jdbc
            .sql(
                """
                select status, event_version, occurred_at, user_id, title_id
                from profile_award_tombstone
                where award_kind = :kind and award_id = :awardId
                """.trimIndent(),
            ).param("kind", TITLE_AWARD_KIND)
            .param("awardId", awardId)
            .query { rs, _ ->
                AwardTombstone(
                    status = TitleOwnershipStatus.valueOf(rs.getString("status")),
                    version = rs.getLong("event_version").takeUnless { rs.wasNull() },
                    occurredAt = rs.getObject("occurred_at", OffsetDateTime::class.java),
                    userId = rs.getObject("user_id", UUID::class.java),
                    titleId = rs.getObject("title_id", UUID::class.java),
                )
            }.optional()
            .orElse(null)
}

data class AwardTombstone(
    val status: TitleOwnershipStatus,
    val version: Long?,
    val occurredAt: OffsetDateTime,
    val userId: UUID?,
    val titleId: UUID?,
)

private fun JdbcClient.markTitleEventInboxed(eventId: UUID): Boolean =
    sql("insert into profile_title_inbox(event_id) values (:id) on conflict do nothing")
        .param("id", eventId)
        .update() == 1

private fun JdbcClient.bumpProfileRevision(userId: UUID) {
    sql("update profile set revision = revision + 1 where user_id = :userId")
        .param("userId", userId)
        .update()
}

/** Same awardId with a different user or title is a contract violation: rolled back and sent to the DLT. */
private fun requireSameSubject(
    storedUserId: UUID,
    storedTitleId: UUID,
    userId: UUID,
    titleId: UUID,
) {
    if (storedUserId != userId || storedTitleId != titleId) {
        invalidTitleEvent("Title award subject mismatch")
    }
}

private fun ResultSet.toOwnedTitleAward(): OwnedTitleAward =
    OwnedTitleAward(
        awardId = getObject("award_id", UUID::class.java),
        titleId = getObject("title_id", UUID::class.java),
        userId = getObject("user_id", UUID::class.java),
        status = TitleOwnershipStatus.valueOf(getString("status")),
    )
