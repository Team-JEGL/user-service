package com.github.teamjegl.user.profile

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
private const val TITLE_AWARD_KIND = "TITLE"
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
 * Validates and applies `title.award.granted.v1` events (common-contracts 1.5.0) into the local
 * ownership Read Model. The Kafka listener stays stopped unless `user.title-award.consumer.enabled`
 * is true, because the topic, consumer group and DLT are provisioned separately by infrastructure.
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
        // The 1.5.0 contract defines no revocation message, so a null-value record is not a revocation.
        if (body == null) invalidTitleEvent("Null title award record")
        handle(key, body)
    }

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

        lockAward(grant.awardId)
        // A revocation recorded before this grant arrived keeps the award in its terminal status.
        val tombstone = findTombstone(grant.awardId)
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
                .param("version", grant.version)
                .param("status", (tombstone?.status ?: TitleOwnershipStatus.ACTIVE).name)
                .param("grantedAt", OffsetDateTime.ofInstant(grant.grantedAt, ZoneOffset.UTC))
                .param("statusUpdatedAt", tombstone?.occurredAt)
                .update()
        if (inserted == 1 && tombstone == null) {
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
        val userId =
            jdbc
                .sql("select user_id from profile_title_ownership where award_id = :awardId")
                .param("awardId", awardId)
                .query(UUID::class.java)
                .optional()
                .orElse(null)
        if (userId == null) {
            recordTombstone(awardId, status)
            return false
        }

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

    private fun recordTombstone(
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

    private fun findTombstone(awardId: UUID): AwardTombstone? =
        jdbc
            .sql(
                """
                select status, occurred_at from profile_award_tombstone
                where award_kind = :kind and award_id = :awardId
                """.trimIndent(),
            ).param("kind", TITLE_AWARD_KIND)
            .param("awardId", awardId)
            .query { rs, _ ->
                AwardTombstone(
                    status = TitleOwnershipStatus.valueOf(rs.getString("status")),
                    occurredAt = rs.getObject("occurred_at", OffsetDateTime::class.java),
                )
            }.optional()
            .orElse(null)

    private data class AwardTombstone(
        val status: TitleOwnershipStatus,
        val occurredAt: OffsetDateTime,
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

private fun ResultSet.toOwnedTitleAward(): OwnedTitleAward =
    OwnedTitleAward(
        awardId = getObject("award_id", UUID::class.java),
        titleId = getObject("title_id", UUID::class.java),
        userId = getObject("user_id", UUID::class.java),
        status = TitleOwnershipStatus.valueOf(getString("status")),
    )
