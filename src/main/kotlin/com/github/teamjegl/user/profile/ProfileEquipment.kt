package com.github.teamjegl.user.profile

import com.fasterxml.jackson.annotation.JsonIgnore
import org.springframework.http.CacheControl
import org.springframework.http.HttpHeaders
import org.springframework.http.HttpStatus
import org.springframework.http.ResponseEntity
import org.springframework.jdbc.core.simple.JdbcClient
import org.springframework.security.core.annotation.AuthenticationPrincipal
import org.springframework.security.oauth2.jwt.Jwt
import org.springframework.stereotype.Component
import org.springframework.web.bind.annotation.GetMapping
import org.springframework.web.bind.annotation.PatchMapping
import org.springframework.web.bind.annotation.RequestBody
import org.springframework.web.bind.annotation.RequestHeader
import org.springframework.web.bind.annotation.RequestMapping
import org.springframework.web.bind.annotation.RestController
import tools.jackson.databind.JsonNode
import java.util.UUID

internal const val MY_EQUIPMENT = "$MY_PROFILE/equipment"
internal const val DEFAULT_BADGE_SLOT_COUNT = 1
internal const val PRIMARY_BADGE_SLOT_INDEX = 0
private const val GLOBAL_SCOPE = "GLOBAL"

data class EquippedBadgeSlot(
    val slotIndex: Int,
    val awardId: UUID,
    val badgeId: UUID,
    @get:JsonIgnore val badgeVisibility: BadgeOwnershipVisibility = BadgeOwnershipVisibility.PUBLIC,
) {
    fun visibleTo(owner: Boolean): Boolean = owner || badgeVisibility == BadgeOwnershipVisibility.PUBLIC
}

data class ProfileEquipment(
    val version: Long = 0,
    val badgeSlotCount: Int = DEFAULT_BADGE_SLOT_COUNT,
    val primarySlotIndex: Int = PRIMARY_BADGE_SLOT_INDEX,
    val badgeSlots: List<EquippedBadgeSlot> = emptyList(),
) {
    fun primarySlot(): EquippedBadgeSlot? = badgeSlots.firstOrNull { it.slotIndex == primarySlotIndex }

    fun visibleTo(owner: Boolean): ProfileEquipment =
        if (owner) this else copy(badgeSlots = badgeSlots.filter { it.visibleTo(owner = false) })
}

data class ProfileEquipmentSnapshot(
    val userId: UUID,
    val revision: Long,
    val equipment: ProfileEquipment,
) {
    fun etag(): String = "\"$userId-$revision\""
}

data class BadgeSlotSelection(
    val slotIndex: Int,
    val awardId: UUID,
)

internal object EquipmentPatch {
    private val rootFields = setOf("badgeSlots")
    private val slotFields = setOf("slotIndex", "awardId")

    fun parse(body: JsonNode): List<BadgeSlotSelection> {
        if (!body.isObject || body.isEmpty || body.propertyNames().any { it !in rootFields }) invalid()
        val slotsNode = body.get("badgeSlots")
        if (slotsNode == null || !slotsNode.isArray) invalid("/badgeSlots")
        val selections = slotsNode.mapIndexed(::parseSlot)
        if (selections.map { it.slotIndex }.distinct().size != selections.size) invalid("/badgeSlots")
        return selections.sortedBy { it.slotIndex }
    }

    private fun parseSlot(
        index: Int,
        node: JsonNode,
    ): BadgeSlotSelection {
        val pointer = "/badgeSlots/$index"
        if (!node.isObject || node.propertyNames().toSet() != slotFields) invalid(pointer)
        val slotIndexNode = node.get("slotIndex")
        if (slotIndexNode == null || !slotIndexNode.isIntegralNumber || !slotIndexNode.canConvertToInt()) {
            invalid("$pointer/slotIndex")
        }
        val slotIndex = slotIndexNode.asInt()
        if (slotIndex < 0) invalid("$pointer/slotIndex")
        val awardNode = node.get("awardId")
        val awardText = awardNode?.takeIf { it.isString }?.asString("") ?: invalid("$pointer/awardId")
        if (!uuid7.matches(awardText)) invalid("$pointer/awardId")
        return BadgeSlotSelection(slotIndex, UUID.fromString(awardText))
    }
}

@Component
class ProfileEquipmentStore(
    private val jdbc: JdbcClient,
    private val ownership: BadgeOwnership,
) {
    fun load(userId: UUID): ProfileEquipment = loadSnapshot(userId).equipment

    fun loadSnapshot(userId: UUID): ProfileEquipmentSnapshot {
        val rows =
            jdbc
                .sql(
                    """
                    select
                        p.revision,
                        e.version as equipment_version,
                        e.badge_slot_count,
                        e.primary_slot_index,
                        s.slot_index,
                        s.award_id,
                        s.badge_id,
                        o.badge_visibility
                    from profile p
                    left join profile_equipment e
                        on e.user_id = p.user_id and e.scope_kind = :scope
                    left join profile_badge_slot s
                        on s.equipment_id = e.equipment_id
                    left join profile_badge_ownership o
                        on o.award_id = s.award_id and o.status = 'ACTIVE'
                    where p.user_id = :userId
                    order by s.slot_index
                    """.trimIndent(),
                ).param("userId", userId)
                .param("scope", GLOBAL_SCOPE)
                .query { rs, _ ->
                    EquipmentSnapshotRow(
                        revision = rs.getLong("revision"),
                        equipmentVersion = rs.getObject("equipment_version", Long::class.javaObjectType),
                        badgeSlotCount = rs.getObject("badge_slot_count", Int::class.javaObjectType),
                        primarySlotIndex = rs.getObject("primary_slot_index", Int::class.javaObjectType),
                        slotIndex = rs.getObject("slot_index", Int::class.javaObjectType),
                        awardId = rs.getObject("award_id", UUID::class.java),
                        badgeId = rs.getObject("badge_id", UUID::class.java),
                        badgeVisibility = rs.getString("badge_visibility")?.let(BadgeOwnershipVisibility::valueOf),
                    )
                }.list()
        val first = rows.firstOrNull() ?: throw ProfileProblem(HttpStatus.NOT_FOUND, "USER_PROFILE_NOT_FOUND")
        val slots = rows.mapNotNull { it.toSlotOrNull() }
        val equipment =
            ProfileEquipment(
                version = first.equipmentVersion ?: 0L,
                badgeSlotCount = first.badgeSlotCount ?: DEFAULT_BADGE_SLOT_COUNT,
                primarySlotIndex = first.primarySlotIndex ?: PRIMARY_BADGE_SLOT_INDEX,
                badgeSlots = slots,
            )
        return ProfileEquipmentSnapshot(userId, first.revision, equipment)
    }

    fun activeBadgeCount(userId: UUID): Int = ownership.countActive(userId)

    fun replaceBadgeSlots(
        userId: UUID,
        selections: List<BadgeSlotSelection>,
    ): Boolean {
        val header = ensureLocked(userId)
        if (selections.size > header.badgeSlotCount || selections.any { it.slotIndex >= header.badgeSlotCount }) {
            throw ProfileProblem(HttpStatus.CONFLICT, "USER_BADGE_SLOT_LIMIT_EXCEEDED")
        }
        val resolved =
            selections.map { selection ->
                val owned =
                    ownership.findActiveAward(userId, selection.awardId)
                        ?: throw ProfileProblem(HttpStatus.CONFLICT, "USER_REPRESENTATIVE_BADGE_NOT_OWNED")
                selection.slotIndex to owned
            }
        return applySlots(header.equipmentId, resolved)
    }

    fun equipRepresentativeBadge(
        userId: UUID,
        candidateId: UUID,
    ): Boolean {
        val award =
            ownership.resolveForRepresentativeBadge(userId, candidateId)
                ?: throw ProfileProblem(HttpStatus.CONFLICT, "USER_REPRESENTATIVE_BADGE_NOT_OWNED")
        val header = ensureLocked(userId)
        return applySlots(header.equipmentId, listOf(header.primarySlotIndex to award))
    }

    fun clearPrimarySlot(userId: UUID): Boolean {
        val header = ensureLocked(userId)
        val removed =
            jdbc
                .sql(
                    """
                    delete from profile_badge_slot
                    where equipment_id = :equipmentId and slot_index = :slotIndex
                    """.trimIndent(),
                ).param("equipmentId", header.equipmentId)
                .param("slotIndex", header.primarySlotIndex)
                .update()
        if (removed == 0) return false
        bumpVersion(header.equipmentId)
        return true
    }

    private fun applySlots(
        equipmentId: UUID,
        resolved: List<Pair<Int, OwnedBadgeAward>>,
    ): Boolean {
        if (resolved.map { it.second.badgeId }.distinct().size != resolved.size) {
            throw ProfileProblem(HttpStatus.CONFLICT, "USER_BADGE_DUPLICATE_EQUIPPED")
        }
        val current = loadSlots(equipmentId).map { it.slotIndex to it.awardId }
        val target = resolved.map { it.first to it.second.awardId }
        if (current == target) return false

        jdbc
            .sql("delete from profile_badge_slot where equipment_id = :equipmentId")
            .param("equipmentId", equipmentId)
            .update()
        for ((slotIndex, owned) in resolved) {
            jdbc
                .sql(
                    """
                    insert into profile_badge_slot(equipment_id, slot_index, award_id, badge_id)
                    values (:equipmentId, :slotIndex, :awardId, :badgeId)
                    """.trimIndent(),
                ).param("equipmentId", equipmentId)
                .param("slotIndex", slotIndex)
                .param("awardId", owned.awardId)
                .param("badgeId", owned.badgeId)
                .update()
        }
        bumpVersion(equipmentId)
        return true
    }

    private fun ensureLocked(userId: UUID): EquipmentHeader {
        jdbc
            .sql(
                """
                insert into profile_equipment(equipment_id, user_id, scope_kind)
                values (:equipmentId, :userId, :scope)
                on conflict (user_id, scope_kind) do nothing
                """.trimIndent(),
            ).param("equipmentId", newProfileId())
            .param("userId", userId)
            .param("scope", GLOBAL_SCOPE)
            .update()
        return jdbc
            .sql(
                """
                select equipment_id, version, badge_slot_count, primary_slot_index
                from profile_equipment
                where user_id = :userId and scope_kind = :scope
                for update
                """.trimIndent(),
            ).param("userId", userId)
            .param("scope", GLOBAL_SCOPE)
            .query { rs, _ ->
                EquipmentHeader(
                    equipmentId = rs.getObject("equipment_id", UUID::class.java),
                    version = rs.getLong("version"),
                    badgeSlotCount = rs.getInt("badge_slot_count"),
                    primarySlotIndex = rs.getInt("primary_slot_index"),
                )
            }.single()
    }

    private fun loadSlots(equipmentId: UUID): List<EquippedBadgeSlot> =
        jdbc
            .sql(
                """
                select s.slot_index, s.award_id, s.badge_id, o.badge_visibility
                from profile_badge_slot s
                join profile_badge_ownership o on o.award_id = s.award_id
                where s.equipment_id = :equipmentId and o.status = 'ACTIVE'
                order by s.slot_index
                """.trimIndent(),
            ).param("equipmentId", equipmentId)
            .query { rs, _ ->
                EquippedBadgeSlot(
                    slotIndex = rs.getInt("slot_index"),
                    awardId = rs.getObject("award_id", UUID::class.java),
                    badgeId = rs.getObject("badge_id", UUID::class.java),
                    badgeVisibility = BadgeOwnershipVisibility.valueOf(rs.getString("badge_visibility")),
                )
            }.list()

    private fun bumpVersion(equipmentId: UUID) {
        jdbc
            .sql(
                """
                update profile_equipment
                set version = version + 1, updated_at = clock_timestamp()
                where equipment_id = :equipmentId
                """.trimIndent(),
            ).param("equipmentId", equipmentId)
            .update()
    }

    private data class EquipmentHeader(
        val equipmentId: UUID,
        val version: Long,
        val badgeSlotCount: Int,
        val primarySlotIndex: Int,
    )

    private data class EquipmentSnapshotRow(
        val revision: Long,
        val equipmentVersion: Long?,
        val badgeSlotCount: Int?,
        val primarySlotIndex: Int?,
        val slotIndex: Int?,
        val awardId: UUID?,
        val badgeId: UUID?,
        val badgeVisibility: BadgeOwnershipVisibility?,
    ) {
        fun toSlotOrNull(): EquippedBadgeSlot? =
            badgeVisibility?.let { visibility ->
                EquippedBadgeSlot(
                    slotIndex = requireNotNull(slotIndex),
                    awardId = requireNotNull(awardId),
                    badgeId = requireNotNull(badgeId),
                    badgeVisibility = visibility,
                )
            }
    }
}

@RestController
@RequestMapping(MY_EQUIPMENT)
class ProfileEquipmentController(
    private val profiles: Profiles,
) {
    @GetMapping
    fun get(
        @AuthenticationPrincipal jwt: Jwt,
    ): ResponseEntity<ProfileEquipment> = response(profiles.getEquipment(UUID.fromString(jwt.subject)))

    @PatchMapping(consumes = ["application/merge-patch+json"])
    fun patch(
        @AuthenticationPrincipal jwt: Jwt,
        @RequestHeader(HttpHeaders.IF_MATCH, required = false) ifMatch: String?,
        @RequestBody body: JsonNode,
    ): ResponseEntity<ProfileEquipment> {
        val profile = profiles.patchEquipment(UUID.fromString(jwt.subject), ifMatch, body)
        return response(ProfileEquipmentSnapshot(profile.userId, profile.revision, profile.equipment))
    }

    private fun response(snapshot: ProfileEquipmentSnapshot): ResponseEntity<ProfileEquipment> =
        ResponseEntity
            .ok()
            .cacheControl(CacheControl.noStore())
            .eTag(snapshot.etag())
            .body(snapshot.equipment)
}
