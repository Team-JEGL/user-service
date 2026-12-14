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
import java.sql.ResultSet
import java.sql.Types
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

data class EquippedTitle(
    val awardId: UUID,
    val titleId: UUID,
)

enum class ProfileThemeSource {
    DEFAULT,
    REPRESENTATIVE_BADGE,
}

/**
 * Appearance references derived from visible equipment per U-01 (D-V41-33) and U-04 (D-V41-36).
 * Hero/card theme is driven exclusively by the visible representative badge; equipped title drives
 * nickname subtitle text style only and never overrides the theme source.
 */
data class ProfileAppearance(
    val themeSource: ProfileThemeSource,
    val themeBadgeAwardId: UUID?,
    val themeBadgeId: UUID?,
    val titleStyleAwardId: UUID?,
    val titleStyleTitleId: UUID?,
)

data class PublicProfileEquipment(
    val badgeSlotCount: Int = DEFAULT_BADGE_SLOT_COUNT,
    val primarySlotIndex: Int = PRIMARY_BADGE_SLOT_INDEX,
    val badgeSlots: List<EquippedBadgeSlot> = emptyList(),
    val equippedTitle: EquippedTitle? = null,
)

data class ProfileEquipment(
    val version: Long = 0,
    val badgeSlotCount: Int = DEFAULT_BADGE_SLOT_COUNT,
    val primarySlotIndex: Int = PRIMARY_BADGE_SLOT_INDEX,
    val badgeSlots: List<EquippedBadgeSlot> = emptyList(),
    val equippedTitle: EquippedTitle? = null,
) {
    fun primarySlot(): EquippedBadgeSlot? = badgeSlots.firstOrNull { it.slotIndex == primarySlotIndex }

    fun visibleTo(
        owner: Boolean,
        includeBadges: Boolean = true,
    ): ProfileEquipment =
        when {
            owner -> this
            !includeBadges -> copy(badgeSlots = emptyList())
            else -> copy(badgeSlots = badgeSlots.filter { it.visibleTo(owner = false) })
        }

    fun publicCardEquipment(): PublicProfileEquipment =
        PublicProfileEquipment(
            badgeSlotCount = badgeSlotCount,
            primarySlotIndex = primarySlotIndex,
            badgeSlots = badgeSlots,
            equippedTitle = equippedTitle,
        )

    fun appearance(): ProfileAppearance {
        val primary = primarySlot()
        return ProfileAppearance(
            themeSource =
                if (primary != null) ProfileThemeSource.REPRESENTATIVE_BADGE else ProfileThemeSource.DEFAULT,
            themeBadgeAwardId = primary?.awardId,
            themeBadgeId = primary?.badgeId,
            titleStyleAwardId = equippedTitle?.awardId,
            titleStyleTitleId = equippedTitle?.titleId,
        )
    }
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

sealed interface EquipmentTitlePatch {
    data object Unchanged : EquipmentTitlePatch

    data object Clear : EquipmentTitlePatch

    data class Equip(
        val awardId: UUID,
    ) : EquipmentTitlePatch
}

data class EquipmentPatchRequest(
    val badgeSlots: List<BadgeSlotSelection>? = null,
    val title: EquipmentTitlePatch = EquipmentTitlePatch.Unchanged,
)

internal object EquipmentPatch {
    private val rootFields = setOf("badgeSlots", "equippedTitleAwardId")
    private val slotFields = setOf("slotIndex", "awardId")

    fun parse(body: JsonNode): EquipmentPatchRequest {
        if (!body.isObject || body.isEmpty || body.propertyNames().any { it !in rootFields }) invalid()
        val badgeSlots =
            if (body.has("badgeSlots")) {
                parseBadgeSlots(body.get("badgeSlots"))
            } else {
                null
            }
        val title =
            if (body.has("equippedTitleAwardId")) {
                parseTitle(body.get("equippedTitleAwardId"))
            } else {
                EquipmentTitlePatch.Unchanged
            }
        return EquipmentPatchRequest(badgeSlots = badgeSlots, title = title)
    }

    private fun parseBadgeSlots(slotsNode: JsonNode?): List<BadgeSlotSelection> {
        if (slotsNode == null || !slotsNode.isArray) invalid("/badgeSlots")
        val selections = slotsNode.mapIndexed(::parseSlot)
        if (selections.map { it.slotIndex }.distinct().size != selections.size) invalid("/badgeSlots")
        return selections.sortedBy { it.slotIndex }
    }

    private fun parseTitle(node: JsonNode?): EquipmentTitlePatch =
        when {
            node == null || node.isNull -> {
                EquipmentTitlePatch.Clear
            }

            node.isString && uuid7.matches(node.asString("")) -> {
                EquipmentTitlePatch.Equip(UUID.fromString(node.asString("")))
            }

            else -> {
                invalid("/equippedTitleAwardId")
            }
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
    private val titleOwnership: TitleOwnership,
) {
    fun load(userId: UUID): ProfileEquipment = loadSnapshot(userId).equipment

    fun loadSnapshot(userId: UUID): ProfileEquipmentSnapshot {
        val rows =
            jdbc
                .sql(
                    """
                    select
                        p.user_id,
                        p.revision,
                        e.version as equipment_version,
                        e.badge_slot_count,
                        e.primary_slot_index,
                        e.equipped_title_award_id,
                        e.equipped_title_id,
                        t.status as title_status,
                        s.slot_index,
                        s.award_id,
                        s.badge_id,
                        o.badge_visibility
                    from profile p
                    left join profile_equipment e
                        on e.user_id = p.user_id and e.scope_kind = :scope
                    left join profile_title_ownership t
                        on t.award_id = e.equipped_title_award_id and t.status = 'ACTIVE'
                    left join profile_badge_slot s
                        on s.equipment_id = e.equipment_id
                    left join profile_badge_ownership o
                        on o.award_id = s.award_id and o.status = 'ACTIVE'
                    where p.user_id = :userId
                    order by s.slot_index
                    """.trimIndent(),
                ).param("userId", userId)
                .param("scope", GLOBAL_SCOPE)
                .query { rs, _ -> rs.toEquipmentSnapshotRow() }
                .list()
        val first = rows.firstOrNull() ?: throw ProfileProblem(HttpStatus.NOT_FOUND, "USER_PROFILE_NOT_FOUND")
        return ProfileEquipmentSnapshot(userId, first.revision, rows.toProfileEquipment())
    }

    fun loadByUserIds(userIds: Collection<UUID>): Map<UUID, ProfileEquipment> {
        if (userIds.isEmpty()) return emptyMap()
        val rows =
            jdbc
                .sql(
                    """
                    select
                        p.user_id,
                        p.revision,
                        e.version as equipment_version,
                        e.badge_slot_count,
                        e.primary_slot_index,
                        e.equipped_title_award_id,
                        e.equipped_title_id,
                        t.status as title_status,
                        s.slot_index,
                        s.award_id,
                        s.badge_id,
                        o.badge_visibility
                    from profile p
                    left join profile_equipment e
                        on e.user_id = p.user_id and e.scope_kind = :scope
                    left join profile_title_ownership t
                        on t.award_id = e.equipped_title_award_id and t.status = 'ACTIVE'
                    left join profile_badge_slot s
                        on s.equipment_id = e.equipment_id
                    left join profile_badge_ownership o
                        on o.award_id = s.award_id and o.status = 'ACTIVE'
                    where p.user_id in (:userIds)
                    order by p.user_id, s.slot_index
                    """.trimIndent(),
                ).param("userIds", userIds)
                .param("scope", GLOBAL_SCOPE)
                .query { rs, _ -> rs.toEquipmentSnapshotRow() }
                .list()
        return rows.groupBy { it.userId }.mapValues { (_, group) -> group.toProfileEquipment() }
    }

    fun activeBadgeCount(userId: UUID): Int = ownership.countActive(userId)

    fun applyPatch(
        userId: UUID,
        request: EquipmentPatchRequest,
    ): Boolean {
        val header = ensureLocked(userId)
        val resolvedBadges = request.badgeSlots?.let { resolveBadges(userId, header, it) }
        val resolvedTitle =
            when (val title = request.title) {
                EquipmentTitlePatch.Unchanged, EquipmentTitlePatch.Clear -> {
                    null
                }

                is EquipmentTitlePatch.Equip -> {
                    titleOwnership.findActiveAward(userId, title.awardId)
                        ?: conflict("USER_TITLE_NOT_OWNED")
                }
            }
        val badgesChanged = resolvedBadges != null && replaceSlots(header.equipmentId, resolvedBadges)
        val titleChanged = jdbc.applyTitlePatch(header, request.title, resolvedTitle)
        if (!badgesChanged && !titleChanged) return false
        jdbc.bumpEquipmentVersion(header.equipmentId)
        return true
    }

    fun equipRepresentativeBadge(
        userId: UUID,
        candidateId: UUID,
    ): Boolean {
        val award =
            ownership.resolveForRepresentativeBadge(userId, candidateId)
                ?: conflict("USER_REPRESENTATIVE_BADGE_NOT_OWNED")
        val header = ensureLocked(userId)
        val changed = replaceSlots(header.equipmentId, listOf(header.primarySlotIndex to award))
        if (changed) jdbc.bumpEquipmentVersion(header.equipmentId)
        return changed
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
        jdbc.bumpEquipmentVersion(header.equipmentId)
        return true
    }

    private fun resolveBadges(
        userId: UUID,
        header: EquipmentHeader,
        selections: List<BadgeSlotSelection>,
    ): List<Pair<Int, OwnedBadgeAward>> {
        if (selections.size > header.badgeSlotCount || selections.any { it.slotIndex >= header.badgeSlotCount }) {
            conflict("USER_BADGE_SLOT_LIMIT_EXCEEDED")
        }
        val resolved =
            selections.map { selection ->
                val owned =
                    ownership.findActiveAward(userId, selection.awardId)
                        ?: conflict("USER_REPRESENTATIVE_BADGE_NOT_OWNED")
                selection.slotIndex to owned
            }
        if (resolved.map { it.second.badgeId }.distinct().size != resolved.size) {
            conflict("USER_BADGE_DUPLICATE_EQUIPPED")
        }
        return resolved
    }

    private fun replaceSlots(
        equipmentId: UUID,
        resolved: List<Pair<Int, OwnedBadgeAward>>,
    ): Boolean {
        val current = jdbc.loadActiveBadgeSlots(equipmentId).map { it.slotIndex to it.awardId }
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
                select equipment_id, version, badge_slot_count, primary_slot_index,
                    equipped_title_award_id, equipped_title_id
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
                    equippedTitleAwardId = rs.getObject("equipped_title_award_id", UUID::class.java),
                    equippedTitleId = rs.getObject("equipped_title_id", UUID::class.java),
                )
            }.single()
    }
}

private data class EquipmentHeader(
    val equipmentId: UUID,
    val version: Long,
    val badgeSlotCount: Int,
    val primarySlotIndex: Int,
    val equippedTitleAwardId: UUID?,
    val equippedTitleId: UUID?,
)

private fun JdbcClient.applyTitlePatch(
    header: EquipmentHeader,
    patch: EquipmentTitlePatch,
    owned: OwnedTitleAward?,
): Boolean {
    val targetAwardId = owned?.awardId
    val targetTitleId = owned?.titleId
    val changed =
        patch != EquipmentTitlePatch.Unchanged &&
            (header.equippedTitleAwardId != targetAwardId || header.equippedTitleId != targetTitleId)
    if (changed) {
        sql(
            """
            update profile_equipment
            set equipped_title_award_id = :awardId,
                equipped_title_id = :titleId
            where equipment_id = :equipmentId
            """.trimIndent(),
        ).param("awardId", targetAwardId, Types.OTHER)
            .param("titleId", targetTitleId, Types.OTHER)
            .param("equipmentId", header.equipmentId)
            .update()
    }
    return changed
}

private fun JdbcClient.loadActiveBadgeSlots(equipmentId: UUID): List<EquippedBadgeSlot> =
    sql(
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

private fun JdbcClient.bumpEquipmentVersion(equipmentId: UUID) {
    sql(
        """
        update profile_equipment
        set version = version + 1, updated_at = clock_timestamp()
        where equipment_id = :equipmentId
        """.trimIndent(),
    ).param("equipmentId", equipmentId)
        .update()
}

private fun conflict(code: String): Nothing = throw ProfileProblem(HttpStatus.CONFLICT, code)

private data class EquipmentSnapshotRow(
    val userId: UUID,
    val revision: Long,
    val equipmentVersion: Long?,
    val badgeSlotCount: Int?,
    val primarySlotIndex: Int?,
    val equippedTitleAwardId: UUID?,
    val equippedTitleId: UUID?,
    val titleStatus: TitleOwnershipStatus?,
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

    fun toTitleOrNull(): EquippedTitle? =
        if (titleStatus == TitleOwnershipStatus.ACTIVE && equippedTitleAwardId != null && equippedTitleId != null) {
            EquippedTitle(equippedTitleAwardId, equippedTitleId)
        } else {
            null
        }
}

private fun List<EquipmentSnapshotRow>.toProfileEquipment(): ProfileEquipment {
    val first = first()
    return ProfileEquipment(
        version = first.equipmentVersion ?: 0L,
        badgeSlotCount = first.badgeSlotCount ?: DEFAULT_BADGE_SLOT_COUNT,
        primarySlotIndex = first.primarySlotIndex ?: PRIMARY_BADGE_SLOT_INDEX,
        badgeSlots = mapNotNull { it.toSlotOrNull() },
        equippedTitle = first.toTitleOrNull(),
    )
}

private fun ResultSet.toEquipmentSnapshotRow(): EquipmentSnapshotRow =
    EquipmentSnapshotRow(
        userId = getObject("user_id", UUID::class.java),
        revision = getLong("revision"),
        equipmentVersion = getObject("equipment_version", Long::class.javaObjectType),
        badgeSlotCount = getObject("badge_slot_count", Int::class.javaObjectType),
        primarySlotIndex = getObject("primary_slot_index", Int::class.javaObjectType),
        equippedTitleAwardId = getObject("equipped_title_award_id", UUID::class.java),
        equippedTitleId = getObject("equipped_title_id", UUID::class.java),
        titleStatus = getString("title_status")?.let(TitleOwnershipStatus::valueOf),
        slotIndex = getObject("slot_index", Int::class.javaObjectType),
        awardId = getObject("award_id", UUID::class.java),
        badgeId = getObject("badge_id", UUID::class.java),
        badgeVisibility = getString("badge_visibility")?.let(BadgeOwnershipVisibility::valueOf),
    )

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
