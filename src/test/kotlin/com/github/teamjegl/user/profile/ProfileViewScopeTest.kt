package com.github.teamjegl.user.profile

import org.assertj.core.api.Assertions.assertThat
import org.junit.jupiter.api.Test
import tools.jackson.databind.JsonNode
import tools.jackson.databind.json.JsonMapper
import java.time.Instant
import java.util.UUID

/** Checks that every card builder applies the same view scope rules to equipment and values derived from it. */
class ProfileViewScopeTest {
    private val json = JsonMapper.builder().build()
    private val ownerId = newProfileId()
    private val viewerId = newProfileId()
    private val channelId = newProfileId()
    private val awardId = newProfileId()
    private val badgeId = newProfileId()

    @Test
    fun `view scope rules give other viewers the same card as an unequipped profile`() {
        for (setting in Visibility.entries) {
            val unequipped = profile(ProfileEquipment(), setting)
            val equipped = profile(equipment(BadgeOwnershipVisibility.HIDDEN), setting)
            for (follower in listOf(false, true)) {
                assertThat(cards(equipped, viewerId, follower))
                    .describedAs("setting %s, follower %s", setting, follower)
                    .isEqualTo(cards(unequipped, viewerId, follower))
            }
        }
    }

    @Test
    fun `view scope rules keep every own item on the owner card`() {
        for (setting in Visibility.entries) {
            for (visibility in BadgeOwnershipVisibility.entries) {
                cards(profile(equipment(visibility), setting), ownerId, follower = false).forEach(::assertShown)
            }
        }
    }

    @Test
    fun `view scope rules follow the representative badge setting for each viewer`() {
        val shownTo =
            mapOf(
                Visibility.PUBLIC to setOf(false, true),
                Visibility.FOLLOWERS to setOf(true),
                Visibility.PRIVATE to emptySet(),
            )
        for ((setting, followers) in shownTo) {
            val profile = profile(equipment(BadgeOwnershipVisibility.PUBLIC), setting)
            for (follower in listOf(false, true)) {
                val assertion: (JsonNode) -> Unit = if (follower in followers) ::assertShown else ::assertNotShown
                cards(profile, viewerId, follower).forEach(assertion)
            }
        }
    }

    @Test
    fun `view scope rules apply the channel ceiling before the representative badge setting`() {
        val profile = profile(equipment(BadgeOwnershipVisibility.PUBLIC), Visibility.PUBLIC)
        for (ceiling in SpaceVisibilityCeiling.entries + null) {
            assertShown(channelCard(profile, ownerId, follower = false, ceiling = ceiling))
            val other = channelCard(profile, viewerId, follower = true, ceiling = ceiling)
            if (ceilingAllowsNonOwner(ceiling)) assertShown(other) else assertNotShown(other)
        }
    }

    private fun assertShown(card: JsonNode) {
        assertThat(card.path("representativeBadgeId").asString("")).isEqualTo(badgeId.toString())
        val equipment = card.path("equipment")
        assertThat(equipment.propertyNames()).containsExactlyInAnyOrderElementsOf(equipmentFields)
        val slot = equipment.path("badgeSlots").single()
        assertThat(slot.propertyNames()).containsExactlyInAnyOrder("slotIndex", "awardId", "badgeId")
        assertThat(slot.path("slotIndex").asInt()).isZero()
        assertThat(slot.path("awardId").asString("")).isEqualTo(awardId.toString())
        assertThat(slot.path("badgeId").asString("")).isEqualTo(badgeId.toString())
        val appearance = card.path("appearance")
        assertThat(appearance.path("themeSource").asString("")).isEqualTo("REPRESENTATIVE_BADGE")
        assertThat(appearance.path("themeBadgeAwardId").asString("")).isEqualTo(awardId.toString())
        assertThat(appearance.path("themeBadgeId").asString("")).isEqualTo(badgeId.toString())
    }

    private fun assertNotShown(card: JsonNode) {
        assertThat(card.has("representativeBadgeId")).isFalse()
        val equipment = card.path("equipment")
        assertThat(equipment.propertyNames()).containsExactlyInAnyOrderElementsOf(equipmentFields)
        assertThat(equipment.path("badgeSlots").isArray).isTrue()
        assertThat(equipment.path("badgeSlots").isEmpty).isTrue()
        val appearance = card.path("appearance")
        assertThat(appearance.path("themeSource").asString("")).isEqualTo("DEFAULT")
        assertThat(appearance.path("themeBadgeAwardId").isNull).isTrue()
        assertThat(appearance.path("themeBadgeId").isNull).isTrue()
    }

    @Test
    fun `only detail marks definitions after field and award privacy checks`() {
        val title = EquippedTitle(newProfileId(), newProfileId())
        for (setting in Visibility.entries) {
            for (display in BadgeOwnershipVisibility.entries) {
                val slot = EquippedBadgeSlot(0, awardId, badgeId, display)
                val equipped = profile(ProfileEquipment(badgeSlots = listOf(slot), equippedTitle = title), setting)
                val empty = profile(ProfileEquipment(), setting)
                for (follower in listOf(false, true)) {
                    assertThat(cards(equipped, viewerId, follower)).isEqualTo(cards(empty, viewerId, follower))
                    val detail = tree(equipped.publicView(viewerId, follower, detail = true))
                    val badge = setting.visibleTo(false, follower) && display == BadgeOwnershipVisibility.PUBLIC
                    assertThat(detail.at("/equipment/maskedItems"))
                        .isEqualTo(json.readTree("""{"badge":$badge,"title":true}"""))
                    assertThat(detail.toString())
                        .doesNotContain("$awardId", "$badgeId", "${title.awardId}", "${title.titleId}")
                }
                val own = tree(equipped.publicView(ownerId, detail = true))
                assertThat(own.toString())
                    .contains("$awardId", "${title.titleId}")
                    .doesNotContain("maskedItems", "definitionPublic")
            }
        }
    }

    private fun equipment(visibility: BadgeOwnershipVisibility) =
        ProfileEquipment(
            version = 1,
            badgeSlots = listOf(EquippedBadgeSlot(0, awardId, badgeId, visibility, definitionPublic = true)),
        )

    private fun profile(
        equipment: ProfileEquipment,
        representativeBadge: Visibility,
    ) = Profile(
        userId = ownerId,
        nickname = "ScopeUser",
        bio = null,
        preferences = Preferences("ko-KR", "Asia/Seoul"),
        growth = Growth(1, 0),
        createdAt = Instant.EPOCH,
        updatedAt = Instant.EPOCH,
        revision = 1,
        visibility = ProfileVisibility(representativeBadge = representativeBadge),
        equipment = equipment,
    )

    /** The profile card, also used for search items, and the channel card. */
    private fun cards(
        profile: Profile,
        viewer: UUID,
        follower: Boolean,
    ): List<JsonNode> =
        listOf(
            tree(profile.publicView(viewer, follower)),
            channelCard(profile, viewer, follower, SpaceVisibilityCeiling.MEMBERS_ONLY),
        )

    private fun channelCard(
        profile: Profile,
        viewer: UUID,
        follower: Boolean,
        ceiling: SpaceVisibilityCeiling?,
    ): JsonNode =
        tree(
            ChannelProfileRecord(userId = ownerId, channelId = channelId)
                .toResolvedPublicBody(profile, viewer, follower, ceiling),
        )

    private fun tree(body: Map<String, Any?>): JsonNode = json.readTree(json.writeValueAsString(body))

    private companion object {
        val equipmentFields = listOf("badgeSlotCount", "primarySlotIndex", "badgeSlots", "equippedTitle")
    }
}
