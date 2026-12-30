package com.github.teamjegl.user.profile

import org.assertj.core.api.Assertions.assertThat
import org.junit.jupiter.api.Test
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
    fun `공개 범위 규칙 적용 - 타인 응답은 미장착 응답과 같다`() {
        val unequipped = profile(ProfileEquipment())
        val equipped = profile(equipment(BadgeOwnershipVisibility.HIDDEN))
        for (follower in listOf(false, true)) {
            assertThat(card(equipped, viewerId, follower)).isEqualTo(card(unequipped, viewerId, follower))
            val body = channelBody(equipped, viewerId, follower)
            val expected = channelBody(unequipped, viewerId, follower)
            assertThat(json.writeValueAsString(body)).isEqualTo(json.writeValueAsString(expected))
        }
    }

    @Test
    fun `공개 범위 규칙 적용 - 본인 응답에는 자기 항목이 모두 있다`() {
        val equipped = profile(equipment(BadgeOwnershipVisibility.HIDDEN))
        val bodies =
            listOf(
                card(equipped, ownerId, follower = false),
                json.writeValueAsString(channelBody(equipped, ownerId, follower = false)),
            )
        for (body in bodies) assertThat(body).contains(awardId.toString(), badgeId.toString())
    }

    @Test
    fun `공개 범위 규칙 적용 - 공개 항목은 소유자의 대표 배지 설정을 따른다`() {
        val equipment = equipment(BadgeOwnershipVisibility.PUBLIC)
        val open = profile(equipment)
        val closed = profile(equipment, ProfileVisibility(representativeBadge = Visibility.PRIVATE))
        for (body in listOf(card(open, viewerId, false), channelJson(open))) {
            assertThat(body).contains(awardId.toString(), badgeId.toString())
        }
        for (body in listOf(card(closed, viewerId, false), channelJson(closed))) {
            assertThat(body).doesNotContain(awardId.toString(), badgeId.toString())
        }
    }

    private fun equipment(visibility: BadgeOwnershipVisibility) =
        ProfileEquipment(badgeSlots = listOf(EquippedBadgeSlot(0, awardId, badgeId, visibility)))

    private fun profile(
        equipment: ProfileEquipment,
        visibility: ProfileVisibility = ProfileVisibility(),
    ) = Profile(
        userId = ownerId,
        nickname = "ScopeUser",
        bio = null,
        preferences = Preferences("ko-KR", "Asia/Seoul"),
        growth = Growth(1, 0),
        createdAt = Instant.EPOCH,
        updatedAt = Instant.EPOCH,
        revision = 1,
        visibility = visibility,
        equipment = equipment,
    )

    private fun card(
        profile: Profile,
        viewer: UUID,
        follower: Boolean,
    ): String = json.writeValueAsString(profile.publicView(viewer, follower))

    private fun channelJson(profile: Profile): String = json.writeValueAsString(channelBody(profile, viewerId, false))

    private fun channelBody(
        profile: Profile,
        viewer: UUID,
        follower: Boolean,
    ): Map<String, Any?> =
        ChannelProfileRecord(userId = ownerId, channelId = channelId)
            .toResolvedPublicBody(profile, viewer, follower, SpaceVisibilityCeiling.MEMBERS_ONLY)
}
