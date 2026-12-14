package com.github.teamjegl.user.profile

import org.assertj.core.api.Assertions.assertThat
import org.assertj.core.api.Assertions.assertThatThrownBy
import org.junit.jupiter.api.Test
import org.mockito.Mockito.mock
import org.mockito.Mockito.verify
import org.mockito.Mockito.verifyNoInteractions
import org.mockito.Mockito.`when`
import tools.jackson.databind.json.JsonMapper
import java.time.Instant

class TitleAwardEventHandlerTest {
    private val json = JsonMapper.builder().build()

    @Test
    fun `accepts valid draft title award event and ignores unrelated event types`() {
        val ownership = mock(TitleOwnership::class.java)
        val handler = TitleAwardEventHandler(json, ownership)
        val eventId = newProfileId()
        val awardId = newProfileId()
        val titleId = newProfileId()
        val userId = newProfileId()

        assertThat(handler.handle(awardId.toString(), """{"type":"title.award.future.v1"}""")).isFalse()
        verifyNoInteractions(ownership)

        val expected =
            TitleAwardGrant(
                eventId = eventId,
                awardId = awardId,
                titleId = titleId,
                userId = userId,
                version = 1L,
                grantedAt = Instant.parse("2026-12-14T08:00:00Z"),
            )
        `when`(ownership.recordGrant(expected)).thenReturn(true)

        val body = validTitleGrant(eventId.toString(), awardId.toString(), titleId.toString(), userId.toString())
        assertThat(handler.handle(awardId.toString(), body)).isTrue()
        verify(ownership).recordGrant(expected)
    }

    @Test
    fun `rejects malformed title award payloads`() {
        val ownership = mock(TitleOwnership::class.java)
        val handler = TitleAwardEventHandler(json, ownership)
        val awardId = newProfileId()
        val base =
            validTitleGrant(
                newProfileId().toString(),
                awardId.toString(),
                newProfileId().toString(),
                newProfileId().toString(),
            )
        val invalidPayloads =
            listOf(
                "{not-json",
                "[]",
                base.replace("\"/reward-service\"", "\"/badge-service\""),
                base.replace("\"title-award/$awardId\"", "\"award/$awardId\""),
                base.replace("\"version\":1", "\"version\":2"),
                base.replace("\"version\":1", "\"version\":0"),
                base.replace("\"version\":1", "\"version\":9223372036854775808"),
                base.replace("\"version\":1", "\"version\":\"1\""),
                base.replace("2026-12-14T08:00:00Z", "2026-12-14T08:00:00+09:00"),
                base.replace("\"specversion\":\"1.0\"", "\"specversion\":\"2.0\""),
            )
        for (payload in invalidPayloads) {
            assertThatThrownBy { handler.handle(awardId.toString(), payload) }
                .isInstanceOf(InvalidTitleAwardEvent::class.java)
        }
        assertThatThrownBy { handler.handle(newProfileId().toString(), base) }
            .isInstanceOf(InvalidTitleAwardEvent::class.java)
        verifyNoInteractions(ownership)
    }

    @Test
    fun `appearance role separation and visibility rules isolate badge theme from title style`() {
        val badgeAward = newProfileId()
        val badgeId = newProfileId()
        val titleAward = newProfileId()
        val titleId = newProfileId()
        val hiddenBadge = EquippedBadgeSlot(0, badgeAward, badgeId, BadgeOwnershipVisibility.HIDDEN)
        val equippedTitle = EquippedTitle(titleAward, titleId)
        val equipment = ProfileEquipment(badgeSlots = listOf(hiddenBadge), equippedTitle = equippedTitle)

        val ownerAppearance = equipment.visibleTo(owner = true, includeBadges = false).appearance()
        assertThat(ownerAppearance.themeSource).isEqualTo(ProfileThemeSource.REPRESENTATIVE_BADGE)
        assertThat(ownerAppearance.themeBadgeAwardId).isEqualTo(badgeAward)
        assertThat(ownerAppearance.themeBadgeId).isEqualTo(badgeId)
        assertThat(ownerAppearance.titleStyleAwardId).isEqualTo(titleAward)
        assertThat(ownerAppearance.titleStyleTitleId).isEqualTo(titleId)

        val nonOwnerHiddenBadge = equipment.visibleTo(owner = false, includeBadges = true).appearance()
        assertThat(nonOwnerHiddenBadge.themeSource).isEqualTo(ProfileThemeSource.DEFAULT)
        assertThat(nonOwnerHiddenBadge.themeBadgeAwardId).isNull()
        assertThat(nonOwnerHiddenBadge.themeBadgeId).isNull()
        assertThat(nonOwnerHiddenBadge.titleStyleAwardId).isEqualTo(titleAward)
        assertThat(nonOwnerHiddenBadge.titleStyleTitleId).isEqualTo(titleId)

        val publicBadgeEquipment =
            ProfileEquipment(
                badgeSlots = listOf(EquippedBadgeSlot(0, badgeAward, badgeId, BadgeOwnershipVisibility.PUBLIC)),
                equippedTitle = equippedTitle,
            )
        val privateBadgeSetting = publicBadgeEquipment.visibleTo(owner = false, includeBadges = false)
        assertThat(privateBadgeSetting.badgeSlots).isEmpty()
        assertThat(privateBadgeSetting.equippedTitle).isEqualTo(equippedTitle)
        assertThat(privateBadgeSetting.appearance().themeSource).isEqualTo(ProfileThemeSource.DEFAULT)
    }

    @Test
    fun `visibility helper handles public followers and private policies`() {
        assertThat(Visibility.PUBLIC.visibleTo(owner = false, follower = false)).isTrue()
        assertThat(Visibility.FOLLOWERS.visibleTo(owner = false, follower = false)).isFalse()
        assertThat(Visibility.FOLLOWERS.visibleTo(owner = false, follower = true)).isTrue()
        assertThat(Visibility.FOLLOWERS.visibleTo(owner = true, follower = false)).isTrue()
        assertThat(Visibility.PRIVATE.visibleTo(owner = false, follower = true)).isFalse()
        assertThat(Visibility.PRIVATE.visibleTo(owner = true, follower = false)).isTrue()
    }

    private fun validTitleGrant(
        eventId: String,
        awardId: String,
        titleId: String,
        userId: String,
    ): String =
        """
        {
          "specversion":"1.0",
          "id":"$eventId",
          "source":"/reward-service",
          "type":"title.award.granted.v1",
          "subject":"title-award/$awardId",
          "time":"2026-12-14T08:00:00Z",
          "datacontenttype":"application/json",
          "dataschema":"urn:team-jegl:contracts:reward-service:event:title.award.granted.v1",
          "partitionkey":"$awardId",
          "data":{
            "awardId":"$awardId",
            "titleId":"$titleId",
            "userId":"$userId",
            "version":1,
            "grantedAt":"2026-12-14T08:00:00Z"
          }
        }
        """.trimIndent()
}
