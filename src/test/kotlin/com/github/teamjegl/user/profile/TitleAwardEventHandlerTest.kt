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
import java.util.UUID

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
    fun `contract revocation fixtures map reason codes and leniently accepted fixtures to revocation`() {
        val expected =
            mapOf(
                "valid-operator-revoked" to TitleOwnershipStatus.REVOKED,
                "valid-policy-violation" to TitleOwnershipStatus.REVOKED,
                "valid-definition-deactivated-with-causation" to TitleOwnershipStatus.INACTIVE,
                "invalid-unlisted-reason-code" to TitleOwnershipStatus.REVOKED,
                "invalid-causationid" to TitleOwnershipStatus.REVOKED,
                "invalid-free-text-reason" to TitleOwnershipStatus.REVOKED,
                "invalid-missing-revocation-id" to TitleOwnershipStatus.REVOKED,
            )
        for ((name, status) in expected) {
            val ownership = mock(TitleOwnership::class.java)
            val handler = TitleAwardEventHandler(json, ownership)
            val revocation =
                TitleAwardRevocation(
                    eventId = UUID.fromString("01940ba5-6000-7000-8000-000000000001"),
                    awardId = UUID.fromString(FIXTURE_AWARD),
                    titleId = UUID.fromString("01940ba5-5000-7000-8000-000000000003"),
                    userId = UUID.fromString("01940ba5-5000-7000-8000-000000000004"),
                    version = 2L,
                    status = status,
                    revokedAt = Instant.parse("2026-12-20T00:00:00Z"),
                )
            `when`(ownership.recordRevocation(revocation)).thenReturn(true)
            assertThat(handler.handle(FIXTURE_AWARD, revocationFixture(name))).describedAs(name).isTrue()
            verify(ownership).recordRevocation(revocation)
        }
    }

    @Test
    fun `rejects contract-invalid revocation fixtures and mismatched keys`() {
        val ownership = mock(TitleOwnership::class.java)
        val handler = TitleAwardEventHandler(json, ownership)
        val invalid =
            listOf(
                "invalid-version-1",
                "invalid-revoked-at-not-utc",
                "invalid-title-service-source",
                "invalid-missing-award-id",
                "invalid-granted-type",
            )
        for (name in invalid) {
            assertThatThrownBy { handler.handle(FIXTURE_AWARD, revocationFixture(name)) }
                .describedAs(name)
                .isInstanceOf(InvalidTitleAwardEvent::class.java)
        }
        val valid = revocationFixture("valid-operator-revoked")
        val malformed =
            listOf(
                valid.replace("\"reasonCode\": \"OPERATOR_REVOKED\"", "\"reasonCode\": 7"),
                valid.replace("\"reasonCode\": \"OPERATOR_REVOKED\"", "\"reasonCode\": \" \""),
                valid.replace(
                    "event:title.award.revoked.v1",
                    "event:title.award.granted.v1",
                ),
            )
        for (payload in malformed) {
            assertThatThrownBy { handler.handle(FIXTURE_AWARD, payload) }
                .isInstanceOf(InvalidTitleAwardEvent::class.java)
        }
        assertThatThrownBy { handler.handle(newProfileId().toString(), valid) }
            .isInstanceOf(InvalidTitleAwardEvent::class.java)
        verifyNoInteractions(ownership)
    }

    @Test
    fun `receive applies title grant and revocation independently according to consumer flags`() {
        val eventId = newProfileId()
        val awardId = newProfileId()
        val titleId = newProfileId()
        val userId = newProfileId()
        val grantBody = validTitleGrant(eventId.toString(), awardId.toString(), titleId.toString(), userId.toString())
        val expectedGrant =
            TitleAwardGrant(
                eventId = eventId,
                awardId = awardId,
                titleId = titleId,
                userId = userId,
                version = 1L,
                grantedAt = Instant.parse("2026-12-14T08:00:00Z"),
            )
        val revocationBody = revocationFixture("valid-operator-revoked")
        val expectedRevocation =
            TitleAwardRevocation(
                eventId = UUID.fromString("01940ba5-6000-7000-8000-000000000001"),
                awardId = UUID.fromString(FIXTURE_AWARD),
                titleId = UUID.fromString("01940ba5-5000-7000-8000-000000000003"),
                userId = UUID.fromString("01940ba5-5000-7000-8000-000000000004"),
                version = 2L,
                status = TitleOwnershipStatus.REVOKED,
                revokedAt = Instant.parse("2026-12-20T00:00:00Z"),
            )

        val grantOnlyOwnership = mock(TitleOwnership::class.java)
        val grantOnly =
            TitleAwardEventHandler(json, grantOnlyOwnership, grantEnabled = true, revocationEnabled = false)
        grantOnly.receive(FIXTURE_AWARD, revocationBody)
        verifyNoInteractions(grantOnlyOwnership)
        grantOnly.receive(awardId.toString(), grantBody)
        verify(grantOnlyOwnership).recordGrant(expectedGrant)

        val revocationOnlyOwnership = mock(TitleOwnership::class.java)
        val revocationOnly =
            TitleAwardEventHandler(json, revocationOnlyOwnership, grantEnabled = false, revocationEnabled = true)
        revocationOnly.receive(awardId.toString(), grantBody)
        verifyNoInteractions(revocationOnlyOwnership)
        revocationOnly.receive(FIXTURE_AWARD, revocationBody)
        verify(revocationOnlyOwnership).recordRevocation(expectedRevocation)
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

    private fun revocationFixture(name: String): String =
        requireNotNull(javaClass.getResource("/contracts/title.award.revoked.v1/$name.json")) { name }.readText()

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

    private companion object {
        const val FIXTURE_AWARD = "01940ba5-5000-7000-8000-000000000002"
    }
}
