package com.github.teamjegl.user.profile

import org.assertj.core.api.Assertions.assertThat
import org.assertj.core.api.Assertions.assertThatThrownBy
import org.junit.jupiter.api.Test
import org.mockito.Mockito.mock
import org.mockito.Mockito.verify
import org.mockito.Mockito.verifyNoInteractions
import tools.jackson.databind.json.JsonMapper
import java.time.Instant

class BadgeAwardConsumerTest {
    private val json = JsonMapper.builder().build()

    @Test
    fun `accepts valid tier and ignores unrelated event types`() {
        val ownership = mock(BadgeOwnership::class.java)
        val consumer = BadgeAwardConsumer(json, ownership)
        val awardId = newProfileId()
        val badgeId = newProfileId()
        val userId = newProfileId()
        val eventId = newProfileId()
        val sourceId = newProfileId()

        consumer.receive(awardId.toString(), """{"type":"badge.award.future.v1"}""")
        verifyNoInteractions(ownership)

        val longTier = "tier-" + "a".repeat(65)
        val largeSequence = Int.MAX_VALUE.toLong() + 1L
        val body =
            """
            {
              "specversion":"1.0",
              "id":"$eventId",
              "source":"/badge-service",
              "type":"badge.award.granted.v1",
              "subject":"award/$awardId",
              "time":"2026-12-14T08:00:00Z",
              "datacontenttype":"application/json",
              "dataschema":"urn:team-jegl:contracts:badge-service:event:badge.award.granted.v1",
              "partitionkey":"$awardId",
              "data":{
                "awardId":"$awardId",
                "badgeId":"$badgeId",
                "userId":"$userId",
                "tier":"$longTier",
                "badgeVisibility":"PUBLIC",
                "awardSequence":$largeSequence,
                "source":{"type":"ADMIN_GRANT","id":"$sourceId"},
                "grantedAt":"2026-12-14T08:00:00Z"
              }
            }
            """.trimIndent()
        consumer.receive(awardId.toString(), body)
        verify(ownership).recordGrant(
            BadgeAwardGrant(
                eventId = eventId,
                awardId = awardId,
                badgeId = badgeId,
                userId = userId,
                tier = longTier,
                visibility = BadgeOwnershipVisibility.PUBLIC,
                awardSequence = largeSequence,
                sourceType = "ADMIN_GRANT",
                sourceId = sourceId,
                grantedAt = Instant.parse("2026-12-14T08:00:00Z"),
            ),
        )
    }

    @Test
    fun `rejects malformed badge award payloads`() {
        val ownership = mock(BadgeOwnership::class.java)
        val consumer = BadgeAwardConsumer(json, ownership)
        val awardId = newProfileId()
        val base = validAdminGrant(awardId.toString())
        val invalidPayloads =
            listOf(
                "{not-json",
                "[]",
                base.replace("\"/badge-service\"", "\"/reward-service\""),
                base.replace("\"tier\":null,", ""),
                base.replace("\"tier\":null", "\"tier\":\"\""),
                base.replace("\"tier\":null", "\"tier\":\"BAD_TIER\""),
                base.replace("\"badgeVisibility\":\"PUBLIC\"", "\"badgeVisibility\":\"PRIVATE\""),
                base.replace("\"awardSequence\":1", "\"awardSequence\":0"),
                base.replace("\"awardSequence\":1", "\"awardSequence\":9223372036854775808"),
                base.replace("\"ADMIN_GRANT\"", "\"UNKNOWN_SOURCE\""),
                base.replace("2026-12-14T08:00:00Z", "2026-12-14T08:00:00+09:00"),
            )
        for (payload in invalidPayloads) {
            assertThatThrownBy { consumer.receive(awardId.toString(), payload) }
                .isInstanceOf(InvalidBadgeAwardEvent::class.java)
        }
        assertThatThrownBy { consumer.receive(newProfileId().toString(), base) }
            .isInstanceOf(InvalidBadgeAwardEvent::class.java)
        verifyNoInteractions(ownership)
    }

    @Test
    fun `equipment visibility helper hides hidden badges from non-owners`() {
        val publicSlot = EquippedBadgeSlot(0, newProfileId(), newProfileId(), BadgeOwnershipVisibility.PUBLIC)
        val hiddenSlot = EquippedBadgeSlot(0, newProfileId(), newProfileId(), BadgeOwnershipVisibility.HIDDEN)
        assertThat(ProfileEquipment(badgeSlots = listOf(publicSlot)).visibleTo(owner = false).badgeSlots)
            .containsExactly(publicSlot)
        assertThat(ProfileEquipment(badgeSlots = listOf(hiddenSlot)).visibleTo(owner = true).badgeSlots)
            .containsExactly(hiddenSlot)
        assertThat(ProfileEquipment(badgeSlots = listOf(hiddenSlot)).visibleTo(owner = false).badgeSlots)
            .isEmpty()
    }

    private fun validAdminGrant(awardId: String): String =
        """
        {
          "specversion":"1.0",
          "id":"${newProfileId()}",
          "source":"/badge-service",
          "type":"badge.award.granted.v1",
          "subject":"award/$awardId",
          "time":"2026-12-14T08:00:00Z",
          "datacontenttype":"application/json",
          "dataschema":"urn:team-jegl:contracts:badge-service:event:badge.award.granted.v1",
          "partitionkey":"$awardId",
          "data":{
            "awardId":"$awardId",
            "badgeId":"${newProfileId()}",
            "userId":"${newProfileId()}",
            "tier":null,
            "badgeVisibility":"PUBLIC",
            "awardSequence":1,
            "source":{"type":"ADMIN_GRANT","id":"${newProfileId()}"},
            "grantedAt":"2026-12-14T08:00:00Z"
          }
        }
        """.trimIndent()
}
