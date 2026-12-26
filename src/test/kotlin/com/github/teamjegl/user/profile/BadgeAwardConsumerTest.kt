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

        assertThat(consumer.handle(awardId.toString(), """{"type":"badge.award.future.v1"}""")).isFalse()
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
    fun `rejects malformed badge award payloads and null records`() {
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
        assertThatThrownBy { consumer.receive(awardId.toString(), null) }
            .isInstanceOf(InvalidBadgeAwardEvent::class.java)
        assertThatThrownBy { consumer.receive(newProfileId().toString(), base) }
            .isInstanceOf(InvalidBadgeAwardEvent::class.java)
        verifyNoInteractions(ownership)
    }

    @Test
    fun `contract revocation fixtures map reason codes and leniently accepted fixtures to revocation`() {
        val expected =
            mapOf(
                "valid-operator-revoked" to BadgeOwnershipStatus.REVOKED,
                "valid-policy-violation" to BadgeOwnershipStatus.REVOKED,
                "valid-definition-deactivated-with-causation" to BadgeOwnershipStatus.INACTIVE,
                "invalid-unlisted-reason-code" to BadgeOwnershipStatus.REVOKED,
                "invalid-causationid" to BadgeOwnershipStatus.REVOKED,
                "invalid-free-text-reason" to BadgeOwnershipStatus.REVOKED,
                "invalid-missing-revocation-id" to BadgeOwnershipStatus.REVOKED,
            )
        for ((name, status) in expected) {
            val ownership = mock(BadgeOwnership::class.java)
            val consumer = BadgeAwardConsumer(json, ownership)
            val revocation =
                BadgeAwardRevocation(
                    eventId = UUID.fromString("01940ba5-6000-7000-8000-000000000001"),
                    awardId = UUID.fromString(FIXTURE_AWARD),
                    badgeId = UUID.fromString("01940ba5-5000-7000-8000-000000000003"),
                    userId = UUID.fromString("01940ba5-5000-7000-8000-000000000004"),
                    version = 2L,
                    status = status,
                    revokedAt = Instant.parse("2026-12-20T00:00:00Z"),
                )
            `when`(ownership.recordRevocation(revocation)).thenReturn(true)
            assertThat(consumer.handle(FIXTURE_AWARD, revocationFixture(name))).describedAs(name).isTrue()
            verify(ownership).recordRevocation(revocation)
        }
    }

    @Test
    fun `rejects contract-invalid badge revocation fixtures and mismatched keys`() {
        val ownership = mock(BadgeOwnership::class.java)
        val consumer = BadgeAwardConsumer(json, ownership)
        val invalid =
            listOf(
                "invalid-badge-award-subject",
                "invalid-reward-service-source",
                "invalid-granted-type",
                "invalid-missing-award-id",
                "invalid-revoked-at-not-utc",
                "invalid-version-1",
            )
        for (name in invalid) {
            assertThatThrownBy { consumer.handle(FIXTURE_AWARD, revocationFixture(name)) }
                .describedAs(name)
                .isInstanceOf(InvalidBadgeAwardEvent::class.java)
        }
        val valid = revocationFixture("valid-operator-revoked")
        val malformed =
            listOf(
                valid.replace("\"reasonCode\": \"OPERATOR_REVOKED\"", "\"reasonCode\": 7"),
                valid.replace("\"reasonCode\": \"OPERATOR_REVOKED\"", "\"reasonCode\": \" \""),
                valid.replace("event:badge.award.revoked.v1", "event:badge.award.granted.v1"),
            )
        for (payload in malformed) {
            assertThatThrownBy { consumer.handle(FIXTURE_AWARD, payload) }
                .isInstanceOf(InvalidBadgeAwardEvent::class.java)
        }
        assertThatThrownBy { consumer.handle(newProfileId().toString(), valid) }
            .isInstanceOf(InvalidBadgeAwardEvent::class.java)
        verifyNoInteractions(ownership)
    }

    @Test
    fun `receive applies grant and revocation independently according to consumer flags`() {
        val (grant, grantBody) = adminGrantFixture()
        val revocationBody = revocationFixture("valid-operator-revoked")
        val revocation = expectedFixtureRevocation(BadgeOwnershipStatus.REVOKED)

        val grantOnlyOwnership = mock(BadgeOwnership::class.java)
        val grantOnly = BadgeAwardConsumer(json, grantOnlyOwnership, grantEnabled = true, revocationEnabled = false)
        grantOnly.receive(FIXTURE_AWARD, revocationBody)
        verifyNoInteractions(grantOnlyOwnership)
        grantOnly.receive(grant.awardId.toString(), grantBody)
        verify(grantOnlyOwnership).recordGrant(grant)

        val revocationOnlyOwnership = mock(BadgeOwnership::class.java)
        val revocationOnly =
            BadgeAwardConsumer(json, revocationOnlyOwnership, grantEnabled = false, revocationEnabled = true)
        revocationOnly.receive(grant.awardId.toString(), grantBody)
        verifyNoInteractions(revocationOnlyOwnership)
        revocationOnly.receive(FIXTURE_AWARD, revocationBody)
        verify(revocationOnlyOwnership).recordRevocation(revocation)
    }

    private fun expectedFixtureRevocation(status: BadgeOwnershipStatus): BadgeAwardRevocation =
        BadgeAwardRevocation(
            eventId = UUID.fromString("01940ba5-6000-7000-8000-000000000001"),
            awardId = UUID.fromString(FIXTURE_AWARD),
            badgeId = UUID.fromString("01940ba5-5000-7000-8000-000000000003"),
            userId = UUID.fromString("01940ba5-5000-7000-8000-000000000004"),
            version = 2L,
            status = status,
            revokedAt = Instant.parse("2026-12-20T00:00:00Z"),
        )

    private fun adminGrantFixture(): Pair<BadgeAwardGrant, String> {
        val grant =
            BadgeAwardGrant(
                eventId = newProfileId(),
                awardId = newProfileId(),
                badgeId = newProfileId(),
                userId = newProfileId(),
                tier = null,
                visibility = BadgeOwnershipVisibility.PUBLIC,
                awardSequence = 1L,
                sourceType = "ADMIN_GRANT",
                sourceId = newProfileId(),
                grantedAt = Instant.parse("2026-12-14T08:00:00Z"),
            )
        val body =
            """
            {
              "specversion":"1.0",
              "id":"${grant.eventId}",
              "source":"/badge-service",
              "type":"badge.award.granted.v1",
              "subject":"award/${grant.awardId}",
              "time":"2026-12-14T08:00:00Z",
              "datacontenttype":"application/json",
              "dataschema":"urn:team-jegl:contracts:badge-service:event:badge.award.granted.v1",
              "partitionkey":"${grant.awardId}",
              "data":{
                "awardId":"${grant.awardId}",
                "badgeId":"${grant.badgeId}",
                "userId":"${grant.userId}",
                "tier":null,
                "badgeVisibility":"PUBLIC",
                "awardSequence":1,
                "source":{"type":"ADMIN_GRANT","id":"${grant.sourceId}"},
                "grantedAt":"2026-12-14T08:00:00Z"
              }
            }
            """.trimIndent()
        return grant to body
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

    private fun revocationFixture(name: String): String =
        requireNotNull(javaClass.getResource("/contracts/badge.award.revoked.v1/$name.json")) { name }.readText()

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

    private companion object {
        const val FIXTURE_AWARD = "01940ba5-5000-7000-8000-000000000002"
    }
}
