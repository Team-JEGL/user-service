package com.github.teamjegl.user.profile

import org.springframework.jdbc.core.simple.JdbcClient
import org.springframework.kafka.annotation.KafkaListener
import org.springframework.kafka.support.KafkaHeaders
import org.springframework.messaging.handler.annotation.Header
import org.springframework.stereotype.Component
import org.springframework.stereotype.Service
import org.springframework.transaction.annotation.Transactional
import tools.jackson.core.JacksonException
import tools.jackson.databind.JsonNode
import tools.jackson.databind.json.JsonMapper
import java.sql.Types
import java.time.Instant
import java.util.UUID

internal const val EXPERIENCE_TOPIC = "reward.experience.events"
internal const val LEVEL_TOPIC = "reward.level.events"

internal class InvalidRewardEvent : RuntimeException("Invalid reward event")

@Component
class RewardGrowthConsumer(
    private val json: JsonMapper,
    private val growth: RewardGrowth,
) {
    @KafkaListener(topics = [EXPERIENCE_TOPIC, LEVEL_TOPIC], groupId = "user-service-growth")
    fun receive(
        @Header(KafkaHeaders.RECEIVED_TOPIC) topic: String,
        @Header(name = KafkaHeaders.RECEIVED_KEY, required = false) key: String?,
        body: String,
    ) {
        val event = parse(body)
        val type = event.path("type").asString()
        val subject =
            when (type) {
                "reward.experience.granted.v1" -> subjectFor(topic, EXPERIENCE_TOPIC, "experience-account")
                "reward.level.increased.v1" -> subjectFor(topic, LEVEL_TOPIC, "user-level")
                else -> return
            }
        val data = event.path("data")
        val userId = data.path("userId").asString("")
        val id = event.path("id").asString("")
        validateEnvelope(event, type, subject, userId, key)

        val experience = data.path("totalExperience")
        if (!experience.isIntegralNumber || !experience.canConvertToLong() || experience.asLong() < 0) {
            throw InvalidRewardEvent()
        }
        val level = if (topic == LEVEL_TOPIC) newLevel(data) else null
        growth.apply(UUID.fromString(id), UUID.fromString(userId), experience.asLong(), level)
    }

    private fun parse(body: String): JsonNode {
        val event =
            try {
                json.readTree(body)
            } catch (_: JacksonException) {
                throw InvalidRewardEvent()
            }
        if (!event.isObject || !event.path("type").isString) throw InvalidRewardEvent()
        return event
    }

    private fun subjectFor(
        topic: String,
        expected: String,
        subject: String,
    ): String {
        if (topic != expected) throw InvalidRewardEvent()
        return subject
    }

    private fun validateEnvelope(
        event: JsonNode,
        type: String,
        subject: String,
        userId: String,
        key: String?,
    ) {
        val timestamp = event.path("time").asString("")
        val valid =
            uuid7.matches(userId) && uuid7.matches(event.path("id").asString("")) && key == userId &&
                event.path("partitionkey").asString("") == userId &&
                event.path("subject").asString("") == "$subject/$userId" &&
                event.path("source").asString("") == "/reward-service" &&
                event.path("specversion").asString("") == "1.0" &&
                event.path("datacontenttype").asString("") == "application/json" &&
                event.path("dataschema").asString("") == "urn:team-jegl:contracts:reward-service:event:$type" &&
                timestamp.endsWith('Z') && runCatching { Instant.parse(timestamp) }.isSuccess
        if (!valid) throw InvalidRewardEvent()
    }

    private fun newLevel(data: JsonNode): Int {
        val previous = data.path("previousLevel")
        val current = data.path("newLevel")
        val previousValid = previous.isIntegralNumber && previous.canConvertToInt() && previous.asInt() >= 0
        val currentValid = current.isIntegralNumber && current.canConvertToInt() && current.asInt() > previous.asInt()
        if (!previousValid || !currentValid) throw InvalidRewardEvent()
        return current.asInt()
    }
}

@Service
class RewardGrowth(
    private val jdbc: JdbcClient,
) {
    @Transactional
    fun apply(
        eventId: UUID,
        userId: UUID,
        experience: Long,
        level: Int?,
    ) {
        val inserted =
            jdbc
                .sql("insert into profile_reward_inbox(event_id) values (:id) on conflict do nothing")
                .param("id", eventId)
                .update()
        if (inserted == 0) return

        // T-B emits cumulative XP and increasing levels on separate topics.
        jdbc
            .sql(
                """
                insert into profile_growth(user_id, level, total_experience) values (:user, :level, :xp)
                on conflict (user_id) do update
                set level = greatest(profile_growth.level, excluded.level),
                    total_experience = greatest(profile_growth.total_experience, excluded.total_experience)
                """.trimIndent(),
            ).param("user", userId)
            .param("level", level, Types.INTEGER)
            .param("xp", experience)
            .update()

        jdbc
            .sql(
                """
                update profile p
                set level = coalesce(g.level, p.level),
                    total_experience = greatest(g.total_experience, p.total_experience),
                    revision = p.revision + 1
                from profile_growth g
                where p.user_id = :user and g.user_id = p.user_id
                  and (p.level <> coalesce(g.level, p.level) or p.total_experience < g.total_experience)
                """.trimIndent(),
            ).param("user", userId)
            .update()
    }
}
