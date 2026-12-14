package com.github.teamjegl.user.profile

import org.apache.kafka.clients.producer.ProducerRecord
import org.springframework.jdbc.core.simple.JdbcClient
import org.springframework.kafka.core.KafkaTemplate
import org.springframework.scheduling.annotation.EnableScheduling
import org.springframework.scheduling.annotation.Scheduled
import org.springframework.stereotype.Component
import org.springframework.transaction.annotation.Transactional
import tools.jackson.databind.json.JsonMapper
import java.time.Instant
import java.util.UUID
import java.util.concurrent.TimeUnit

private const val PROFILE_TOPIC = "user.profile.events"
private const val PUBLISH_TIMEOUT_SECONDS = 10L

@Component
class ProfileOutbox(
    private val jdbc: JdbcClient,
    private val json: JsonMapper,
) {
    fun created(
        profile: Profile,
        activationId: UUID? = null,
        correlationId: String? = null,
    ) = append(profile.userId, "created", profile.createdAt, correlationId, activationId)

    fun updated(profile: Profile) = updated(profile.userId, profile.updatedAt)

    fun updated(
        userId: UUID,
        updatedAt: Instant,
    ) = append(userId, "updated", updatedAt)

    private fun append(
        userId: UUID,
        action: String,
        timestamp: Instant,
        correlationId: String? = null,
        causationId: UUID? = null,
    ) {
        val id = newProfileId()
        val type = "user.profile.$action.v1"
        val time = timestamp.toString()
        val envelope =
            mutableMapOf<String, Any>(
                "specversion" to "1.0",
                "id" to id,
                "type" to type,
                "source" to "/user-service",
                "subject" to "profile/$userId",
                "time" to time,
                "datacontenttype" to "application/json",
                "dataschema" to "urn:team-jegl:contracts:user-service:event:$type",
                "partitionkey" to userId,
                "correlationid" to (correlationId ?: causationId?.toString() ?: id.toString()),
                "data" to mapOf("userId" to userId, "${action}At" to time),
            )
        causationId?.let { envelope["causationid"] = it }
        jdbc
            .sql("insert into profile_outbox(id, partition_key, payload) values (:id, :key, :payload)")
            .param("id", id)
            .param("key", userId.toString())
            .param("payload", json.writeValueAsString(envelope))
            .update()
    }
}

@Component
@EnableScheduling
class ProfileOutboxRelay(
    private val jdbc: JdbcClient,
    private val kafka: KafkaTemplate<String, String>,
) {
    @Scheduled(fixedDelay = 250)
    @Transactional(rollbackFor = [Exception::class])
    fun publish() {
        val pending =
            jdbc
                .sql(
                    """
                    select id, partition_key, payload from profile_outbox
                    where published_at is null order by sequence_number limit 1 for update
                    """.trimIndent(),
                ).query { row, _ ->
                    row.getObject("id", UUID::class.java) to
                        ProducerRecord(PROFILE_TOPIC, row.getString("partition_key"), row.getString("payload"))
                }.optional()
                .orElse(null) ?: return
        val (id, record) = pending
        record.headers().add("content-type", "application/cloudevents+json".toByteArray())
        kafka.send(record).get(PUBLISH_TIMEOUT_SECONDS, TimeUnit.SECONDS)
        jdbc.sql("update profile_outbox set published_at = clock_timestamp() where id = :id").param("id", id).update()
    }
}
