package com.github.teamjegl.user.profile

import org.springframework.kafka.annotation.KafkaListener
import org.springframework.kafka.support.KafkaHeaders
import org.springframework.messaging.handler.annotation.Header
import org.springframework.stereotype.Component
import tools.jackson.core.JacksonException
import tools.jackson.databind.JsonNode
import tools.jackson.databind.json.JsonMapper
import java.time.Instant
import java.util.UUID

internal class InvalidActivationEvent(
    message: String,
) : RuntimeException(message)

private const val ACTIVATED = "auth.account.activated.v1"

internal val uuid7 = Regex("[0-9a-f]{8}-[0-9a-f]{4}-7[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}")

@Component
class ActivationConsumer(
    private val profiles: Profiles,
    private val json: JsonMapper,
) {
    @KafkaListener(topics = ["auth.account.events"], groupId = "user-service-profile")
    fun receive(
        @Header(name = KafkaHeaders.RECEIVED_KEY, required = false) key: String?,
        body: String,
    ) {
        val event = parseEvent(body)
        validate(event.isObject && event.path("type").isString) { "Invalid account event" }
        if (event.path("type").asString("") != ACTIVATED) return
        val data = event.path("data")
        val account = data.path("accountId").asString("")
        val id = event.path("id").asString("")
        validate(validEnvelope(event, account, key) && uuid7.matches(id)) { "Invalid activation envelope" }
        validate(validInstant(event.path("time")) && validInstant(data.path("activatedAt"))) {
            "Invalid activation timestamp"
        }
        validate(data.path("activationReason").isString) { "Missing activation reason" }
        validate(data.path("activationReason").asString("") != "AI_PROVISIONED") {
            "AI accounts must be provisioned synchronously"
        }
        val correlationId = event.path("correlationid").asString("").takeIf(uuid7::matches)
        profiles.create(UUID.fromString(id), UUID.fromString(account), correlationId)
    }

    private fun parseEvent(body: String): JsonNode =
        try {
            json.readTree(body)
        } catch (_: JacksonException) {
            throw InvalidActivationEvent("Invalid account event JSON")
        }

    private inline fun validate(
        valid: Boolean,
        message: () -> String,
    ) {
        if (!valid) throw InvalidActivationEvent(message())
    }

    private fun validEnvelope(
        event: JsonNode,
        account: String,
        key: String?,
    ): Boolean =
        uuid7.matches(account) && key == account &&
            event.path("partitionkey").asString("") == account &&
            event.path("subject").asString("") == "account/$account" &&
            event.path("source").asString("") == "/auth-service" &&
            event.path("specversion").stringValue("") == "1.0" &&
            event.path("datacontenttype").asString("") == "application/json" &&
            event.path("dataschema").asString("") == "urn:team-jegl:contracts:auth-service:event:$ACTIVATED"

    private fun validInstant(node: JsonNode): Boolean =
        node.isString && node.asString("").endsWith('Z') && runCatching { Instant.parse(node.asString("")) }.isSuccess
}
