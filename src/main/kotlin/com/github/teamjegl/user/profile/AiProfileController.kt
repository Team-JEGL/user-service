package com.github.teamjegl.user.profile

import org.springframework.http.CacheControl
import org.springframework.http.HttpHeaders
import org.springframework.http.MediaType
import org.springframework.http.ResponseEntity
import org.springframework.web.bind.annotation.GetMapping
import org.springframework.web.bind.annotation.PathVariable
import org.springframework.web.bind.annotation.PutMapping
import org.springframework.web.bind.annotation.RequestBody
import org.springframework.web.bind.annotation.RequestHeader
import org.springframework.web.bind.annotation.RestController
import tools.jackson.databind.JsonNode
import java.net.URI
import java.util.UUID

internal const val INTERNAL_AI_PROFILES = "/api/v1/internal/ai-profiles"
internal const val INTERNAL_AI_PROFILE = "$INTERNAL_AI_PROFILES/{userId}"
private const val CORRELATION_ID_HEADER = "X-Correlation-Id"

@RestController
class AiProfileController(
    private val aiProfiles: AiProfiles,
) {
    @GetMapping(INTERNAL_AI_PROFILE)
    fun get(
        @PathVariable userId: String,
    ): ResponseEntity<AiProfileResponse> {
        val id = parseUserId(userId)
        val profile = aiProfiles.get(id)
        return ResponseEntity
            .ok()
            .cacheControl(CacheControl.noStore())
            .eTag(profile.etag())
            .body(profile.toAiProfileResponse())
    }

    @PutMapping(INTERNAL_AI_PROFILE, consumes = [MediaType.APPLICATION_JSON_VALUE])
    fun upsert(
        @PathVariable userId: String,
        @RequestHeader(HttpHeaders.IF_MATCH, required = false) ifMatch: String?,
        @RequestHeader(CORRELATION_ID_HEADER, required = false) correlationId: String?,
        @RequestBody body: JsonNode,
    ): ResponseEntity<AiProfileResponse> {
        val id = parseUserId(userId)
        val validCorrelationId = correlationId?.takeIf(uuid7::matches)
        val result = aiProfiles.upsert(id, ifMatch, validCorrelationId, body)
        val builder =
            if (result.created) {
                ResponseEntity.created(URI.create("$INTERNAL_AI_PROFILES/$id"))
            } else {
                ResponseEntity.ok()
            }
        return builder
            .cacheControl(CacheControl.noStore())
            .eTag(result.profile.etag())
            .body(result.profile.toAiProfileResponse())
    }

    private fun parseUserId(userId: String): UUID {
        if (!uuid7.matches(userId)) invalid()
        return UUID.fromString(userId)
    }
}
