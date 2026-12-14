package com.github.teamjegl.user.profile

import jakarta.servlet.http.HttpServletRequest
import org.springframework.http.CacheControl
import org.springframework.http.HttpHeaders
import org.springframework.http.HttpStatus
import org.springframework.http.MediaType
import org.springframework.http.ResponseEntity
import org.springframework.security.core.annotation.AuthenticationPrincipal
import org.springframework.security.oauth2.jwt.Jwt
import org.springframework.web.bind.annotation.GetMapping
import org.springframework.web.bind.annotation.PatchMapping
import org.springframework.web.bind.annotation.PathVariable
import org.springframework.web.bind.annotation.PutMapping
import org.springframework.web.bind.annotation.RequestBody
import org.springframework.web.bind.annotation.RequestHeader
import org.springframework.web.bind.annotation.RestController
import tools.jackson.databind.JsonNode
import java.util.UUID

@RestController
class ChannelProfileController(
    private val channelProfiles: ChannelProfiles,
    private val channelImages: ChannelProfileImages,
) {
    @GetMapping(MY_CHANNEL_PROFILE)
    fun getOwn(
        @AuthenticationPrincipal jwt: Jwt,
        @PathVariable channelId: String,
    ): ResponseEntity<ChannelProfileSnapshot> {
        val snapshot = channelProfiles.getOwn(UUID.fromString(jwt.subject), parseUuid7(channelId))
        return ownerResponse(snapshot)
    }

    @PatchMapping(MY_CHANNEL_PROFILE, consumes = ["application/merge-patch+json"])
    fun patchOwn(
        @AuthenticationPrincipal jwt: Jwt,
        @PathVariable channelId: String,
        @RequestHeader(HttpHeaders.IF_MATCH, required = false) ifMatch: String?,
        @RequestBody body: JsonNode,
    ): ResponseEntity<ChannelProfileSnapshot> =
        ownerResponse(channelProfiles.patch(UUID.fromString(jwt.subject), parseUuid7(channelId), ifMatch, body))

    @PutMapping(MY_CHANNEL_PROFILE_IMAGE)
    fun replaceOwnImage(
        @AuthenticationPrincipal jwt: Jwt,
        @PathVariable channelId: String,
        @RequestHeader(HttpHeaders.IF_MATCH, required = false) ifMatch: String?,
        request: HttpServletRequest,
    ): ResponseEntity<Void> {
        val id = parseUuid7(channelId)
        val bytes = readBoundedImageBytes(request)
        val updated = channelImages.replace(UUID.fromString(jwt.subject), id, ifMatch, bytes)
        return ResponseEntity
            .noContent()
            .cacheControl(CacheControl.noStore())
            .eTag(updated.etag)
            .build()
    }

    @GetMapping(RESOLVED_CHANNEL_PROFILE)
    fun getResolved(
        @AuthenticationPrincipal jwt: Jwt,
        @PathVariable userId: String,
        @PathVariable channelId: String,
    ): ResponseEntity<Map<String, Any?>> {
        val snapshot =
            channelProfiles.getResolved(
                userId = parseUuid7(userId),
                channelId = parseUuid7(channelId),
                viewerId = UUID.fromString(jwt.subject),
            )
        return ResponseEntity
            .ok()
            .cacheControl(CacheControl.noStore())
            .eTag(snapshot.etag)
            .body(snapshot.body)
    }

    @GetMapping(CHANNEL_PROFILE_IMAGE)
    fun readImage(
        @AuthenticationPrincipal jwt: Jwt,
        @PathVariable userId: String,
        @PathVariable channelId: String,
    ): ResponseEntity<ByteArray> {
        val image =
            channelImages.read(
                userId = parseUuid7(userId),
                channelId = parseUuid7(channelId),
                viewerId = UUID.fromString(jwt.subject),
            )
        return ResponseEntity
            .ok()
            .contentType(MediaType.parseMediaType(image.format.contentType))
            .cacheControl(CacheControl.noStore())
            .header("X-Content-Type-Options", "nosniff")
            .body(image.bytes)
    }
}

@RestController
class AiChannelProfileController(
    private val channelProfiles: ChannelProfiles,
    private val channelImages: ChannelProfileImages,
) {
    @GetMapping(INTERNAL_AI_CHANNEL_PROFILE)
    fun getOwn(
        @PathVariable userId: String,
        @PathVariable channelId: String,
    ): ResponseEntity<ChannelProfileSnapshot> =
        ownerResponse(channelProfiles.getOwn(parseUuid7(userId), parseUuid7(channelId), aiOnly = true))

    @PatchMapping(INTERNAL_AI_CHANNEL_PROFILE, consumes = ["application/merge-patch+json"])
    fun patchOwn(
        @PathVariable userId: String,
        @PathVariable channelId: String,
        @RequestHeader(HttpHeaders.IF_MATCH, required = false) ifMatch: String?,
        @RequestBody body: JsonNode,
    ): ResponseEntity<ChannelProfileSnapshot> =
        ownerResponse(channelProfiles.patch(parseUuid7(userId), parseUuid7(channelId), ifMatch, body, aiOnly = true))

    @PutMapping(INTERNAL_AI_CHANNEL_PROFILE_IMAGE)
    fun replaceImage(
        @PathVariable userId: String,
        @PathVariable channelId: String,
        @RequestHeader(HttpHeaders.IF_MATCH, required = false) ifMatch: String?,
        request: HttpServletRequest,
    ): ResponseEntity<Void> {
        val ownerId = parseUuid7(userId)
        val targetChannelId = parseUuid7(channelId)
        val bytes = readBoundedImageBytes(request)
        val updated = channelImages.replace(ownerId, targetChannelId, ifMatch, bytes, aiOnly = true)
        return ResponseEntity
            .noContent()
            .cacheControl(CacheControl.noStore())
            .eTag(updated.etag)
            .build()
    }
}

private fun ownerResponse(result: ChannelProfileOwnerResponse): ResponseEntity<ChannelProfileSnapshot> =
    ResponseEntity
        .ok()
        .cacheControl(CacheControl.noStore())
        .eTag(result.etag)
        .body(result.snapshot)

private fun parseUuid7(raw: String): UUID {
    if (!uuid7.matches(raw)) invalid()
    return UUID.fromString(raw)
}

private fun readBoundedImageBytes(request: HttpServletRequest): ByteArray {
    if (request.contentLengthLong > PROFILE_IMAGE_MAX_BYTES) {
        throw ProfileProblem(HttpStatus.CONTENT_TOO_LARGE, "PROFILE_IMAGE_TOO_LARGE")
    }
    val bytes = request.inputStream.readNBytes(PROFILE_IMAGE_MAX_BYTES + 1)
    if (bytes.size > PROFILE_IMAGE_MAX_BYTES) {
        throw ProfileProblem(HttpStatus.CONTENT_TOO_LARGE, "PROFILE_IMAGE_TOO_LARGE")
    }
    return bytes
}
