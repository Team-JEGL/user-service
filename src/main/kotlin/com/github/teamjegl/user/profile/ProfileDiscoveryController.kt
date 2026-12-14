package com.github.teamjegl.user.profile

import jakarta.servlet.http.HttpServletRequest
import org.springframework.http.CacheControl
import org.springframework.http.HttpHeaders
import org.springframework.http.HttpStatus
import org.springframework.http.ResponseEntity
import org.springframework.security.core.annotation.AuthenticationPrincipal
import org.springframework.security.oauth2.jwt.Jwt
import org.springframework.web.bind.annotation.GetMapping
import org.springframework.web.bind.annotation.PatchMapping
import org.springframework.web.bind.annotation.PathVariable
import org.springframework.web.bind.annotation.RequestBody
import org.springframework.web.bind.annotation.RequestHeader
import org.springframework.web.bind.annotation.RequestParam
import org.springframework.web.bind.annotation.RestController
import tools.jackson.databind.JsonNode
import java.util.UUID

internal const val PROFILE_COLLECTION = "/api/v1/profiles"
internal const val PUBLIC_PROFILE = "$PROFILE_COLLECTION/{userId}"
internal const val MY_PRIVACY = "$MY_PROFILE/privacy"

@RestController
class ProfileDiscoveryController(
    private val profiles: Profiles,
    private val search: ProfileSearch,
    private val searchRateLimit: ProfileSearchRateLimit,
    private val viewerRelation: ProfileViewerRelationPort,
) {
    @GetMapping(PUBLIC_PROFILE)
    fun profile(
        @AuthenticationPrincipal jwt: Jwt,
        @PathVariable userId: String,
    ): ResponseEntity<Map<String, Any?>> {
        if (!uuid7.matches(userId)) invalid()
        val ownerId = UUID.fromString(userId)
        val viewerId = UUID.fromString(jwt.subject)
        val profile = profiles.get(ownerId)
        val follower = ownerId != viewerId && viewerRelation.isFollower(ownerId, viewerId)
        return ResponseEntity
            .ok()
            .cacheControl(CacheControl.noStore())
            .body(profile.publicView(viewerId, follower))
    }

    @GetMapping(PROFILE_COLLECTION)
    fun search(
        @AuthenticationPrincipal jwt: Jwt,
        @RequestParam(required = false) query: String?,
        @RequestParam(required = false) limit: String?,
        @RequestParam(required = false) cursor: String?,
        request: HttpServletRequest,
    ): ResponseEntity<*> {
        val viewer = UUID.fromString(jwt.subject)
        if (!searchRateLimit.allow(viewer, request.remoteAddr)) {
            return ResponseEntity
                .status(HttpStatus.TOO_MANY_REQUESTS)
                .header(HttpHeaders.RETRY_AFTER, "60")
                .cacheControl(CacheControl.noStore())
                .body(problem(HttpStatus.TOO_MANY_REQUESTS, "RATE_LIMIT_EXCEEDED", request.requestURI))
        }
        val nickname = query ?: invalid("#/query/query")
        val size = if (limit == null) DEFAULT_LIMIT else limit.toIntOrNull() ?: invalid("#/query/limit")
        return ResponseEntity
            .ok()
            .cacheControl(CacheControl.noStore())
            .body(search.search(viewer, nickname, size, cursor))
    }

    @GetMapping(MY_PRIVACY)
    fun privacy(
        @AuthenticationPrincipal jwt: Jwt,
    ): ResponseEntity<ProfilePrivacy> = privacyResponse(profiles.get(UUID.fromString(jwt.subject)))

    @PatchMapping(MY_PRIVACY, consumes = ["application/merge-patch+json"])
    fun patchPrivacy(
        @AuthenticationPrincipal jwt: Jwt,
        @RequestHeader(HttpHeaders.IF_MATCH, required = false) ifMatch: String?,
        @RequestBody body: JsonNode,
    ): ResponseEntity<ProfilePrivacy> {
        val profile = profiles.patchPrivacy(UUID.fromString(jwt.subject), ifMatch, body)
        return privacyResponse(profile)
    }

    private fun privacyResponse(profile: Profile): ResponseEntity<ProfilePrivacy> =
        ResponseEntity
            .ok()
            .cacheControl(CacheControl.noStore())
            .eTag(profile.etag())
            .body(profile.privacy())

    private companion object {
        const val DEFAULT_LIMIT = 20
    }
}
