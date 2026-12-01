package com.github.teamjegl.user.profile

import org.springframework.http.CacheControl
import org.springframework.http.HttpHeaders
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
import org.springframework.web.servlet.support.ServletUriComponentsBuilder
import tools.jackson.databind.JsonNode
import java.util.UUID

internal const val PROFILE_COLLECTION = "/api/v1/profiles"
internal const val PUBLIC_PROFILE = "$PROFILE_COLLECTION/{userId}"
internal const val MY_PRIVACY = "$MY_PROFILE/privacy"

@RestController
class ProfileDiscoveryController(
    private val profiles: Profiles,
    private val search: ProfileSearch,
) {
    @GetMapping(PUBLIC_PROFILE)
    fun profile(
        @AuthenticationPrincipal jwt: Jwt,
        @PathVariable userId: String,
    ): ResponseEntity<Map<String, Any?>> {
        if (!uuid7.matches(userId)) invalid()
        val profile = profiles.get(UUID.fromString(userId))
        return ResponseEntity
            .ok()
            .cacheControl(CacheControl.noStore())
            .body(profile.publicView(UUID.fromString(jwt.subject), imageBaseUrl()))
    }

    @GetMapping(PROFILE_COLLECTION)
    fun search(
        @AuthenticationPrincipal jwt: Jwt,
        @RequestParam(required = false) query: String?,
        @RequestParam(required = false) limit: String?,
        @RequestParam(required = false) cursor: String?,
    ): ResponseEntity<ProfileSearchPage> {
        val nickname = query ?: invalid("#/query/query")
        val size = if (limit == null) DEFAULT_LIMIT else limit.toIntOrNull() ?: invalid("#/query/limit")
        return ResponseEntity
            .ok()
            .cacheControl(CacheControl.noStore())
            .body(search.search(UUID.fromString(jwt.subject), nickname, size, cursor, imageBaseUrl()))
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

    private fun imageBaseUrl(): String = ServletUriComponentsBuilder.fromCurrentContextPath().toUriString()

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
