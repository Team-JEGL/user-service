package com.github.teamjegl.user.profile

import jakarta.servlet.http.HttpServletRequest
import org.springframework.http.CacheControl
import org.springframework.http.HttpStatus
import org.springframework.http.MediaType
import org.springframework.http.ResponseEntity
import org.springframework.security.core.annotation.AuthenticationPrincipal
import org.springframework.security.oauth2.jwt.Jwt
import org.springframework.web.bind.annotation.GetMapping
import org.springframework.web.bind.annotation.PathVariable
import org.springframework.web.bind.annotation.PutMapping
import org.springframework.web.bind.annotation.RestController
import java.util.UUID

internal const val MY_PROFILE_IMAGE = "$MY_PROFILE/image"
internal const val PROFILE_IMAGE = "/api/v1/profiles/{userId}/image"
internal const val PROFILE_IMAGE_MAX_BYTES = 5 * 1024 * 1024

@RestController
class ProfileImageController(
    private val images: ProfileImages,
) {
    @PutMapping(MY_PROFILE_IMAGE)
    fun replace(
        @AuthenticationPrincipal jwt: Jwt,
        request: HttpServletRequest,
    ): ResponseEntity<Void> {
        if (request.contentLengthLong > PROFILE_IMAGE_MAX_BYTES) tooLarge()
        val bytes = request.inputStream.readNBytes(PROFILE_IMAGE_MAX_BYTES + 1)
        if (bytes.size > PROFILE_IMAGE_MAX_BYTES) tooLarge()
        images.replace(UUID.fromString(jwt.subject), bytes)
        return ResponseEntity.noContent().build()
    }

    @GetMapping(PROFILE_IMAGE)
    fun read(
        @AuthenticationPrincipal jwt: Jwt,
        @PathVariable userId: String,
    ): ResponseEntity<ByteArray> {
        if (!uuid7.matches(userId)) {
            throw ProfileProblem(HttpStatus.BAD_REQUEST, "VALIDATION_FAILED")
        }
        val image = images.read(UUID.fromString(userId), UUID.fromString(jwt.subject))
        return ResponseEntity
            .ok()
            .contentType(MediaType.parseMediaType(image.format.contentType))
            .cacheControl(CacheControl.noStore())
            .header("X-Content-Type-Options", "nosniff")
            .body(image.bytes)
    }

    private fun tooLarge(): Nothing = throw ProfileProblem(HttpStatus.CONTENT_TOO_LARGE, "PROFILE_IMAGE_TOO_LARGE")
}
