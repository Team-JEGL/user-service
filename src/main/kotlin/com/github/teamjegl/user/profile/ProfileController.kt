package com.github.teamjegl.user.profile

import jakarta.servlet.http.HttpServletRequest
import org.springframework.http.CacheControl
import org.springframework.http.HttpHeaders
import org.springframework.http.HttpStatus
import org.springframework.http.HttpStatusCode
import org.springframework.http.ProblemDetail
import org.springframework.http.ResponseEntity
import org.springframework.security.core.annotation.AuthenticationPrincipal
import org.springframework.security.oauth2.jwt.Jwt
import org.springframework.web.bind.annotation.ExceptionHandler
import org.springframework.web.bind.annotation.GetMapping
import org.springframework.web.bind.annotation.PatchMapping
import org.springframework.web.bind.annotation.RequestBody
import org.springframework.web.bind.annotation.RequestHeader
import org.springframework.web.bind.annotation.RequestMapping
import org.springframework.web.bind.annotation.RestController
import org.springframework.web.bind.annotation.RestControllerAdvice
import org.springframework.web.context.request.ServletWebRequest
import org.springframework.web.context.request.WebRequest
import org.springframework.web.servlet.mvc.method.annotation.ResponseEntityExceptionHandler
import tools.jackson.databind.JsonNode
import java.net.URI
import java.util.Locale
import java.util.UUID

internal const val MY_PROFILE = "/api/v1/profiles/me"

@RestController
@RequestMapping(MY_PROFILE)
class ProfileController(
    private val profiles: Profiles,
) {
    @GetMapping
    fun get(
        @AuthenticationPrincipal jwt: Jwt,
    ): ResponseEntity<Profile> = response(profiles.get(UUID.fromString(jwt.subject)))

    @PatchMapping(consumes = ["application/merge-patch+json"])
    fun patch(
        @AuthenticationPrincipal jwt: Jwt,
        @RequestHeader(HttpHeaders.IF_MATCH, required = false) ifMatch: String?,
        @RequestBody body: JsonNode,
    ): ResponseEntity<Profile> = response(profiles.patch(UUID.fromString(jwt.subject), ifMatch, body))

    private fun response(profile: Profile): ResponseEntity<Profile> =
        ResponseEntity
            .ok()
            .eTag(profile.etag())
            .body(profile)
}

class ProfileProblem(
    val status: HttpStatus,
    val code: String,
    val extensions: Map<String, Any> = emptyMap(),
) : RuntimeException(code)

@RestControllerAdvice
class ProfileErrors : ResponseEntityExceptionHandler() {
    /**
     * Problems are per viewer (for example a 404 that may stand for a block, D-V41-104), so shared caches must not
     * store them. Every [ProfileProblem] leaves through here with the same headers.
     */
    @ExceptionHandler(ProfileProblem::class)
    fun profile(
        error: ProfileProblem,
        request: HttpServletRequest,
    ): ResponseEntity<ProblemDetail> =
        ResponseEntity
            .status(error.status)
            .cacheControl(CacheControl.noStore())
            .body(
                problem(error.status, error.code, request.requestURI).apply {
                    error.extensions.forEach(::setProperty)
                },
            )

    override fun createResponseEntity(
        body: Any?,
        headers: HttpHeaders,
        statusCode: HttpStatusCode,
        request: WebRequest,
    ): ResponseEntity<Any> {
        val status = HttpStatus.valueOf(statusCode.value())
        val code = if (status.is5xxServerError) "INTERNAL_ERROR" else "VALIDATION_FAILED"
        val path = (request as ServletWebRequest).request.requestURI
        return super.createResponseEntity(problem(status, code, path), headers, status, request)
    }
}

internal fun problem(
    status: HttpStatus,
    code: String,
    path: String,
): ProblemDetail =
    ProblemDetail.forStatus(status).apply {
        type = URI.create("urn:team-jegl:problem:" + code.lowercase(Locale.ROOT).replace('_', '-'))
        instance = URI.create(path)
        setProperty("code", code)
        setProperty("traceId", UUID.randomUUID().toString().replace("-", ""))
    }
