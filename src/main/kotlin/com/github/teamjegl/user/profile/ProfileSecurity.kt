package com.github.teamjegl.user.profile

import jakarta.servlet.DispatcherType
import jakarta.servlet.http.HttpServletRequest
import jakarta.servlet.http.HttpServletResponse
import org.springframework.beans.factory.annotation.Value
import org.springframework.context.annotation.Bean
import org.springframework.context.annotation.Configuration
import org.springframework.core.annotation.Order
import org.springframework.http.HttpHeaders
import org.springframework.http.HttpMethod
import org.springframework.http.HttpStatus
import org.springframework.http.MediaType
import org.springframework.security.config.annotation.web.builders.HttpSecurity
import org.springframework.security.config.http.SessionCreationPolicy
import org.springframework.security.oauth2.core.OAuth2AuthenticationException
import org.springframework.security.oauth2.core.OAuth2Error
import org.springframework.security.oauth2.core.OAuth2TokenValidator
import org.springframework.security.oauth2.core.OAuth2TokenValidatorResult
import org.springframework.security.oauth2.jose.jws.SignatureAlgorithm
import org.springframework.security.oauth2.jwt.Jwt
import org.springframework.security.oauth2.jwt.JwtDecoder
import org.springframework.security.oauth2.jwt.JwtIssuerValidator
import org.springframework.security.oauth2.jwt.JwtTypeValidator
import org.springframework.security.oauth2.jwt.JwtValidators
import org.springframework.security.oauth2.jwt.NimbusJwtDecoder
import org.springframework.security.oauth2.server.resource.web.access.BearerTokenAccessDeniedHandler
import org.springframework.security.web.SecurityFilterChain
import tools.jackson.databind.json.JsonMapper
import java.time.Instant

@Configuration(proxyBeanMethods = false)
class ProfileSecurity {
    @Bean
    fun userJwtDecoder(
        @Value("\${spring.security.oauth2.resourceserver.jwt.issuer-uri}") issuer: String,
        @Value("\${spring.security.oauth2.resourceserver.jwt.jwk-set-uri}") jwks: String,
    ): JwtDecoder =
        NimbusJwtDecoder.withJwkSetUri(jwks).jwsAlgorithm(SignatureAlgorithm.RS256).validateType(false).build().apply {
            setJwtValidator(
                JwtValidators.createDefaultWithValidators(
                    JwtTypeValidator("JWT", "at+jwt").apply { setAllowEmpty(true) },
                    JwtIssuerValidator(issuer),
                    UserTokenValidator,
                ),
            )
        }

    @Bean
    @Order(2)
    fun profileSecurityChain(
        http: HttpSecurity,
        json: JsonMapper,
    ): SecurityFilterChain {
        val denied = BearerTokenAccessDeniedHandler()
        return http
            .csrf { it.disable() }
            .sessionManagement { it.sessionCreationPolicy(SessionCreationPolicy.STATELESS) }
            .authorizeHttpRequests {
                it.dispatcherTypeMatchers(DispatcherType.ERROR).permitAll()
                it
                    .requestMatchers(HttpMethod.GET, MY_PROFILE, MY_EQUIPMENT, MY_CHANNEL_PROFILE)
                    .hasAuthority("SCOPE_$READ_SCOPE")
                it
                    .requestMatchers(HttpMethod.PATCH, MY_PROFILE, MY_EQUIPMENT, MY_CHANNEL_PROFILE)
                    .hasAuthority("SCOPE_$WRITE_SCOPE")
                it
                    .requestMatchers(HttpMethod.GET, PROFILE_IMAGE, CHANNEL_PROFILE_IMAGE)
                    .hasAuthority("SCOPE_$READ_SCOPE")
                it
                    .requestMatchers(HttpMethod.PUT, MY_PROFILE_IMAGE, MY_CHANNEL_PROFILE_IMAGE)
                    .hasAuthority("SCOPE_$WRITE_SCOPE")
                it.requestMatchers(HttpMethod.GET, MY_PRIVACY).hasAuthority("SCOPE_$PRIVACY_READ_SCOPE")
                it.requestMatchers(HttpMethod.PATCH, MY_PRIVACY).hasAuthority("SCOPE_$PRIVACY_WRITE_SCOPE")
                it
                    .requestMatchers(HttpMethod.GET, PROFILE_COLLECTION, PUBLIC_PROFILE, RESOLVED_CHANNEL_PROFILE)
                    .hasAuthority("SCOPE_$PUBLIC_READ_SCOPE")
                it.anyRequest().denyAll()
            }.oauth2ResourceServer { resource ->
                resource.jwt { }
                resource.authenticationEntryPoint { request, response, error ->
                    val challenge =
                        if (error is OAuth2AuthenticationException) "Bearer error=\"invalid_token\"" else "Bearer"
                    response.setHeader(HttpHeaders.WWW_AUTHENTICATE, challenge)
                    response.status = HttpStatus.UNAUTHORIZED.value()
                    writeSecurityProblem(json, request, response, HttpStatus.UNAUTHORIZED, "AUTH_UNAUTHENTICATED")
                }
                resource.accessDeniedHandler { request, response, error ->
                    denied.handle(request, response, error)
                    val scope = requiredScope(request)
                    if (scope != null) {
                        val challenge = response.getHeader(HttpHeaders.WWW_AUTHENTICATE)
                        response.setHeader(HttpHeaders.WWW_AUTHENTICATE, "$challenge, scope=\"$scope\"")
                    }
                    val code = if (scope == null) "AUTH_FORBIDDEN" else "AUTH_INSUFFICIENT_SCOPE"
                    writeSecurityProblem(json, request, response, HttpStatus.FORBIDDEN, code)
                }
            }.build()
    }

    private fun requiredScope(request: HttpServletRequest): String? {
        val path = request.requestURI.removePrefix(request.contextPath)
        return when (request.method) {
            "GET" -> requiredGetScope(path)
            "PATCH" -> requiredPatchScope(path)
            "PUT" -> WRITE_SCOPE.takeIf { path == MY_PROFILE_IMAGE || myChannelImagePath.matches(path) }
            else -> null
        }
    }

    private fun requiredGetScope(path: String): String? =
        when {
            path == MY_PROFILE ||
                path == MY_EQUIPMENT ||
                myChannelProfilePath.matches(path) ||
                imagePath.matches(path) ||
                channelImagePathRegex.matches(path) -> READ_SCOPE

            path == MY_PRIVACY -> PRIVACY_READ_SCOPE

            path == PROFILE_COLLECTION ||
                publicProfilePath.matches(path) ||
                resolvedChannelProfilePath.matches(path) -> PUBLIC_READ_SCOPE

            else -> null
        }

    private fun requiredPatchScope(path: String): String? =
        when {
            path == MY_PROFILE || path == MY_EQUIPMENT || myChannelProfilePath.matches(path) -> WRITE_SCOPE
            path == MY_PRIVACY -> PRIVACY_WRITE_SCOPE
            else -> null
        }
}

internal fun writeSecurityProblem(
    json: JsonMapper,
    request: HttpServletRequest,
    response: HttpServletResponse,
    status: HttpStatus,
    code: String,
) {
    val details = problem(status, code, request.requestURI)
    response.contentType = MediaType.APPLICATION_PROBLEM_JSON_VALUE
    json.writeValue(
        response.outputStream,
        mapOf(
            "type" to details.type,
            "title" to details.title,
            "status" to details.status,
            "instance" to details.instance,
        ) +
            details.properties.orEmpty(),
    )
}

internal const val USER_SERVICE_AUDIENCE = "user-service"
private const val CLOCK_SKEW_SECONDS = 60L

internal fun hasUserServiceAudience(token: Jwt): Boolean {
    val audience =
        when (val claim = token.claims["aud"]) {
            is String -> listOf(claim)
            is Collection<*> -> claim
            else -> emptyList<String>()
        }
    return USER_SERVICE_AUDIENCE in audience && audience.all { it is String }
}

internal fun hasValidTemporalMetadata(token: Jwt): Boolean {
    val issued = token.issuedAt
    val expires = token.expiresAt
    val keyId = token.headers["kid"] as? String
    return issued != null && expires != null && keyId?.isNotBlank() == true &&
        expires.isAfter(issued) && !issued.isAfter(Instant.now().plusSeconds(CLOCK_SKEW_SECONDS))
}

private val imagePath = Regex("/api/v1/profiles/[^/]+/image")
private val myChannelProfilePath = Regex("/api/v1/profiles/me/channels/[^/]+")
private val myChannelImagePath = Regex("/api/v1/profiles/me/channels/[^/]+/image")
private val resolvedChannelProfilePath = Regex("/api/v1/profiles/[^/]+/channels/[^/]+")
private val channelImagePathRegex = Regex("/api/v1/profiles/[^/]+/channels/[^/]+/image")
private val publicProfilePath = Regex("/api/v1/profiles/[^/]+")
private const val PUBLIC_READ_SCOPE = "user.profile.public:read"
private const val PRIVACY_READ_SCOPE = "user.privacy:read"
private const val PRIVACY_WRITE_SCOPE = "user.privacy:write"
private const val READ_SCOPE = "user.profile:read"
private const val WRITE_SCOPE = "user.profile:write"

internal object UserTokenValidator : OAuth2TokenValidator<Jwt> {
    override fun validate(token: Jwt): OAuth2TokenValidatorResult {
        val userSubject = token.subject?.let(uuid7::matches) == true
        return if (hasUserServiceAudience(token) && userSubject && hasValidTemporalMetadata(token)) {
            OAuth2TokenValidatorResult.success()
        } else {
            OAuth2TokenValidatorResult.failure(OAuth2Error("invalid_token"))
        }
    }
}
