package com.github.teamjegl.user.profile

import jakarta.servlet.DispatcherType
import jakarta.servlet.http.HttpServletRequest
import org.springframework.beans.factory.annotation.Value
import org.springframework.context.annotation.Bean
import org.springframework.context.annotation.Configuration
import org.springframework.core.annotation.Order
import org.springframework.core.convert.converter.Converter
import org.springframework.http.HttpHeaders
import org.springframework.http.HttpMethod
import org.springframework.http.HttpStatus
import org.springframework.security.authorization.AuthorizationDecision
import org.springframework.security.authorization.AuthorizationManager
import org.springframework.security.config.annotation.web.builders.HttpSecurity
import org.springframework.security.config.http.SessionCreationPolicy
import org.springframework.security.core.authority.SimpleGrantedAuthority
import org.springframework.security.core.context.SecurityContextHolder
import org.springframework.security.oauth2.core.OAuth2AuthenticationException
import org.springframework.security.oauth2.core.OAuth2Error
import org.springframework.security.oauth2.core.OAuth2TokenValidator
import org.springframework.security.oauth2.core.OAuth2TokenValidatorResult
import org.springframework.security.oauth2.jose.jws.SignatureAlgorithm
import org.springframework.security.oauth2.jwt.Jwt
import org.springframework.security.oauth2.jwt.JwtClaimNames
import org.springframework.security.oauth2.jwt.JwtDecoder
import org.springframework.security.oauth2.jwt.JwtIssuerValidator
import org.springframework.security.oauth2.jwt.JwtTypeValidator
import org.springframework.security.oauth2.jwt.JwtValidators
import org.springframework.security.oauth2.jwt.MappedJwtClaimSetConverter
import org.springframework.security.oauth2.jwt.NimbusJwtDecoder
import org.springframework.security.oauth2.server.resource.authentication.JwtAuthenticationConverter
import org.springframework.security.oauth2.server.resource.authentication.JwtAuthenticationToken
import org.springframework.security.oauth2.server.resource.web.access.BearerTokenAccessDeniedHandler
import org.springframework.security.web.SecurityFilterChain
import org.springframework.security.web.access.intercept.RequestAuthorizationContext
import tools.jackson.databind.json.JsonMapper
import java.time.Instant
import java.util.Date

internal const val AI_PROFILE_WRITE_SCOPE = "user.ai-profile:write"
internal const val AI_AGENT_CLIENT_ID = "svc-ai-agent"

private val internalAiProfilePath = Regex("/api/v1/internal/ai-profiles/[^/]+")
private val internalAiChannelProfilePath = Regex("/api/v1/internal/ai-profiles/[^/]+/channels/[^/]+")
private val internalAiChannelImagePath = Regex("/api/v1/internal/ai-profiles/[^/]+/channels/[^/]+/image")
private val userOnlyTokenClaims = setOf("roles", "sid", "auth_time", "amr", "acr")

/**
 * Dedicated wrapper bean for internal service JWT decoding so existing tests that
 * mock the single user [JwtDecoder] bean remain unambiguous.
 */
class AiProfileServiceJwtDecoder(
    val decoder: JwtDecoder,
)

@Configuration(proxyBeanMethods = false)
class AiProfileSecurity {
    @Bean
    fun aiProfileServiceJwtDecoder(
        @Value("\${spring.security.oauth2.resourceserver.jwt.issuer-uri}") issuer: String,
        @Value("\${spring.security.oauth2.resourceserver.jwt.jwk-set-uri}") jwks: String,
    ): AiProfileServiceJwtDecoder =
        AiProfileServiceJwtDecoder(
            NimbusJwtDecoder
                .withJwkSetUri(jwks)
                .jwsAlgorithm(SignatureAlgorithm.RS256)
                .validateType(false)
                .build()
                .apply {
                    setClaimSetConverter(noSyntheticIatConverter())
                    setJwtValidator(
                        JwtValidators.createDefaultWithValidators(
                            JwtTypeValidator("JWT", "at+jwt").apply { setAllowEmpty(true) },
                            JwtIssuerValidator(issuer),
                            AiServiceTokenValidator,
                        ),
                    )
                },
        )

    @Bean
    @Order(1)
    fun aiProfileSecurityChain(
        http: HttpSecurity,
        json: JsonMapper,
        serviceJwtDecoder: AiProfileServiceJwtDecoder,
    ): SecurityFilterChain {
        val denied = BearerTokenAccessDeniedHandler()
        return http
            .securityMatcher(INTERNAL_AI_PROFILES, "$INTERNAL_AI_PROFILES/**")
            .csrf { it.disable() }
            .sessionManagement { it.sessionCreationPolicy(SessionCreationPolicy.STATELESS) }
            .authorizeHttpRequests {
                it.dispatcherTypeMatchers(DispatcherType.ERROR).permitAll()
                it
                    .requestMatchers(HttpMethod.GET, INTERNAL_AI_PROFILE, INTERNAL_AI_CHANNEL_PROFILE)
                    .access(aiServiceAccess(AI_PROFILE_WRITE_SCOPE))
                it
                    .requestMatchers(HttpMethod.PUT, INTERNAL_AI_PROFILE, INTERNAL_AI_CHANNEL_PROFILE_IMAGE)
                    .access(aiServiceAccess(AI_PROFILE_WRITE_SCOPE))
                it
                    .requestMatchers(HttpMethod.PATCH, INTERNAL_AI_CHANNEL_PROFILE)
                    .access(aiServiceAccess(AI_PROFILE_WRITE_SCOPE))
                it.anyRequest().denyAll()
            }.oauth2ResourceServer { resource ->
                resource.jwt { jwt ->
                    jwt.decoder(serviceJwtDecoder.decoder)
                    jwt.jwtAuthenticationConverter(aiServiceJwtAuthenticationConverter())
                }
                resource.authenticationEntryPoint { request, response, error ->
                    val challenge =
                        if (error is OAuth2AuthenticationException) "Bearer error=\"invalid_token\"" else "Bearer"
                    response.setHeader(HttpHeaders.WWW_AUTHENTICATE, challenge)
                    response.status = HttpStatus.UNAUTHORIZED.value()
                    writeSecurityProblem(json, request, response, HttpStatus.UNAUTHORIZED, "AUTH_UNAUTHENTICATED")
                }
                resource.accessDeniedHandler { request, response, error ->
                    val requiredScope = requiredInternalScope(request)
                    val jwt = (SecurityContextHolder.getContext().authentication as? JwtAuthenticationToken)?.token
                    if (requiredScope != null && (jwt == null || !hasScope(jwt, requiredScope))) {
                        denied.handle(request, response, error)
                        val challenge = response.getHeader(HttpHeaders.WWW_AUTHENTICATE)
                        response.setHeader(HttpHeaders.WWW_AUTHENTICATE, "$challenge, scope=\"$requiredScope\"")
                        writeSecurityProblem(json, request, response, HttpStatus.FORBIDDEN, "AUTH_INSUFFICIENT_SCOPE")
                    } else {
                        response.status = HttpStatus.FORBIDDEN.value()
                        writeSecurityProblem(json, request, response, HttpStatus.FORBIDDEN, "AUTH_FORBIDDEN")
                    }
                }
            }.build()
    }

    private fun aiServiceAccess(requiredScope: String): AuthorizationManager<RequestAuthorizationContext> =
        AuthorizationManager { authentication, _ ->
            val jwt = (authentication.get() as? JwtAuthenticationToken)?.token
            val granted =
                jwt != null &&
                    hasScope(jwt, requiredScope) &&
                    isAiAgentServiceToken(jwt)
            AuthorizationDecision(granted)
        }

    private fun requiredInternalScope(request: HttpServletRequest): String? {
        val path = request.requestURI.removePrefix(request.contextPath)
        val matched =
            when (request.method) {
                HttpMethod.GET.name() -> {
                    internalAiProfilePath.matches(path) || internalAiChannelProfilePath.matches(path)
                }

                HttpMethod.PUT.name() -> {
                    internalAiProfilePath.matches(path) || internalAiChannelImagePath.matches(path)
                }

                HttpMethod.PATCH.name() -> {
                    internalAiChannelProfilePath.matches(path)
                }

                else -> {
                    false
                }
            }
        return AI_PROFILE_WRITE_SCOPE.takeIf { matched }
    }
}

internal object AiServiceTokenValidator : OAuth2TokenValidator<Jwt> {
    override fun validate(token: Jwt): OAuth2TokenValidatorResult {
        val validIdentity = token.subject?.isNotBlank() == true && token.id?.isNotBlank() == true
        val validContext = hasUserServiceAudience(token) && hasValidTemporalMetadata(token)
        return if (validIdentity && validContext) {
            OAuth2TokenValidatorResult.success()
        } else {
            OAuth2TokenValidatorResult.failure(OAuth2Error("invalid_token"))
        }
    }
}

internal fun hasScope(
    jwt: Jwt,
    requiredScope: String,
): Boolean =
    when (val raw = jwt.claims["scope"]) {
        is String -> raw.split(' ').any { it == requiredScope }
        else -> false
    }

internal fun isAiAgentServiceToken(jwt: Jwt): Boolean {
    val clientId = jwt.claims["client_id"] as? String
    val serviceSubject = clientId != null && jwt.subject == clientId
    val noUserClaims = userOnlyTokenClaims.none { it in jwt.claims }
    return serviceSubject && noUserClaims && clientId == AI_AGENT_CLIENT_ID
}

private fun noSyntheticIatConverter(): Converter<Map<String, Any>, Map<String, Any>> {
    val delegate = MappedJwtClaimSetConverter.withDefaults(emptyMap())
    return Converter { claims ->
        val rawIat = claims[JwtClaimNames.IAT]
        val validRawIat = rawIat is Instant || rawIat is Date || rawIat is Number
        val converted = LinkedHashMap(requireNotNull(delegate.convert(claims)))
        if (!validRawIat) {
            converted.remove(JwtClaimNames.IAT)
        }
        converted
    }
}

private fun aiServiceJwtAuthenticationConverter(): JwtAuthenticationConverter =
    JwtAuthenticationConverter().apply {
        setJwtGrantedAuthoritiesConverter { token ->
            (token.claims["scope"] as? String)
                ?.split(' ')
                ?.filter(String::isNotBlank)
                ?.map { SimpleGrantedAuthority("SCOPE_$it") }
                .orEmpty()
        }
    }
