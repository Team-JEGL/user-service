package com.github.teamjegl.user.profile

import com.nimbusds.jose.JOSEObjectType
import com.nimbusds.jose.JWSAlgorithm
import com.nimbusds.jose.JWSHeader
import com.nimbusds.jose.JWSObject
import com.nimbusds.jose.Payload
import com.nimbusds.jose.crypto.RSASSASigner
import com.nimbusds.jose.jwk.JWKSet
import com.nimbusds.jose.jwk.gen.RSAKeyGenerator
import com.nimbusds.jwt.JWTClaimsSet
import com.nimbusds.jwt.SignedJWT
import com.sun.net.httpserver.HttpServer
import org.assertj.core.api.Assertions.assertThat
import org.assertj.core.api.Assertions.assertThatThrownBy
import org.junit.jupiter.api.Test
import org.springframework.security.oauth2.jwt.JwtException
import java.net.InetSocketAddress
import java.time.Instant
import java.util.Date

class AiServiceTokenTest {
    @Test
    fun `ai service jwt decoder validates RS256 claims and rejects missing iat or jti`() {
        val server = startJwksServer()
        try {
            val jwksUrl = "http://127.0.0.1:${server.address.port}/jwks"
            val serviceDecoder = AiProfileSecurity().aiProfileServiceJwtDecoder(ISSUER, jwksUrl).decoder
            val userDecoder = ProfileSecurity().userJwtDecoder(ISSUER, jwksUrl)

            val singleAudience = token(listOf("user-service"))
            val decoded = serviceDecoder.decode(singleAudience)
            assertThat(decoded.subject).isEqualTo(AI_AGENT_CLIENT_ID)
            assertThat(isAiAgentServiceToken(decoded)).isTrue()
            assertThat(hasScope(decoded, AI_PROFILE_WRITE_SCOPE)).isTrue()

            val multiAudience = token(listOf("user-service", "auth-service"))
            assertThat(serviceDecoder.decode(multiAudience).subject).isEqualTo(AI_AGENT_CLIENT_ID)

            // User security chain MUST still reject service tokens whose sub is not a UUIDv7.
            assertThatThrownBy { userDecoder.decode(singleAudience) }.isInstanceOf(JwtException::class.java)

            val invalid =
                listOf(
                    token(listOf("auth-service")),
                    token(emptyList()),
                    token(listOf("user-service"), issuer = "https://other.invalid"),
                    token(listOf("user-service"), expires = Instant.now().minusSeconds(300)),
                    token(listOf("user-service"), includeIssuedAt = false),
                    rawPayloadToken(
                        """{"iss":"$ISSUER","sub":"$AI_AGENT_CLIENT_ID","aud":["user-service"],""" +
                            """"exp":${Instant.now().plusSeconds(300).epochSecond},"iat":null,""" +
                            """"jti":"${newProfileId()}","client_id":"$AI_AGENT_CLIENT_ID",""" +
                            """"scope":"$AI_PROFILE_WRITE_SCOPE"}""",
                    ),
                    token(listOf("user-service"), issuedAt = Instant.now().plusSeconds(120)),
                    token(listOf("user-service"), jti = null),
                    token(listOf("user-service"), jti = " "),
                    token(listOf("user-service"), keyId = null),
                    token(listOf("user-service"), subject = ""),
                    token(listOf("user-service"), correctSignature = false),
                )
            invalid.forEach { raw ->
                assertThatThrownBy { serviceDecoder.decode(raw) }.isInstanceOf(JwtException::class.java)
            }
        } finally {
            server.stop(0)
        }
    }

    @Test
    fun `service token kind check rejects user tokens and other service clients`() {
        val server = startJwksServer()
        try {
            val jwksUrl = "http://127.0.0.1:${server.address.port}/jwks"
            val serviceDecoder = AiProfileSecurity().aiProfileServiceJwtDecoder(ISSUER, jwksUrl).decoder

            val otherService =
                serviceDecoder.decode(
                    token(listOf("user-service"), subject = "svc-ai-gateway", clientId = "svc-ai-gateway"),
                )
            assertThat(isAiAgentServiceToken(otherService)).isFalse()

            val mismatchedSubject =
                serviceDecoder.decode(
                    token(listOf("user-service"), subject = USER_ID, clientId = AI_AGENT_CLIENT_ID),
                )
            assertThat(isAiAgentServiceToken(mismatchedSubject)).isFalse()

            val withRoles =
                serviceDecoder.decode(
                    token(listOf("user-service"), extraClaims = mapOf("roles" to listOf("USER"))),
                )
            assertThat(isAiAgentServiceToken(withRoles)).isFalse()

            val withSid =
                serviceDecoder.decode(
                    token(listOf("user-service"), extraClaims = mapOf("sid" to "session-1")),
                )
            assertThat(isAiAgentServiceToken(withSid)).isFalse()

            val withAmr =
                serviceDecoder.decode(
                    token(listOf("user-service"), extraClaims = mapOf("amr" to listOf("pwd"))),
                )
            assertThat(isAiAgentServiceToken(withAmr)).isFalse()

            val withoutScope = serviceDecoder.decode(token(listOf("user-service"), scope = null))
            assertThat(hasScope(withoutScope, AI_PROFILE_WRITE_SCOPE)).isFalse()
        } finally {
            server.stop(0)
        }
    }

    private fun startJwksServer(): HttpServer =
        HttpServer.create(InetSocketAddress("127.0.0.1", 0), 0).apply {
            createContext("/jwks") { exchange ->
                val keys = JWKSet(key.toPublicJWK()).toString().toByteArray()
                exchange.responseHeaders.set("Content-Type", "application/json")
                exchange.sendResponseHeaders(200, keys.size.toLong())
                exchange.responseBody.use { it.write(keys) }
            }
            start()
        }

    @Suppress("LongParameterList")
    private fun token(
        audiences: List<String>,
        subject: String = AI_AGENT_CLIENT_ID,
        clientId: String? = AI_AGENT_CLIENT_ID,
        scope: String? = AI_PROFILE_WRITE_SCOPE,
        issuer: String = ISSUER,
        expires: Instant = Instant.now().plusSeconds(300),
        issuedAt: Instant = expires.minusSeconds(600),
        includeIssuedAt: Boolean = true,
        jti: String? = newProfileId().toString(),
        keyId: String? = key.keyID,
        extraClaims: Map<String, Any> = emptyMap(),
        correctSignature: Boolean = true,
    ): String {
        val builder =
            JWTClaimsSet
                .Builder()
                .issuer(issuer)
                .subject(subject)
                .audience(audiences)
                .expirationTime(Date.from(expires))
        if (includeIssuedAt) builder.issueTime(Date.from(issuedAt))
        if (jti != null) builder.jwtID(jti)
        if (clientId != null) builder.claim("client_id", clientId)
        if (scope != null) builder.claim("scope", scope)
        extraClaims.forEach { (name, value) -> builder.claim(name, value) }
        val type = if (audiences.size > 1) JOSEObjectType("at+jwt") else JOSEObjectType.JWT
        val headerBuilder = JWSHeader.Builder(JWSAlgorithm.RS256).type(type)
        if (keyId != null) headerBuilder.keyID(keyId)
        return SignedJWT(headerBuilder.build(), builder.build())
            .apply {
                val signingKey = if (correctSignature) key else RSAKeyGenerator(2048).generate()
                sign(RSASSASigner(signingKey))
            }.serialize()
    }

    private fun rawPayloadToken(jsonPayload: String): String {
        val header =
            JWSHeader
                .Builder(JWSAlgorithm.RS256)
                .type(JOSEObjectType("at+jwt"))
                .keyID(key.keyID)
                .build()
        return JWSObject(header, Payload(jsonPayload))
            .apply { sign(RSASSASigner(key)) }
            .serialize()
    }

    private companion object {
        const val ISSUER = "https://issuer.invalid"
        const val USER_ID = "01a22161-fe80-7000-8000-00000000a001"
        val key = RSAKeyGenerator(2048).keyID("ai-service-test").generate()
    }
}
