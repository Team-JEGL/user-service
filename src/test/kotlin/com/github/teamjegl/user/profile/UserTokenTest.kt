package com.github.teamjegl.user.profile

import com.nimbusds.jose.JOSEObjectType
import com.nimbusds.jose.JWSAlgorithm
import com.nimbusds.jose.JWSHeader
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

class UserTokenTest {
    @Test
    fun `resource server accepts both audience formats and rejects invalid tokens`() {
        val server = HttpServer.create(InetSocketAddress("127.0.0.1", 0), 0)
        server.createContext("/jwks") { exchange ->
            val keys = JWKSet(key.toPublicJWK()).toString().toByteArray()
            exchange.responseHeaders.set("Content-Type", "application/json")
            exchange.sendResponseHeaders(200, keys.size.toLong())
            exchange.responseBody.use { it.write(keys) }
        }
        server.start()
        try {
            val decoder = ProfileSecurity().userJwtDecoder(ISSUER, "http://127.0.0.1:${server.address.port}/jwks")
            assertThat(decoder.decode(token(listOf("user-service"))).subject).isEqualTo(USER_ID)
            val multipleAudiences = token(listOf("user-service", "reward-service"))
            assertThat(decoder.decode(multipleAudiences).subject).isEqualTo(USER_ID)
            val invalid =
                listOf(
                    token(listOf("reward-service")),
                    token(emptyList()),
                    token(listOf("user-service"), subject = "web-bff"),
                    token(listOf("user-service"), issuer = "https://other.invalid"),
                    token(listOf("user-service"), expires = Instant.now().minusSeconds(300)),
                    token(listOf("user-service"), correctSignature = false),
                )
            invalid.forEach { value ->
                assertThatThrownBy { decoder.decode(value) }.isInstanceOf(JwtException::class.java)
            }
        } finally {
            server.stop(0)
        }
    }

    private fun token(
        audiences: List<String>,
        subject: String = USER_ID,
        issuer: String = ISSUER,
        expires: Instant = Instant.now().plusSeconds(300),
        correctSignature: Boolean = true,
    ): String {
        val claims =
            JWTClaimsSet
                .Builder()
                .issuer(issuer)
                .subject(subject)
                .audience(audiences)
                .issueTime(Date.from(expires.minusSeconds(600)))
                .expirationTime(Date.from(expires))
                .build()
        val type = if (audiences.size > 1) JOSEObjectType("at+jwt") else JOSEObjectType.JWT
        val header =
            JWSHeader
                .Builder(JWSAlgorithm.RS256)
                .type(type)
                .keyID(key.keyID)
                .build()
        return SignedJWT(header, claims)
            .apply {
                val signingKey = if (correctSignature) key else RSAKeyGenerator(2048).generate()
                sign(RSASSASigner(signingKey))
            }.serialize()
    }

    private companion object {
        const val ISSUER = "https://issuer.invalid"
        const val USER_ID = "01a22161-fe80-7000-8000-00000000a001"
        val key = RSAKeyGenerator(2048).keyID("profile-test").generate()
    }
}
