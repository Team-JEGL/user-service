package com.github.teamjegl.user.profile

import com.nimbusds.jose.JOSEException
import com.nimbusds.jose.JWSAlgorithm
import com.nimbusds.jose.JWSHeader
import com.nimbusds.jose.crypto.RSASSASigner
import com.nimbusds.jose.jwk.RSAKey
import com.nimbusds.jwt.JWTClaimsSet
import com.nimbusds.jwt.SignedJWT
import org.slf4j.LoggerFactory
import org.springframework.boot.context.properties.ConfigurationProperties
import org.springframework.boot.context.properties.EnableConfigurationProperties
import org.springframework.context.annotation.Bean
import org.springframework.context.annotation.Configuration
import tools.jackson.core.JacksonException
import tools.jackson.databind.DeserializationFeature
import tools.jackson.databind.JsonNode
import tools.jackson.databind.json.JsonMapper
import java.io.IOException
import java.net.HttpURLConnection
import java.net.URI
import java.net.URLEncoder
import java.net.http.HttpClient
import java.net.http.HttpRequest
import java.net.http.HttpResponse
import java.text.ParseException
import java.time.Clock
import java.time.Duration
import java.time.Instant
import java.util.Date
import java.util.UUID
import java.util.concurrent.ExecutionException
import java.util.concurrent.Semaphore
import java.util.concurrent.TimeUnit
import java.util.concurrent.TimeoutException
import java.util.concurrent.atomic.AtomicReference
import java.util.concurrent.locks.ReentrantLock

/**
 * Connection settings for the social-service internal relationship lookup
 * (`POST /api/v1/internal/relationships/lookup`, scope `social.relationship.internal:read`, D-V41-46~48·50·91).
 *
 * [clientKey] is the private RSA JWK of `svc-user` used for `private_key_jwt`; it is signed locally and never sent.
 */
@ConfigurationProperties("user.social.relation")
data class SocialRelationSettings(
    val baseUrl: String = "",
    val tokenUrl: String = "",
    val clientId: String = "svc-user",
    val clientKey: String = "",
    val timeout: Duration = Duration.ofMillis(DEFAULT_TIMEOUT_MILLIS),
    val maxConcurrent: Int = DEFAULT_MAX_CONCURRENT,
) {
    val configured: Boolean get() = listOf(baseUrl, tokenUrl, clientId, clientKey).none(String::isBlank)

    // Never print the private key.
    override fun toString(): String = "SocialRelationSettings(baseUrl=$baseUrl, tokenUrl=$tokenUrl, clientId=$clientId)"

    private companion object {
        const val DEFAULT_TIMEOUT_MILLIS = 500L
        const val DEFAULT_MAX_CONCURRENT = 32
    }
}

@Configuration(proxyBeanMethods = false)
@EnableConfigurationProperties(SocialRelationSettings::class)
class SocialRelationConfiguration {
    @Bean
    fun profileViewerRelationPort(settings: SocialRelationSettings): ProfileViewerRelationPort {
        if (!settings.configured) {
            LoggerFactory
                .getLogger(SocialRelationConfiguration::class.java)
                .warn(
                    "social relation lookup is not configured; block hiding is disabled and FOLLOWERS fields stay " +
                        "hidden from other users",
                )
            return FailClosedProfileViewerRelationPort()
        }
        return SocialViewerRelations(settings, Clock.systemUTC())
    }
}

/**
 * [ProfileViewerRelationPort] backed by the social-service batch lookup.
 *
 * Every call is bounded by [SocialRelationSettings.timeout] end to end (permit, token, request and body), and the
 * response body is capped at [MAX_RESPONSE_BYTES]. Any failure — timeout, connection error, non-200 status
 * (including 401/403/429/5xx), wrong content type, oversized or malformed body, or an item list that does not match
 * the request exactly — leaves the affected chunk UNKNOWN so callers hide `FOLLOWERS` fields. Unknown fields at either
 * level are ignored, so social-service may add fields without breaking the lookup. A block in either direction is
 * [ViewerRelation.BLOCKED]; the response never tells which side blocked, and neither does this adapter.
 */
class SocialViewerRelations(
    private val settings: SocialRelationSettings,
    clock: Clock,
    private val client: HttpClient = defaultClient(settings.timeout),
) : ProfileViewerRelationPort {
    private val permits = Semaphore(settings.maxConcurrent.coerceAtLeast(1))
    private val tokens = SocialServiceTokens(settings, clock, client)
    private val logger = LoggerFactory.getLogger(javaClass)

    override fun relations(
        viewerId: UUID,
        ownerIds: Collection<UUID>,
    ): Map<UUID, ViewerRelation> {
        // Ids outside the UUIDv7 contract are never sent; they stay UNKNOWN like any failed lookup.
        val owners = ownerIds.filter { it != viewerId && isUuid7(it) }.distinct()
        if (owners.isEmpty() || !isUuid7(viewerId)) return emptyMap()
        return guarded(viewerId, owners)
    }

    /**
     * Looks the owners up in chunks of [MAX_LOOKUP_IDS] under one time budget. The number of calls depends only on
     * the number of owners. A failed chunk leaves its owners out of the result (UNKNOWN, fail-closed) and does not
     * stop the remaining chunks, so a partial failure is handled per chunk.
     */
    private fun guarded(
        viewerId: UUID,
        owners: List<UUID>,
    ): Map<UUID, ViewerRelation> {
        val deadline = System.nanoTime() + settings.timeout.toNanos()
        val acquired =
            attempt("permit") {
                if (!permits.tryAcquire(remaining(deadline), TimeUnit.NANOSECONDS)) throw TimeoutException()
            } != null
        if (!acquired) return emptyMap()
        try {
            return buildMap {
                for (chunk in owners.chunked(MAX_LOOKUP_IDS)) {
                    val progress = arrayOf("token")
                    attempt(progress) {
                        val token = tokens.current(deadline)
                        progress[0] = "lookup"
                        lookup(viewerId, chunk, token, deadline)
                    }?.let(::putAll)
                }
            }
        } finally {
            permits.release()
        }
    }

    private fun <T> attempt(
        stage: String,
        action: () -> T,
    ): T? = attempt(arrayOf(stage), action)

    /** Runs one step and turns every failure into null (fail-closed); the port must never throw. */
    private fun <T> attempt(
        progress: Array<String>,
        action: () -> T,
    ): T? =
        try {
            action()
        } catch (failure: InterruptedException) {
            Thread.currentThread().interrupt()
            failed(progress[0], failure.javaClass.simpleName)
        } catch (failure: SocialHttpException) {
            failed(progress[0], "HTTP ${failure.status}")
        } catch (failure: IOException) {
            failed(progress[0], failure.javaClass.simpleName)
        } catch (failure: TimeoutException) {
            failed(progress[0], failure.javaClass.simpleName)
        } catch (failure: JOSEException) {
            failed(progress[0], failure.javaClass.simpleName)
        } catch (failure: ParseException) {
            failed(progress[0], failure.javaClass.simpleName)
        } catch (failure: JacksonException) {
            failed(progress[0], failure.javaClass.simpleName)
        } catch (failure: IllegalStateException) {
            failed(progress[0], failure.javaClass.simpleName)
        } catch (_: Exception) {
            // Anything unexpected is still "not confirmed".
            failed(progress[0], "Exception")
        }

    private fun lookup(
        viewerId: UUID,
        owners: List<UUID>,
        token: SocialServiceTokens.Token,
        deadline: Long,
    ): Map<UUID, ViewerRelation> {
        val body = mapper.writeValueAsBytes(mapOf("viewerId" to viewerId, "authorIds" to owners))
        val request =
            HttpRequest
                .newBuilder(endpoint(settings.baseUrl).resolve(LOOKUP_PATH))
                .header("Authorization", "Bearer ${token.value}")
                .header("Content-Type", "application/json")
                .POST(HttpRequest.BodyPublishers.ofByteArray(body))
        val response = send(client, request, deadline)
        if (response.statusCode() == HttpURLConnection.HTTP_UNAUTHORIZED) tokens.reject(token)
        val root = json(response)
        val items = root.get("items")
        // Unknown fields are ignored (forward compatible); the item list itself must match the request exactly.
        check(items != null && items.isArray && items.size() == owners.size)
        return buildMap {
            owners.forEachIndexed { index, owner ->
                val item = items.get(index)
                check(item.isObject)
                val authorId = item.get("authorId")
                val following = item.get("following")
                val blocked = item.get("blocked")
                check(authorId != null && authorId.isString && authorId.asString() == owner.toString())
                check(following != null && following.isBoolean && blocked != null && blocked.isBoolean)
                // A block wins over a follow (D-V41-16); the direction is not part of the answer.
                put(
                    owner,
                    when {
                        blocked.booleanValue() -> ViewerRelation.BLOCKED
                        following.booleanValue() -> ViewerRelation.FOLLOWING
                        else -> ViewerRelation.NONE
                    },
                )
            }
        }
    }

    private fun failed(
        stage: String,
        reason: String,
    ): Nothing? {
        // Messages can contain response bodies or credentials, so only the type or status is logged.
        logger.warn(
            "social relation lookup failed stage={} reason={}; block hiding skipped and FOLLOWERS fields hidden",
            stage,
            reason,
        )
        return null
    }

    companion object {
        const val LOOKUP_PATH = "/api/v1/internal/relationships/lookup"
        const val MAX_LOOKUP_IDS = 100

        private fun defaultClient(timeout: Duration): HttpClient =
            HttpClient
                .newBuilder()
                .connectTimeout(timeout)
                .followRedirects(HttpClient.Redirect.NEVER)
                .build()
    }
}

/**
 * Cached `client_credentials` token for `svc-user`, authenticated with `private_key_jwt`.
 * A 401 from social-service drops the cached token so the next call fetches a new one.
 */
internal class SocialServiceTokens(
    private val settings: SocialRelationSettings,
    private val clock: Clock,
    private val client: HttpClient,
) {
    class Token(
        val value: String,
        val refreshAt: Instant,
    )

    private val cached = AtomicReference<Token>()
    private val lock = ReentrantLock()

    fun reject(token: Token) {
        cached.compareAndSet(token, null)
    }

    fun current(deadline: Long): Token {
        cached.get()?.takeIf { clock.instant() < it.refreshAt }?.let { return it }
        if (!lock.tryLock(remaining(deadline), TimeUnit.NANOSECONDS)) throw TimeoutException()
        try {
            val now = clock.instant()
            return cached.get()?.takeIf { now < it.refreshAt } ?: issue(now, deadline).also(cached::set)
        } finally {
            lock.unlock()
        }
    }

    private fun issue(
        now: Instant,
        deadline: Long,
    ): Token {
        val form =
            mapOf(
                "grant_type" to "client_credentials",
                "scope" to SCOPE,
                "client_id" to settings.clientId,
                "client_assertion_type" to "urn:ietf:params:oauth:client-assertion-type:jwt-bearer",
                "client_assertion" to assertion(now),
            ).entries.joinToString("&") { (name, value) -> "$name=${URLEncoder.encode(value, Charsets.UTF_8)}" }
        val request =
            HttpRequest
                .newBuilder(endpoint(settings.tokenUrl))
                .header("Content-Type", "application/x-www-form-urlencoded")
                .POST(HttpRequest.BodyPublishers.ofString(form))
        val root = json(send(client, request, deadline))
        val type = root.get("token_type")
        val value = root.get("access_token")
        val scope = root.get("scope")
        val expiry = root.get("expires_in")
        check(type != null && type.isString && type.asString().equals("Bearer", ignoreCase = true))
        check(value != null && value.isString && bearer.matches(value.asString()))
        check(scope == null || (scope.isString && SCOPE in scope.asString().split(' ')))
        check(expiry != null && expiry.isIntegralNumber && expiry.canConvertToLong() && expiry.longValue() > 0)
        val seconds = expiry.longValue()
        return Token(value.asString(), now.plusSeconds(seconds - minOf(REFRESH_MARGIN_SECONDS, seconds / 2)))
    }

    private fun assertion(now: Instant): String {
        val key = RSAKey.parse(settings.clientKey)
        check(key.isPrivate && !key.keyID.isNullOrBlank())
        val claims =
            JWTClaimsSet
                .Builder()
                .issuer(settings.clientId)
                .subject(settings.clientId)
                .audience(settings.tokenUrl)
                .issueTime(Date.from(now))
                .expirationTime(Date.from(now.plusSeconds(ASSERTION_TTL_SECONDS)))
                .jwtID(UUID.randomUUID().toString())
                .build()
        val header = JWSHeader.Builder(JWSAlgorithm.RS256).keyID(key.keyID).build()
        return SignedJWT(header, claims).apply { sign(RSASSASigner(key)) }.serialize()
    }

    companion object {
        const val SCOPE = "social.relationship.internal:read"
        private const val REFRESH_MARGIN_SECONDS = 60L
        private const val ASSERTION_TTL_SECONDS = 60L
        private val bearer = Regex("[a-zA-Z0-9._~+/-]+=*")
    }
}

internal const val MAX_RESPONSE_BYTES = 65_536L

private val mapper =
    JsonMapper
        .builder()
        .enable(DeserializationFeature.FAIL_ON_READING_DUP_TREE_KEY, DeserializationFeature.FAIL_ON_TRAILING_TOKENS)
        .build()

private class SocialHttpException(
    val status: Int,
) : IOException("HTTP $status")

private fun isUuid7(id: UUID): Boolean = uuid7.matches(id.toString())

private fun remaining(deadline: Long): Long {
    val left = deadline - System.nanoTime()
    if (left <= 0) throw TimeoutException()
    return left
}

private fun endpoint(url: String): URI =
    URI.create(url).also {
        check(it.scheme in setOf("http", "https") && it.host != null && it.userInfo == null)
        check(it.query == null && it.fragment == null)
    }

/** Sends with the remaining budget as a hard bound on headers and body, and caps the body size. */
private fun send(
    client: HttpClient,
    request: HttpRequest.Builder,
    deadline: Long,
): HttpResponse<ByteArray> {
    val built = request.header("Accept", "application/json").timeout(Duration.ofNanos(remaining(deadline))).build()
    val future =
        client.sendAsync(
            built,
            HttpResponse.BodyHandlers.limiting(HttpResponse.BodyHandlers.ofByteArray(), MAX_RESPONSE_BYTES),
        )
    try {
        return future.get(remaining(deadline), TimeUnit.NANOSECONDS)
    } catch (failure: ExecutionException) {
        // An Error or a missing cause is still a failed lookup, never a 500.
        throw failure.cause as? Exception ?: IOException("lookup failed", failure)
    } finally {
        future.cancel(true)
    }
}

private fun json(response: HttpResponse<ByteArray>): JsonNode {
    if (response.statusCode() != HttpURLConnection.HTTP_OK) throw SocialHttpException(response.statusCode())
    val type =
        response
            .headers()
            .firstValue("Content-Type")
            .orElse("")
            .substringBefore(';')
            .trim()
    check(type.equals("application/json", ignoreCase = true))
    return mapper.readTree(response.body()).also { check(it.isObject) }
}
