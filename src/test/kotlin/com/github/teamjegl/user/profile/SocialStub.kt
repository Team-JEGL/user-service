package com.github.teamjegl.user.profile

import com.nimbusds.jose.jwk.RSAKey
import com.nimbusds.jose.jwk.gen.RSAKeyGenerator
import com.nimbusds.jwt.SignedJWT
import com.sun.net.httpserver.HttpExchange
import com.sun.net.httpserver.HttpServer
import tools.jackson.databind.json.JsonMapper
import java.net.InetSocketAddress
import java.net.URLDecoder
import java.util.UUID
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.CopyOnWriteArrayList
import java.util.concurrent.Executors
import java.util.concurrent.atomic.AtomicInteger

/**
 * In-process stand-in for auth-service's token endpoint and social-service's internal relationship lookup.
 * Relationships are keyed by (viewer, owner); [mode] switches the lookup into a failure shape.
 */
class SocialStub : AutoCloseable {
    enum class Mode {
        OK,
        ERROR_500,
        ERROR_503,
        UNAUTHORIZED,
        FORBIDDEN,
        SLOW,
        MALFORMED,
        MISSING_ITEM,
        REORDERED,
        EXTRA_FIELD,
        HTML,
        OVERSIZED,
        TOKEN_FAILS,
        WRONG_TYPE,
        MISSING_FIELD,
    }

    data class Relation(
        val following: Boolean,
        val blocked: Boolean,
    )

    val key: RSAKey = RSAKeyGenerator(2048).keyID("svc-user-test").generate()
    private val relations = ConcurrentHashMap<Pair<UUID, UUID>, Relation>()
    private val json = JsonMapper.builder().build()
    private val tokenCounter = AtomicInteger()
    val lookups = CopyOnWriteArrayList<Lookup>()
    val tokenRequests = CopyOnWriteArrayList<Map<String, String>>()

    @Volatile
    var mode = Mode.OK

    @Volatile
    var slowMillis = 2_000L

    /** 1-based ordinals of lookup calls that answer 503 regardless of [mode] (partial chunk failure). */
    @Volatile
    var failingCalls: Set<Int> = emptySet()

    data class Lookup(
        val authorization: String?,
        val viewerId: String,
        val authorIds: List<String>,
    )

    private val server =
        HttpServer.create(InetSocketAddress("127.0.0.1", 0), 0).apply {
            executor = Executors.newVirtualThreadPerTaskExecutor()
            createContext("/oauth2/token", ::token)
            createContext(SocialViewerRelations.LOOKUP_PATH, ::lookup)
            start()
        }

    val baseUrl: String get() = "http://127.0.0.1:${server.address.port}"
    val tokenUrl: String get() = "$baseUrl/oauth2/token"

    fun settings(timeoutMillis: Long = 500): SocialRelationSettings =
        SocialRelationSettings(
            baseUrl = baseUrl,
            tokenUrl = tokenUrl,
            clientId = "svc-user",
            clientKey = key.toJSONString(),
            timeout = java.time.Duration.ofMillis(timeoutMillis),
            maxConcurrent = 4,
        )

    fun follow(
        viewer: UUID,
        owner: UUID,
    ) {
        relations[viewer to owner] = Relation(following = true, blocked = false)
    }

    fun block(
        viewer: UUID,
        owner: UUID,
    ) {
        relations[viewer to owner] = Relation(following = false, blocked = true)
    }

    /** A block by [blocker]: social reports `blocked` to both sides and never the direction (D-V41-104). */
    fun blockBetween(
        blocker: UUID,
        target: UUID,
    ) {
        block(blocker, target)
        block(target, blocker)
    }

    fun set(
        viewer: UUID,
        owner: UUID,
        relation: Relation,
    ) {
        relations[viewer to owner] = relation
    }

    fun reset() {
        relations.clear()
        lookups.clear()
        tokenRequests.clear()
        mode = Mode.OK
        failingCalls = emptySet()
    }

    private fun token(exchange: HttpExchange) {
        exchange.use {
            val form =
                it.requestBody
                    .readAllBytes()
                    .decodeToString()
                    .split('&')
                    .associate { pair ->
                        val (name, value) = pair.split('=', limit = 2)
                        name to URLDecoder.decode(value, Charsets.UTF_8)
                    }
            tokenRequests += form
            val assertion = SignedJWT.parse(form.getValue("client_assertion"))
            val valid =
                form["grant_type"] == "client_credentials" &&
                    form["client_id"] == "svc-user" &&
                    assertion.verify(
                        com.nimbusds.jose.crypto
                            .RSASSAVerifier(key.toRSAPublicKey()),
                    ) &&
                    assertion.jwtClaimsSet.subject == "svc-user"
            if (mode == Mode.TOKEN_FAILS || !valid) {
                respond(it, 401, """{"error":"invalid_client"}""")
                return
            }
            respond(
                it,
                200,
                """
                {"access_token":"token-${tokenCounter.incrementAndGet()}","token_type":"Bearer","expires_in":300,
                "scope":"${SocialServiceTokens.SCOPE}"}
                """.trimIndent(),
            )
        }
    }

    private fun lookup(exchange: HttpExchange) {
        exchange.use {
            val body = json.readTree(it.requestBody.readAllBytes())
            val viewer = body.get("viewerId").asString()
            val authors = buildList { for (node in body.get("authorIds")) add(node.asString()) }
            lookups += Lookup(it.requestHeaders.getFirst("Authorization"), viewer, authors)
            val items =
                authors.map { author ->
                    val relation =
                        relations[UUID.fromString(viewer) to UUID.fromString(author)] ?: Relation(false, false)
                    mapOf("authorId" to author, "following" to relation.following, "blocked" to relation.blocked)
                }
            val (status, payload) =
                if (lookups.size in failingCalls) 503 to """{"code":"SERVICE_UNAVAILABLE"}""" else payload(items)
            respond(it, status, payload, if (mode == Mode.HTML) "text/html" else "application/json")
        }
    }

    // One branch per failure shape keeps each mode readable next to its name.
    @Suppress("CyclomaticComplexMethod")
    private fun payload(items: List<Map<String, Any>>): Pair<Int, String> {
        fun body(list: List<Map<String, Any>>) = json.writeValueAsString(mapOf("items" to list))
        return when (mode) {
            Mode.OK, Mode.TOKEN_FAILS, Mode.HTML -> {
                200 to body(items)
            }

            Mode.ERROR_500 -> {
                500 to """{"code":"INTERNAL_ERROR"}"""
            }

            Mode.ERROR_503 -> {
                503 to """{"code":"SERVICE_UNAVAILABLE"}"""
            }

            Mode.UNAUTHORIZED -> {
                401 to """{"code":"AUTH_UNAUTHENTICATED"}"""
            }

            Mode.FORBIDDEN -> {
                403 to """{"code":"AUTH_FORBIDDEN"}"""
            }

            Mode.SLOW -> {
                200 to body(items).also { Thread.sleep(slowMillis) }
            }

            Mode.MALFORMED -> {
                200 to """{"items":["""
            }

            Mode.MISSING_ITEM -> {
                200 to body(items.drop(1))
            }

            Mode.REORDERED -> {
                200 to body(items.reversed())
            }

            Mode.EXTRA_FIELD -> {
                200 to
                    json.writeValueAsString(
                        mapOf("items" to items.map { item -> item + ("muted" to false) }, "nextVersion" to 2),
                    )
            }

            Mode.WRONG_TYPE -> {
                200 to body(items.map { item -> item + ("following" to item.getValue("following").toString()) })
            }

            Mode.MISSING_FIELD -> {
                200 to body(items.map { item -> item - "blocked" })
            }

            Mode.OVERSIZED -> {
                200 to json.writeValueAsString(mapOf("items" to items, "padding" to padding))
            }
        }
    }

    private fun respond(
        exchange: HttpExchange,
        status: Int,
        body: String,
        type: String = "application/json",
    ) {
        val bytes = body.toByteArray()
        exchange.responseHeaders.add("Content-Type", type)
        exchange.sendResponseHeaders(status, bytes.size.toLong())
        exchange.responseBody.write(bytes)
    }

    override fun close() {
        server.stop(0)
    }

    private companion object {
        val padding = "x".repeat(MAX_RESPONSE_BYTES.toInt())
    }
}
