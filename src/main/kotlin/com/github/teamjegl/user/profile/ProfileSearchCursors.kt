package com.github.teamjegl.user.profile

import org.springframework.jdbc.core.simple.JdbcClient
import org.springframework.stereotype.Component
import java.security.MessageDigest
import java.util.Base64
import java.util.UUID
import javax.crypto.Mac
import javax.crypto.spec.SecretKeySpec

internal data class SearchPosition(
    val rank: Int,
    val userId: UUID,
)

@Component
class ProfileSearchCursors(
    jdbc: JdbcClient,
) {
    private val key by lazy {
        val secret = jdbc.sql("select signing_key from profile_search_cursor_key").query(ByteArray::class.java).single()
        SecretKeySpec(secret, "HmacSHA256")
    }
    private val encoder = Base64.getUrlEncoder().withoutPadding()
    private val decoder = Base64.getUrlDecoder()

    internal fun encode(
        viewer: UUID,
        query: String,
        position: SearchPosition,
    ): String {
        val payload = "${position.rank}:${position.userId}"
        return encoder.encodeToString(payload.toByteArray()) + "." +
            encoder.encodeToString(sign(viewer, query, payload))
    }

    internal fun decode(
        cursor: String,
        viewer: UUID,
        query: String,
    ): SearchPosition {
        if (cursor.length !in 1..MAX_CURSOR_LENGTH) invalidCursor()
        val separator = cursor.indexOf('.')
        if (separator < 0) invalidCursor()
        val payload = decodePart(cursor.substring(0, separator)).decodeToString()
        val signature = decodePart(cursor.substring(separator + 1))
        if (!MessageDigest.isEqual(sign(viewer, query, payload), signature)) invalidCursor()
        val rank = payload.substringBefore(':').toInt()
        return SearchPosition(rank, UUID.fromString(payload.substringAfter(':')))
    }

    private fun decodePart(part: String): ByteArray =
        try {
            decoder.decode(part).also { if (encoder.encodeToString(it) != part) invalidCursor() }
        } catch (_: IllegalArgumentException) {
            invalidCursor()
        }

    private fun sign(
        viewer: UUID,
        query: String,
        payload: String,
    ): ByteArray {
        val mac = Mac.getInstance("HmacSHA256")
        mac.init(key)
        return mac.doFinal("$viewer:$query:$payload".toByteArray())
    }

    private fun invalidCursor(): Nothing = invalid("#/query/cursor")

    private companion object {
        const val MAX_CURSOR_LENGTH = 512
    }
}
