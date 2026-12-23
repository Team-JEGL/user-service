package com.github.teamjegl.user.profile

import org.springframework.boot.context.properties.ConfigurationProperties
import org.springframework.boot.context.properties.EnableConfigurationProperties
import org.springframework.context.annotation.Bean
import org.springframework.context.annotation.Configuration
import java.nio.ByteBuffer
import java.security.GeneralSecurityException
import java.security.SecureRandom
import java.util.Base64
import java.util.UUID
import javax.crypto.Cipher
import javax.crypto.Mac
import javax.crypto.spec.GCMParameterSpec
import javax.crypto.spec.SecretKeySpec

/**
 * Secret for nickname search cursors (Issue #8 review). There is no default: an unset or short secret stops startup,
 * because a readable cursor could name a hidden `FOLLOWERS` row the scan stopped at.
 */
@ConfigurationProperties("user.profile.search")
data class ProfileSearchCursorSettings(
    val cursorSecret: String = "",
) {
    // Never print the secret.
    override fun toString(): String = "ProfileSearchCursorSettings(cursorSecret=****)"
}

@Configuration(proxyBeanMethods = false)
@EnableConfigurationProperties(ProfileSearchCursorSettings::class)
class ProfileSearchCursorConfiguration {
    @Bean
    fun profileSearchCursors(settings: ProfileSearchCursorSettings) = ProfileSearchCursors(settings.cursorSecret)
}

/**
 * Opaque, authenticated search cursors.
 *
 * A cursor is `base64url(version ‖ nonce ‖ AES-256-GCM(rank ‖ userId))` with the viewer id and the query bound as
 * associated data. The scan position may be a row the viewer must not see, so its contents are encrypted; the tag
 * rejects forged or altered cursors and cursors replayed by another viewer or for another query. The AES key is
 * derived from the configured secret with HMAC-SHA256 so the secret can be any string of at least
 * [MIN_SECRET_LENGTH] characters.
 */
class ProfileSearchCursors(
    secret: String,
) {
    private val key: SecretKeySpec
    private val random = SecureRandom()

    init {
        require(secret.length >= MIN_SECRET_LENGTH) {
            "user.profile.search.cursor-secret (USER_PROFILE_SEARCH_CURSOR_SECRET) must be at least " +
                "$MIN_SECRET_LENGTH characters"
        }
        val mac = Mac.getInstance(KDF)
        mac.init(SecretKeySpec(secret.toByteArray(), KDF))
        key = SecretKeySpec(mac.doFinal(KEY_LABEL.toByteArray()), "AES")
    }

    data class Position(
        val rank: Int,
        val userId: UUID,
    )

    fun encode(
        viewer: UUID,
        query: String,
        position: Position,
    ): String {
        val nonce = ByteArray(NONCE_BYTES).also(random::nextBytes)
        val plain =
            ByteBuffer
                .allocate(PLAIN_BYTES)
                .put(position.rank.toByte())
                .putLong(position.userId.mostSignificantBits)
                .putLong(position.userId.leastSignificantBits)
                .array()
        val sealed = cipher(Cipher.ENCRYPT_MODE, nonce, viewer, query).doFinal(plain)
        return Base64.getUrlEncoder().withoutPadding().encodeToString(byteArrayOf(VERSION) + nonce + sealed)
    }

    /** Returns null for anything that is not a cursor this service issued to [viewer] for [query]. */
    fun decode(
        viewer: UUID,
        query: String,
        cursor: String,
    ): Position? {
        val plain =
            try {
                cursor
                    .takeIf { it.length == CURSOR_LENGTH }
                    ?.let { Base64.getUrlDecoder().decode(it) }
                    ?.let { open(viewer, query, it) }
            } catch (_: IllegalArgumentException) {
                null
            } catch (_: GeneralSecurityException) {
                null
            } ?: return null
        val buffer = ByteBuffer.wrap(plain)
        val rank = buffer.get().toInt()
        val userId = UUID(buffer.getLong(), buffer.getLong())
        return Position(rank, userId).takeIf { rank in 0..1 && uuid7.matches(userId.toString()) }
    }

    private fun open(
        viewer: UUID,
        query: String,
        bytes: ByteArray,
    ): ByteArray? =
        bytes.takeIf { it.size == TOTAL_BYTES && it[0] == VERSION }?.let {
            val nonce = it.copyOfRange(1, 1 + NONCE_BYTES)
            cipher(Cipher.DECRYPT_MODE, nonce, viewer, query).doFinal(it, 1 + NONCE_BYTES, SEALED_BYTES)
        }

    private fun cipher(
        mode: Int,
        nonce: ByteArray,
        viewer: UUID,
        query: String,
    ): Cipher =
        Cipher.getInstance(TRANSFORMATION).apply {
            init(mode, key, GCMParameterSpec(TAG_BITS, nonce))
            updateAAD(
                ByteBuffer
                    .allocate(1 + UUID_BYTES)
                    .put(VERSION)
                    .putLong(viewer.mostSignificantBits)
                    .putLong(viewer.leastSignificantBits)
                    .array() + query.toByteArray(),
            )
        }

    companion object {
        const val MIN_SECRET_LENGTH = 32
        private const val KDF = "HmacSHA256"
        private const val KEY_LABEL = "user-service/profile-search-cursor/v1"
        private const val TRANSFORMATION = "AES/GCM/NoPadding"
        private const val VERSION: Byte = 1
        private const val NONCE_BYTES = 12
        private const val TAG_BITS = 128
        private const val UUID_BYTES = 16
        private const val PLAIN_BYTES = 1 + UUID_BYTES
        private const val SEALED_BYTES = PLAIN_BYTES + TAG_BITS / 8
        private const val TOTAL_BYTES = 1 + NONCE_BYTES + SEALED_BYTES

        /** Unpadded base64url length of [TOTAL_BYTES] bytes. */
        private const val CURSOR_LENGTH = (TOTAL_BYTES * 8 + 5) / 6
    }
}
