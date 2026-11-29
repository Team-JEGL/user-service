package com.github.teamjegl.user.storage

import java.nio.ByteBuffer
import java.nio.ByteOrder

@Suppress("MagicNumber") // Binary file signatures are defined by the respective formats.
enum class ProfileImageFormat(
    val contentType: String,
    private val signature: ByteArray,
) {
    PNG("image/png", byteArrayOf(0x89.toByte(), 0x50, 0x4e, 0x47, 0x0d, 0x0a, 0x1a, 0x0a)),
    JPEG("image/jpeg", byteArrayOf(0xff.toByte(), 0xd8.toByte(), 0xff.toByte())),
    WEBP("image/webp", "RIFF".toByteArray()),
    ;

    internal fun matches(bytes: ByteArray): Boolean {
        val hasSignature = bytes.size >= signature.size
        if (!hasSignature || !signature.indices.all { bytes[it] == signature[it] }) return false
        return this != WEBP || matchesWebP(bytes)
    }

    private fun matchesWebP(bytes: ByteArray): Boolean {
        if (bytes.size < 20 || bytes.decodeToString(8, 12) != "WEBP") return false
        val header = ByteBuffer.wrap(bytes).order(ByteOrder.LITTLE_ENDIAN)
        val chunkSize = header.getInt(16)
        return header.getInt(4) == bytes.size - 8 &&
            chunkSize in 1..bytes.size - 20 &&
            bytes.decodeToString(12, 16) in webpChunks
    }

    private companion object {
        val webpChunks = setOf("VP8 ", "VP8L", "VP8X")
    }
}

internal class ProfileImagePolicy(
    private val maxBytes: Int,
    private val formats: Set<ProfileImageFormat>,
) {
    init {
        require(maxBytes > 0) { "Image size limit must be positive" }
        require(formats.isNotEmpty()) { "At least one image format must be configured" }
    }

    fun validate(
        format: ProfileImageFormat,
        bytes: ByteArray,
    ) {
        require(bytes.size <= maxBytes) { "Image exceeds the configured size limit" }
        require(format in formats) { "Image format is disabled" }
        require(format.matches(bytes)) { "Image signature does not match the declared format" }
    }
}
