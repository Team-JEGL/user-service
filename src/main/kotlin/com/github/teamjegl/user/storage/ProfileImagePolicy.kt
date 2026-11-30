package com.github.teamjegl.user.storage

@Suppress("MagicNumber") // Binary file signatures are defined by the respective formats.
enum class ProfileImageFormat(
    val contentType: String,
    private val signature: ByteArray,
) {
    PNG("image/png", byteArrayOf(0x89.toByte(), 0x50, 0x4e, 0x47, 0x0d, 0x0a, 0x1a, 0x0a)),
    JPEG("image/jpeg", byteArrayOf(0xff.toByte(), 0xd8.toByte(), 0xff.toByte())),
    WEBP("image/webp", "RIFF".toByteArray()),
    ;

    internal fun matches(bytes: ByteArray): Boolean = validatedLength(bytes) == bytes.size

    internal fun validatedLength(bytes: ByteArray): Int? {
        val hasSignature = bytes.size >= signature.size
        if (!hasSignature || !signature.indices.all { bytes[it] == signature[it] }) return null
        return when (this) {
            PNG -> bytes.size.takeIf { PngStructure.matches(bytes) }
            JPEG -> JpegStructure.endOffset(bytes)
            WEBP -> bytes.size.takeIf { WebpStructure.matches(bytes) }
        }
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
        require(format.matches(bytes)) { "Invalid image structure for the declared format" }
    }
}
