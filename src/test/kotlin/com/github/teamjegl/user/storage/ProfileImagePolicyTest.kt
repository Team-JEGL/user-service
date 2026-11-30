package com.github.teamjegl.user.storage

import org.assertj.core.api.Assertions.assertThat
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.assertThrows
import org.junit.jupiter.params.ParameterizedTest
import org.junit.jupiter.params.provider.EnumSource
import org.junit.jupiter.params.provider.ValueSource
import java.nio.ByteBuffer
import java.nio.ByteOrder
import java.util.Base64

class ProfileImagePolicyTest {
    private val png = Base64.getDecoder().decode(S3ProfileImageStorageTest.PNG)
    private val policy = ProfileImagePolicy(png.size, setOf(ProfileImageFormat.PNG))

    @Test
    fun `accepts PNG content up to the configured limit`() {
        policy.validate(ProfileImageFormat.PNG, png)
        assertThat(ProfileImageFormat.PNG.contentType).isEqualTo("image/png")
    }

    @Test
    fun `rejects oversized content mismatched formats and disabled formats`() {
        assertThrows<IllegalArgumentException> { policy.validate(ProfileImageFormat.PNG, png.copyOf(png.size + 1)) }
        assertThrows<IllegalArgumentException> { policy.validate(ProfileImageFormat.PNG, jpegFixture()) }
        assertThrows<IllegalArgumentException> { policy.validate(ProfileImageFormat.JPEG, jpegFixture()) }
    }

    @ParameterizedTest
    @EnumSource(ProfileImageFormat::class)
    fun `validates structure and applies the format specific tail rule`(format: ProfileImageFormat) {
        val (bytes, prefixSize) =
            when (format) {
                ProfileImageFormat.PNG -> png to 8
                ProfileImageFormat.JPEG -> jpegFixture() to 3
                ProfileImageFormat.WEBP -> Base64.getDecoder().decode(WEBP) to 12
            }
        assertThat(format.matches(bytes)).isTrue()
        assertThat(format.matches(bytes.copyOf(prefixSize) + "invalid".toByteArray())).isFalse()
        assertThat(format.matches(bytes.copyOf(bytes.size - 1))).isFalse()
        val withTail = bytes + "trailing".toByteArray()
        val expectedLength = if (format == ProfileImageFormat.JPEG) bytes.size else null
        assertThat(format.validatedLength(withTail)).isEqualTo(expectedLength)
    }

    @Test
    fun `accepts EXIF and progressive JPEG through the final EOI`() {
        val exif = Base64.getDecoder().decode("/+EAIkV4aWYAAElJKgAIAAAAAQASAQMAAQAAAAEAAAAAAAAA")
        val baseline = jpegFixture()
        val withExif = baseline.copyOfRange(0, 2) + exif + baseline.copyOfRange(2, baseline.size)
        val progressive = progressiveJpegFixture()
        assertThat(ProfileImageFormat.JPEG.validatedLength(withExif)).isEqualTo(withExif.size)
        assertThat(ProfileImageFormat.JPEG.validatedLength(progressive)).isEqualTo(progressive.size)
    }

    @Test
    fun `rejects PNG with bad chunk CRC and WebP with an incomplete chunk`() {
        val corrupt = png.clone().apply { this[29] = (this[29].toInt() xor 1).toByte() }
        val webp = Base64.getDecoder().decode(WEBP).apply { this[16] = 23 }
        assertThat(ProfileImageFormat.PNG.matches(corrupt)).isFalse()
        assertThat(ProfileImageFormat.WEBP.matches(webp)).isFalse()
    }

    @Test
    fun `rejects WebP tail even when RIFF size includes it`() {
        val bytes = Base64.getDecoder().decode(WEBP) + "trailing".toByteArray()
        ByteBuffer.wrap(bytes).order(ByteOrder.LITTLE_ENDIAN).putInt(4, bytes.size - 8)
        assertThat(ProfileImageFormat.WEBP.matches(bytes)).isFalse()
    }

    private companion object {
        const val WEBP = "UklGRiIAAABXRUJQVlA4IBYAAAAwAQCdASoBAAEAAUAmJaQAA3AA/vuU"
    }

    @Test
    fun `uses a fixed service prefix and distinct canonical identifiers`() {
        val user = "01a22161-fe80-7000-8000-00000000a001"
        val image = "01a22161-fe80-7000-8000-00000000a002"
        assertThat(ProfileImageId(user, image).key).isEqualTo("user-service/profile-images/$user/$image")
    }

    @ParameterizedTest
    @ValueSource(
        strings = ["../other", "%2e%2e%2f", "x\\..\\y", "/absolute", "01a22161-fe80-4000-8000-00000000a001"],
    )
    fun `rejects noncanonical keys in either identifier`(value: String) {
        val valid = "01a22161-fe80-7000-8000-00000000a001"
        assertThrows<IllegalArgumentException> { ProfileImageId(value, valid) }
        assertThrows<IllegalArgumentException> { ProfileImageId(valid, value) }
    }
}
