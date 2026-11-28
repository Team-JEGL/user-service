package com.github.teamjegl.user.storage

import org.assertj.core.api.Assertions.assertThat
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.assertThrows
import org.junit.jupiter.params.ParameterizedTest
import org.junit.jupiter.params.provider.ValueSource

class ProfileImagePolicyTest {
    private val policy = ProfileImagePolicy(16, setOf(ProfileImageFormat.PNG))
    private val png = byteArrayOf(0x89.toByte(), 0x50, 0x4e, 0x47, 0x0d, 0x0a, 0x1a, 0x0a)

    @Test
    fun `accepts PNG content up to the configured limit`() {
        policy.validate(ProfileImageFormat.PNG, png.copyOf(16))
        assertThat(ProfileImageFormat.PNG.contentType).isEqualTo("image/png")
    }

    @Test
    fun `rejects oversized content mismatched signatures and disabled formats`() {
        assertThrows<IllegalArgumentException> { policy.validate(ProfileImageFormat.PNG, png.copyOf(17)) }
        assertThrows<IllegalArgumentException> { policy.validate(ProfileImageFormat.PNG, png.copyOf(7)) }
        assertThrows<IllegalArgumentException> { policy.validate(ProfileImageFormat.PNG, "not png!".toByteArray()) }
        assertThrows<IllegalArgumentException> { policy.validate(ProfileImageFormat.JPEG, png) }
    }

    @Test
    fun `uses a fixed service prefix and distinct canonical identifiers`() {
        val user = "01a22161-fe80-7000-8000-00000000a001"
        val image = "01a22161-fe80-7000-8000-00000000a002"
        assertThat(ProfileImageId(user, image).key).isEqualTo("user-service/profile-images/$user/$image")
    }

    @ParameterizedTest
    @ValueSource(
        strings = ["../other", "%2e%2e%2f", "x\\..\\y", "/absolute", "1-1-7-8-1", "01a22161-fe80-4000-8000-00000000a001"],
    )
    fun `rejects noncanonical keys in either identifier`(value: String) {
        val valid = "01a22161-fe80-7000-8000-00000000a001"
        assertThrows<IllegalArgumentException> { ProfileImageId(value, valid) }
        assertThrows<IllegalArgumentException> { ProfileImageId(valid, value) }
    }
}
