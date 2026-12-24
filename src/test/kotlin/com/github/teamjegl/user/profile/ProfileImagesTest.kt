package com.github.teamjegl.user.profile

import com.github.teamjegl.user.storage.ProfileImageFormat
import com.github.teamjegl.user.storage.ProfileImageId
import com.github.teamjegl.user.storage.ProfileImageStorage
import com.github.teamjegl.user.storage.jpegFixture
import org.assertj.core.api.Assertions.assertThat
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.assertThrows
import org.mockito.ArgumentMatchers.any
import org.mockito.ArgumentMatchers.eq
import org.mockito.Mockito.doThrow
import org.mockito.Mockito.mock
import org.mockito.Mockito.verify
import org.mockito.Mockito.verifyNoMoreInteractions
import org.mockito.Mockito.`when`
import org.springframework.dao.DataIntegrityViolationException
import org.springframework.http.HttpStatus
import software.amazon.awssdk.core.exception.SdkClientException
import java.time.Duration
import java.util.UUID

class ProfileImagesTest {
    private val profiles = mock(Profiles::class.java)
    private val storage = mock(ProfileImageStorage::class.java)
    private val user = UUID.fromString("01a22161-fe80-7000-8000-00000000a031")
    private val image = jpegFixture()

    private fun gate() = ProfileViewGate(profiles, FailClosedProfileViewerRelationPort(), Duration.ZERO)

    @Test
    fun `failed upload never updates the database pointer`() {
        val profile = mock(Profile::class.java)
        `when`(profiles.get(user)).thenReturn(profile)
        val failingStorage =
            object : ProfileImageStorage by storage {
                override fun upload(
                    id: ProfileImageId,
                    format: ProfileImageFormat,
                    bytes: ByteArray,
                ) {
                    assertThat(id.userId).isEqualTo(user.toString())
                    assertThat(format).isEqualTo(ProfileImageFormat.JPEG)
                    throw SdkClientException.create("storage unavailable")
                }
            }

        val images = ProfileImages(profiles, failingStorage, gate())
        val error = assertThrows<ProfileProblem> { images.replace(user, image) }
        assertThat(error.status).isEqualTo(HttpStatus.SERVICE_UNAVAILABLE)
        verify(profiles).get(user)
        verifyNoMoreInteractions(profiles, storage)
    }

    @Test
    fun `failed pointer update leaves the newly uploaded object in storage`() {
        `when`(profiles.get(user)).thenReturn(mock(Profile::class.java))
        doThrow(DataIntegrityViolationException("database rejected pointer update"))
            .`when`(profiles)
            .setImage(eq(user) ?: user, any() ?: user)
        var uploaded: ProfileImageId? = null
        val recordingStorage =
            object : ProfileImageStorage by storage {
                override fun upload(
                    id: ProfileImageId,
                    format: ProfileImageFormat,
                    bytes: ByteArray,
                ) {
                    uploaded = id
                }
            }

        val images = ProfileImages(profiles, recordingStorage, gate())
        val error = assertThrows<ProfileProblem> { images.replace(user, image) }
        assertThat(error.status).isEqualTo(HttpStatus.SERVICE_UNAVAILABLE)
        assertThat(uploaded).isNotNull()
        verifyNoMoreInteractions(storage)
    }
}
