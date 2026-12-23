package com.github.teamjegl.user.profile

import com.github.teamjegl.user.storage.ProfileImageFormat
import com.github.teamjegl.user.storage.ProfileImageId
import com.github.teamjegl.user.storage.ProfileImageStorage
import com.github.teamjegl.user.storage.StoredProfileImage
import com.github.teamjegl.user.storage.jpegFixture
import org.assertj.core.api.Assertions.assertThat
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.assertThrows
import org.mockito.Mockito.mock
import org.mockito.Mockito.verify
import org.mockito.Mockito.verifyNoInteractions
import org.mockito.Mockito.verifyNoMoreInteractions
import org.mockito.Mockito.`when`
import org.springframework.http.HttpStatus
import java.util.UUID

class ProfileImagesFollowersTest {
    private val owner = newProfileId()
    private val viewer = newProfileId()
    private val imageId = newProfileId()
    private val key = ProfileImageId(owner.toString(), imageId.toString())
    private val bytes = jpegFixture()
    private val profiles = mock(Profiles::class.java)
    private val profile = mock(Profile::class.java)
    private val storage = mock(ProfileImageStorage::class.java)
    private val followers = mutableSetOf<UUID>()
    private val images =
        ProfileImages(profiles, storage) { viewerId, ownerIds ->
            ownerIds.filter { it == owner && viewerId in followers }.toSet()
        }

    init {
        `when`(profiles.get(owner)).thenReturn(profile)
        `when`(profile.imageId).thenReturn(imageId)
        `when`(profile.visibility).thenReturn(ProfileVisibility(image = Visibility.FOLLOWERS))
        `when`(storage.read(key)).thenReturn(StoredProfileImage(bytes, ProfileImageFormat.JPEG.contentType))
    }

    @Test
    fun `owner can read without a follower relationship`() {
        assertThat(images.read(owner, owner).bytes).isEqualTo(bytes)
        verify(storage).read(key)
    }

    @Test
    fun `follower loses access on the first read after unfollowing`() {
        followers.add(viewer)
        assertThat(images.read(owner, viewer).bytes).isEqualTo(bytes)
        verify(storage).read(key)

        followers.remove(viewer)
        assertNotFound(images)
        verifyNoMoreInteractions(storage)
    }

    @Test
    fun `non-follower and default relation both hide an existing image`() {
        assertNotFound(images)
        assertNotFound(ProfileImages(profiles, storage))
        verifyNoInteractions(storage)
    }

    @Test
    fun `private and absent images are indistinguishable to a follower`() {
        followers.add(viewer)
        `when`(profile.visibility).thenReturn(ProfileVisibility(image = Visibility.PRIVATE))
        assertNotFound(images)

        `when`(profile.visibility).thenReturn(ProfileVisibility(image = Visibility.FOLLOWERS))
        `when`(profile.imageId).thenReturn(null)
        assertNotFound(images)
        verifyNoInteractions(storage)
    }

    private fun assertNotFound(service: ProfileImages) {
        val error = assertThrows<ProfileProblem> { service.read(owner, viewer) }
        assertThat(error.status).isEqualTo(HttpStatus.NOT_FOUND)
        assertThat(error.code).isEqualTo("PROFILE_IMAGE_NOT_FOUND")
        assertThat(error.extensions).isEmpty()
    }
}
