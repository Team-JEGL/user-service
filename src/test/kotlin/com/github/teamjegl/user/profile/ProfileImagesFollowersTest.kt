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
import java.time.Duration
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
    private val blockers = mutableSetOf<UUID>()
    private var available = true
    private val port =
        ProfileViewerRelationPort { viewerId, ownerIds ->
            if (!available) {
                emptyMap()
            } else {
                ownerIds.associateWith {
                    when {
                        it == owner && viewerId in blockers -> ViewerRelation.BLOCKED
                        it == owner && viewerId in followers -> ViewerRelation.FOLLOWING
                        else -> ViewerRelation.NONE
                    }
                }
            }
        }
    private val images = images(port)

    init {
        `when`(profiles.get(owner)).thenReturn(profile)
        `when`(profiles.find(owner)).thenReturn(profile)
        `when`(profile.userId).thenReturn(owner)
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
        assertNotFound(images(FailClosedProfileViewerRelationPort()))
        verifyNoInteractions(storage)
    }

    @Test
    fun `a block in either direction answers like a missing user, even for a PUBLIC image`() {
        `when`(profile.visibility).thenReturn(ProfileVisibility(image = Visibility.PUBLIC))
        val missing = newProfileId()
        val absent = assertThrows<ProfileProblem> { images.read(missing, viewer) }

        followers.add(viewer)
        blockers.add(viewer)
        val blocked = assertThrows<ProfileProblem> { images.read(owner, viewer) }

        for (error in listOf(absent, blocked)) {
            assertThat(error.status).isEqualTo(HttpStatus.NOT_FOUND)
            assertThat(error.code).isEqualTo("USER_PROFILE_NOT_FOUND")
            assertThat(error.extensions).isEmpty()
        }
        verifyNoInteractions(storage)
        // The owner is never checked against social, so a block does not affect them.
        assertThat(images.read(owner, owner).bytes).isEqualTo(bytes)
    }

    @Test
    fun `a social outage keeps PUBLIC images and hides FOLLOWERS images`() {
        followers.add(viewer)
        available = false
        assertNotFound(images)

        `when`(profile.visibility).thenReturn(ProfileVisibility(image = Visibility.PUBLIC))
        assertThat(images.read(owner, viewer).bytes).isEqualTo(bytes)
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

    private fun images(relation: ProfileViewerRelationPort) =
        ProfileImages(profiles, storage, ProfileViewGate(profiles, relation, Duration.ZERO))

    private fun assertNotFound(service: ProfileImages) {
        val error = assertThrows<ProfileProblem> { service.read(owner, viewer) }
        assertThat(error.status).isEqualTo(HttpStatus.NOT_FOUND)
        assertThat(error.code).isEqualTo("PROFILE_IMAGE_NOT_FOUND")
        assertThat(error.extensions).isEmpty()
    }
}
