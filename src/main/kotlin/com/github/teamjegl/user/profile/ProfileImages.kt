package com.github.teamjegl.user.profile

import com.github.teamjegl.user.storage.ProfileImageFormat
import com.github.teamjegl.user.storage.ProfileImageId
import com.github.teamjegl.user.storage.ProfileImageStorage
import org.springframework.dao.DataAccessException
import org.springframework.http.HttpStatus
import org.springframework.stereotype.Service
import software.amazon.awssdk.core.exception.SdkException
import java.time.Instant
import java.util.UUID

@Service
class ProfileImages(
    private val profiles: Profiles,
    private val storage: ProfileImageStorage,
) {
    fun replace(
        userId: UUID,
        bytes: ByteArray,
    ) {
        val (format, length) =
            ProfileImageFormat.entries.firstNotNullOfOrNull { format ->
                format.validatedLength(bytes)?.let { format to it }
            }
                ?: throw ProfileProblem(HttpStatus.UNSUPPORTED_MEDIA_TYPE, "PROFILE_IMAGE_UNSUPPORTED_FORMAT")
        val image = if (length == bytes.size) bytes else bytes.copyOf(length)
        withStorage {
            profiles.get(userId)
            val imageId = newImageId()
            storage.upload(ProfileImageId(userId.toString(), imageId.toString()), format, image)
            profiles.setImage(userId, imageId)
        }
    }

    fun read(userId: UUID): ProfileImage =
        withStorage {
            val id =
                profiles.get(userId).imageId
                    ?: throw ProfileProblem(HttpStatus.NOT_FOUND, "PROFILE_IMAGE_NOT_FOUND")
            val stored = storage.read(ProfileImageId(userId.toString(), id.toString())) ?: unavailable()
            val format = ProfileImageFormat.entries.firstOrNull { it.matches(stored.bytes) } ?: unavailable()
            if (stored.bytes.size > PROFILE_IMAGE_MAX_BYTES || stored.contentType != format.contentType) unavailable()
            ProfileImage(stored.bytes, format)
        }

    private inline fun <T> withStorage(action: () -> T): T =
        try {
            action()
        } catch (_: SdkException) {
            unavailable()
        } catch (_: DataAccessException) {
            unavailable()
        }

    private fun unavailable(): Nothing =
        throw ProfileProblem(
            HttpStatus.SERVICE_UNAVAILABLE,
            "PROFILE_IMAGE_UNAVAILABLE",
        )

    private fun newImageId(): UUID {
        val random = UUID.randomUUID()
        val timestamp = Instant.now().toEpochMilli() shl TIMESTAMP_SHIFT
        val mostSignificantBits = timestamp or VERSION_SEVEN or (random.mostSignificantBits and RANDOM_MASK)
        return UUID(mostSignificantBits, random.leastSignificantBits)
    }

    private companion object {
        const val TIMESTAMP_SHIFT = 16
        const val VERSION_SEVEN = 0x7000L
        const val RANDOM_MASK = 0x0fffL
    }
}

class ProfileImage(
    val bytes: ByteArray,
    val format: ProfileImageFormat,
)
