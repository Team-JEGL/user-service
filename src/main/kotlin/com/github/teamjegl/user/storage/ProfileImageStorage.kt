package com.github.teamjegl.user.storage

import java.net.URI

interface ProfileImageStorage {
    fun upload(
        id: ProfileImageId,
        format: ProfileImageFormat,
        bytes: ByteArray,
    )

    fun read(id: ProfileImageId): StoredProfileImage?

    fun delete(id: ProfileImageId)

    fun presignRead(id: ProfileImageId): URI
}

data class ProfileImageId(
    val userId: String,
    val imageId: String,
) {
    init {
        require(UUID_V7.matches(userId) && UUID_V7.matches(imageId)) { "Expected canonical UUIDv7 image and user IDs" }
    }

    internal val key: String get() = "user-service/profile-images/$userId/$imageId"

    private companion object {
        val UUID_V7 = Regex("[0-9a-f]{8}-[0-9a-f]{4}-7[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}")
    }
}

class StoredProfileImage(
    val bytes: ByteArray,
    val contentType: String,
)
