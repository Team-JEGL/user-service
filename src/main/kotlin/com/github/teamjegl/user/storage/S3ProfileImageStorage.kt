package com.github.teamjegl.user.storage

import software.amazon.awssdk.core.sync.RequestBody
import software.amazon.awssdk.services.s3.S3Client
import software.amazon.awssdk.services.s3.model.GetObjectRequest
import software.amazon.awssdk.services.s3.model.NoSuchKeyException
import software.amazon.awssdk.services.s3.presigner.S3Presigner
import java.net.URI
import java.time.Duration

internal class S3ProfileImageStorage(
    private val client: S3Client,
    private val presigner: S3Presigner,
    private val bucket: String,
    private val policy: ProfileImagePolicy,
    private val presignTtl: Duration,
) : ProfileImageStorage {
    override fun upload(
        id: ProfileImageId,
        format: ProfileImageFormat,
        bytes: ByteArray,
    ) {
        policy.validate(format, bytes)
        val body = RequestBody.fromBytes(bytes)
        client.putObject({ it.bucket(bucket).key(id.key).contentType(format.contentType) }, body)
    }

    override fun read(id: ProfileImageId): StoredProfileImage? =
        try {
            val image = client.getObjectAsBytes(readRequest(id))
            StoredProfileImage(image.asByteArray(), image.response().contentType())
        } catch (_: NoSuchKeyException) {
            null
        }

    override fun delete(id: ProfileImageId) {
        client.deleteObject { it.bucket(bucket).key(id.key) }
    }

    override fun presignRead(id: ProfileImageId): URI =
        presigner
            .presignGetObject { it.signatureDuration(presignTtl).getObjectRequest(readRequest(id)) }
            .url()
            .toURI()

    private fun readRequest(id: ProfileImageId): GetObjectRequest =
        GetObjectRequest
            .builder()
            .bucket(bucket)
            .key(id.key)
            .build()
}
