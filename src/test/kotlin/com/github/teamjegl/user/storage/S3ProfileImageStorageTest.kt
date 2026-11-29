package com.github.teamjegl.user.storage

import org.assertj.core.api.Assertions.assertThat
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.assertThrows
import org.springframework.boot.WebApplicationType
import org.springframework.boot.builder.SpringApplicationBuilder
import org.springframework.test.context.DynamicPropertyRegistry
import org.testcontainers.containers.GenericContainer
import org.testcontainers.containers.wait.strategy.Wait
import org.testcontainers.images.builder.Transferable
import org.testcontainers.junit.jupiter.Container
import org.testcontainers.junit.jupiter.Testcontainers
import org.testcontainers.utility.DockerImageName
import software.amazon.awssdk.core.sync.RequestBody
import software.amazon.awssdk.services.s3.S3Client
import software.amazon.awssdk.services.s3.model.S3Exception
import java.net.URI
import java.net.http.HttpClient
import java.net.http.HttpRequest
import java.net.http.HttpResponse
import java.time.Duration
import java.util.Base64
import java.util.UUID

@Testcontainers
class S3ProfileImageStorageTest {
    private val endpoint get() = URI.create("http://${seaweed.host}:${seaweed.getMappedPort(8333)}")
    private val id =
        ProfileImageId(
            "01a22161-fe80-7000-8000-00000000a001",
            "01a22161-fe80-7000-8000-00000000a002",
        )
    private val png = Base64.getDecoder().decode(PNG)

    @Test
    fun `supports private image storage with the default SDK checksum settings`() {
        createBuckets()
        val app = SpringApplicationBuilder(S3StorageConfiguration::class.java).web(WebApplicationType.NONE)
        app
            .run(
                "--storage.profile-images.endpoint=$endpoint",
                "--storage.profile-images.region=us-east-1",
                "--storage.profile-images.bucket=$BUCKET",
                "--storage.profile-images.access-key=$serviceKey",
                "--storage.profile-images.secret-key=$serviceSecret",
                "--storage.profile-images.max-bytes=128",
                "--storage.profile-images.formats=PNG,JPEG",
                "--storage.profile-images.presign-ttl=3s",
            ).use { context ->
                val storage = context.getBean(ProfileImageStorage::class.java)
                assertThat(storage.read(id)).isNull()
                assertThrows<IllegalArgumentException> { storage.upload(id, ProfileImageFormat.PNG, ByteArray(129)) }
                storage.upload(id, ProfileImageFormat.PNG, png)
                val image = checkNotNull(storage.read(id))
                assertThat(image.bytes).containsExactly(*png)
                assertThat(image.contentType).isEqualTo("image/png")

                verifyServiceIsolation(context.getBean(S3Client::class.java))
                verifySignedAccess(storage)

                storage.delete(id)
                storage.delete(id)
                assertThat(storage.read(id)).isNull()
            }
    }

    private fun createBuckets() {
        S3StorageConfiguration().s3Client(settings(adminKey, adminSecret)).use { admin ->
            admin.createBucket { it.bucket(BUCKET) }
            admin.createBucket { it.bucket(OTHER_BUCKET) }
        }
    }

    private fun verifyServiceIsolation(service: S3Client) {
        S3StorageConfiguration().s3Client(settings(otherKey, otherSecret)).use { other ->
            other.putObject({ it.bucket(OTHER_BUCKET).key(id.key) }, RequestBody.fromBytes(png))
            val deniedToUserService =
                assertThrows<S3Exception> {
                    service.getObjectAsBytes { it.bucket(OTHER_BUCKET).key(id.key) }
                }
            val deniedToOtherService =
                assertThrows<S3Exception> {
                    other.getObjectAsBytes { it.bucket(BUCKET).key(id.key) }
                }
            assertThat(deniedToUserService.statusCode()).isEqualTo(403)
            assertThat(deniedToOtherService.statusCode()).isEqualTo(403)
        }
    }

    private fun verifySignedAccess(storage: ProfileImageStorage) {
        HttpClient.newHttpClient().use { client ->
            val url = storage.presignRead(id)
            assertThat(url.path).isEqualTo("/$BUCKET/${id.key}")
            assertThat(url.query).contains("X-Amz-Expires=3")
            val signed = get(client, url)
            assertThat(signed.statusCode()).isEqualTo(200)
            assertThat(signed.body()).containsExactly(*png)

            assertThat(get(client, endpoint.resolve(url.path)).statusCode()).isEqualTo(403)
            Thread.sleep(Duration.ofSeconds(4))
            assertThat(get(client, url).statusCode()).isEqualTo(403)
        }
    }

    private fun get(
        client: HttpClient,
        uri: URI,
    ): HttpResponse<ByteArray> {
        val request = HttpRequest.newBuilder(uri).timeout(Duration.ofSeconds(10)).build()
        return client.send(request, HttpResponse.BodyHandlers.ofByteArray())
    }

    private fun settings(
        key: String,
        secret: String,
    ) = S3StorageProperties(
        endpoint = endpoint,
        region = "us-east-1",
        bucket = BUCKET,
        accessKey = key,
        secretKey = secret,
        maxBytes = 128,
        formats = setOf(ProfileImageFormat.PNG),
        presignTtl = Duration.ofMinutes(1),
    )

    class SeaweedContainer(
        image: DockerImageName,
    ) : GenericContainer<SeaweedContainer>(image)

    companion object {
        private const val BUCKET = "user-service-images"
        private const val OTHER_BUCKET = "other-service"
        internal const val PNG =
            "iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAQAAAC1HAwCAAAAC0lEQVR42mP8/x8AAwMCAO+ip1sAAAAASUVORK5CYII="
        private val adminKey = UUID.randomUUID().toString()
        private val adminSecret = UUID.randomUUID().toString()
        private val serviceKey = UUID.randomUUID().toString()
        private val serviceSecret = UUID.randomUUID().toString()
        private val otherKey = UUID.randomUUID().toString()
        private val otherSecret = UUID.randomUUID().toString()
        private val identities =
            """
            {"identities":[
              {"name":"bootstrap","credentials":[{"accessKey":"$adminKey","secretKey":"$adminSecret"}],
               "actions":["Admin"]},
              {"name":"user-service","credentials":[{"accessKey":"$serviceKey","secretKey":"$serviceSecret"}],
               "actions":["Read:$BUCKET","Write:$BUCKET"]},
              {"name":"other-service","credentials":[{"accessKey":"$otherKey","secretKey":"$otherSecret"}],
               "actions":["Read:$OTHER_BUCKET","Write:$OTHER_BUCKET"]}
            ]}
            """.trimIndent()

        @Container
        @JvmField
        val seaweed = newSeaweed()

        internal fun registerStorage(
            container: SeaweedContainer,
            properties: DynamicPropertyRegistry,
        ) {
            val endpoint = URI.create("http://${container.host}:${container.getMappedPort(8333)}")
            val settings =
                S3StorageProperties(
                    endpoint,
                    "us-east-1",
                    BUCKET,
                    adminKey,
                    adminSecret,
                    128,
                    setOf(ProfileImageFormat.PNG),
                    Duration.ofMinutes(1),
                )
            S3StorageConfiguration().s3Client(settings).use { client -> client.createBucket { it.bucket(BUCKET) } }
            properties.add("storage.profile-images.endpoint") { endpoint }
            properties.add("storage.profile-images.bucket") { BUCKET }
            properties.add("storage.profile-images.access-key") { serviceKey }
            properties.add("storage.profile-images.secret-key") { serviceSecret }
        }

        internal fun newSeaweed() =
            SeaweedContainer(
                DockerImageName.parse(
                    "chrislusf/seaweedfs:4.55@sha256:7ca46aeae2f223b37e5d91593c17ab37738eec6df6ab69b48a0487f7643342b9",
                ),
            ).withCopyToContainer(Transferable.of(identities), "/s3-identities.json")
                .withCommand(
                    "server",
                    "-ip=127.0.0.1",
                    "-ip.bind=0.0.0.0",
                    "-master.volumeSizeLimitMB=100",
                    "-dir=/data",
                    "-s3",
                    "-s3.config=/s3-identities.json",
                ).withExposedPorts(8333)
                .waitingFor(Wait.forHttp("/").forStatusCode(403).withStartupTimeout(Duration.ofMinutes(2)))
    }
}
