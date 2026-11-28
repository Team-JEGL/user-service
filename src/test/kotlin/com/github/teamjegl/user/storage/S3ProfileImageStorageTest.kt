package com.github.teamjegl.user.storage

import org.assertj.core.api.Assertions.assertThat
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.assertThrows
import org.springframework.boot.builder.SpringApplicationBuilder
import org.testcontainers.containers.GenericContainer
import org.testcontainers.containers.wait.strategy.Wait
import org.testcontainers.junit.jupiter.Container
import org.testcontainers.junit.jupiter.Testcontainers
import org.testcontainers.utility.DockerImageName
import org.testcontainers.utility.Transferable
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
    @Test
    fun `stores reads signs and deletes a private PNG using the scoped service identity`() {
        val endpoint = URI.create("http://${seaweed.host}:${seaweed.getMappedPort(8333)}")
        val admin = settings(endpoint, adminKey)
        S3StorageConfiguration().s3Client(admin).use { client ->
            client.createBucket { it.bucket(BUCKET) }
            client.createBucket { it.bucket("other-service") }
        }

        SpringApplicationBuilder(UserServiceApplication::class.java)
            .run(
                "--storage.profile-images.endpoint=$endpoint",
                "--storage.profile-images.region=us-east-1",
                "--storage.profile-images.bucket=$BUCKET",
                "--storage.profile-images.access-key=$serviceKey",
                "--storage.profile-images.secret-key=$secret",
                "--storage.profile-images.max-bytes=128",
                "--storage.profile-images.formats=PNG,JPEG",
                "--storage.profile-images.presign-ttl=1m",
            )
            .use { context ->
                val storage = context.getBean(ProfileImageStorage::class.java)
                val id = ProfileImageId("01a22161-fe80-7000-8000-00000000a001", "01a22161-fe80-7000-8000-00000000a002")
                val png = Base64.getDecoder().decode(PNG)
                assertThat(storage.read(id)).isNull()
                assertThrows<IllegalArgumentException> { storage.upload(id, ProfileImageFormat.PNG, ByteArray(129)) }
                storage.upload(id, ProfileImageFormat.PNG, png)
                val image = checkNotNull(storage.read(id))
                assertThat(image.bytes).containsExactly(*png)
                assertThat(image.contentType).isEqualTo("image/png")

                val url = storage.presignRead(id)
                assertThat(url.path).isEqualTo("/$BUCKET/${id.key}")
                assertThat(url.query).contains("X-Amz-Expires=60")
                assertThat(get(url).body()).containsExactly(*png)
                assertThat(get(endpoint.resolve(url.path)).statusCode()).isEqualTo(403)

                val scopedClient = context.getBean(S3Client::class.java)
                val denied = assertThrows<S3Exception> {
                    scopedClient.getObjectAsBytes { it.bucket("other-service").key(id.key) }
                }
                assertThat(denied.statusCode()).isEqualTo(403)

                storage.delete(id)
                storage.delete(id)
                assertThat(storage.read(id)).isNull()
            }
    }

    private fun get(uri: URI): HttpResponse<ByteArray> =
        HttpClient.newHttpClient().use { client ->
            val request = HttpRequest.newBuilder(uri).timeout(Duration.ofSeconds(10)).build()
            client.send(request, HttpResponse.BodyHandlers.ofByteArray())
        }

    private fun settings(
        endpoint: URI,
        key: String,
    ) = S3StorageProperties(endpoint, "us-east-1", BUCKET, key, secret, 128, setOf(ProfileImageFormat.PNG), Duration.ofMinutes(1))

    class SeaweedContainer(image: DockerImageName) : GenericContainer<SeaweedContainer>(image)

    companion object {
        private const val BUCKET = "user-service-images"
        private const val PNG = "iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAQAAAC1HAwCAAAAC0lEQVR42mP8/x8AAwMCAO+/l1sAAAAASUVORK5CYII="
        private val adminKey = UUID.randomUUID().toString()
        private val serviceKey = UUID.randomUUID().toString()
        private val secret = UUID.randomUUID().toString()
        private val identities =
            """
            {"identities":[
              {"name":"bootstrap","credentials":[{"accessKey":"$adminKey","secretKey":"$secret"}],"actions":["Admin"]},
              {"name":"user-service","credentials":[{"accessKey":"$serviceKey","secretKey":"$secret"}],
               "actions":["Read:$BUCKET","Write:$BUCKET"]}
            ]}
            """.trimIndent()

        @Container
        @JvmField
        val seaweed =
            SeaweedContainer(
                DockerImageName.parse(
                    "chrislusf/seaweedfs:4.55@sha256:7ca46aeae2f223b37e5d91593c17ab37738eec6df6ab69b48a0487f7643342b9",
                ),
            ).withCopyToContainer(Transferable.of(identities), "/s3-identities.json")
                .withCommand("server", "-ip=localhost", "-dir=/data", "-s3", "-s3.config=/s3-identities.json")
                .withExposedPorts(8333)
                .waitingFor(Wait.forHttp("/").forStatusCode(403).withStartupTimeout(Duration.ofMinutes(2)))
    }
}
