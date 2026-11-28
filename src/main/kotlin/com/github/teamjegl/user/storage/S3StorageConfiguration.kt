package com.github.teamjegl.user.storage

import org.springframework.boot.context.properties.ConfigurationProperties
import org.springframework.boot.context.properties.EnableConfigurationProperties
import org.springframework.context.annotation.Bean
import org.springframework.context.annotation.Configuration
import software.amazon.awssdk.auth.credentials.AwsBasicCredentials
import software.amazon.awssdk.auth.credentials.StaticCredentialsProvider
import software.amazon.awssdk.core.checksums.RequestChecksumCalculation
import software.amazon.awssdk.core.checksums.ResponseChecksumValidation
import software.amazon.awssdk.regions.Region
import software.amazon.awssdk.services.s3.S3Client
import software.amazon.awssdk.services.s3.S3Configuration
import software.amazon.awssdk.services.s3.presigner.S3Presigner
import java.net.URI
import java.time.Duration

@ConfigurationProperties("storage.profile-images")
class S3StorageProperties(
    val endpoint: URI,
    val region: String,
    val bucket: String,
    val accessKey: String,
    val secretKey: String,
    val maxBytes: Int,
    val formats: Set<ProfileImageFormat>,
    val presignTtl: Duration,
) {
    init {
        require(endpoint.scheme in setOf("http", "https") && endpoint.host != null && endpoint.userInfo == null) {
            "Storage endpoint must be an HTTP(S) URI without embedded credentials"
        }
        require(endpoint.path in setOf("", "/") && endpoint.query == null && endpoint.fragment == null) {
            "Storage endpoint must contain only the scheme and authority"
        }
        require(bucket.isNotBlank() && region.isNotBlank()) { "Storage bucket and region are required" }
        require(accessKey.isNotBlank() && secretKey.isNotBlank()) { "Storage credentials are required" }
        require(presignTtl in Duration.ofSeconds(1)..MAX_TTL && presignTtl.nano == 0) {
            "Presign TTL must be expressed in whole seconds, between one second and seven days"
        }
    }

    private companion object {
        val MAX_TTL: Duration = Duration.ofDays(7)
    }
}

@Configuration(proxyBeanMethods = false)
@EnableConfigurationProperties(S3StorageProperties::class)
class S3StorageConfiguration {
    @Bean
    fun s3Client(properties: S3StorageProperties): S3Client =
        S3Client
            .builder()
            .endpointOverride(properties.endpoint)
            .region(Region.of(properties.region))
            .credentialsProvider(credentials(properties))
            .serviceConfiguration(s3Options())
            .requestChecksumCalculation(RequestChecksumCalculation.WHEN_REQUIRED)
            .responseChecksumValidation(ResponseChecksumValidation.WHEN_REQUIRED)
            .overrideConfiguration { it.apiCallTimeout(Duration.ofSeconds(30)).apiCallAttemptTimeout(Duration.ofSeconds(10)) }
            .build()

    @Bean
    fun s3Presigner(properties: S3StorageProperties): S3Presigner =
        S3Presigner
            .builder()
            .endpointOverride(properties.endpoint)
            .region(Region.of(properties.region))
            .credentialsProvider(credentials(properties))
            .serviceConfiguration(s3Options())
            .build()

    @Bean
    fun profileImageStorage(
        client: S3Client,
        presigner: S3Presigner,
        properties: S3StorageProperties,
    ): ProfileImageStorage =
        S3ProfileImageStorage(
            client,
            presigner,
            properties.bucket,
            ProfileImagePolicy(properties.maxBytes, properties.formats),
            properties.presignTtl,
        )

    private fun credentials(properties: S3StorageProperties): StaticCredentialsProvider =
        StaticCredentialsProvider.create(AwsBasicCredentials.create(properties.accessKey, properties.secretKey))

    private fun s3Options(): S3Configuration =
        S3Configuration
            .builder()
            .pathStyleAccessEnabled(true)
            .chunkedEncodingEnabled(false)
            .build()
}
