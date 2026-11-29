package com.github.teamjegl.user.profile

import org.apache.kafka.common.TopicPartition
import org.springframework.beans.factory.annotation.Value
import org.springframework.context.annotation.Bean
import org.springframework.context.annotation.Configuration
import org.springframework.kafka.core.KafkaTemplate
import org.springframework.kafka.listener.DeadLetterPublishingRecoverer
import org.springframework.kafka.listener.DefaultErrorHandler
import org.springframework.util.backoff.FixedBackOff
import java.time.Duration

@Configuration(proxyBeanMethods = false)
class ProfileKafka {
    @Bean
    fun profileKafkaErrors(
        kafka: KafkaTemplate<String, String>,
        @Value("\${user.profile.dead-letter-topic}") deadLetterTopic: String,
        @Value("\${user.profile.retry-interval}") retryInterval: Duration,
        @Value("\${user.profile.retry-attempts}") retryAttempts: Long,
    ): DefaultErrorHandler {
        require(deadLetterTopic.isNotBlank() && deadLetterTopic != "auth.account.events")
        require(!retryInterval.isNegative && retryAttempts in 0 until FixedBackOff.UNLIMITED_ATTEMPTS)
        val recoverer =
            DeadLetterPublishingRecoverer(kafka) { _, _ -> TopicPartition(deadLetterTopic, -1) }.apply {
                setFailIfSendResultIsError(true)
            }
        return DefaultErrorHandler(recoverer, FixedBackOff(retryInterval.toMillis(), retryAttempts)).apply {
            addNotRetryableExceptions(InvalidActivationEvent::class.java)
        }
    }
}
