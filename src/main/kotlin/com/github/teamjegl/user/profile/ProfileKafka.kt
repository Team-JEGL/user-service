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
            DeadLetterPublishingRecoverer(kafka) { record, _ ->
                val topic =
                    when (record.topic()) {
                        EXPERIENCE_TOPIC, LEVEL_TOPIC, BADGE_AWARD_TOPIC -> "${record.topic()}.user-service.dlt"
                        else -> deadLetterTopic
                    }
                TopicPartition(topic, -1)
            }.apply {
                setFailIfSendResultIsError(true)
            }
        return DefaultErrorHandler(recoverer, FixedBackOff(retryInterval.toMillis(), retryAttempts)).apply {
            addNotRetryableExceptions(
                InvalidActivationEvent::class.java,
                InvalidRewardEvent::class.java,
                InvalidBadgeAwardEvent::class.java,
            )
        }
    }
}
