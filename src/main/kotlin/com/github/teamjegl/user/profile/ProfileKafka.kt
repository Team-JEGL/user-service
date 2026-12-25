package com.github.teamjegl.user.profile

import io.micrometer.core.instrument.MeterRegistry
import io.micrometer.core.instrument.Metrics
import org.apache.kafka.common.TopicPartition
import org.springframework.beans.factory.ObjectProvider
import org.springframework.beans.factory.annotation.Value
import org.springframework.context.annotation.Bean
import org.springframework.context.annotation.Configuration
import org.springframework.kafka.core.KafkaTemplate
import org.springframework.kafka.listener.DeadLetterPublishingRecoverer
import org.springframework.kafka.listener.DeadLetterPublishingRecoverer.HeaderNames.HeadersToAdd
import org.springframework.kafka.listener.DefaultErrorHandler
import org.springframework.kafka.listener.ListenerExecutionFailedException
import org.springframework.util.backoff.FixedBackOff
import java.time.Duration

internal const val KAFKA_DLT_METRIC = "user.kafka.consumer.dlt"

@Configuration(proxyBeanMethods = false)
class ProfileKafka(
    @Value("\${user.profile.dead-letter-topic}") private val deadLetterTopic: String,
    @Value("\${user.profile.retry-interval}") private val retryInterval: Duration,
    @Value("\${user.profile.retry-attempts}") private val retryAttempts: Long,
    @Value("\${user.badge-award.consumer.dead-letter-topic:badge.award.events.user-service.dlt}")
    private val badgeDeadLetterTopic: String,
    @Value("\${user.title-award.consumer.dead-letter-topic:title.award.events.user-service.dlt}")
    private val titleDeadLetterTopic: String,
) {
    @Bean
    fun profileKafkaErrors(
        kafka: KafkaTemplate<String, String>,
        meters: ObjectProvider<MeterRegistry>,
    ): DefaultErrorHandler {
        require(deadLetterTopic.isNotBlank() && deadLetterTopic != "auth.account.events")
        require(badgeDeadLetterTopic.isNotBlank() && badgeDeadLetterTopic != BADGE_AWARD_TOPIC)
        require(titleDeadLetterTopic.isNotBlank() && titleDeadLetterTopic != TITLE_AWARD_TOPIC)
        require(!retryInterval.isNegative && retryAttempts in 0 until FixedBackOff.UNLIMITED_ATTEMPTS)
        val registry = meters.getIfUnique() ?: Metrics.globalRegistry
        val recoverer =
            DeadLetterPublishingRecoverer(kafka) { record, ex ->
                val topic =
                    when (record.topic()) {
                        EXPERIENCE_TOPIC, LEVEL_TOPIC -> "${record.topic()}.user-service.dlt"
                        BADGE_AWARD_TOPIC -> badgeDeadLetterTopic
                        TITLE_AWARD_TOPIC -> titleDeadLetterTopic
                        else -> deadLetterTopic
                    }
                registry
                    .counter(
                        KAFKA_DLT_METRIC,
                        "topic",
                        record.topic(),
                        "exception",
                        rootCauseName(ex),
                    ).increment()
                TopicPartition(topic, -1)
            }.apply {
                setFailIfSendResultIsError(true)
                excludeHeader(HeadersToAdd.EX_MSG, HeadersToAdd.EX_STACKTRACE)
            }
        return DefaultErrorHandler(recoverer, FixedBackOff(retryInterval.toMillis(), retryAttempts)).apply {
            addNotRetryableExceptions(
                InvalidActivationEvent::class.java,
                InvalidRewardEvent::class.java,
                InvalidBadgeAwardEvent::class.java,
                InvalidTitleAwardEvent::class.java,
            )
            setResetStateOnRecoveryFailure(false)
            setResetStateOnExceptionChange(false)
        }
    }
}

private fun rootCauseName(ex: Exception): String {
    var cause: Throwable = ex
    while (cause is ListenerExecutionFailedException && cause.cause != null) {
        cause = requireNotNull(cause.cause)
    }
    return cause.javaClass.simpleName.ifBlank { "UnknownException" }
}
