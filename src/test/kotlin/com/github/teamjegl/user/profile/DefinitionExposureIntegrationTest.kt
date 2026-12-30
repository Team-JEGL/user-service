package com.github.teamjegl.user.profile

import ch.qos.logback.classic.Logger
import ch.qos.logback.classic.spi.ILoggingEvent
import ch.qos.logback.core.read.ListAppender
import com.github.teamjegl.user.profile.DefinitionVisibility.HIDDEN
import com.github.teamjegl.user.profile.DefinitionVisibility.PUBLIC
import com.github.teamjegl.user.storage.UserServiceApplication
import org.apache.kafka.clients.consumer.ConsumerConfig
import org.apache.kafka.clients.consumer.KafkaConsumer
import org.apache.kafka.common.serialization.StringDeserializer
import org.assertj.core.api.Assertions.assertThat
import org.assertj.core.api.Assertions.assertThatThrownBy
import org.awaitility.Awaitility.await
import org.junit.jupiter.api.Test
import org.junit.jupiter.params.ParameterizedTest
import org.junit.jupiter.params.provider.EnumSource
import org.slf4j.LoggerFactory
import org.springframework.beans.factory.annotation.Autowired
import org.springframework.boot.test.context.SpringBootTest
import org.springframework.dao.DataIntegrityViolationException
import org.springframework.jdbc.core.simple.JdbcClient
import org.springframework.kafka.core.KafkaTemplate
import org.springframework.security.oauth2.jwt.JwtDecoder
import org.springframework.test.context.DynamicPropertyRegistry
import org.springframework.test.context.DynamicPropertySource
import org.springframework.test.context.bean.override.mockito.MockitoBean
import org.springframework.transaction.IllegalTransactionStateException
import org.testcontainers.junit.jupiter.Container
import org.testcontainers.junit.jupiter.Testcontainers
import org.testcontainers.kafka.KafkaContainer
import org.testcontainers.postgresql.PostgreSQLContainer
import java.time.Duration
import java.util.UUID
import java.util.concurrent.CountDownLatch
import java.util.concurrent.ExecutorService
import java.util.concurrent.Executors
import java.util.concurrent.TimeUnit

/** Stores the per-definition exposure state (D-V41-132) from grants and state events, for badges and titles. */
@Suppress("TooManyFunctions")
@SpringBootTest(
    classes = [UserServiceApplication::class],
    properties = [
        "spring.security.oauth2.resourceserver.jwt.issuer-uri=https://issuer.invalid",
        "spring.security.oauth2.resourceserver.jwt.jwk-set-uri=https://issuer.invalid/jwks",
        "user.profile.initial-locale=ko-KR",
        "user.profile.initial-time-zone=Asia/Seoul",
        "user.profile.initial-level=1",
        "user.profile.dead-letter-topic=auth.account.events.exposure-test-dlt",
        "user.profile.retry-interval=PT1M",
        "user.profile.retry-attempts=2",
        "user.badge-revocation.consumer.enabled=true",
        "user.title-award.consumer.enabled=true",
        "storage.profile-images.endpoint=http://127.0.0.1:9",
        "storage.profile-images.region=us-east-1",
        "storage.profile-images.bucket=test-bucket",
        "storage.profile-images.access-key=test-access",
        "storage.profile-images.secret-key=test-secret",
        "storage.profile-images.presign-ttl=PT1M",
    ],
)
@Testcontainers
class DefinitionExposureIntegrationTest {
    @Autowired
    private lateinit var profiles: Profiles

    @Autowired
    private lateinit var badges: BadgeAwardConsumer

    @Autowired
    private lateinit var titles: TitleAwardEventHandler

    @Autowired
    private lateinit var exposures: DefinitionExposures

    @Autowired
    private lateinit var kafka: KafkaTemplate<String, String>

    @Autowired
    private lateinit var jdbc: JdbcClient

    @MockitoBean
    @Suppress("UnusedPrivateProperty")
    private lateinit var decoder: JwtDecoder

    @ParameterizedTest
    @EnumSource(DefinitionKind::class)
    fun `a grant without the field stores nothing and never changes a known state`(kind: DefinitionKind) {
        val award = Award(kind)
        award.receive(award.grant(null))
        assertThat(award.status()).isEqualTo("ACTIVE")
        // Unknown stays unknown: no row, and in particular no PUBLIC row.
        assertThat(award.exposure()).isNull()

        award.receive(award.state(PUBLIC, 4))
        award.receive(award.grant(null))
        assertThat(award.exposure()).isEqualTo(DefinitionExposure(PUBLIC, 4))
        // The same id is another definition in the other kind.
        assertThat(exposures.find(DefinitionKind.entries.single { it != kind }, award.definitionId)).isNull()
    }

    @ParameterizedTest
    @EnumSource(DefinitionKind::class)
    fun `the highest version wins for grants and state events in any order`(kind: DefinitionKind) {
        val messages = listOf(PUBLIC to 1L, HIDDEN to 2L, PUBLIC to 3L)
        for (order in permutations(messages)) {
            for (viaGrant in listOf(true, false)) {
                val award = Award(kind)
                order.forEachIndexed { index, (visibility, version) ->
                    val asGrant = (index % 2 == 0) == viaGrant
                    val event = if (asGrant) award.grant(visibility, version) else award.state(visibility, version)
                    award.receive(event)
                }
                assertThat(award.exposure()).describedAs("$order").isEqualTo(DefinitionExposure(PUBLIC, 3))
            }
        }
    }

    @ParameterizedTest
    @EnumSource(DefinitionKind::class)
    fun `HIDDEN wins one version in either order and a newer version still replaces it`(kind: DefinitionKind) {
        for (order in listOf(listOf(PUBLIC, HIDDEN), listOf(HIDDEN, PUBLIC))) {
            for (viaGrant in listOf(true, false)) {
                val award = Award(kind)
                award.receive(if (viaGrant) award.grant(order[0], 5) else award.state(order[0], 5))
                award.receive(award.state(order[1], 5))
                assertThat(award.exposure()).describedAs("$order").isEqualTo(DefinitionExposure(HIDDEN, 5))

                award.receive(award.state(PUBLIC, 4))
                assertThat(award.exposure()).isEqualTo(DefinitionExposure(HIDDEN, 5))
                award.receive(award.state(PUBLIC, 6))
                assertThat(award.exposure()).isEqualTo(DefinitionExposure(PUBLIC, 6))
            }
        }
    }

    @ParameterizedTest
    @EnumSource(DefinitionKind::class)
    fun `concurrent events end HIDDEN for one version and at the newest of two versions`(kind: DefinitionKind) {
        val pool = Executors.newFixedThreadPool(RACERS)
        try {
            repeat(RACE_ROUNDS) { round ->
                val award = Award(kind)
                // Half of the rounds race on the first insert, the other half on an existing row.
                if (round % 2 == 0) award.receive(award.state(PUBLIC, 1))
                race(
                    pool,
                    award,
                    listOf(
                        award.state(PUBLIC, 2),
                        award.state(HIDDEN, 2),
                        award.grant(PUBLIC, 2),
                        award.state(PUBLIC, 2),
                    ),
                )
                assertThat(award.exposure()).isEqualTo(DefinitionExposure(HIDDEN, 2))

                race(
                    pool,
                    award,
                    listOf(
                        award.state(HIDDEN, 3),
                        award.state(PUBLIC, 4),
                        award.grant(HIDDEN, 3),
                        award.state(HIDDEN, 2),
                    ),
                )
                assertThat(award.exposure()).isEqualTo(DefinitionExposure(PUBLIC, 4))
            }
        } finally {
            pool.shutdownNow()
        }
    }

    @ParameterizedTest
    @EnumSource(DefinitionKind::class)
    fun `republished states rewrite nothing and the same event id never changes the result`(kind: DefinitionKind) {
        val award = Award(kind)
        val eventId = newProfileId()
        award.receive(award.state(PUBLIC, 2, eventId))
        val updatedAt = award.updatedAt()

        // Same state republished with a new event id: recorded in the inbox, nothing rewritten.
        award.receive(award.state(PUBLIC, 2))
        assertThat(award.updatedAt()).isEqualTo(updatedAt)

        // The same event id is dropped by the inbox even if its content would win.
        award.receive(award.state(HIDDEN, 9, eventId))
        award.receive(award.grant(HIDDEN, 9, eventId))
        assertThat(award.exposure()).isEqualTo(DefinitionExposure(PUBLIC, 2))
        assertThat(award.status()).isNull()
    }

    @ParameterizedTest
    @EnumSource(DefinitionKind::class)
    fun `a stored award still delivers its definition state under a new event id`(kind: DefinitionKind) {
        val award = Award(kind)
        val firstEventId = newProfileId()
        award.receive(award.grant(null, eventId = firstEventId))

        award.receive(award.grant(PUBLIC, 1, firstEventId))
        assertThat(award.exposure()).isNull()

        award.receive(award.grant(PUBLIC, 1))
        assertThat(award.exposure()).isEqualTo(DefinitionExposure(PUBLIC, 1))
        assertThat(award.status()).isEqualTo("ACTIVE")
        assertThat(award.awardVersion()).isEqualTo(1L)
    }

    @ParameterizedTest
    @EnumSource(DefinitionKind::class)
    fun `every order of grant, revocation and state ends revoked with the newest state`(kind: DefinitionKind) {
        for (newestFromGrant in listOf(true, false)) {
            for (order in permutations(listOf("grant", "revocation", "state"))) {
                val award = Award(kind)
                for (step in order) {
                    award.receive(
                        when (step) {
                            "grant" -> award.grant(PUBLIC, if (newestFromGrant) 7 else 6)
                            "revocation" -> award.revocation()
                            else -> award.state(HIDDEN, if (newestFromGrant) 6 else 7)
                        },
                    )
                }
                val expected = if (newestFromGrant) PUBLIC else HIDDEN
                assertThat(award.status()).describedAs("$order").isEqualTo("REVOKED")
                assertThat(award.awardVersion()).describedAs("$order").isEqualTo(2L)
                assertThat(award.exposure()).describedAs("$order").isEqualTo(DefinitionExposure(expected, 7))
            }
        }
    }

    @ParameterizedTest
    @EnumSource(DefinitionKind::class)
    fun `the inbox record and the state commit or roll back together`(kind: DefinitionKind) {
        val award = Award(kind)
        val stateEventId = newProfileId()
        val grantEventId = newProfileId()
        val state = award.state(HIDDEN, 1, stateEventId)
        val grant = award.grant(HIDDEN, 1, grantEventId)
        jdbc
            .sql(
                "alter table profile_definition_exposure add constraint exposure_test_failure " +
                    "check (definition_id <> '${award.definitionId}') not valid",
            ).update()
        try {
            for (event in listOf(state, grant)) {
                assertThatThrownBy { award.receive(event) }.isInstanceOf(DataIntegrityViolationException::class.java)
            }
        } finally {
            jdbc.sql("alter table profile_definition_exposure drop constraint exposure_test_failure").update()
        }
        assertThat(award.inboxed(stateEventId)).isFalse()
        assertThat(award.inboxed(grantEventId)).isFalse()
        assertThat(award.status()).isNull()

        // The same deliveries succeed once the failure is gone, because nothing was marked processed.
        award.receive(state)
        award.receive(grant)
        assertThat(award.inboxed(stateEventId)).isTrue()
        assertThat(award.status()).isEqualTo("ACTIVE")
        assertThat(award.exposure()).isEqualTo(DefinitionExposure(HIDDEN, 1))
    }

    @ParameterizedTest
    @EnumSource(DefinitionKind::class)
    fun `a grant that contradicts the stored award is rejected together with its state`(kind: DefinitionKind) {
        val award = Award(kind)
        award.receive(award.grant(PUBLIC, 1))
        val eventId = newProfileId()
        val mismatch = award.grant(HIDDEN, 2, eventId).second.replace("${award.userId}", "${newProfileId()}")

        assertThatThrownBy { award.receive(award.awardId to mismatch) }
            .isInstanceOfAny(InvalidBadgeAwardEvent::class.java, InvalidTitleAwardEvent::class.java)
        assertThat(award.inboxed(eventId)).isFalse()
        assertThat(award.exposure()).isEqualTo(DefinitionExposure(PUBLIC, 1))
    }

    @ParameterizedTest
    @EnumSource(DefinitionKind::class)
    fun `state changes alone neither bump the profile revision nor publish a profile event`(kind: DefinitionKind) {
        val award = Award(kind)
        profiles.create(newProfileId(), award.userId)
        award.receive(award.grant(PUBLIC, 1))
        val etag = profiles.get(award.userId).etag()
        val published = outboxCount(award.userId)

        award.receive(award.state(HIDDEN, 2))
        award.receive(award.grant(PUBLIC, 3))
        award.receive(award.state(PUBLIC, 4))

        assertThat(award.exposure()).isEqualTo(DefinitionExposure(PUBLIC, 4))
        assertThat(profiles.get(award.userId).etag()).isEqualTo(etag)
        assertThat(outboxCount(award.userId)).isEqualTo(published)
    }

    @ParameterizedTest
    @EnumSource(DefinitionKind::class)
    fun `a conflicting version is logged without any id`(kind: DefinitionKind) {
        val logger = LoggerFactory.getLogger(DefinitionExposures::class.java) as Logger
        val appender = ListAppender<ILoggingEvent>().apply { start() }
        logger.addAppender(appender)
        try {
            for (order in listOf(listOf(PUBLIC, HIDDEN), listOf(HIDDEN, PUBLIC))) {
                val award = Award(kind)
                order.forEach { award.receive(award.state(it, 1)) }
                award.receive(award.state(HIDDEN, 1))
                award.receive(award.state(PUBLIC, 2))
                val message = appender.list.single().formattedMessage
                assertThat(message).contains(kind.name).doesNotContain(award.definitionId.toString())
                assertThat(message).doesNotContainPattern("[0-9a-f]{8}-[0-9a-f]{4}")
                appender.list.clear()
            }
        } finally {
            logger.detachAppender(appender)
        }
    }

    @Test
    fun `the store refuses to run outside the transaction that records the inbox entry`() {
        assertThatThrownBy {
            exposures.record(DefinitionKind.BADGE, newProfileId(), DefinitionExposure(PUBLIC, 1))
        }.isInstanceOf(IllegalTransactionStateException::class.java)
    }

    @ParameterizedTest
    @EnumSource(DefinitionKind::class)
    fun `Kafka delivers state events keyed by definition and sends malformed ones to the DLT`(kind: DefinitionKind) {
        val topic = if (kind == DefinitionKind.BADGE) BADGE_AWARD_TOPIC else TITLE_AWARD_TOPIC
        val award = Award(kind)
        val (key, malformed) = award.state(PUBLIC, 0)
        val config =
            mapOf(
                ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG to broker.bootstrapServers,
                ConsumerConfig.GROUP_ID_CONFIG to "exposure-dlt-${newProfileId()}",
                ConsumerConfig.AUTO_OFFSET_RESET_CONFIG to "earliest",
            )
        KafkaConsumer(config, StringDeserializer(), StringDeserializer()).use { consumer ->
            consumer.subscribe(listOf("$topic.user-service.dlt"))
            kafka.send(topic, key.toString(), malformed).get(10, TimeUnit.SECONDS)
            kafka.send(topic, key.toString(), award.state(HIDDEN, 1).second).get(10, TimeUnit.SECONDS)
            val received = mutableListOf<Pair<String?, String?>>()
            // The retry interval is one minute, so arrival within the timeout proves no retry happened.
            await().atMost(TIMEOUT).untilAsserted {
                consumer.poll(Duration.ofMillis(500)).forEach { received += it.key() to it.value() }
                assertThat(received).contains(key.toString() to malformed)
            }
        }
        await().atMost(TIMEOUT).untilAsserted {
            assertThat(award.exposure()).isEqualTo(DefinitionExposure(HIDDEN, 1))
        }
    }

    private fun race(
        pool: ExecutorService,
        award: Award,
        events: List<Pair<UUID, String>>,
    ) {
        val start = CountDownLatch(1)
        val running = events.map { event -> pool.submit { start.await().also { award.receive(event) } } }
        start.countDown()
        running.forEach { it.get(20, TimeUnit.SECONDS) }
    }

    private fun outboxCount(userId: UUID): Int =
        jdbc
            .sql("select count(*) from profile_outbox where partition_key = :key")
            .param("key", userId.toString())
            .query(Int::class.java)
            .single()

    private fun <T> permutations(items: List<T>): List<List<T>> =
        if (items.isEmpty()) {
            listOf(emptyList())
        } else {
            items.flatMap { first -> permutations(items - first).map { listOf(first) + it } }
        }

    /** One award of one definition. Events are pairs of the Kafka record key and the body. */
    private inner class Award(
        private val kind: DefinitionKind,
    ) {
        val awardId: UUID = newProfileId()
        val definitionId: UUID = newProfileId()
        val userId: UUID = newProfileId()
        private val prefix = kind.name.lowercase()
        private val badge = kind == DefinitionKind.BADGE

        fun receive(event: Pair<UUID, String>) {
            val (key, body) = event
            if (badge) badges.receive(key.toString(), body) else titles.receive(key.toString(), body)
        }

        fun grant(
            visibility: DefinitionVisibility?,
            version: Long = 1,
            eventId: UUID = newProfileId(),
        ): Pair<UUID, String> {
            val exposure =
                visibility?.let { ""","definitionExposure":{"visibility":"$it","version":$version}""" }.orEmpty()
            val details =
                if (badge) {
                    """"tier":null,"badgeVisibility":"PUBLIC","awardSequence":1,""" +
                        """"source":{"type":"ADMIN_GRANT","id":"${newProfileId()}"}"""
                } else {
                    """"version":1"""
                }
            return awardEvent("granted", eventId, """$details,"grantedAt":"$TIME"$exposure""")
        }

        fun revocation(): Pair<UUID, String> =
            awardEvent(
                "revoked",
                newProfileId(),
                """"version":2,"reasonCode":"OPERATOR_REVOKED","revokedAt":"$TIME"""",
            )

        fun state(
            visibility: DefinitionVisibility,
            version: Long,
            eventId: UUID = newProfileId(),
        ): Pair<UUID, String> =
            definitionId to
                envelope(
                    "definition-exposure-changed",
                    eventId,
                    "$prefix-definition/$definitionId",
                    """"${prefix}Id":"$definitionId","visibility":"$visibility",""" +
                        """"version":$version,"changedAt":"$TIME"""",
                )

        fun exposure(): DefinitionExposure? = exposures.find(kind, definitionId)

        fun updatedAt(): Any =
            jdbc
                .sql("select updated_at from profile_definition_exposure where definition_id = :id")
                .param("id", definitionId)
                .query { rs, _ -> rs.getTimestamp(1) }
                .single()

        fun status(): String? = ownership("status", String::class.java)

        fun awardVersion(): Long? = ownership("event_version", Long::class.javaObjectType)

        fun inboxed(eventId: UUID): Boolean =
            jdbc
                .sql("select count(*) from profile_${prefix}_inbox where event_id = :id")
                .param("id", eventId)
                .query(Int::class.java)
                .single() == 1

        private fun <T : Any> ownership(
            column: String,
            type: Class<T>,
        ): T? =
            jdbc
                .sql("select $column from profile_${prefix}_ownership where award_id = :id")
                .param("id", awardId)
                .query(type)
                .optional()
                .orElse(null)

        private fun awardEvent(
            event: String,
            eventId: UUID,
            details: String,
        ): Pair<UUID, String> {
            val subject = if (badge) "award/$awardId" else "title-award/$awardId"
            val ids = """"awardId":"$awardId","${prefix}Id":"$definitionId","userId":"$userId""""
            return awardId to envelope(event, eventId, subject, "$ids,$details")
        }

        private fun envelope(
            event: String,
            eventId: UUID,
            subject: String,
            data: String,
        ): String {
            val source = if (badge) "badge-service" else "reward-service"
            val type = "$prefix.award.$event.v1"
            return """
                {
                  "specversion":"1.0",
                  "id":"$eventId",
                  "source":"/$source",
                  "type":"$type",
                  "subject":"$subject",
                  "time":"$TIME",
                  "datacontenttype":"application/json",
                  "dataschema":"urn:team-jegl:contracts:$source:event:$type",
                  "partitionkey":"${subject.substringAfter('/')}",
                  "data":{$data}
                }
                """.trimIndent()
        }
    }

    companion object {
        private val TIMEOUT: Duration = Duration.ofSeconds(30)
        private const val TIME = "2026-12-30T00:00:00Z"
        private const val RACE_ROUNDS = 20
        private const val RACERS = 4

        @Container
        @JvmStatic
        val postgres = PostgreSQLContainer("postgres:17-alpine")

        @Container
        @JvmStatic
        val broker = KafkaContainer("apache/kafka:3.9.2")

        @DynamicPropertySource
        @JvmStatic
        fun properties(registry: DynamicPropertyRegistry) {
            registry.add("spring.datasource.url", postgres::getJdbcUrl)
            registry.add("spring.datasource.username", postgres::getUsername)
            registry.add("spring.datasource.password", postgres::getPassword)
            registry.add("spring.kafka.bootstrap-servers", broker::getBootstrapServers)
        }
    }
}
