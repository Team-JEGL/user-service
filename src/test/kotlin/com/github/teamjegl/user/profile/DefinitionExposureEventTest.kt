package com.github.teamjegl.user.profile

import org.assertj.core.api.Assertions.assertThat
import org.assertj.core.api.Assertions.assertThatThrownBy
import org.junit.jupiter.api.Test
import org.junit.jupiter.params.ParameterizedTest
import org.junit.jupiter.params.provider.CsvSource
import org.junit.jupiter.params.provider.EnumSource
import org.mockito.Mockito.mock
import org.mockito.Mockito.verify
import org.mockito.Mockito.verifyNoInteractions
import org.mockito.Mockito.`when`
import tools.jackson.databind.json.JsonMapper
import java.util.UUID

/** Reads the definition exposure contract examples (D-V41-132) through both award consumers. */
class DefinitionExposureEventTest {
    private val json = JsonMapper.builder().build()

    @ParameterizedTest
    @CsvSource(
        "valid-public, PUBLIC",
        "valid-hidden, HIDDEN",
        "invalid-unknown-visibility, HIDDEN",
        "invalid-additional-property, HIDDEN",
    )
    fun `accepted state examples are recorded for the definition`(
        name: String,
        visibility: DefinitionVisibility,
    ) {
        for (kind in DefinitionKind.entries) {
            val body = example(kind, STATE, name)
            val event = json.readTree(body)
            val definitionId = UUID.fromString(event.path("partitionkey").asString(""))
            val change =
                DefinitionExposureChange(
                    eventId = UUID.fromString(event.path("id").asString("")),
                    definitionId = definitionId,
                    exposure = DefinitionExposure(visibility, event.path("data").path("version").asLong()),
                )
            val badges = mock(BadgeOwnership::class.java)
            val titles = mock(TitleOwnership::class.java)
            `when`(badges.recordDefinitionExposure(change)).thenReturn(true)
            `when`(titles.recordDefinitionExposure(change)).thenReturn(true)

            assertThat(handle(kind, definitionId.toString(), body, badges, titles)).describedAs("$kind $name").isTrue()
        }
    }

    @ParameterizedTest
    @EnumSource(DefinitionKind::class)
    fun `contract-invalid and malformed state events are rejected before anything is stored`(kind: DefinitionKind) {
        val id = kind.name.lowercase()
        for (name in listOf(
            "invalid-missing-$id-id",
            "invalid-missing-changed-at",
            "invalid-missing-version",
            "invalid-missing-visibility",
            "invalid-non-utc-changed-at",
            "invalid-time-changed-at-mismatch",
            "invalid-zero-version",
            "invalid-partition-key-mismatch",
        )) {
            val body = example(kind, STATE, name)
            val key =
                json
                    .readTree(body)
                    .path("subject")
                    .asString("")
                    .substringAfter('/')
            assertRejected(kind, key, body, name)
        }

        val valid = example(kind, STATE, "valid-public")
        val key = json.readTree(valid).path("partitionkey").asString("")
        assertRejected(kind, newProfileId().toString(), valid, "record key")
        assertRejected(kind, null, valid, "null record key")
        val replacements =
            listOf(
                "\"$id-definition/" to "\"award/",
                "event:$id.award.definition-exposure-changed.v1" to "event:$id.award.granted.v1",
                "\"specversion\": \"1.0\"" to "\"specversion\": \"2.0\"",
                "\"version\": 1" to "\"version\": \"1\"",
                "\"version\": 1" to "\"version\": 1.5",
                "\"version\": 1" to "\"version\": 9223372036854775808",
                "\"visibility\": \"PUBLIC\"" to "\"visibility\": null",
                "\"visibility\": \"PUBLIC\"" to "\"visibility\": true",
            )
        for ((from, to) in replacements) {
            assertThat(valid).contains(from)
            assertRejected(kind, key, valid.replace(from, to), to)
        }
    }

    @ParameterizedTest
    @EnumSource(DefinitionKind::class)
    fun `grants read an optional exposure and only the exact PUBLIC value is public`(kind: DefinitionKind) {
        val valid = example(kind, GRANT, "valid-with-definition-exposure")
        val stored = requireNotNull(grantExposure(kind, valid))
        val expected = json.readTree(valid).path("data").path("definitionExposure")
        assertThat(stored.visibility.name).isEqualTo(expected.path("visibility").asString(""))
        assertThat(stored.version).isEqualTo(expected.path("version").asLong())

        assertThat(grantExposure(kind, withExposure(valid, null))).isNull()
        val unknown = example(kind, GRANT, "invalid-definition-exposure-unknown-visibility")
        assertThat(grantExposure(kind, unknown)?.visibility).isEqualTo(DefinitionVisibility.HIDDEN)
        val extra = example(kind, GRANT, "invalid-definition-exposure-additional-property")
        assertThat(grantExposure(kind, extra)?.version).isEqualTo(1L)
        for (value in listOf("public", "", " PUBLIC", "UNLISTED")) {
            val body = withExposure(valid, """{"visibility":"$value","version":3}""")
            assertThat(grantExposure(kind, body)).isEqualTo(DefinitionExposure(DefinitionVisibility.HIDDEN, 3L))
        }
    }

    @ParameterizedTest
    @EnumSource(DefinitionKind::class)
    fun `grants with a malformed exposure are rejected like any other malformed field`(kind: DefinitionKind) {
        for (name in listOf("missing-version", "missing-visibility", "version-zero")) {
            val body = example(kind, GRANT, "invalid-definition-exposure-$name")
            assertRejected(kind, json.readTree(body).path("partitionkey").asString(""), body, name)
        }
        val valid = example(kind, GRANT, "valid-with-definition-exposure")
        val key = json.readTree(valid).path("partitionkey").asString("")
        for (exposure in listOf("null", "\"PUBLIC\"", "[]", "{}", """{"visibility":"PUBLIC","version":-1}""")) {
            assertRejected(kind, key, withExposure(valid, exposure), exposure)
        }
    }

    @Test
    fun `badge state events follow the grant flag and ignore the revocation flag`() {
        val body = example(DefinitionKind.BADGE, STATE, "valid-public")
        val key = json.readTree(body).path("partitionkey").asString("")
        val skipped = mock(BadgeOwnership::class.java)
        BadgeAwardConsumer(json, skipped, grantEnabled = false, revocationEnabled = true).receive(key, body)
        verifyNoInteractions(skipped)

        val change =
            DefinitionExposureChange(
                eventId = UUID.fromString(json.readTree(body).path("id").asString("")),
                definitionId = UUID.fromString(key),
                exposure = DefinitionExposure(DefinitionVisibility.PUBLIC, 1L),
            )
        val applied = mock(BadgeOwnership::class.java)
        BadgeAwardConsumer(json, applied, grantEnabled = true, revocationEnabled = false).receive(key, body)
        verify(applied).recordDefinitionExposure(change)
    }

    private fun grantExposure(
        kind: DefinitionKind,
        body: String,
    ): DefinitionExposure? {
        var exposure: DefinitionExposure? = null
        val badges =
            mock(BadgeOwnership::class.java) { call ->
                exposure = (call.arguments.single() as BadgeAwardGrant).definitionExposure
                true
            }
        val titles =
            mock(TitleOwnership::class.java) { call ->
                exposure = (call.arguments.single() as TitleAwardGrant).definitionExposure
                true
            }
        val key = json.readTree(body).path("partitionkey").asString("")
        assertThat(handle(kind, key, body, badges, titles)).isTrue()
        return exposure
    }

    private fun assertRejected(
        kind: DefinitionKind,
        key: String?,
        body: String,
        description: String,
    ) {
        val badges = mock(BadgeOwnership::class.java)
        val titles = mock(TitleOwnership::class.java)
        val error =
            when (kind) {
                DefinitionKind.BADGE -> InvalidBadgeAwardEvent::class.java
                DefinitionKind.TITLE -> InvalidTitleAwardEvent::class.java
            }
        assertThatThrownBy { handle(kind, key, body, badges, titles) }
            .describedAs("$kind $description")
            .isInstanceOf(error)
        verifyNoInteractions(badges, titles)
    }

    private fun handle(
        kind: DefinitionKind,
        key: String?,
        body: String,
        badges: BadgeOwnership,
        titles: TitleOwnership,
    ): Boolean =
        when (kind) {
            DefinitionKind.BADGE -> BadgeAwardConsumer(json, badges).handle(key, body)
            DefinitionKind.TITLE -> TitleAwardEventHandler(json, titles).handle(key, body)
        }

    /** Replaces the example's exposure object with raw JSON, or removes the field when [exposure] is null. */
    private fun withExposure(
        body: String,
        exposure: String?,
    ): String {
        val field = Regex(""",\s*"definitionExposure": \{[^}]*}""")
        assertThat(field.findAll(body).count()).isEqualTo(1)
        return field.replace(body) { if (exposure == null) "" else ""","definitionExposure":$exposure""" }
    }

    private fun example(
        kind: DefinitionKind,
        event: String,
        name: String,
    ): String {
        val path = "/contracts/${kind.name.lowercase()}.award.$event/$name.json"
        return requireNotNull(javaClass.getResource(path)) { path }.readText()
    }

    private companion object {
        const val STATE = "definition-exposure-changed.v1"
        const val GRANT = "granted.v1"
    }
}
