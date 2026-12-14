package com.github.teamjegl.user.profile

import org.assertj.core.api.Assertions.assertThat
import org.assertj.core.api.Assertions.assertThatThrownBy
import org.junit.jupiter.api.Test
import org.springframework.boot.test.context.runner.ApplicationContextRunner
import org.springframework.context.annotation.Bean
import org.springframework.context.annotation.Configuration
import tools.jackson.databind.json.JsonMapper
import java.util.UUID

class SpaceAccessPortTest {
    private val contextRunner =
        ApplicationContextRunner()
            .withUserConfiguration(SpaceAccessConfiguration::class.java)

    private val jsonMapper = JsonMapper.builder().build()

    @Test
    fun `default SpaceAccessPort bean fails closed when property is omitted`() {
        contextRunner.run { context ->
            assertThat(context).hasSingleBean(SpaceAccessPort::class.java)
            val port = context.getBean(SpaceAccessPort::class.java)
            assertThat(port).isInstanceOf(FailClosedSpaceAccessPort::class.java)
            assertFailClosed(port)
        }
    }

    @Test
    fun `explicit fail-closed provider wires FailClosedSpaceAccessPort`() {
        contextRunner
            .withPropertyValues("user.channel-profile.space-access.provider=fail-closed")
            .run { context ->
                assertThat(context).hasSingleBean(SpaceAccessPort::class.java)
                val port = context.getBean(SpaceAccessPort::class.java)
                assertThat(port).isInstanceOf(FailClosedSpaceAccessPort::class.java)
                assertFailClosed(port)
            }
    }

    @Test
    fun `community-service provider wires UnwiredCommunitySpaceAccessPort and still fails closed`() {
        contextRunner
            .withPropertyValues("user.channel-profile.space-access.provider=community-service")
            .run { context ->
                assertThat(context).hasSingleBean(SpaceAccessPort::class.java)
                val port = context.getBean(SpaceAccessPort::class.java)
                assertThat(port).isInstanceOf(UnwiredCommunitySpaceAccessPort::class.java)
                assertFailClosed(port)
            }
    }

    @Test
    fun `explicit fail-closed provider cannot be bypassed by an ALLOW community client in either registration order`() {
        val orders =
            listOf(
                arrayOf(AllowCommunityClientConfiguration::class.java, SpaceAccessConfiguration::class.java),
                arrayOf(SpaceAccessConfiguration::class.java, AllowCommunityClientConfiguration::class.java),
            )
        val propertySets =
            listOf(
                emptyArray(),
                arrayOf("user.channel-profile.space-access.provider=fail-closed"),
            )
        orders.forEach { configs ->
            propertySets.forEach { properties ->
                ApplicationContextRunner()
                    .withUserConfiguration(*configs)
                    .withPropertyValues(*properties)
                    .run { context ->
                        assertThat(context).hasSingleBean(SpaceAccessPort::class.java)
                        val port = context.getBean(SpaceAccessPort::class.java)
                        assertThat(port).isInstanceOf(FailClosedSpaceAccessPort::class.java)
                        assertFailClosed(port)
                    }
            }
        }
    }

    @Test
    fun `community-service provider delegates to CommunitySpaceAccessClient regardless of registration order`() {
        val orders =
            listOf(
                arrayOf(AllowCommunityClientConfiguration::class.java, SpaceAccessConfiguration::class.java),
                arrayOf(SpaceAccessConfiguration::class.java, AllowCommunityClientConfiguration::class.java),
            )
        orders.forEach { configs ->
            ApplicationContextRunner()
                .withUserConfiguration(*configs)
                .withPropertyValues("user.channel-profile.space-access.provider=community-service")
                .run { context ->
                    assertThat(context).hasSingleBean(SpaceAccessPort::class.java)
                    val port = context.getBean(SpaceAccessPort::class.java)
                    assertThat(port).isInstanceOf(DelegatingCommunitySpaceAccessPort::class.java)
                    val result =
                        port.decideSpaceAccess(
                            SpaceAccessRequest(
                                userId = UUID.randomUUID(),
                                channelId = UUID.randomUUID(),
                                action = SpaceAccessAction.CHANNEL_PROFILE_WRITE,
                            ),
                        )
                    assertThat(result.allowed).isTrue()
                    assertThat(result.decision).isEqualTo(SpaceAccessDecision.ALLOW)
                    assertThat(result.reasonCode).isEqualTo(SpaceAccessReasonCode.MEMBER_PERMITTED)
                    assertThat(result.visibilityCeiling).isEqualTo(SpaceVisibilityCeiling.PUBLIC)
                }
        }
    }

    @Test
    fun `unsupported space-access provider value fails fast at startup`() {
        contextRunner
            .withPropertyValues("user.channel-profile.space-access.provider=allow-all")
            .run { context ->
                assertThat(context).hasFailed()
            }
    }

    @Test
    fun `ChannelProfilePatch accepts bio up to 1000 Unicode code points including surrogate pairs and rejects 1001`() {
        val ascii1000 = "a".repeat(BIO_MAX_CODE_POINTS)
        val asciiPatch = parsePatch("""{"bio":{"mode":"OVERRIDE","value":"$ascii1000"}}""")
        assertThat(asciiPatch.bio).isEqualTo(BioPatch.Override(ascii1000))

        // Each emoji is a UTF-16 surrogate pair (length 2) but counts as 1 Unicode code point
        val emoji1000 = EMOJI.repeat(BIO_MAX_CODE_POINTS)
        assertThat(emoji1000.length).isEqualTo(BIO_MAX_CODE_POINTS * 2)
        assertThat(emoji1000.codePointCount(0, emoji1000.length)).isEqualTo(BIO_MAX_CODE_POINTS)
        val emojiPatch = parsePatch("""{"bio":{"mode":"OVERRIDE","value":"$emoji1000"}}""")
        assertThat(emojiPatch.bio).isEqualTo(BioPatch.Override(emoji1000))

        val ascii1001 = "a".repeat(BIO_MAX_CODE_POINTS + 1)
        assertInvalidPatch("""{"bio":{"mode":"OVERRIDE","value":"$ascii1001"}}""")

        val emoji1001 = EMOJI.repeat(BIO_MAX_CODE_POINTS + 1)
        assertThat(emoji1001.codePointCount(0, emoji1001.length)).isEqualTo(BIO_MAX_CODE_POINTS + 1)
        assertInvalidPatch("""{"bio":{"mode":"OVERRIDE","value":"$emoji1001"}}""")
    }

    @Test
    fun `ChannelProfilePatch rejects null character in bio override`() {
        assertInvalidPatch("""{"bio":{"mode":"OVERRIDE","value":"hello\u0000world"}}""")
        assertInvalidPatch("""{"bio":{"mode":"OVERRIDE","value":"\u0000"}}""")
    }

    @Test
    fun `ChannelProfilePatch enforces Q-05 displayName regex and rejects CLEAR mode`() {
        val validNames = listOf("ab", "Channel_01", "채널_닉네임", "User1234567890123456")
        validNames.forEach { name ->
            val parsed = parsePatch("""{"displayName":{"mode":"OVERRIDE","value":"$name"}}""")
            assertThat(parsed.displayName).isEqualTo(DisplayNamePatch.Override(name))
        }

        val invalidNames =
            listOf(
                "",
                "a",
                "채널-닉네임",
                "bad name",
                "bad!name",
                "a".repeat(DISPLAY_NAME_OVER_LIMIT),
            )
        invalidNames.forEach { invalid ->
            assertInvalidPatch("""{"displayName":{"mode":"OVERRIDE","value":"$invalid"}}""")
        }

        assertInvalidPatch("""{"displayName":{"mode":"CLEAR"}}""")
        assertInvalidPatch("""{"displayName":{"mode":"OVERRIDE"}}""")
    }

    @Test
    fun `ChannelProfilePatch rejects avatar OVERRIDE and accepts INHERIT or CLEAR`() {
        assertThat(parsePatch("""{"avatar":{"mode":"INHERIT"}}""").avatar).isEqualTo(AvatarPatch.Inherit)
        assertThat(parsePatch("""{"avatar":{"mode":"CLEAR"}}""").avatar).isEqualTo(AvatarPatch.Clear)

        assertInvalidPatch("""{"avatar":{"mode":"OVERRIDE"}}""")
        assertInvalidPatch("""{"avatar":{"mode":"OVERRIDE","value":"00000000-0000-0000-0000-000000000001"}}""")
    }

    @Test
    fun `ChannelProfilePatch rejects extra value field on INHERIT and CLEAR modes`() {
        assertInvalidPatch("""{"displayName":{"mode":"INHERIT","value":"Alias"}}""")
        assertInvalidPatch("""{"displayName":{"mode":"INHERIT","value":null}}""")
        assertInvalidPatch("""{"avatar":{"mode":"INHERIT","value":"img"}}""")
        assertInvalidPatch("""{"avatar":{"mode":"INHERIT","value":null}}""")
        assertInvalidPatch("""{"avatar":{"mode":"CLEAR","value":"img"}}""")
        assertInvalidPatch("""{"avatar":{"mode":"CLEAR","value":null}}""")
        assertInvalidPatch("""{"bio":{"mode":"INHERIT","value":"bio text"}}""")
        assertInvalidPatch("""{"bio":{"mode":"INHERIT","value":null}}""")
        assertInvalidPatch("""{"bio":{"mode":"CLEAR","value":"bio text"}}""")
        assertInvalidPatch("""{"bio":{"mode":"CLEAR","value":null}}""")
        assertInvalidPatch("""{}""")
        assertInvalidPatch("""{"unknown":{"mode":"INHERIT"}}""")
    }

    private fun assertFailClosed(port: SpaceAccessPort) {
        SpaceAccessAction.entries.forEach { action ->
            val result =
                port.decideSpaceAccess(
                    SpaceAccessRequest(
                        userId = UUID.randomUUID(),
                        channelId = UUID.randomUUID(),
                        action = action,
                    ),
                )
            assertThat(result.allowed).isFalse()
            assertThat(result.decision).isEqualTo(SpaceAccessDecision.DENY)
            assertThat(result.reasonCode).isEqualTo(SpaceAccessReasonCode.UNDETERMINED)
            assertThat(result.visibilityCeiling).isNull()
        }
    }

    private fun parsePatch(json: String): ChannelProfilePatchRequest {
        val node = jsonMapper.readTree(json)
        return ChannelProfilePatch.parse(node)
    }

    private fun assertInvalidPatch(json: String) {
        assertThatThrownBy { parsePatch(json) }
            .isInstanceOf(ProfileProblem::class.java)
    }

    @Configuration(proxyBeanMethods = false)
    class AllowCommunityClientConfiguration {
        @Bean
        fun allowCommunitySpaceAccessClient(): CommunitySpaceAccessClient =
            CommunitySpaceAccessClient {
                SpaceAccessResult(
                    decision = SpaceAccessDecision.ALLOW,
                    reasonCode = SpaceAccessReasonCode.MEMBER_PERMITTED,
                    visibilityCeiling = SpaceVisibilityCeiling.PUBLIC,
                )
            }
    }

    companion object {
        private const val BIO_MAX_CODE_POINTS = 1000
        private const val DISPLAY_NAME_OVER_LIMIT = 65
        private const val EMOJI = "\uD83D\uDE00"
    }
}
