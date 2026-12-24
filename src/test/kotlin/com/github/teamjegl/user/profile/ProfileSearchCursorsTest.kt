package com.github.teamjegl.user.profile

import org.assertj.core.api.Assertions.assertThat
import org.assertj.core.api.Assertions.assertThatThrownBy
import org.junit.jupiter.api.Test
import org.springframework.boot.test.context.runner.ApplicationContextRunner
import java.util.Base64

class ProfileSearchCursorsTest {
    private val secret = "unit-test-secret-".repeat(2)
    private val cursors = ProfileSearchCursors(secret)
    private val viewer = newProfileId()
    private val position = ProfileSearchCursors.Position(1, newProfileId())

    @Test
    fun `a cursor round-trips only for the same viewer and query`() {
        val cursor = cursors.encode(viewer, "Gap", position)

        assertThat(cursors.decode(viewer, "Gap", cursor)).isEqualTo(position)
        assertThat(ProfileSearchCursors(secret).decode(viewer, "Gap", cursor)).isEqualTo(position)
        assertThat(cursors.decode(newProfileId(), "Gap", cursor)).isNull()
        assertThat(cursors.decode(viewer, "Gap_", cursor)).isNull()
        assertThat(ProfileSearchCursors("x".repeat(32)).decode(viewer, "Gap", cursor)).isNull()
    }

    @Test
    fun `cursors are opaque and differ on every call`() {
        val first = cursors.encode(viewer, "Gap", position)
        val second = cursors.encode(viewer, "Gap", position)

        assertThat(first).isNotEqualTo(second)
        val text = Base64.getUrlDecoder().decode(first).decodeToString()
        assertThat(text).doesNotContain("Gap").doesNotContain(position.userId.toString().takeLast(12))
    }

    @Test
    fun `every altered byte is rejected`() {
        val bytes = Base64.getUrlDecoder().decode(cursors.encode(viewer, "Gap", position))
        for (index in bytes.indices) {
            val altered = bytes.copyOf().also { it[index] = (it[index].toInt() xor 1).toByte() }
            val cursor = Base64.getUrlEncoder().withoutPadding().encodeToString(altered)
            assertThat(cursors.decode(viewer, "Gap", cursor)).describedAs("byte %d", index).isNull()
        }
        assertThat(cursors.decode(viewer, "Gap", "")).isNull()
        assertThat(cursors.decode(viewer, "Gap", "!".repeat(62))).isNull()
    }

    @Test
    fun `startup fails without a cursor secret`() {
        val runner = ApplicationContextRunner().withUserConfiguration(ProfileSearchCursorConfiguration::class.java)

        // Explicit values outrank the OS environment, so an exported USER_PROFILE_SEARCH_CURSOR_SECRET cannot leak in.
        runner.withPropertyValues("user.profile.search.cursor-secret=").run { assertThat(it).hasFailed() }
        runner
            .withPropertyValues("user.profile.search.cursor-secret=too-short")
            .run { assertThat(it).hasFailed() }
        runner
            .withPropertyValues("user.profile.search.cursor-secret=$secret")
            .run { assertThat(it).hasNotFailed().hasSingleBean(ProfileSearchCursors::class.java) }
        assertThatThrownBy { ProfileSearchCursors("") }.isInstanceOf(IllegalArgumentException::class.java)
        assertThat(ProfileSearchCursorSettings(secret).toString()).doesNotContain(secret)
    }
}
