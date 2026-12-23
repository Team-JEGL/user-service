package com.github.teamjegl.user.profile

import org.springframework.jdbc.core.simple.JdbcClient
import org.springframework.stereotype.Service
import org.springframework.transaction.annotation.Isolation
import org.springframework.transaction.annotation.Transactional
import java.util.Base64
import java.util.UUID

/**
 * First-page and cursor SQL for nickname prefix search.
 *
 * A prepared statement can switch to a generic plan, where `like :prefix` is not an index condition because
 * the pattern is unknown at planning time. The byte-wise range `~>=~ :query and ~<~ :upper` matches the
 * `varchar_pattern_ops` operator class of `profile_searchable_nickname_idx`, so it stays an Index Cond in
 * both custom and generic plans. In a UTF-8 database the range selects exactly the nicknames starting with
 * the query; `like` remains as a filter so the result set is never wider than the previous form.
 *
 * `FOLLOWERS` nicknames are candidates only: [ProfileSearch] drops each one the viewer is not confirmed to follow
 * before it reaches the page, so a hidden nickname never appears in results (Issue #8).
 */
internal val SEARCH_SQL =
    """
    select * from (
        select profile.*, case when nickname = :query then 0 else 1 end as match_rank
        from profile
        where searchable and (nickname_visibility in ('PUBLIC', 'FOLLOWERS') or user_id = :viewer)
            and nickname ~>=~ :query and nickname ~<~ :upper
            and nickname like :prefix escape '!'
    ) matches
    where (match_rank, user_id) > (:rank, :id)
    order by match_rank, user_id limit :size
    """.trimIndent()

/**
 * Smallest string greater, in UTF-8 byte order, than every string starting with [prefix].
 *
 * UTF-8 byte order equals code point order, so incrementing the last code point (skipping surrogates and
 * dropping trailing U+10FFFF) yields the exclusive upper bound. Returns null when no such bound exists.
 */
internal fun prefixUpperBound(prefix: String): String? {
    val codePoints = prefix.codePoints().toArray()
    var end = codePoints.size
    while (end > 0 && codePoints[end - 1] == Character.MAX_CODE_POINT) end--
    if (end == 0) return null
    val next = codePoints[end - 1] + 1
    codePoints[end - 1] = if (next == Character.MIN_SURROGATE.code) Character.MAX_SURROGATE.code + 1 else next
    return String(codePoints, 0, end)
}

@Service
class ProfileSearch(
    private val jdbc: JdbcClient,
    private val equipmentStore: ProfileEquipmentStore,
    private val viewerRelation: ProfileViewerRelationPort,
) {
    /** Nickname prefix search; `FOLLOWERS` nicknames appear only to confirmed followers (see [Scan]). */
    @Transactional(readOnly = true, isolation = Isolation.REPEATABLE_READ)
    fun search(
        viewer: UUID,
        query: String,
        limit: Int,
        cursor: String?,
    ): ProfileSearchPage {
        if (!nicknamePattern.matches(query)) invalid("#/query/query")
        if (limit !in 1..MAX_LIMIT) invalid("#/query/limit")
        val upper = prefixUpperBound(query) ?: invalid("#/query/query")
        val scan = Scan(viewer, query, upper, limit, cursor?.let { decode(it, query) })
        scan.run()
        val page = scan.visible.take(limit)
        val equipmentByUser = equipmentStore.loadByUserIds(page.map { it.match.profile.userId })
        return ProfileSearchPage(
            page.map { (match, follower) ->
                val equipment = equipmentByUser[match.profile.userId] ?: ProfileEquipment()
                match.profile.copy(equipment = equipment).publicView(viewer, follower)
            },
            scan.resumeAt()?.let { encode(query, it) },
            scan.hasNext,
        )
    }

    /**
     * Collects up to `limit + 1` visible rows from scan batches of `limit + 1` rows.
     *
     * Candidates whose nickname is `FOLLOWERS` are checked in one social lookup per batch and dropped unless the
     * viewer is a confirmed follower; when social-service cannot answer, all of them are dropped (fail-closed) and
     * later batches skip the call. A page never holds more than `limit` items and the cursor always points at the
     * last row the client may resume after, so no visible row is skipped or repeated. Scanning stops after
     * [MAX_SCAN_BATCHES] batches; if that happens before the page fills, the page is short, `hasNext` is true and
     * the cursor points at the last scanned row.
     */
    private inner class Scan(
        private val viewer: UUID,
        private val query: String,
        private val upper: String,
        private val limit: Int,
        private var position: Position?,
    ) {
        val visible = mutableListOf<Visible>()
        private var relationsAvailable = true
        private var exhausted = false

        val hasNext: Boolean get() = visible.size > limit || !exhausted

        fun run() {
            var batches = 0
            while (visible.size <= limit && !exhausted && batches < MAX_SCAN_BATCHES) {
                batches++
                val batch = scan(viewer, query, upper, position, limit + 1)
                exhausted = batch.size <= limit
                val followees = followees(batch)
                for (match in batch) {
                    position = Position(match.rank, match.profile.userId)
                    val follower = match.profile.userId in followees
                    if (match.nicknameVisibleTo(viewer, follower)) visible += Visible(match, follower)
                    if (visible.size > limit) break
                }
            }
        }

        fun resumeAt(): Position? =
            when {
                !hasNext -> null
                visible.size > limit -> visible[limit - 1].match.let { Position(it.rank, it.profile.userId) }
                else -> position
            }

        private fun followees(batch: List<Match>): Set<UUID> {
            val pending = batch.filter { it.needsRelation(viewer) }.map { it.profile.userId }
            if (pending.isEmpty() || !relationsAvailable) return emptySet()
            val confirmed = viewerRelation.confirmedFollowees(viewer, pending)
            if (confirmed == null) relationsAvailable = false
            return confirmed.orEmpty()
        }
    }

    private fun scan(
        viewer: UUID,
        query: String,
        upper: String,
        after: Position?,
        size: Int,
    ): List<Match> =
        jdbc
            .sql(SEARCH_SQL)
            .param("viewer", viewer)
            .param("query", query)
            .param("upper", upper)
            .param("prefix", query.replace("_", "!_") + "%")
            .param("rank", after?.rank ?: -1)
            .param("id", after?.userId ?: UUID(0, 0))
            .param("size", size)
            .query { row, _ -> Match(row.toProfile(), row.getInt("match_rank")) }
            .list()

    private fun encode(
        query: String,
        position: Position,
    ): String =
        Base64.getUrlEncoder().withoutPadding().encodeToString(
            "$query:${position.rank}:${position.userId}".toByteArray(),
        )

    private fun invalidCursor(): Nothing = invalid("#/query/cursor", "PAGINATION_CURSOR_INVALID")

    private fun decode(
        cursor: String,
        query: String,
    ): Position {
        if (cursor.length !in 1..MAX_CURSOR_LENGTH) invalidCursor()
        val parts =
            try {
                Base64
                    .getUrlDecoder()
                    .decode(cursor)
                    .decodeToString()
                    .split(':')
            } catch (_: IllegalArgumentException) {
                invalidCursor()
            }
        if (parts.size != CURSOR_PARTS || parts[0] != query) invalidCursor()
        if (parts[1] !in setOf("0", "1") || !uuid7.matches(parts[2])) {
            invalidCursor()
        }
        return Position(parts[1].toInt(), UUID.fromString(parts[2]))
    }

    private data class Match(
        val profile: Profile,
        val rank: Int,
    ) {
        fun needsRelation(viewer: UUID): Boolean = profile.userId != viewer && profile.visibility.dependsOnFollowers

        fun nicknameVisibleTo(
            viewer: UUID,
            follower: Boolean,
        ): Boolean = profile.visibility.nickname.visibleTo(profile.userId == viewer, follower)
    }

    private data class Visible(
        val match: Match,
        val follower: Boolean,
    )

    private data class Position(
        val rank: Int,
        val userId: UUID,
    )

    private companion object {
        const val CURSOR_PARTS = 3
        const val MAX_LIMIT = 100
        const val MAX_CURSOR_LENGTH = 512

        /** Upper bound on scan batches per request; each batch costs one query and at most one social lookup. */
        const val MAX_SCAN_BATCHES = 5
    }
}
