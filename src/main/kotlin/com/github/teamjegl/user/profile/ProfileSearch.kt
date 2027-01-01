package com.github.teamjegl.user.profile

import com.github.teamjegl.user.profile.ProfileSearchCursors.Position
import org.springframework.jdbc.core.simple.JdbcClient
import org.springframework.stereotype.Service
import org.springframework.transaction.annotation.Isolation
import org.springframework.transaction.annotation.Transactional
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
 * `FOLLOWERS` nicknames are candidates only: [ProfileSearch] drops each one the viewer is not confirmed to follow, and
 * every candidate blocked in either direction, before it reaches the page (Issue #8, D-V41-104).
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
    private val cursors: ProfileSearchCursors,
) {
    /**
     * Nickname prefix search with a fixed scan window (D-V41-104).
     *
     * One request scans exactly the next `limit` candidates (fewer at the end of the range) and reads one extra row
     * only to learn whether a next page exists; that row is neither checked nor returned. Every scanned candidate
     * other than the viewer goes to one social lookup (chunked by the adapter), so how much is scanned and how many
     * calls are made depend only on `limit` and the candidates, never on hide or block results. Hidden candidates —
     * blocked in either direction, or a `FOLLOWERS` nickname the viewer is not confirmed to follow — are dropped, so
     * a page may be short or empty while `hasNext` is true. When a chunk's lookup fails its candidates keep `PUBLIC`
     * fields only and `FOLLOWERS` nicknames are dropped, the same as a full outage. The cursor points at the last
     * scanned candidate, which may be hidden from the viewer; that is why every cursor is encrypted and bound to the
     * viewer and query by [ProfileSearchCursors].
     */
    @Transactional(readOnly = true, isolation = Isolation.REPEATABLE_READ)
    fun search(
        viewer: UUID,
        query: String,
        limit: Int,
        cursor: String?,
    ): ProfileSearchPage {
        if (!legacyCompatibleNicknamePattern.matches(query)) invalid("#/query/query")
        if (limit !in 1..MAX_LIMIT) invalid("#/query/limit")
        val upper = prefixUpperBound(query) ?: invalid("#/query/query")
        val rows = scan(viewer, query, upper, cursor?.let { decode(viewer, query, it) }, limit + 1)
        val hasNext = rows.size > limit
        val scanned = rows.take(limit)
        val others = scanned.map { it.profile.userId }.filter { it != viewer }
        val relations = if (others.isEmpty()) emptyMap() else viewerRelation.relations(viewer, others)
        val visible =
            scanned.mapNotNull { match ->
                val owner = match.profile.userId == viewer
                val relation =
                    if (owner) ViewerRelation.NONE else relations[match.profile.userId] ?: ViewerRelation.UNKNOWN
                Visible(match, relation.follower).takeIf {
                    relation != ViewerRelation.BLOCKED &&
                        match.profile.visibility.nickname
                            .visibleTo(owner, it.follower)
                }
            }
        val equipmentByUser = equipmentStore.loadByUserIds(visible.map { it.match.profile.userId })
        return ProfileSearchPage(
            visible.map { (match, follower) ->
                val equipment = equipmentByUser[match.profile.userId] ?: ProfileEquipment()
                match.profile.copy(equipment = equipment).publicView(viewer, follower)
            },
            scanned.lastOrNull()?.takeIf { hasNext }?.let {
                cursors.encode(viewer, query, Position(it.rank, it.profile.userId))
            },
            hasNext,
        )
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

    private fun decode(
        viewer: UUID,
        query: String,
        cursor: String,
    ): Position {
        if (cursor.length !in 1..MAX_CURSOR_LENGTH) invalidCursor()
        return cursors.decode(viewer, query, cursor) ?: invalidCursor()
    }

    private fun invalidCursor(): Nothing = invalid("#/query/cursor", "PAGINATION_CURSOR_INVALID")

    private data class Match(
        val profile: Profile,
        val rank: Int,
    )

    private data class Visible(
        val match: Match,
        val follower: Boolean,
    )

    private companion object {
        const val MAX_LIMIT = 100
        const val MAX_CURSOR_LENGTH = 512
    }
}
