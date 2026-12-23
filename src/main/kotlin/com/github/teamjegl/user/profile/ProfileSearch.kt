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
 */
internal val SEARCH_SQL =
    """
    select * from (
        select profile.*, case when nickname = :query then 0 else 1 end as match_rank
        from profile
        where searchable and (nickname_visibility = 'PUBLIC' or user_id = :viewer)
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
    @Transactional(readOnly = true, isolation = Isolation.REPEATABLE_READ)
    fun search(
        viewer: UUID,
        query: String,
        limit: Int,
        cursor: String?,
    ): ProfileSearchPage {
        if (!nicknamePattern.matches(query)) invalid("#/query/query")
        if (limit !in 1..MAX_LIMIT) invalid("#/query/limit")
        val position = cursor?.let { decode(it, query) }
        val matches =
            jdbc
                .sql(SEARCH_SQL)
                .param("viewer", viewer)
                .param("query", query)
                .param("upper", prefixUpperBound(query) ?: invalid("#/query/query"))
                .param("prefix", query.replace("_", "!_") + "%")
                .param("rank", position?.rank ?: -1)
                .param("id", position?.userId ?: UUID(0, 0))
                .param("size", limit + 1)
                .query { row, _ -> Match(row.toProfile(), row.getInt("match_rank")) }
                .list()
        val page = matches.take(limit)
        val hasNext = matches.size > limit
        val equipmentByUser = equipmentStore.loadByUserIds(page.map { it.profile.userId })
        return ProfileSearchPage(
            page.map { match ->
                val equipment = equipmentByUser[match.profile.userId] ?: ProfileEquipment()
                val profile = match.profile.copy(equipment = equipment)
                val follower = profile.userId != viewer && viewerRelation.isFollower(profile.userId, viewer)
                profile.publicView(viewer, follower)
            },
            page.lastOrNull()?.takeIf { hasNext }?.let { encode(query, it) },
            hasNext,
        )
    }

    private fun encode(
        query: String,
        match: Match,
    ): String =
        Base64.getUrlEncoder().withoutPadding().encodeToString(
            "$query:${match.rank}:${match.profile.userId}".toByteArray(),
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
    )

    private data class Position(
        val rank: Int,
        val userId: UUID,
    )

    private companion object {
        const val CURSOR_PARTS = 3
        const val MAX_LIMIT = 100
        const val MAX_CURSOR_LENGTH = 512
    }
}
