package com.github.teamjegl.user.profile

import org.springframework.jdbc.core.simple.JdbcClient
import org.springframework.stereotype.Service
import org.springframework.transaction.annotation.Isolation
import org.springframework.transaction.annotation.Transactional
import java.util.Base64
import java.util.UUID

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
                .sql(
                    """
                    select * from (
                        select profile.*, case when nickname = :query then 0 else 1 end as match_rank
                        from profile
                        where searchable and (nickname_visibility = 'PUBLIC' or user_id = :viewer)
                            and nickname like :prefix escape '!'
                    ) matches
                    where (match_rank, user_id) > (:rank, :id)
                    order by match_rank, user_id limit :size
                    """.trimIndent(),
                ).param("viewer", viewer)
                .param("query", query)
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
