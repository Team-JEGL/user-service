package com.github.teamjegl.user.profile

import org.springframework.jdbc.core.simple.JdbcClient
import org.springframework.stereotype.Service
import java.util.UUID

@Service
class ProfileSearch(
    private val jdbc: JdbcClient,
    private val cursors: ProfileSearchCursors,
) {
    fun search(
        viewer: UUID,
        query: String,
        limit: Int,
        cursor: String?,
        imageBaseUrl: String,
    ): ProfileSearchPage {
        if (!nicknamePattern.matches(query)) invalid("#/query/query")
        if (limit !in 1..MAX_LIMIT) invalid("#/query/limit")
        val position = cursor?.let { cursors.decode(it, viewer, query) }
        val matches =
            jdbc
                .sql(
                    """
                    select * from (
                        select profile.*, case when nickname = :query then 0 else 1 end as match_rank
                        from profile
                        where searchable and (nickname_visibility = 'PUBLIC' or user_id = :viewer)
                            and right(nickname, 36) <> user_id::text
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
        return ProfileSearchPage(
            page.map { it.profile.publicView(viewer, imageBaseUrl) },
            page.lastOrNull()?.takeIf { hasNext }?.let {
                cursors.encode(viewer, query, SearchPosition(it.rank, it.profile.userId))
            },
            hasNext,
        )
    }

    private data class Match(
        val profile: Profile,
        val rank: Int,
    )

    private companion object {
        const val MAX_LIMIT = 100
    }
}
