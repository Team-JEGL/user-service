package com.github.teamjegl.user.profile

import org.slf4j.LoggerFactory
import org.springframework.jdbc.core.simple.JdbcClient
import org.springframework.stereotype.Component
import org.springframework.transaction.annotation.Propagation
import org.springframework.transaction.annotation.Transactional
import tools.jackson.databind.JsonNode
import java.util.UUID

enum class DefinitionKind {
    BADGE,
    TITLE,
}

/** Exposure of a badge/title definition. Unrelated to the owner's display setting of a single award. */
enum class DefinitionVisibility {
    PUBLIC,
    HIDDEN,
}

data class DefinitionExposure(
    val visibility: DefinitionVisibility,
    val version: Long,
)

/** A validated `*.award.definition-exposure-changed.v1` event. */
data class DefinitionExposureChange(
    val eventId: UUID,
    val definitionId: UUID,
    val exposure: DefinitionExposure,
)

/** Reads the optional `definitionExposure` of a grant. An absent field is null: the stored state stays as is. */
internal fun parseGrantDefinitionExposure(
    data: JsonNode,
    invalid: (String) -> Nothing,
): DefinitionExposure? {
    val node = data.get("definitionExposure") ?: return null
    if (!node.isObject) invalid("Invalid definitionExposure")
    return parseDefinitionExposure(node, invalid)
}

/** Reads `visibility` and `version`. Only the exact value `PUBLIC` is public; any unknown string is HIDDEN. */
internal fun parseDefinitionExposure(
    node: JsonNode,
    invalid: (String) -> Nothing,
): DefinitionExposure {
    val visibility = node.path("visibility")
    if (!visibility.isString) invalid("Invalid definition visibility")
    val version = node.path("version")
    if (!version.isIntegralNumber || !version.canConvertToLong() || version.asLong() < 1L) {
        invalid("Invalid definition version")
    }
    return DefinitionExposure(
        visibility =
            DefinitionVisibility.entries.find { it.name == visibility.asString("") } ?: DefinitionVisibility.HIDDEN,
        version = version.asLong(),
    )
}

/**
 * Stores the latest exposure state per definition (D-V41-132, V18). The highest version wins, and HIDDEN wins
 * when one version arrives with both values, so the stored state does not depend on the arrival order.
 */
@Component
class DefinitionExposures(
    private val jdbc: JdbcClient,
) {
    private val logger = LoggerFactory.getLogger(javaClass)

    /**
     * Merges [exposure] into the stored state in one atomic statement; returns true when the state changed.
     * Runs only inside the caller's transaction, so the inbox record and the state commit or roll back together.
     * The row lock is held until commit and is shared by every award of the definition: call this last.
     */
    @Transactional(propagation = Propagation.MANDATORY)
    fun record(
        kind: DefinitionKind,
        definitionId: UUID,
        exposure: DefinitionExposure,
    ): Boolean {
        // Diagnostic only: a concurrent write may be missed here, but never by the statement below.
        val stored = find(kind, definitionId)
        if (stored?.version == exposure.version && stored.visibility != exposure.visibility) {
            logger.warn("Conflicting {} definition exposure received for one version; keeping the stricter one", kind)
        }
        return jdbc
            .sql(
                """
                insert into profile_definition_exposure as stored (award_kind, definition_id, visibility, version)
                values (:kind, :definitionId, :visibility, :version)
                on conflict (award_kind, definition_id) do update
                set visibility = excluded.visibility,
                    version = excluded.version,
                    updated_at = clock_timestamp()
                where excluded.version > stored.version
                    or (
                        excluded.version = stored.version
                        and excluded.visibility = 'HIDDEN'
                        and stored.visibility <> 'HIDDEN'
                    )
                """.trimIndent(),
            ).param("kind", kind.name)
            .param("definitionId", definitionId)
            .param("visibility", exposure.visibility.name)
            .param("version", exposure.version)
            .update() == 1
    }

    /** The stored state, or null when none was received. Null means unknown: treat it as HIDDEN, never as PUBLIC. */
    fun find(
        kind: DefinitionKind,
        definitionId: UUID,
    ): DefinitionExposure? =
        jdbc
            .sql(
                """
                select visibility, version
                from profile_definition_exposure
                where award_kind = :kind and definition_id = :definitionId
                """.trimIndent(),
            ).param("kind", kind.name)
            .param("definitionId", definitionId)
            .query { rs, _ ->
                DefinitionExposure(DefinitionVisibility.valueOf(rs.getString("visibility")), rs.getLong("version"))
            }.optional()
            .orElse(null)
}
