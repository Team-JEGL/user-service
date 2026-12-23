package com.github.teamjegl.user.profile

import com.github.teamjegl.user.storage.ProfileImageFormat
import com.github.teamjegl.user.storage.ProfileImageId
import com.github.teamjegl.user.storage.ProfileImageStorage
import org.springframework.dao.DataAccessException
import org.springframework.http.HttpStatus
import org.springframework.jdbc.core.simple.JdbcClient
import org.springframework.stereotype.Component
import org.springframework.stereotype.Service
import org.springframework.transaction.annotation.Isolation
import org.springframework.transaction.annotation.Transactional
import software.amazon.awssdk.core.exception.SdkException
import tools.jackson.databind.JsonNode
import tools.jackson.databind.json.JsonMapper
import java.security.MessageDigest
import java.time.Instant
import java.time.OffsetDateTime
import java.time.temporal.ChronoUnit
import java.util.HexFormat
import java.util.UUID

internal data class ChannelProfileWritePayload(
    val userId: UUID,
    val channelId: UUID,
    val displayNameMode: DisplayNameOverrideMode,
    val displayName: String?,
    val displayNameChanged: Boolean,
    val avatarMode: FieldOverrideMode,
    val avatarImageId: UUID?,
    val bioMode: FieldOverrideMode,
    val bio: String?,
)

@Component
internal class ChannelProfileStore(
    private val jdbc: JdbcClient,
    private val equipmentStore: ProfileEquipmentStore,
) {
    fun loadProfile(
        userId: UUID,
        lock: String,
    ): Profile? =
        jdbc
            .sql("select * from profile where user_id = :id$lock")
            .param("id", userId)
            .query { row, _ -> row.toProfile() }
            .optional()
            .map { profile ->
                profile.copy(
                    equipment = equipmentStore.load(profile.userId),
                    badgeCount = equipmentStore.activeBadgeCount(profile.userId),
                )
            }.orElse(null)

    fun loadRecord(
        userId: UUID,
        channelId: UUID,
        lock: String,
    ): ChannelProfileRecord =
        jdbc
            .sql("select * from channel_profile where user_id = :userId and channel_id = :channelId$lock")
            .param("userId", userId)
            .param("channelId", channelId)
            .query { row, _ -> row.toChannelProfileRecord() }
            .optional()
            .orElseGet { ChannelProfileRecord(userId = userId, channelId = channelId) }

    fun currentDatabaseTime(): Instant =
        jdbc
            .sql("select clock_timestamp()")
            .query(OffsetDateTime::class.java)
            .single()
            .toInstant()

    fun upsert(payload: ChannelProfileWritePayload): ChannelProfileRecord {
        jdbc
            .sql(
                """
                insert into channel_profile(
                    user_id, channel_id, scope_kind,
                    display_name_mode, display_name, display_name_changed_at,
                    avatar_mode, avatar_image_id,
                    bio_mode, bio,
                    revision, created_at, updated_at
                )
                values (
                    :userId, :channelId, 'CHANNEL',
                    :displayNameMode, :displayName,
                    case when :displayNameChanged then clock_timestamp() else null end,
                    :avatarMode, :avatarImageId,
                    :bioMode, :bio,
                    1, clock_timestamp(), clock_timestamp()
                )
                on conflict (user_id, channel_id) do update
                set display_name_mode = excluded.display_name_mode,
                    display_name = excluded.display_name,
                    display_name_changed_at =
                        case when :displayNameChanged then clock_timestamp()
                             else channel_profile.display_name_changed_at end,
                    avatar_mode = excluded.avatar_mode,
                    avatar_image_id = excluded.avatar_image_id,
                    bio_mode = excluded.bio_mode,
                    bio = excluded.bio,
                    revision = channel_profile.revision + 1,
                    updated_at = clock_timestamp()
                """.trimIndent(),
            ).param("userId", payload.userId)
            .param("channelId", payload.channelId)
            .param("displayNameMode", payload.displayNameMode.name)
            .param("displayName", payload.displayName)
            .param("displayNameChanged", payload.displayNameChanged)
            .param("avatarMode", payload.avatarMode.name)
            .param("avatarImageId", payload.avatarImageId)
            .param("bioMode", payload.bioMode.name)
            .param("bio", payload.bio)
            .update()
        return loadRecord(payload.userId, payload.channelId, "")
    }
}

@Service
class ChannelProfiles internal constructor(
    private val store: ChannelProfileStore,
    private val outbox: ProfileOutbox,
    private val spaceAccess: SpaceAccessPort,
    private val viewerRelation: ProfileViewerRelationPort,
    private val json: JsonMapper,
) {
    @Transactional(readOnly = true, isolation = Isolation.REPEATABLE_READ)
    fun getOwn(
        userId: UUID,
        channelId: UUID,
        aiOnly: Boolean = false,
    ): ChannelProfileOwnerResponse {
        requireSpaceAccess(userId, channelId, SpaceAccessAction.CHANNEL_PROFILE_READ)
        val profile = requireProfileForRead(userId, aiOnly)
        val record = store.loadRecord(userId, channelId, "")
        return ownerSnapshotResponse(json, record, profile)
    }

    @Transactional
    fun patch(
        userId: UUID,
        channelId: UUID,
        ifMatch: String?,
        body: JsonNode,
        aiOnly: Boolean = false,
    ): ChannelProfileOwnerResponse {
        requireSpaceAccess(userId, channelId, SpaceAccessAction.CHANNEL_PROFILE_WRITE)
        val request = ChannelProfilePatch.parse(body)
        val profile = requireProfileForWrite(userId, aiOnly)
        val current = store.loadRecord(userId, channelId, " for update")
        val currentResponse = ownerSnapshotResponse(json, current, profile)
        requireMatch(ifMatch, currentResponse.etag)
        val next = current.applyPatch(request)
        if (!next.changed) return currentResponse
        if (next.displayNameChanged) checkDisplayNameCooldown(current.displayNameChangedAt)
        val saved = store.upsert(next.payload)
        outbox.updated(userId, requireNotNull(saved.updatedAt))
        return ownerSnapshotResponse(json, saved, profile)
    }

    @Transactional(readOnly = true, isolation = Isolation.REPEATABLE_READ)
    fun getResolved(
        userId: UUID,
        channelId: UUID,
        viewerId: UUID,
    ): ResolvedChannelProfileSnapshot {
        val decision = requireSpaceAccess(viewerId, channelId, SpaceAccessAction.CHANNEL_PROFILE_READ)
        requireCeilingForViewer(userId, viewerId, decision.visibilityCeiling)
        val profile = requireProfileForRead(userId, aiOnly = false)
        val record = store.loadRecord(userId, channelId, "")
        val follower = viewerRelation.followsForView(profile, viewerId)
        val body = record.toResolvedPublicBody(profile, viewerId, follower, decision.visibilityCeiling)
        return ResolvedChannelProfileSnapshot(
            etag = strongRepresentationEtag(json, body),
            body = body,
        )
    }

    @Transactional(readOnly = true, isolation = Isolation.REPEATABLE_READ)
    internal fun prepareImageWrite(
        userId: UUID,
        channelId: UUID,
        ifMatch: String?,
        aiOnly: Boolean,
    ) {
        val profile = requireProfileForWrite(userId, aiOnly, lock = "")
        val current = store.loadRecord(userId, channelId, "")
        requireMatch(ifMatch, ownerSnapshotResponse(json, current, profile).etag)
    }

    @Transactional
    internal fun commitImageOverride(
        userId: UUID,
        channelId: UUID,
        imageId: UUID,
        ifMatch: String?,
        aiOnly: Boolean,
    ): ChannelProfileOwnerResponse {
        val profile = requireProfileForWrite(userId, aiOnly)
        val current = store.loadRecord(userId, channelId, " for update")
        requireMatch(ifMatch, ownerSnapshotResponse(json, current, profile).etag)
        val saved =
            store.upsert(
                ChannelProfileWritePayload(
                    userId = userId,
                    channelId = channelId,
                    displayNameMode = current.displayNameMode,
                    displayName = current.displayName,
                    displayNameChanged = false,
                    avatarMode = FieldOverrideMode.OVERRIDE,
                    avatarImageId = imageId,
                    bioMode = current.bioMode,
                    bio = current.bio,
                ),
            )
        outbox.updated(userId, requireNotNull(saved.updatedAt))
        return ownerSnapshotResponse(json, saved, profile)
    }

    @Transactional(readOnly = true, isolation = Isolation.REPEATABLE_READ)
    internal fun resolveReadableImageId(
        userId: UUID,
        channelId: UUID,
        viewerId: UUID,
    ): UUID {
        val decision = requireSpaceAccess(viewerId, channelId, SpaceAccessAction.CHANNEL_PROFILE_READ)
        requireCeilingForViewer(userId, viewerId, decision.visibilityCeiling)
        val profile = requireProfileForRead(userId, aiOnly = false)
        val record = store.loadRecord(userId, channelId, "")
        val owner = userId == viewerId
        val follower =
            !owner && profile.visibility.image == Visibility.FOLLOWERS && viewerRelation.isFollower(userId, viewerId)
        val imageAllowed = owner || profile.visibility.image.visibleTo(owner = false, follower = follower)
        val imageId = record.resolveImageId(profile)
        if (!imageAllowed || imageId == null) {
            throw ProfileProblem(HttpStatus.NOT_FOUND, "PROFILE_IMAGE_NOT_FOUND")
        }
        return imageId
    }

    internal fun requireSpaceAccess(
        actorUserId: UUID,
        channelId: UUID,
        action: SpaceAccessAction,
    ): SpaceAccessResult {
        val decision =
            try {
                spaceAccess.decideSpaceAccess(
                    SpaceAccessRequest(
                        userId = actorUserId,
                        channelId = channelId,
                        action = action,
                    ),
                )
            } catch (_: RuntimeException) {
                SpaceAccessResult(
                    decision = SpaceAccessDecision.DENY,
                    reasonCode = SpaceAccessReasonCode.UNDETERMINED,
                    visibilityCeiling = null,
                )
            }
        if (!decision.allowed) {
            throw ProfileProblem(
                HttpStatus.FORBIDDEN,
                "CHANNEL_ACCESS_DENIED",
                mapOf("reasonCode" to decision.reasonCode.name),
            )
        }
        return decision
    }

    private fun requireProfileForRead(
        userId: UUID,
        aiOnly: Boolean,
    ): Profile {
        val profile = store.loadProfile(userId, lock = "")
        if (profile == null || (aiOnly && profile.actorKind != ActorKind.AI)) {
            throw ProfileProblem(HttpStatus.NOT_FOUND, "USER_PROFILE_NOT_FOUND")
        }
        return profile
    }

    private fun requireProfileForWrite(
        userId: UUID,
        aiOnly: Boolean,
        lock: String = " for update",
    ): Profile {
        val profile =
            store.loadProfile(userId, lock = lock)
                ?: throw ProfileProblem(HttpStatus.NOT_FOUND, "USER_PROFILE_NOT_FOUND")
        if (aiOnly && profile.actorKind != ActorKind.AI) {
            throw ProfileProblem(HttpStatus.CONFLICT, "USER_ACTOR_KIND_CONFLICT")
        }
        return profile
    }

    private fun checkDisplayNameCooldown(changedAt: Instant?) {
        val availableAt = changedAt?.plus(DISPLAY_NAME_COOLDOWN_DAYS, ChronoUnit.DAYS) ?: return
        if (store.currentDatabaseTime().isBefore(availableAt)) {
            throw ProfileProblem(
                HttpStatus.CONFLICT,
                "USER_NICKNAME_CHANGE_TOO_SOON",
                mapOf("nicknameChangeAvailableAt" to availableAt.toString()),
            )
        }
    }

    private companion object {
        const val DISPLAY_NAME_COOLDOWN_DAYS = 30L
    }
}

private fun requireCeilingForViewer(
    targetUserId: UUID,
    viewerId: UUID,
    visibilityCeiling: SpaceVisibilityCeiling?,
) {
    if (targetUserId == viewerId || ceilingAllowsNonOwner(visibilityCeiling)) return
    val reason =
        if (visibilityCeiling == null) {
            SpaceAccessReasonCode.UNDETERMINED
        } else {
            SpaceAccessReasonCode.PERMISSION_MISSING
        }
    throw ProfileProblem(
        HttpStatus.FORBIDDEN,
        "CHANNEL_ACCESS_DENIED",
        mapOf("reasonCode" to reason.name),
    )
}

private fun ownerSnapshotResponse(
    json: JsonMapper,
    record: ChannelProfileRecord,
    profile: Profile,
): ChannelProfileOwnerResponse {
    val snapshot = record.toOwnerSnapshot(profile)
    return ChannelProfileOwnerResponse(
        etag = strongRepresentationEtag(json, snapshot),
        snapshot = snapshot,
    )
}

private fun strongRepresentationEtag(
    json: JsonMapper,
    payload: Any,
): String {
    val digest = MessageDigest.getInstance("SHA-256").digest(json.writeValueAsBytes(payload))
    return "\"${HexFormat.of().formatHex(digest)}\""
}

@Service
class ChannelProfileImages(
    private val channelProfiles: ChannelProfiles,
    private val storage: ProfileImageStorage,
) {
    fun replace(
        userId: UUID,
        channelId: UUID,
        ifMatch: String?,
        bytes: ByteArray,
        aiOnly: Boolean = false,
    ): ChannelProfileOwnerResponse {
        channelProfiles.requireSpaceAccess(userId, channelId, SpaceAccessAction.CHANNEL_PROFILE_WRITE)
        val (format, length) =
            ProfileImageFormat.entries.firstNotNullOfOrNull { format ->
                format.validatedLength(bytes)?.let { format to it }
            }
                ?: throw ProfileProblem(HttpStatus.UNSUPPORTED_MEDIA_TYPE, "PROFILE_IMAGE_UNSUPPORTED_FORMAT")
        val image = if (length == bytes.size) bytes else bytes.copyOf(length)
        return withStorage {
            channelProfiles.prepareImageWrite(userId, channelId, ifMatch, aiOnly)
            val imageId = newProfileId()
            storage.upload(ProfileImageId(userId.toString(), imageId.toString()), format, image)
            channelProfiles.commitImageOverride(userId, channelId, imageId, ifMatch, aiOnly)
        }
    }

    fun read(
        userId: UUID,
        channelId: UUID,
        viewerId: UUID,
    ): ProfileImage =
        withStorage {
            val imageId = channelProfiles.resolveReadableImageId(userId, channelId, viewerId)
            val stored = storage.read(ProfileImageId(userId.toString(), imageId.toString())) ?: unavailable()
            val format = ProfileImageFormat.entries.firstOrNull { it.matches(stored.bytes) } ?: unavailable()
            if (stored.bytes.size > PROFILE_IMAGE_MAX_BYTES || stored.contentType != format.contentType) unavailable()
            ProfileImage(stored.bytes, format)
        }

    private inline fun <T> withStorage(action: () -> T): T =
        try {
            action()
        } catch (_: SdkException) {
            unavailable()
        } catch (_: DataAccessException) {
            unavailable()
        }

    private fun unavailable(): Nothing =
        throw ProfileProblem(
            HttpStatus.SERVICE_UNAVAILABLE,
            "PROFILE_IMAGE_UNAVAILABLE",
        )
}
