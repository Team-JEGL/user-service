package com.github.teamjegl.user.profile

import com.github.teamjegl.user.storage.UserServiceApplication
import org.assertj.core.api.Assertions.assertThat
import org.junit.jupiter.api.Test
import org.mockito.Mockito.`when`
import org.springframework.beans.factory.annotation.Autowired
import org.springframework.boot.test.context.SpringBootTest
import org.springframework.boot.webmvc.test.autoconfigure.AutoConfigureMockMvc
import org.springframework.http.HttpHeaders
import org.springframework.http.MediaType
import org.springframework.kafka.config.KafkaListenerEndpointRegistry
import org.springframework.security.oauth2.jwt.Jwt
import org.springframework.security.oauth2.jwt.JwtDecoder
import org.springframework.test.context.DynamicPropertyRegistry
import org.springframework.test.context.DynamicPropertySource
import org.springframework.test.context.bean.override.mockito.MockitoBean
import org.springframework.test.web.servlet.MockMvc
import org.springframework.test.web.servlet.get
import org.springframework.test.web.servlet.patch
import org.testcontainers.junit.jupiter.Container
import org.testcontainers.junit.jupiter.Testcontainers
import org.testcontainers.kafka.KafkaContainer
import org.testcontainers.postgresql.PostgreSQLContainer
import tools.jackson.databind.json.JsonMapper
import java.time.Instant
import java.util.UUID
import java.util.concurrent.CountDownLatch
import java.util.concurrent.Executors
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicBoolean
import java.util.concurrent.atomic.AtomicReference

@SpringBootTest(
    classes = [UserServiceApplication::class],
    properties = [
        "spring.security.oauth2.resourceserver.jwt.issuer-uri=https://issuer.invalid",
        "spring.security.oauth2.resourceserver.jwt.jwk-set-uri=https://issuer.invalid/jwks",
        "user.profile.initial-locale=ko-KR",
        "user.profile.initial-time-zone=Asia/Seoul",
        "user.profile.initial-level=1",
        "user.profile.dead-letter-topic=auth.account.events.test-dlt",
        "user.profile.retry-interval=PT1M",
        "user.profile.retry-attempts=2",
        "storage.profile-images.endpoint=http://127.0.0.1:9",
        "storage.profile-images.region=us-east-1",
        "storage.profile-images.bucket=test-bucket",
        "storage.profile-images.access-key=test-access",
        "storage.profile-images.secret-key=test-secret",
        "storage.profile-images.presign-ttl=PT1M",
    ],
)
@Testcontainers
@AutoConfigureMockMvc
class TitleEquipmentIntegrationTest {
    @Autowired
    private lateinit var profiles: Profiles

    @Autowired
    private lateinit var aiProfiles: AiProfiles

    @Autowired
    private lateinit var badgeOwnership: BadgeOwnership

    @Autowired
    private lateinit var titleOwnership: TitleOwnership

    @Autowired
    private lateinit var titleEventHandler: TitleAwardEventHandler

    @Autowired
    private lateinit var listenerRegistry: KafkaListenerEndpointRegistry

    @Autowired
    private lateinit var mvc: MockMvc

    @Autowired
    private lateinit var json: JsonMapper

    @MockitoBean
    private lateinit var decoder: JwtDecoder

    @Test
    fun `title Kafka listener stays stopped by default until infrastructure registers the topic`() {
        val runningTopics =
            listenerRegistry.listenerContainers.filter { it.isRunning }.flatMap { container ->
                val topics = container.containerProperties.topics
                topics?.toList().orEmpty()
            }
        assertThat(runningTopics).doesNotContain("title.award.events")
        assertThat(requireNotNull(listenerRegistry.getListenerContainer(TITLE_AWARD_LISTENER_ID)).isRunning)
            .isFalse()
    }

    @Test
    fun `title ownership read model handles early arrival and idempotent replays`() {
        val userId = newProfileId()
        val awardId = newProfileId()
        val titleId = newProfileId()
        val eventId1 = newProfileId()
        val eventId2 = newProfileId()

        val firstEvent = titleAwardEvent(eventId1, awardId, titleId, userId)
        assertThat(titleEventHandler.handle(awardId.toString(), firstEvent)).isTrue()
        assertThat(titleOwnership.countActive(userId)).isEqualTo(1)

        // Profile arrives later.
        profiles.create(newProfileId(), userId)
        val afterCreate = profiles.get(userId)

        // Exact duplicate eventId and replayed awardId with new eventId are both idempotent.
        assertThat(titleEventHandler.handle(awardId.toString(), firstEvent)).isFalse()
        assertThat(
            titleEventHandler.handle(awardId.toString(), titleAwardEvent(eventId2, awardId, titleId, userId)),
        ).isFalse()
        assertThat(titleOwnership.countActive(userId)).isEqualTo(1)
        assertThat(profiles.get(userId).etag()).isEqualTo(afterCreate.etag())
    }

    @Test
    fun `equip swap unequip and ownership checks enforce awardId and If-Match`() {
        val ownerId = newProfileId()
        val otherId = newProfileId()
        val award1 = newProfileId()
        val title1 = newProfileId()
        val award2 = newProfileId()
        val title2 = newProfileId()
        val otherAward = newProfileId()
        val otherTitle = newProfileId()
        profiles.create(newProfileId(), ownerId)
        profiles.create(newProfileId(), otherId)
        grantTitle(ownerId, award1, title1)
        grantTitle(ownerId, award2, title2)
        grantTitle(otherId, otherAward, otherTitle)

        val token = "title-owner"
        stubToken(token, ownerId.toString(), "user.profile:read user.profile:write")
        val initialEtag = requireNotNull(getEquipment(token).andReturn().response.getHeader(HttpHeaders.ETAG))

        // Equip title #1.
        val afterEquip1 =
            patchEquipment(token, initialEtag, """{"equippedTitleAwardId":"$award1"}""")
                .andExpect {
                    status { isOk() }
                    jsonPath("$.version") { value(1) }
                    jsonPath("$.equippedTitle.awardId") { value(award1.toString()) }
                    jsonPath("$.equippedTitle.titleId") { value(title1.toString()) }
                }.andReturn()
        val etag1 = requireNotNull(afterEquip1.response.getHeader(HttpHeaders.ETAG))
        assertThat(etag1).isNotEqualTo(initialEtag)

        // Re-equipping same awardId is an idempotent no-op.
        patchEquipment(token, etag1, """{"equippedTitleAwardId":"$award1"}""").andExpect {
            status { isOk() }
            header { string(HttpHeaders.ETAG, etag1) }
            jsonPath("$.version") { value(1) }
        }

        // Stale ETag fails with 412.
        patchEquipment(token, initialEtag, """{"equippedTitleAwardId":"$award2"}""").andExpect {
            status { isPreconditionFailed() }
            jsonPath("$.code") { value("PRECONDITION_FAILED") }
        }

        verifySwapAndUnequip(token, etag1, award2, title2)
        verifyRejectedTitlePatches(token, otherAward, title1)
    }

    private fun verifySwapAndUnequip(
        token: String,
        etag1: String,
        award2: UUID,
        title2: UUID,
    ) {
        // Swapping replaces the single slot.
        val etag2 =
            requireNotNull(
                patchEquipment(token, etag1, """{"equippedTitleAwardId":"$award2"}""")
                    .andExpect {
                        status { isOk() }
                        jsonPath("$.version") { value(2) }
                        jsonPath("$.equippedTitle.awardId") { value(award2.toString()) }
                        jsonPath("$.equippedTitle.titleId") { value(title2.toString()) }
                    }.andReturn()
                    .response
                    .getHeader(HttpHeaders.ETAG),
            )

        // Unequip via null clears the slot; repeating is a no-op.
        val etag3 =
            requireNotNull(
                patchEquipment(token, etag2, """{"equippedTitleAwardId":null}""")
                    .andExpect {
                        status { isOk() }
                        jsonPath("$.version") { value(3) }
                        jsonPath("$.equippedTitle") { isEmpty() }
                    }.andReturn()
                    .response
                    .getHeader(HttpHeaders.ETAG),
            )
        patchEquipment(token, etag3, """{"equippedTitleAwardId":null}""").andExpect {
            status { isOk() }
            header { string(HttpHeaders.ETAG, etag3) }
            jsonPath("$.version") { value(3) }
        }
    }

    private fun verifyRejectedTitlePatches(
        token: String,
        otherAward: UUID,
        titleId: UUID,
    ) {
        // Rejects unowned award, other user's award, raw titleId, and malformed inputs.
        for (rejected in listOf(newProfileId(), otherAward, titleId)) {
            patchEquipment(token, "*", """{"equippedTitleAwardId":"$rejected"}""").andExpect {
                status { isConflict() }
                jsonPath("$.code") { value("USER_TITLE_NOT_OWNED") }
            }
        }
        val invalidPayloads = listOf("""{"equippedTitleAwardId":"not-a-uuid"}""", """{"equippedTitleAwardId":123}""")
        for (invalidBody in invalidPayloads) {
            patchEquipment(token, "*", invalidBody).andExpect {
                status { isBadRequest() }
                jsonPath("$.code") { value("VALIDATION_FAILED") }
                jsonPath("$.errors[0].pointer") { value("/equippedTitleAwardId") }
            }
        }
    }

    @Test
    fun `combined badge and title patch is atomic and deactivation auto-unequips title`() {
        val userId = newProfileId()
        val badgeAward = newProfileId()
        val badgeId = newProfileId()
        val titleAward = newProfileId()
        val titleId = newProfileId()
        profiles.create(newProfileId(), userId)
        grantBadge(userId, badgeAward, badgeId, BadgeOwnershipVisibility.PUBLIC)
        grantTitle(userId, titleAward, titleId)
        val token = "atomic-title-user"
        stubToken(token, userId.toString(), "user.profile:read user.profile:write")

        // Failing title ownership rolls back badge change in the same PATCH.
        patchEquipment(
            token,
            "*",
            """{"badgeSlots":[{"slotIndex":0,"awardId":"$badgeAward"}],"equippedTitleAwardId":"${newProfileId()}"}""",
        ).andExpect {
            status { isConflict() }
            jsonPath("$.code") { value("USER_TITLE_NOT_OWNED") }
        }
        assertThat(profiles.getEquipment(userId).equipment.badgeSlots).isEmpty()

        // Valid combined PATCH bumps version once and equips both.
        patchEquipment(
            token,
            "*",
            """{"badgeSlots":[{"slotIndex":0,"awardId":"$badgeAward"}],"equippedTitleAwardId":"$titleAward"}""",
        ).andExpect {
            status { isOk() }
            jsonPath("$.version") { value(1) }
            jsonPath("$.badgeSlots[0].awardId") { value(badgeAward.toString()) }
            jsonPath("$.equippedTitle.awardId") { value(titleAward.toString()) }
            jsonPath("$.equippedTitle.titleId") { value(titleId.toString()) }
        }

        // Deactivating the title auto-unequips it while keeping the badge slot intact.
        assertThat(titleOwnership.deactivateAward(titleAward, TitleOwnershipStatus.REVOKED)).isTrue()
        val afterRevoke = profiles.get(userId)
        assertThat(afterRevoke.equipment.equippedTitle).isNull()
        assertThat(afterRevoke.equipment.badgeSlots).hasSize(1)
        assertThat(afterRevoke.equipment.version).isEqualTo(2)

        // Revoked title cannot be re-equipped.
        patchEquipment(token, "*", """{"equippedTitleAwardId":"$titleAward"}""").andExpect {
            status { isConflict() }
            jsonPath("$.code") { value("USER_TITLE_NOT_OWNED") }
        }
    }

    @Test
    fun `public profile card and search expose title, appearance, growth, privacy and relative imageUrl`() {
        val ownerId = newProfileId()
        val viewerId = newProfileId()
        val badgeAward = newProfileId()
        val badgeId = newProfileId()
        val titleAward = newProfileId()
        val titleId = newProfileId()
        profiles.create(newProfileId(), ownerId)
        profiles.create(newProfileId(), viewerId)
        grantBadge(ownerId, badgeAward, badgeId, BadgeOwnershipVisibility.PUBLIC)
        grantTitle(ownerId, titleAward, titleId)

        val ownerToken = "card-owner"
        val viewerToken = "card-viewer"
        stubToken(
            ownerToken,
            ownerId.toString(),
            "user.profile:read user.profile:write user.profile.public:read user.privacy:read user.privacy:write",
        )
        stubToken(viewerToken, viewerId.toString(), "user.profile.public:read")

        profiles.patch(ownerId, null, json.readTree("""{"nickname":"TitleCardUser","bio":"hello"}"""))
        profiles.setImage(ownerId, newProfileId())

        // Equip title only: U-01 keeps themeSource = DEFAULT while title drives titleStyle*.
        patchEquipment(ownerToken, "*", """{"equippedTitleAwardId":"$titleAward"}""").andExpect { status { isOk() } }
        mvc.get("$PROFILE_COLLECTION/$ownerId") { header(HttpHeaders.AUTHORIZATION, "Bearer $viewerToken") }.andExpect {
            status { isOk() }
            jsonPath("$.actorKind") { value("HUMAN") }
            jsonPath("$.imageUrl") { value("/api/v1/profiles/$ownerId/image") }
            jsonPath("$.growth.level") { value(1) }
            jsonPath("$.growth.totalExperience") { value(0) }
            jsonPath("$.equipment.equippedTitle.awardId") { value(titleAward.toString()) }
            jsonPath("$.equipment.equippedTitle.titleId") { value(titleId.toString()) }
            jsonPath("$.appearance.themeSource") { value("DEFAULT") }
            jsonPath("$.appearance.themeBadgeAwardId") { isEmpty() }
            jsonPath("$.appearance.titleStyleAwardId") { value(titleAward.toString()) }
            jsonPath("$.appearance.titleStyleTitleId") { value(titleId.toString()) }
        }

        // Equip public badge alongside title: both card lookup and search reflect badge theme + title style.
        patchEquipment(
            ownerToken,
            "*",
            """{"badgeSlots":[{"slotIndex":0,"awardId":"$badgeAward"}]}""",
        ).andExpect { status { isOk() } }
        mvc
            .get(PROFILE_COLLECTION) {
                header(HttpHeaders.AUTHORIZATION, "Bearer $viewerToken")
                param("query", "TitleCardUser")
            }.andExpect {
                status { isOk() }
                jsonPath("$.items[0].userId") { value(ownerId.toString()) }
                jsonPath("$.items[0].imageUrl") { value("/api/v1/profiles/$ownerId/image") }
                jsonPath("$.items[0].representativeBadgeId") { value(badgeId.toString()) }
                jsonPath("$.items[0].equipment.equippedTitle.awardId") { value(titleAward.toString()) }
                jsonPath("$.items[0].appearance.themeSource") { value("REPRESENTATIVE_BADGE") }
                jsonPath("$.items[0].appearance.themeBadgeAwardId") { value(badgeAward.toString()) }
                jsonPath("$.items[0].appearance.titleStyleTitleId") { value(titleId.toString()) }
            }

        verifyRepresentativeBadgePrivacy(
            CardPrivacyFixture(ownerId, ownerToken, viewerToken, badgeAward, badgeId, titleAward),
        )
    }

    private data class CardPrivacyFixture(
        val ownerId: UUID,
        val ownerToken: String,
        val viewerToken: String,
        val badgeAward: UUID,
        val badgeId: UUID,
        val titleAward: UUID,
    )

    private fun verifyRepresentativeBadgePrivacy(fixture: CardPrivacyFixture) {
        // U-04: setting representativeBadge = PRIVATE & level = PRIVATE hides them for viewer, keeps them for owner.
        mvc
            .patch(MY_PRIVACY) {
                header(HttpHeaders.AUTHORIZATION, "Bearer ${fixture.ownerToken}")
                contentType = MediaType.valueOf("application/merge-patch+json")
                content = """{"fields":{"representativeBadge":"PRIVATE","level":"PRIVATE"}}"""
            }.andExpect {
                status { isOk() }
                jsonPath("$.fields.representativeBadge") { value("PRIVATE") }
                jsonPath("$.fields.level") { value("PRIVATE") }
            }
        val beforePrivateBadgeMutation =
            mvc
                .get("$PROFILE_COLLECTION/${fixture.ownerId}") {
                    header(HttpHeaders.AUTHORIZATION, "Bearer ${fixture.viewerToken}")
                }.andExpect {
                    status { isOk() }
                    jsonPath("$.level") { doesNotHaveJsonPath() }
                    jsonPath("$.growth") { doesNotHaveJsonPath() }
                    jsonPath("$.representativeBadgeId") { doesNotHaveJsonPath() }
                    jsonPath("$.equipment.version") { doesNotHaveJsonPath() }
                    jsonPath("$.equipment.badgeSlots") { isEmpty() }
                    jsonPath("$.equipment.equippedTitle.awardId") { value(fixture.titleAward.toString()) }
                    jsonPath("$.appearance.themeSource") { value("DEFAULT") }
                    jsonPath("$.appearance.themeBadgeAwardId") { isEmpty() }
                    jsonPath("$.appearance.titleStyleAwardId") { value(fixture.titleAward.toString()) }
                }.andReturn()
                .response
                .contentAsString
        val searchBefore =
            mvc
                .get(PROFILE_COLLECTION) {
                    header(HttpHeaders.AUTHORIZATION, "Bearer ${fixture.viewerToken}")
                    param("query", "TitleCardUser")
                }.andExpect {
                    status { isOk() }
                    jsonPath("$.items[0].equipment.version") { doesNotHaveJsonPath() }
                }.andReturn()
                .response
                .contentAsString

        assertPrivateBadgeMutationInvisible(fixture, beforePrivateBadgeMutation, searchBefore)

        mvc
            .get("$PROFILE_COLLECTION/${fixture.ownerId}") {
                header(HttpHeaders.AUTHORIZATION, "Bearer ${fixture.ownerToken}")
            }.andExpect {
                status { isOk() }
                jsonPath("$.growth.level") { value(1) }
                jsonPath("$.representativeBadgeId") { value(fixture.badgeId.toString()) }
                jsonPath("$.equipment.version") { doesNotHaveJsonPath() }
                jsonPath("$.equipment.badgeSlots[0].awardId") { value(fixture.badgeAward.toString()) }
                jsonPath("$.appearance.themeSource") { value("REPRESENTATIVE_BADGE") }
            }
    }

    private fun assertPrivateBadgeMutationInvisible(
        fixture: CardPrivacyFixture,
        cardBefore: String,
        searchBefore: String,
    ) {
        // Mutating a PRIVATE badge must not change any visible field (including equipment) for other viewers.
        patchEquipment(fixture.ownerToken, "*", """{"badgeSlots":[]}""").andExpect { status { isOk() } }
        patchEquipment(
            fixture.ownerToken,
            "*",
            """{"badgeSlots":[{"slotIndex":0,"awardId":"${fixture.badgeAward}"}]}""",
        ).andExpect { status { isOk() } }
        val cardAfter =
            mvc
                .get("$PROFILE_COLLECTION/${fixture.ownerId}") {
                    header(HttpHeaders.AUTHORIZATION, "Bearer ${fixture.viewerToken}")
                }.andExpect { status { isOk() } }
                .andReturn()
                .response
                .contentAsString
        val searchAfter =
            mvc
                .get(PROFILE_COLLECTION) {
                    header(HttpHeaders.AUTHORIZATION, "Bearer ${fixture.viewerToken}")
                    param("query", "TitleCardUser")
                }.andExpect { status { isOk() } }
                .andReturn()
                .response
                .contentAsString
        assertThat(cardAfter).isEqualTo(cardBefore)
        assertThat(searchAfter).isEqualTo(searchBefore)
    }

    @Test
    fun `ai profile uses the exact same title equip and public card contract`() {
        val aiUserId = newProfileId()
        val viewerId = newProfileId()
        val titleAward = newProfileId()
        val titleId = newProfileId()
        aiProfiles.upsert(
            aiUserId,
            AiProfileUpsertCommand(
                approvedConfigVersion = 1L,
                nickname = "AiTitleActor",
                bio = null,
                preferences = Preferences("ko-KR", "Asia/Seoul", AppearanceMode.SYSTEM),
                searchable = true,
            ),
        )
        grantTitle(aiUserId, titleAward, titleId)

        val aiToken = "ai-title-actor"
        val viewerToken = "ai-card-viewer"
        stubToken(aiToken, aiUserId.toString(), "user.profile:read user.profile:write")
        stubToken(viewerToken, viewerId.toString(), "user.profile.public:read")

        patchEquipment(aiToken, "*", """{"equippedTitleAwardId":"$titleAward"}""").andExpect {
            status { isOk() }
            jsonPath("$.equippedTitle.awardId") { value(titleAward.toString()) }
        }
        mvc
            .get("$PROFILE_COLLECTION/$aiUserId") {
                header(HttpHeaders.AUTHORIZATION, "Bearer $viewerToken")
            }.andExpect {
                status { isOk() }
                jsonPath("$.actorKind") { value("AI") }
                jsonPath("$.equipment.equippedTitle.awardId") { value(titleAward.toString()) }
                jsonPath("$.equipment.equippedTitle.titleId") { value(titleId.toString()) }
                jsonPath("$.appearance.themeSource") { value("DEFAULT") }
                jsonPath("$.appearance.titleStyleAwardId") { value(titleAward.toString()) }
            }
    }

    @Test
    fun `concurrent title equipment GET and PATCH keep ETag and body snapshot consistent`() {
        val userId = newProfileId()
        val award1 = newProfileId()
        val award2 = newProfileId()
        val title1 = newProfileId()
        val title2 = newProfileId()
        profiles.create(newProfileId(), userId)
        grantTitle(userId, award1, title1)
        grantTitle(userId, award2, title2)
        val token = "concurrent-title-user"
        stubToken(token, userId.toString(), "user.profile:read user.profile:write")

        val initialRevision = profiles.getEquipment(userId).revision
        val done = AtomicBoolean(false)
        val started = CountDownLatch(1)
        val mismatch = AtomicReference<Throwable?>(null)
        val pool = Executors.newSingleThreadExecutor()
        try {
            val writer =
                pool.submit {
                    started.countDown()
                    try {
                        repeat(CONCURRENT_TITLE_PATCHES) { step ->
                            val award = if (step % 2 == 0) award1 else award2
                            patchEquipment(token, "*", """{"equippedTitleAwardId":"$award"}""")
                                .andExpect { status { isOk() } }
                        }
                    } finally {
                        done.set(true)
                    }
                }
            assertThat(started.await(5, TimeUnit.SECONDS)).isTrue()
            val check = TitleSnapshotCheck(token, userId, initialRevision, award1, award2)
            var observations = 0
            while (!done.get() || observations < 5) {
                verifyTitleSnapshotConsistency(check, mismatch)
                observations++
                if (mismatch.get() != null) break
            }
            writer.get(30, TimeUnit.SECONDS)
        } finally {
            pool.shutdownNow()
        }
        assertThat(mismatch.get()).isNull()
        assertThat(profiles.getEquipment(userId).equipment.version).isEqualTo(CONCURRENT_TITLE_PATCHES.toLong())
    }

    private data class TitleSnapshotCheck(
        val token: String,
        val userId: UUID,
        val initialRevision: Long,
        val award1: UUID,
        val award2: UUID,
    )

    private fun verifyTitleSnapshotConsistency(
        check: TitleSnapshotCheck,
        mismatch: AtomicReference<Throwable?>,
    ) {
        val result = getEquipment(check.token).andExpect { status { isOk() } }.andReturn()
        val etag = requireNotNull(result.response.getHeader(HttpHeaders.ETAG))
        val revision = etag.removeSurrounding("\"").removePrefix("${check.userId}-").toLong()
        val body = json.readTree(result.response.contentAsByteArray)
        val version = body.path("version").asLong()
        val expectedVersion = revision - check.initialRevision
        val titleNode = body.path("equippedTitle")
        val actualAward =
            if (titleNode.isNull || titleNode.isMissingNode) null else titleNode.path("awardId").asString()
        val expectedAward =
            when {
                version == 0L -> null
                version % 2L == 1L -> check.award1.toString()
                else -> check.award2.toString()
            }
        if (version != expectedVersion || actualAward != expectedAward) {
            mismatch.compareAndSet(
                null,
                AssertionError(
                    "Snapshot mismatch: etag=$etag expectedVersion=$expectedVersion " +
                        "version=$version actualAward=$actualAward expectedAward=$expectedAward",
                ),
            )
        }
    }

    @Test
    fun `legacy equipment follows latest exposure without resurrecting revoked items`() {
        val owner = newProfileId()
        val viewer = newProfileId()
        val definition = newProfileId()
        val badge = newProfileId()
        val title = newProfileId()
        profiles.create(newProfileId(), owner)
        grantBadge(owner, badge, definition, BadgeOwnershipVisibility.PUBLIC, null)
        grantTitle(owner, title, definition, null)
        stubToken("legacy-owner", owner.toString(), "user.profile:read user.profile:write")
        stubToken("legacy-viewer", viewer.toString(), "user.profile.public:read")
        patchEquipment(
            "legacy-owner",
            "*",
            """{"badgeSlots":[{"slotIndex":0,"awardId":"$badge"}],"equippedTitleAwardId":"$title"}""",
        ).andExpect { status { isOk() } }

        fun detail() =
            mvc
                .get("$PROFILE_COLLECTION/$owner") {
                    header(HttpHeaders.AUTHORIZATION, "Bearer legacy-viewer")
                }.andExpect { status { isOk() } }
                .andReturn()
                .response.contentAsString

        val legacy = detail()
        assertThat(legacy).doesNotContain("$definition", "$badge", "$title", "definitionPublic")
        assertThat(json.readTree(legacy).at("/equipment/maskedItems"))
            .isEqualTo(json.readTree("""{"badge":true,"title":true}"""))
        assertThat(
            profiles
                .get(owner)
                .equipment.equippedTitle
                ?.awardId,
        ).isEqualTo(title)
        assertThat(profiles.get(owner).representativeBadgeId).isEqualTo(definition)

        fun change(
            visibility: DefinitionVisibility,
            version: Long,
        ) = DefinitionExposureChange(newProfileId(), definition, DefinitionExposure(visibility, version))

        badgeOwnership.recordDefinitionExposure(change(DefinitionVisibility.PUBLIC, 2))
        assertThat(detail()).contains("$badge").doesNotContain("$title")
        badgeOwnership.recordDefinitionExposure(change(DefinitionVisibility.HIDDEN, 4))
        badgeOwnership.recordDefinitionExposure(change(DefinitionVisibility.PUBLIC, 3))
        assertThat(detail()).isEqualTo(legacy)
        titleOwnership.deactivateAward(title, TitleOwnershipStatus.REVOKED)
        titleOwnership.recordDefinitionExposure(change(DefinitionVisibility.PUBLIC, 5))
        assertThat(json.readTree(detail()).at("/equipment/maskedItems"))
            .isEqualTo(json.readTree("""{"badge":true,"title":false}"""))
        badgeOwnership.deactivateAward(badge, BadgeOwnershipStatus.REVOKED)
        assertThat(detail()).doesNotContain("maskedItems", "$definition", "$badge", "$title")
    }

    private fun grantBadge(
        userId: UUID,
        awardId: UUID,
        badgeId: UUID,
        visibility: BadgeOwnershipVisibility,
        exposure: DefinitionExposure? = DefinitionExposure(DefinitionVisibility.PUBLIC, 1),
    ) {
        badgeOwnership.recordGrant(
            BadgeAwardGrant(
                eventId = newProfileId(),
                awardId = awardId,
                badgeId = badgeId,
                userId = userId,
                tier = null,
                visibility = visibility,
                awardSequence = 1L,
                sourceType = "ADMIN_GRANT",
                sourceId = newProfileId(),
                definitionExposure = exposure,
                grantedAt = Instant.parse("2026-12-14T08:00:00Z"),
            ),
        )
    }

    private fun grantTitle(
        userId: UUID,
        awardId: UUID,
        titleId: UUID,
        exposure: DefinitionExposure? = DefinitionExposure(DefinitionVisibility.PUBLIC, 1),
    ) {
        titleOwnership.recordGrant(
            TitleAwardGrant(
                eventId = newProfileId(),
                awardId = awardId,
                titleId = titleId,
                userId = userId,
                version = 1L,
                definitionExposure = exposure,
                grantedAt = Instant.parse("2026-12-14T08:00:00Z"),
            ),
        )
    }

    private fun getEquipment(token: String) =
        mvc.get(MY_EQUIPMENT) {
            header(HttpHeaders.AUTHORIZATION, "Bearer $token")
        }

    private fun patchEquipment(
        token: String,
        ifMatch: String?,
        body: String,
    ) = mvc.patch(MY_EQUIPMENT) {
        header(HttpHeaders.AUTHORIZATION, "Bearer $token")
        ifMatch?.let { header(HttpHeaders.IF_MATCH, it) }
        contentType = MediaType.valueOf("application/merge-patch+json")
        content = body
    }

    private fun stubToken(
        token: String,
        subject: String,
        scope: String,
    ) {
        val now = Instant.now()
        `when`(decoder.decode(token)).thenReturn(
            Jwt(
                token,
                now,
                now.plusSeconds(300),
                mapOf("alg" to "RS256", "kid" to "test-key"),
                mapOf("sub" to subject, "aud" to listOf("user-service"), "scope" to scope),
            ),
        )
    }

    companion object {
        private const val CONCURRENT_TITLE_PATCHES = 12

        @Container
        @JvmStatic
        val postgres = PostgreSQLContainer("postgres:17-alpine")

        @Container
        @JvmStatic
        val broker = KafkaContainer("apache/kafka:3.9.2")

        @DynamicPropertySource
        @JvmStatic
        fun properties(registry: DynamicPropertyRegistry) {
            registry.add("spring.datasource.url", postgres::getJdbcUrl)
            registry.add("spring.datasource.username", postgres::getUsername)
            registry.add("spring.datasource.password", postgres::getPassword)
            registry.add("spring.kafka.bootstrap-servers", broker::getBootstrapServers)
        }
    }
}

private fun titleAwardEvent(
    eventId: UUID,
    awardId: UUID,
    titleId: UUID,
    userId: UUID,
): String =
    """
    {
      "specversion":"1.0",
      "id":"$eventId",
      "source":"/reward-service",
      "type":"title.award.granted.v1",
      "subject":"title-award/$awardId",
      "time":"2026-12-14T08:00:00Z",
      "datacontenttype":"application/json",
      "dataschema":"urn:team-jegl:contracts:reward-service:event:title.award.granted.v1",
      "partitionkey":"$awardId",
      "data":{
        "awardId":"$awardId",
        "titleId":"$titleId",
        "userId":"$userId",
        "version":1,
        "grantedAt":"2026-12-14T08:00:00Z"
      }
    }
    """.trimIndent()
