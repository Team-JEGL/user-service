# user-service

Phase 05 사용자 프로필 서비스. Kotlin, Java 25, Spring Boot 4 기반이다.

## 릴리스

- main에 있는 커밋에 `vX.Y.Z` 태그를 push하면 `release.yml`이 기존 CI를 다시 실행하고, 통과한 실행 JAR을 GitHub Release에 올립니다. 형식이 다르거나 main에 없는 커밋의 태그, 이미 릴리스(초안 포함)가 있는 태그는 실패하며 덮어쓰지 않습니다.
- 게시 job은 초안을 만들기 직전, 공개 직전, 공개 직후에 원격 태그가 빌드한 커밋을 가리키는지 확인하고 다르면 실패합니다. 공개 전에 실패하면 초안이 남으므로 사람이 확인해 지웁니다. 공개 후 확인이 실패하면 먼저 실제 릴리스 상태(공개 여부, 태그가 가리키는 커밋, 파일)를 확인합니다. 파일 잠금(Immutable Releases)을 켠 뒤에는 릴리스를 지워도 같은 태그 이름을 다시 쓸 수 없으므로 새 버전으로 복구합니다. 확인과 게시 사이의 짧은 틈은 코드로 막을 수 없으며, 저장소의 태그 보호 규칙(태그 수정·삭제 금지)으로 막습니다. 이 규칙은 별도로 설정해야 합니다.
- 올리는 파일은 `user-service.jar`, `user-service.jar.sha256`, 버전·커밋 SHA·SHA-256을 기록한 `user-service.release.json`입니다. 받은 디렉터리에서 `sha256sum --check --strict user-service.jar.sha256`으로 확인합니다.
- PR의 CI는 같은 파일을 만들어 검사하고 workflow artifact `release-user-service`로 3일간 보관합니다. 릴리스는 만들지 않습니다.
- 저장소와 릴리스는 공개입니다. `scripts/release-package.sh`는 JAR의 리소스가 커밋된 `src/main/resources`와 다르거나 예상하지 않은 파일이 있으면 실패합니다.

## 프로필

`auth.account.events`의 `auth.account.activated.v1` 이벤트로
프로필을 생성한다. PostgreSQL 트랜잭션 안에서 이벤트 ID를 inbox에 기록하고 사용자
ID로 프로필을 한 번만 생성한다. 생산자가 사용하는 Kafka 키와 본문을 검증한다.

`GET /api/v1/profiles/me`와 `PATCH /api/v1/profiles/me`는 각각
`user.profile:read`, `user.profile:write`를 요구한다. PATCH는
`application/merge-patch+json`과 선택적 `If-Match`를 받는다. 대표 배지 장착은
`badge.award.events`의 `badge.award.granted.v1`(`source=/badge-service`, `partitionkey=awardId`)
소유권 Read Model로 검증하며, 1슬롯 정규화 API(`GET`/`PATCH /api/v1/profiles/me/equipment`,
`awardId` 참조)와 기존 `PATCH /api/v1/profiles/me`의 `representativeBadgeId` 호환 경로를 함께 제공한다.
`representativeBadgeId` 호환 경로는 사용자의 활성 `awardId`를 우선 수락하며, 일치하는 `awardId`가 없으면
해당 `badgeId`의 활성 지급 중 최신 건(`award_sequence DESC, granted_at DESC, award_id DESC`)으로 해석해
0번 슬롯에 장착한다. 응답의 `representativeBadgeId`는 0번 슬롯의 `badgeId`를, `equipment.badgeSlots[0]`은
`awardId`와 `badgeId`를 함께 반환한다. 소유하지 않은 배지 장착은 `409 USER_REPRESENTATIVE_BADGE_NOT_OWNED`,
2번째 슬롯 요청은 `409 USER_BADGE_SLOT_LIMIT_EXCEEDED`를 반환한다. 칭호 장착 역시 P1-03과 동일한
로컬 소유권 Read Model(`profile_title_inbox`, `profile_title_ownership`)로 검증하며,
`PATCH /api/v1/profiles/me/equipment`의 `equippedTitleAwardId`(활성 `awardId` 또는 해제 시 `null`)로
1슬롯 장착·해제를 지원한다. 소유하지 않았거나 비활성인 칭호 `awardId`(또는 원시 `titleId`) 요청은
`409 USER_TITLE_NOT_OWNED`를 반환한다. 공통 봉투 및 `title.award.events` 토픽 등록 전까지 칭호
Kafka 릴레이·리스너는 활성화하지 않는다. 공개 프로필 카드(`GET /api/v1/profiles/{userId}`,
`GET /api/v1/profiles`)는 `actorKind`, `actorTags`, `growth`, `equipment`(장착 칭호 포함), `appearance`(U-01 역할
분리: 테마는 공개된 대표 배지 단독, 칭호는 닉네임 하단 텍스트 스타일 참조만 담당) 및 통일된 상대 경로
`imageUrl`을 반환하며, `GET`/`PATCH /api/v1/profiles/me/privacy`의 `fields.representativeBadge`(기본
`PUBLIC`)로 대표 배지 공개 범위를 제어한다. `FOLLOWERS` 공개 범위는 아래
[FOLLOWERS 공개 범위](#followers-공개-범위)를 따른다. AI 유저(`actorKind=AI`)도 동일한 계약을
공유하며, 신 캐릭터 AI는 `actorKind=AI`를 유지한 채 보조 태그 `actorTags: ["GOD"]`를 가질 수 있다(Duet-D03).
[장착·공개 카드 OpenAPI 명세](docs/profile-equipment-and-card.openapi.yaml). 토큰 즉시 폐기 검증 전에는
이미 발급된 토큰에 만료 시각까지 접근 권한이 남을 수 있다.

내 설정은 GET 응답의 `preferences.locale`, `preferences.timeZone`,
`preferences.appearanceMode`(`LIGHT`|`DARK`|`SYSTEM`, 기본 `SYSTEM`)에서 조회한다.
예를 들어 `{"preferences":{"locale":"en-US"}}`를 PATCH하면 언어만 바뀐다.
시간대는 IANA ID를 사용하며, 세 설정 모두 null을 허용하지 않는다. `actorKind`(`HUMAN`|`AI`, 기본 `HUMAN`)와
보조 태그 `actorTags`(허용 값 `GOD`, 기본 `[]`, `HUMAN`은 항상 `[]`, Duet-D03)는 서버 전용 속성이며
`actorKind`는 생성 후 변경할 수 없고(DB 트리거 불변식), 둘 다 일반 사용자 PATCH로 변경할 수 없다.

## 내부 AI 프로필 경로 (P1-07a, D-V41-42)

AI 계정은 `auth.account.activated.v1` 소비자로 생성하지 않으며(`activationReason=AI_PROVISIONED`는
DLT로 격리), `svc-ai-agent` 전용 보안 체인(`@Order(1)`, `/api/v1/internal/ai-profiles/**`)으로
동기 프로비저닝·갱신·준비 상태 조회를 수행한다. [내부 AI 프로필 OpenAPI 명세](docs/ai-internal-profiles.openapi.yaml).

- 인증·인가: `client_credentials` RS256 JWT(`aud: user-service`, 필수 `kid`·`exp`·원본 `iat`·`jti`,
  `scope: user.ai-profile:write`, `sub == client_id == svc-ai-agent`, 사용자 전용 클레임
  `roles`/`sid`/`auth_time`/`amr`/`acr` 금지). 사용자 토큰이나 다른 서비스 클라이언트는
  `AUTH_INTERFACE §4.2` 순서에 따라 `403 AUTH_INSUFFICIENT_SCOPE` 또는 `403 AUTH_FORBIDDEN`으로
  거부되며, `svc-ai-agent` 토큰은 일반 `/api/v1/profiles/**` 경로에서 `401`로 거부된다.
- `PUT /api/v1/internal/ai-profiles/{userId}`: `approvedConfigVersion`(>= 1) 기반 멱등 동기
  프로비저닝(`201 Created`) 및 갱신(`200 OK`). 동일 버전·동일 상태 재요청은 revision·outbox 증가
  없이 `200 OK`, 동일 버전·상이 상태는 `409 USER_AI_CONFIG_VERSION_CONFLICT`, 하위 버전은
  `409 USER_AI_CONFIG_VERSION_STALE`, 기존 `HUMAN` 프로필 대상은 `409 USER_ACTOR_KIND_CONFLICT`를
  반환한다. 상위 `approvedConfigVersion` 갱신은 일반 사용자 30일 닉네임 쿨다운을 적용하지 않으며
  `Q-05` 닉네임 형식 검증과 `user.profile.{created,updated}.v1`(T-E 비개인정보) 발행을 그대로 공유한다.
  선택 필드 `actorTags`(기본 `[]`, 허용 값 `["GOD"]`, 중복·미허용 값 거부)로 신 캐릭터 보조 태그를
  설정·갱신하며, `actorKind=AI`는 유지된다(Duet-D03). 동일 `approvedConfigVersion`에서 `actorTags`가
  다르면 `409 USER_AI_CONFIG_VERSION_CONFLICT`를 반환한다.
- `GET /api/v1/internal/ai-profiles/{userId}`: AI 프로필 준비 상태(`ready: true`)를 조회한다.
  미프로비저닝 상태이거나 `HUMAN` 프로필이면 `404 USER_PROFILE_NOT_FOUND`를 반환한다.

## 채널별 프로필 오버라이드 (P1-08 part A, D-V41-35)

사용자·채널 단위(`scopeKind=CHANNEL`; `CREW`/`TEAM`은 `C1-P01` 확정 전 제외)로
`displayName`, `avatar`, `bio` 오버라이드와 해석 조회를 제공한다. AI 유저(`actorKind=AI`)도
일반 사용자와 동일한 오버라이드·해석·쿨다운·이미지·공개 조회 계약을 공유하며, `retentionPolicyKey`는
`C1-P02` 결정 대기용 nullable 예약 필드로 유지된다. [채널별 프로필 OpenAPI 명세](docs/channel-profiles.openapi.yaml).

- 일반 사용자 본인 관리:
  `GET`/`PATCH /api/v1/profiles/me/channels/{channelId}`(`user.profile:read` / `user.profile:write`,
  `application/merge-patch+json`), `PUT /api/v1/profiles/me/channels/{channelId}/image`
  (`user.profile:write`, 원본 바이트 최대 5 MiB JPEG/PNG/WebP).
- 해석 프로필 및 아바타 조회(일반·AI 대상 공통):
  `GET /api/v1/profiles/{userId}/channels/{channelId}`(`user.profile.public:read`, 가시 JSON 표현
  기반 강 `ETag`로 비공개 변경·행 존재 노출 차단), `GET /api/v1/profiles/{userId}/channels/{channelId}/image`
  (`user.profile:read`, `Cache-Control: no-store`, `X-Content-Type-Options: nosniff`, `ETag` 미포함).
- 내부 AI 채널 프로필 관리(`svc-ai-agent`, `scope: user.ai-profile:write`):
  `GET`/`PATCH /api/v1/internal/ai-profiles/{userId}/channels/{channelId}`,
  `PUT /api/v1/internal/ai-profiles/{userId}/channels/{channelId}/image`.
  대상 `userId`가 `HUMAN` 프로필이면 조회는 `404 USER_PROFILE_NOT_FOUND`, 쓰기는
  `409 USER_ACTOR_KIND_CONFLICT`를 반환한다.
- 오버라이드 해석과 제약:
  `displayName`은 `INHERIT`/`OVERRIDE`만 허용하며(`Q-05` 패턴 및 채널별 30일 쿨다운, 위반 시
  `409 USER_NICKNAME_CHANGE_TOO_SOON`), `bio`는 `INHERIT`/`OVERRIDE`(최대 1000 코드포인트,
  NUL 금지)/`CLEAR`, `avatar`는 PATCH로 `INHERIT`/`CLEAR` 및 이미지 `PUT`으로 `OVERRIDE`를
  설정한다. `CLEAR`는 기본 프로필로 폴백하지 않고 `null`로 해석된다. 모든 응답은
  `Cache-Control: no-store`를 반환하며 JSON·이미지 업로드 응답은 전체 스냅샷 표현 기반 강 `ETag`를
  반환한다. 쓰기는 선택적 `If-Match`(`412 PRECONDITION_FAILED`)와 트랜잭션 내
  `user.profile.updated.v1` outbox 기록을 적용한다.
- Fail-closed 접근 제어 및 설정 플래그(`SpaceAccessPort`):
  `community-service` 연동(P1-08 part B) 전까지 멤버십·공개 범위 상한(`visibilityCeiling`) 검증은
  `SpaceAccessPort.decideSpaceAccess` 뒤에 배치되며, 프로바이더 선택은 빈 등록 순서와 무관하다.
  기본값인 `user.channel-profile.space-access.provider=fail-closed`(미설정 시 기본 적용)는
  `CommunitySpaceAccessClient` 빈이 등록되어 있더라도 항상 `FailClosedSpaceAccessPort`를 사용해
  모든 채널 읽기·쓰기를 `403 CHANNEL_ACCESS_DENIED`(`reasonCode: UNDETERMINED`)로 거부한다.
  `user.channel-profile.space-access.provider=community-service`로 전환해도 구체
  `CommunitySpaceAccessClient` 빈이 아직 없으면 `UnwiredCommunitySpaceAccessPort`가 동일하게
  fail-closed를 유지하며, 비소유자 해석 조회·이미지 조회에서 `visibilityCeiling`이 `null` 또는
  `PRIVATE`인 경우에는 프로필 존재 여부 조회 전에 `403 CHANNEL_ACCESS_DENIED`로 fail-closed 차단한다.

임시 닉네임은 데이터베이스에서 무작위로 생성한다. 초기 레벨 설정은 보상 서비스 정책과 일치시켜야 한다.

| 환경 변수 | 설명 |
| --- | --- |
| `SPRING_DATASOURCE_URL`, `SPRING_DATASOURCE_USERNAME`, `SPRING_DATASOURCE_PASSWORD` | user-service PostgreSQL 연결 |
| `SPRING_KAFKA_BOOTSTRAP_SERVERS` | Kafka 연결 주소 |
| `SPRING_SECURITY_OAUTH2_RESOURCESERVER_JWT_ISSUER_URI` | auth-service 토큰의 issuer |
| `SPRING_SECURITY_OAUTH2_RESOURCESERVER_JWT_JWK_SET_URI` | auth-service JWKS 주소 |
| `USER_PROFILE_INITIAL_LOCALE`, `USER_PROFILE_INITIAL_TIME_ZONE` | 초기 언어 태그와 IANA 시간대 |
| `USER_PROFILE_INITIAL_LEVEL` | 승인된 초기 레벨 |
| `USER_PROFILE_DEAD_LETTER_TOPIC` | 복구 불가 메시지의 별도 Kafka 토픽 |
| `USER_PROFILE_RETRY_INTERVAL`, `USER_PROFILE_RETRY_ATTEMPTS` | 재시도 간격과 횟수 |

## FOLLOWERS 공개 범위

`FOLLOWERS` 항목은 본인과 현재 팔로워에게만 보인다(D-V41-91, 이슈 #8). 팔로워 여부는 social-service
내부 관계 일괄 조회(`POST /api/v1/internal/relationships/lookup`)로 매 요청 확인한다. 호출은 `svc-user`
서비스 토큰(`client_credentials` + `private_key_jwt`, scope `social.relationship.internal:read`,
`aud=social-service`)을 쓰고, 토큰은 만료 전까지 캐시하며 401을 받으면 버린다.

- 팔로워: 열람자→소유자 팔로우가 `ACTIVE`이고 어느 방향으로도 차단이 없을 때만 인정한다.
- fail-closed: 타임아웃, 연결 실패, 토큰 발급 실패, 200 외 상태(401·403·429·5xx), JSON이 아닌 응답,
  응답 크기 상한(64 KiB) 초과, 요청과 다른 항목 목록(누락·초과·순서 위반), 필수 필드 누락·타입 오류, 그 밖의
  예상하지 못한 예외는 모두 확인 실패로 보고 `FOLLOWERS` 항목을 숨긴다(500으로 새지 않는다). `PUBLIC` 항목은
  그대로 보인다. 전체 호출(토큰 발급 포함)은 설정한 시간 안에 끝난다. 후보가 100명을 넘어 나눠 부를 때는 묶음마다
  따로 판정한다. 실패한 묶음의 후보만 확인 실패로 보고 나머지 묶음은 계속 부른다.
- 전방 호환: social 응답의 최상위나 항목에 모르는 필드가 추가돼도 무시한다. 항목 수·순서·`authorId`는
  요청과 정확히 일치해야 한다.
- 설정이 비어 있으면(`USER_SOCIAL_BASE_URL`, `USER_SOCIAL_TOKEN_URL`, `USER_SOCIAL_CLIENT_KEY`) 기동 시
  경고를 남기고 모든 관계를 확인 실패로 본다. 그래서 `FOLLOWERS` 항목은 모두 숨기고 차단 숨김도 동작하지 않는다.

## 차단 숨김 (D-V41-104)

어느 쪽이 차단했든 서로의 프로필을 없는 사용자처럼 다룬다(Q-07). 차단 확인은 위 social 내부 관계 일괄 조회의
`blocked`로 한다. 본인 조회는 social을 호출하지 않으며 차단의 영향을 받지 않는다.

- 프로필 조회(`GET /api/v1/profiles/{userId}`)와 이미지 조회(`GET /api/v1/profiles/{userId}/image`): 차단 관계면
  없는 사용자와 같은 `404 USER_PROFILE_NOT_FOUND`를 준다(이미지도 `PROFILE_IMAGE_NOT_FOUND`가 아니다). 존재
  확인과 차단 판정은 `ProfileViewGate`에서 한 번에 하고 같은 예외(`profileNotFound()`)와 같은 예외 처리기로
  응답하므로 상태 코드·본문·헤더가 같다(요청마다 다른 `traceId`·`instance` 제외).
- 응답 시간: 본인 조회가 아니면 대상이 없어도 무작위 UUIDv7 자리표시자로 social을 1회 부르고, 판정을 시작한 뒤
  총 시간 예산 D(`USER_PROFILE_VIEW_RESPONSE_BUDGET`, 기본 `PT0.6S`)가 지나기 전에는 응답하지 않는다. D는
  `USER_SOCIAL_RELATION_TIMEOUT` 이상이어야 하며 아니면 기동하지 않는다. 그래서 다른 사용자 프로필·이미지 조회는
  항상 D 이상 걸린다.
- 검색(`GET /api/v1/profiles`): 차단 관계 후보는 결과에서 뺀다. 한 요청은 다음 `limit`개 후보만 훑고(범위 끝이면
  더 적게) 다음 페이지 여부를 알기 위해 한 행을 더 읽는다. 더 읽은 행은 확인하지도 돌려주지도 않는다. 훑은 후보
  (본인 제외) 전체를 social에 보내므로 훑는 양과 호출 횟수는 `limit`과 후보로만 정해지고 차단·숨김 결과와
  무관하다. 숨긴 후보(차단, 팔로워가 아닌 `FOLLOWERS` 닉네임)를 빼므로 `items`가 `limit`보다 적거나 비어 있어도
  `hasNext=true`일 수 있다. 클라이언트는 `hasNext`로만 다음 페이지를 판단한다. 커서는 마지막으로 **훑은** 후보를
  가리키므로 숨긴 후보를 다시 훑지 않고, 더 읽은 행부터 다음 페이지가 시작되므로 보이는 행을 건너뛰지 않는다.
  커서가 숨긴 행을 가리킬 수 있어 모든 검색 커서는 암호화한다([검색 커서](#검색-커서)).
- social 장애: 확인하지 못한 후보(묶음 일부 실패 포함)는 `PUBLIC` 항목만 담아 보여 주고, 닉네임이 `FOLLOWERS`인
  후보는 검색에서 뺀다. 조회·이미지도 `PUBLIC` 항목만 준다.
- 캐시: 프로필·이미지 조회의 200·404와 검색 200은 `Cache-Control: no-store`다. 프로필 서비스의 모든
  `ProfileProblem` 오류 응답도 같은 처리기에서 `no-store`를 단다.

| 환경 변수 | 설명 |
| --- | --- |
| `USER_SOCIAL_BASE_URL` | social-service 내부 주소(서비스 간 사설 경로). 경로 없이 origin만 쓴다 |
| `USER_SOCIAL_TOKEN_URL` | auth-service 토큰 엔드포인트. client assertion의 `aud`로도 쓴다 |
| `USER_SOCIAL_CLIENT_ID` | 기본 `svc-user` |
| `USER_SOCIAL_CLIENT_KEY` | `svc-user`의 RSA 개인 JWK(`kid` 필수). 비밀 관리 시스템에서 주입하며 외부로 보내지 않는다 |
| `USER_SOCIAL_RELATION_TIMEOUT` | 호출 한 번의 전체 시간 상한. 기본 `PT0.5S` |
| `USER_SOCIAL_RELATION_MAX_CONCURRENT` | 동시 호출 상한. 기본 32 |
| `USER_PROFILE_VIEW_RESPONSE_BUDGET` | 다른 사용자 프로필·이미지 조회의 총 시간 예산 D. 기본 `PT0.6S`, 타임아웃 이상 |

알려진 한계:

- social 장애가 이어지는 동안에는 차단을 확인할 수 없으므로 차단 관계여도 `PUBLIC` 항목이 조회·검색될 수 있다
  (D-V41-104). 프로필은 장애 하나로 모든 타인 프로필이 사라지지 않도록 `PUBLIC` 항목을 유지한다.
- 짧은 페이지나 빈 마지막 페이지의 응답 시간은 그 페이지에서 훑은 후보 중 일부가 숨겨졌다는 사실만 알려 준다. 누가, 왜(차단인지 `FOLLOWERS` 숨김인지) 숨겨졌는지는 알 수 없다.
- 페이지 사이에 차단 상태가 바뀌면 페이지 간 일관성은 보장하지 않는다.

### 검색 커서

`nextCursor`는 불투명한 값이다. `base64url(버전 ‖ nonce ‖ AES-256-GCM(rank ‖ userId))` 형식이며 열람자 ID와
검색어를 연관 데이터로 묶는다. 그래서 커서를 디코딩해도 숨겨진 사용자의 ID나 닉네임을 알 수 없고, 다른
열람자나 다른 검색어로 재사용하거나 위조·변조한 커서는 `400 PAGINATION_CURSOR_INVALID`
(`#/query/cursor`)로 거부한다. 이전 평문 커서도 같은 오류로 거부한다.

AES 키는 `USER_PROFILE_SEARCH_CURSOR_SECRET`(32자 이상)에서 HMAC-SHA256으로 유도한다.
**비밀값이 없거나 짧으면 서비스가 기동하지 않는다**(fail-fast). 기동 검사는 **문자 수만 센다**. 엔트로피는
검사하지 않으므로 `a`를 32번 쓴 값도 통과한다. 그래서 아래처럼 무작위 값을 만들어 써야 한다. 비밀값은 비밀 관리 시스템에서 주입하며
저장소에 넣지 않는다. 테스트는 JVM마다 `${random.value}`로 새 값을 만든다
(`src/test/resources/config/application.yml`). 로컬에서는 임의 값을 만들어 쓴다.

```bash
export USER_PROFILE_SEARCH_CURSOR_SECRET="$(openssl rand -base64 48)"
```

여러 인스턴스는 같은 비밀값을 공유해야 한다. 비밀값을 바꾸면 이미 발급한 커서는 400이 되므로 클라이언트는
첫 페이지부터 다시 검색해야 한다.

| 환경 변수 | 설명 |
| --- | --- |
| `USER_PROFILE_SEARCH_CURSOR_SECRET` | 검색 커서 암호화 비밀값(32자 이상, 필수) |

## 닉네임 검색

`GET /api/v1/profiles`는 `user.profile.public:read`를 요구한다. 검색어는 2~20자이며
공개 범위 및 검색 허용 설정을 적용한다. `FOLLOWERS` 닉네임은 팔로워에게만 검색된다.

PostgreSQL을 공유하는 인스턴스는 분당 사용자 60회와 IP 120회 한도를 공유한다.
한도에 도달하면 `429 RATE_LIMIT_EXCEEDED`와 `Retry-After` 헤더가 반환된다.
IP는 서블릿이 제공하는 원격 주소를 사용한다. 프록시 뒤에서 클라이언트 주소를 전달하는
경우 신뢰할 수 있는 프록시만 그 주소를 설정하도록 컨테이너를 구성해야 한다.
그 구성이 없으면 같은 프록시를 사용하는 요청은 IP 한도를 공유한다.

접두 조건은 `nickname ~>=~ :query and nickname ~<~ :upper`(`:upper`는 검색어의 마지막 코드포인트를
1 올린 값) 범위로 표현한다. JDBC 준비 문장이 generic plan으로 바뀌어도 `varchar_pattern_ops`
부분 인덱스의 Index Cond로 쓰인다. 바이트 순서 범위이므로 대소문자를 구분하고 콜레이션에 의존하지 않으며,
기존 `like` 조건은 필터로 남아 결과가 넓어지지 않는다. UTF-8 DB를 전제로 한다.
계획 비교는 [docs/sql](docs/sql/README.md)를 사용한다.

## 프로필 이벤트와 성장 조회 모델

프로필 생성, 실제 PATCH 변경, 이미지 교체는 프로필 쓰기와 같은 트랜잭션에
Outbox 레코드를 기록한다. Relay는 사용자 UUID를 Kafka 키로 사용해
`user.profile.events`에 발행한다. 중복 전송 시 이벤트 ID는 동일하다.

`user.profile.created.v1`과 `user.profile.updated.v1`은 CloudEvents 봉투와
`data.userId`, 그리고 각각 `data.createdAt`, `data.updatedAt`을 제공한다.
T-E 개인정보 제외 조건을 적용해 생성 이벤트의 닉네임과 로케일 필드는
공통 계약 초안에서 정리가 필요하다.

`growth`는 `reward.experience.events`와 `reward.level.events`에서 받은 누적 XP와
레벨의 각 최댓값을 반영한다. 이벤트 ID, 성장 상태, 프로필 조회값은 같은 트랜잭션에서
갱신된다. 프로필 생성보다 먼저 도착한 이벤트도 이후 생성 시 반영된다.
소비 불가 메시지는 각 토픽의 `.user-service.dlt`로 전달한다.

과거 지급 이벤트의 소급 발행은 없다. 이후 도착하는 누적 XP 스냅샷으로 XP가
동기화되지만 레벨 상승 이벤트가 도착하기 전에는 기존 프로필 레벨 또는 설정된
초기 레벨이 표시된다.

## 배지·칭호 지급·회수 이벤트 consumer 배포와 롤백

`badge.award.events`(그룹 `user-service-badge`)는 지급 소비와 회수 소비를 별도 flag로 제어하며,
새 Kafka consumer group을 만들지 않고 기존 그룹을 그대로 사용한다(새 그룹 ACL 불필요).
`title.award.events`(그룹 `user-service-title`)는 `USER_TITLE_AWARD_CONSUMER_ENABLED` 하나가
지급과 회수를 함께 제어한다.

- `USER_BADGE_AWARD_CONSUMER_ENABLED`(기본 `true`): `badge.award.events`의 지급(`badge.award.granted.v1`)과 정의 공개 상태(`badge.award.definition-exposure-changed.v1`) 소비를 제어한다.
- `USER_BADGE_REVOCATION_CONSUMER_ENABLED`(기본 `false`): `badge.award.events`의 배지 회수(`badge.award.revoked.v1`) 소비만 제어한다.
- `USER_TITLE_AWARD_CONSUMER_ENABLED`(기본 `false`): `title.award.events`의 칭호 지급(`title.award.granted.v1`), 회수(`title.award.revoked.v1`), 정의 공개 상태(`title.award.definition-exposure-changed.v1`) 소비를 함께 제어한다.

배지 리스너(`user-service-badge`)는 배지 지급 flag와 배지 회수 flag 중 하나라도 켜져 있으면 기동하고,
둘 다 꺼져 있으면 기동하지 않는다(`autoStartup=false`). 배지 회수 flag를 꺼도 배지 지급 소비는 계속되며,
반대로 배지 지급 flag를 꺼도 배지 회수 flag가 켜져 있으면 배지 회수는 동작한다. 칭호 리스너(`user-service-title`)는
`USER_TITLE_AWARD_CONSUMER_ENABLED`에만 연동되며 `USER_BADGE_REVOCATION_CONSUMER_ENABLED`의 영향을 받지 않는다.
운영 환경에서 consumer flag를 변경할 때는 사용자 승인이 필요하다.

- rebalance 및 오프셋 주의:
  - 각 토픽은 기존 단일 리스너와 기존 그룹(`user-service-badge`, `user-service-title`)을 유지하므로
    교차 토픽 구독에 따른 rebalance는 없다. 다만 flag 전환을 위한 롤링 재시작 중에는 해당 그룹에서
    일반 consumer group rebalance가 일시적으로 발생할 수 있다.
  - `USER_BADGE_AWARD_CONSUMER_ENABLED=true` + `USER_BADGE_REVOCATION_CONSUMER_ENABLED=false` 상태에서는
    `user-service-badge`가 배지 지급 소비를 계속하면서 배지 회수 레코드는 적용하지 않고 오프셋을 커밋한다.
    따라서 회수 flag가 꺼져 있는 동안 커밋된 배지 회수 이벤트는 flag를 다시 켜더라도 자동으로 다시 읽히지 않는다.
  - 반대로 `USER_BADGE_AWARD_CONSUMER_ENABLED=false` + `USER_BADGE_REVOCATION_CONSUMER_ENABLED=true` 상태에서는
    배지 지급(`badge.award.granted.v1`)과 정의 공개 상태(`badge.award.definition-exposure-changed.v1`) 레코드가 적용 없이 오프셋이 커밋되어 다시 읽히지 않는다.
- 배포:
  - 배지 회수: V15~V17 마이그레이션을 포함한 이 버전으로 모든 인스턴스를 교체한 뒤,
    `USER_BADGE_REVOCATION_CONSUMER_ENABLED=true`로 모든 인스턴스의 배지 회수 소비를 켠 다음 `reward-service`의
    배지 회수 발행 flag(DL-R02 등)를 켠다.
  - 칭호 지급·회수: V12 마이그레이션을 포함한 버전으로 모든 인스턴스를 교체하고 `title.award.events` 토픽·그룹·DLT가
    준비된 뒤에만 `USER_TITLE_AWARD_CONSUMER_ENABLED=true`로 활성화한다. 교체 중 이전 버전과 섞일 때는 켜지 않는다.
- 롤백 및 누락 회수 복구:
  - 배지 회수 중단: `USER_BADGE_REVOCATION_CONSUMER_ENABLED=false`로 **배지 회수 flag만 끈다**.
    배지 지급 소비(`USER_BADGE_AWARD_CONSUMER_ENABLED=true`)는 중단 없이 계속된다.
    단, 회수 flag가 꺼져 있는 동안 도착해 커밋된 배지 회수 이벤트는 적용되지 않고 오프셋이 커밋되므로 다시 읽히지 않는다.
    누락을 방지하려면 가능하면 `reward-service`의 배지 회수 발행도 함께 중단한다.
    이미 건너뛴 배지 회수는 `profile_badge_inbox`에 기록되지 않으므로, 복구가 필요할 때는
    (1) `user-service-badge` 소비자 전체 정지 → 중단 시점 이전으로 오프셋 재설정 →
    `USER_BADGE_REVOCATION_CONSUMER_ENABLED=true`로 회수 flag를 켜고 기동하는 순서로 재소비하거나
    (Kafka는 활성 멤버가 있는 그룹의 오프셋 재설정을 거부하며, 회수 flag가 꺼진 채 재소비하면 다시 건너뛰고
    커밋된다. 토픽 보존 기간 안의 이벤트만 복구되며 이미 처리된 이벤트는 `profile_badge_inbox` 멱등 처리로
    안전하게 건너뜀), (2) 계약 오류 등으로 DLT에 적재된 건은
    `badge.award.events.user-service.dlt` 재처리(replay) 절차를 수행하거나, (3) 필요 시 운영자 수동 회수·재발행으로 복구한다.
  - 코드 롤백: 이전 버전으로 되돌려야 하면 배지와 칭호를 구분해 확인한다.
    배지 회수는 `USER_BADGE_REVOCATION_CONSUMER_ENABLED`를 꺼도 배지 지급 flag(기본 `true`) 때문에
    배지 리스너(`user-service-badge`)가 계속 기동하므로, `reward-service` 배지 회수 발행 중단과
    모든 인스턴스의 `USER_BADGE_REVOCATION_CONSUMER_ENABLED=false` 적용을 확인한다.
    칭호는 `USER_TITLE_AWARD_CONSUMER_ENABLED=false`로 끈 뒤 모든 인스턴스의 칭호 리스너(`user-service-title`)
    정지를 확인한다. 두 조건을 확인한 뒤 이전 버전으로 롤백하며,
    V12·V15(`event_version default 1`)·V16(`badge_id` nullable)·V18(새 테이블만 추가)은 이전 버전과 호환된다.
- 실패·비노출: 스키마·계약 위반 메시지는 재시도 없이 각 토픽의 `.user-service.dlt`로 전달하고
  DLT 헤더에서 예외 메시지·스택트레이스를 제외한다. 회수 로그·오류 응답·DLT 헤더에는 배지·칭호 코드,
  조건, 공개 여부를 넣지 않는다.

| 환경 변수 | 설명 |
| --- | --- |
| `USER_BADGE_AWARD_CONSUMER_ENABLED` | `badge.award.events` 지급·정의 공개 상태 소비 활성화(기본 `true`, 운영 변경 시 사용자 승인 필요) |
| `USER_BADGE_REVOCATION_CONSUMER_ENABLED` | `badge.award.events` 배지 회수 소비 활성화(기본 `false`, 운영 변경 시 사용자 승인 필요) |
| `USER_BADGE_AWARD_CONSUMER_GROUP` | 기본 `user-service-badge` |
| `USER_BADGE_AWARD_DEAD_LETTER_TOPIC` | 기본 `badge.award.events.user-service.dlt` |
| `USER_TITLE_AWARD_CONSUMER_ENABLED` | `title.award.events` 지급·회수·정의 공개 상태 소비 활성화(기본 `false`, 운영 변경 시 사용자 승인 필요) |
| `USER_TITLE_AWARD_CONSUMER_GROUP` | 기본 `user-service-title` |
| `USER_TITLE_AWARD_DEAD_LETTER_TOPIC` | 기본 `title.award.events.user-service.dlt` |

### 정의 공개 상태 저장 (D-V41-132)

배지·칭호 정의의 공개 상태(`PUBLIC`/`HIDDEN`)를 지급 건이 아니라 **정의 단위**로 `profile_definition_exposure`(V18)에
저장한다. 지급 건의 `badgeVisibility`(소유자의 전시 설정)와는 다른 값이다. 타인 상세·검색·채널에서는 필드 공개 범위와
소유자 전시 설정을 통과한 장착 중 정의가 `PUBLIC`인 항목만 표시한다. 나머지는 대표 배지와 외형까지 미장착과 같다.
타인 상세에서만 정의 상태로 가린 항목이 있으면 `equipment.maskedItems`에 `badge`와 `title`을 함께 반환한다.
본인은 정의 상태와 무관하게 장착을 확인할 수 있다.

- **행이 없으면 "모름"이고, 모름은 공개가 아니다.** 저장된 상태를 읽는 쪽은 행이 없는 정의를 `HIDDEN`으로 다뤄야 한다.
  그래서 `visibility`에 기본값을 두지 않고, 마이그레이션도 기존 정의의 상태를 추정해 채우지 않는다.
- 입력은 두 가지다.
  - 지급 이벤트의 선택 필드 `data.definitionExposure`. 필드가 없으면 저장된 상태를 바꾸지 않는다.
  - `badge.award.definition-exposure-changed.v1`, `title.award.definition-exposure-changed.v1`. 기존 토픽과 그룹을 그대로 쓰고
    레코드 키와 `partitionkey`는 정의 ID, `subject`는 `badge-definition/<badgeId>`, `title-definition/<titleId>`다.
- 정의별로 `version`이 가장 큰 값만 남긴다. 같은 `version`에 다른 값이 오면 `HIDDEN`을 남기고 정의 ID 없이 경고를 기록한다.
  한 문장으로 갱신하므로 도착 순서나 동시 처리와 관계없이 결과가 같다.
- 모르는 `visibility` 문자열은 `HIDDEN`으로 저장한다. 같은 `version`으로 다시 발행해도 `HIDDEN`이 유지되므로, 값을 바로잡으려면
  생산자가 `version`을 올려 발행해야 한다. `definitionExposure`가 객체가 아니거나, `visibility`가 문자열이 아니거나,
  `version`이 없거나 1 미만이면 이벤트 전체를 DLT로 보낸다.
- 처리 순서: inbox 기록 → 지급 처리(지급 이벤트일 때) → 정의 상태 저장을 한 트랜잭션에서 한다. 이미 저장된 지급이나 먼저 회수된
  지급이어도 새 이벤트 ID면 정의 상태를 반영한다. 이미 처리한 이벤트 ID는 아무것도 바꾸지 않는다.
- 상태 변경만으로는 프로필 revision을 올리거나 `user.profile.updated.v1`을 발행하지 않는다.
- 소비 여부는 배지는 `USER_BADGE_AWARD_CONSUMER_ENABLED`, 칭호는 `USER_TITLE_AWARD_CONSUMER_ENABLED`를 따른다. 소비가 꺼져 있거나
  이전 버전 인스턴스가 처리해 상태가 빠졌다면, 모든 인스턴스를 교체하고 소비를 켠 뒤 생산자가 정의별 현재 상태를 **새 이벤트 ID**로
  다시 발행해 복구한다. `version`은 그대로여도 된다. 이전 버전이 이미 처리한 지급 이벤트를 다시 읽어도 inbox에서 걸러지므로 복구되지 않는다.

## 저장소 포트

`ProfileImageStorage`는 업로드, 조회, 삭제, 서명된 GET URL 발급을 제공한다. 키는
`user-service/profile-images/{userId}/{imageId}` 형식이다. 두 ID는 소문자 정규형 UUIDv7이다.
호출자는 인증 및 이미지 소유권을 검증한 뒤 포트를 호출하고, 발급된 URL 대신 객체 식별자를 보관한다.
서명 URL은 만료까지 사용할 수 있는 비밀 값이므로 로그에 남기지 않는다.

업로드는 최대 5 MiB와 JPEG, PNG, WebP 파일 구조를 검사한다.
검사는 이미지의 구조와 파일 끝 경계를 확인한다. 이미지 디코딩, 픽셀 수 제한, 정규화는 후속 검토 사항이다.

## 설정

| 환경 변수 | 설명 |
| --- | --- |
| `PROFILE_IMAGES_ENDPOINT` | S3 호환 서비스 URL. 경로 방식으로 연결한다. 운영은 HTTPS를 사용한다. |
| `PROFILE_IMAGES_REGION` | 서명 리전 |
| `PROFILE_IMAGES_BUCKET` | user-service 전용 프라이빗 버킷 |
| `PROFILE_IMAGES_ACCESS_KEY` | 전용 서비스 계정의 접근 키. 비밀 관리 시스템에서 주입한다. |
| `PROFILE_IMAGES_SECRET_KEY` | 전용 서비스 계정의 비밀 키. 비밀 관리 시스템에서 주입한다. |
| `PROFILE_IMAGES_PRESIGN_TTL` | GET 서명 URL 수명. 형식 예시는 `1m`. 기술 범위는 1초~7일 |
| `USER_PROFILE_SEARCH_CURSOR_SECRET` | 검색 커서 암호화 비밀값(32자 이상). 없으면 기동 실패. [검색 커서](#검색-커서) 참고 |

## 로컬과 CI

Java 25와 Docker가 준비된 환경에서 `./gradlew build`를 실행한다. Windows에서는
`gradlew.bat build`를 사용한다. Testcontainers가 태그와 digest로 고정된 SeaweedFS를 시작하고
임시 버킷과 임의의 테스트 자격 증명을 구성한다. CI는 동일 테스트와 Kover 80%, ktlint, detekt,
Gradle Wrapper 검증 및 Gitleaks 이력 검사를 실행한다.

큰 테이블 마이그레이션은 [마이그레이션 규칙](docs/migrations.md)을 따른다. 제약은 `NOT VALID` 후 별도
`VALIDATE`, 인덱스는 트랜잭션 밖 `CONCURRENTLY`로 만든다.

개발용 SeaweedFS를 별도로 띄울 때는 통합 테스트에 명시한 이미지와 `weed server -s3 -s3.config=<file>`을
사용하고 S3 포트 `8333`을 로컬에 노출한다. 설정 파일은 작업 트리 밖에서 관리한다.
별도 초기화 계정으로 버킷을 만들고 애플리케이션에는 `Read:<bucket>`과 `Write:<bucket>`만
허용한 정체성을 주입한다. 익명 정체성을 구성하지 않는다. 리전은 `us-east-1`을 사용한다.

## 운영 OCI

전용 프라이빗 버킷과 전용 OCI IAM 사용자 및 그룹을 사전에 준비한다.
서비스에는 해당 버킷의 객체 읽기·생성·덮어쓰기·삭제 권한만 부여한다.
IAM 정책은 compartment와 `target.bucket.name`으로 제한하고 객체 권한
`OBJECT_READ`, `OBJECT_CREATE`, `OBJECT_OVERWRITE`, `OBJECT_DELETE`만 허용하도록 구성한다.
버킷 생성과 관리 권한은 초기화 주체가 가진다.

- Endpoint는 `https://<namespace>.compat.objectstorage.<region>.oci.customer-oci.com` 형식으로 지정한다.
- 리전은 실제 버킷 리전을 지정한다.
- 전용 IAM 사용자의 Customer Secret Key 쌍을 비밀 관리 시스템에서 주입한다.
- 서명 URL을 사용할 호출자는 서명에 사용한 HTTPS 호스트에 접속할 수 있어야 한다.
- 요청 체크섬 계산과 응답 체크섬 검증은 AWS SDK 기본 동작을 사용한다. OCI 호환성은 실환경 검증 대기 상태다.
- 실제 OCI 환경에서는 익명 및 다른 버킷 접근 거부, 객체 CRUD, 서명 GET을 승인된 환경에서 검증한다.

[OCI S3 호환 API](https://docs.oracle.com/en-us/iaas/Content/Object/Tasks/s3compatibleapi.htm)

## 프로필 이미지 API 계약

[OpenAPI 명세](docs/profile-images.openapi.yaml)

- `PUT /api/v1/profiles/me/image`는 사용자 JWT와 `user.profile:write`를 요구한다.
  요청 본문은 이미지 원본 바이트다. 서버는 본문으로 JPEG, PNG, WebP를 판별하며
  파일명과 요청 Content-Type을 사용하지 않는다. 최대 크기는 5 MiB (5,242,880바이트)다.
  크기 상한은 잘라내기 전 원본 요청에 적용한다. JPEG는 구조 검증을 통과한 첫 이미지의
  EOI까지 저장하고 조회 시 저장된 바이트만 반환한다. EOI 뒤에 들어 있는 모션 사진의 동영상,
  HDR 보조 이미지 등 부가 정보는 사라진다. PNG와 WebP는 끝 경계 뒤 데이터가 있으면 거부한다.
  성공 시 204, 크기 초과 시 413, 형식 불일치 시 415, 프로필이 없으면 404를 반환한다.
- `GET /api/v1/profiles/{userId}/image`는 사용자 JWT와 `user.profile:read`를 요구한다.
  성공 시 200과 이미지 바이트, 판별된 Content-Type, `Cache-Control: no-store` 및
  `X-Content-Type-Options: nosniff`를 반환한다. 등록 이미지가 없으면 404를 반환한다.
  자기 프로필의 `imageUrl`은 등록된 이미지의 상대 경로다.
- 저장소 오류 또는 DB가 참조하는 객체를 읽을 수 없으면 503을 반환한다.
  새 객체의 저장이 완료된 뒤 DB 포인터를 갱신한다. 저장에 실패하면 기존 포인터가 유지된다.
  DB 갱신 실패나 교체로 참조되지 않는 객체의 정리 및 보존 정책은 후속 작업이다.
