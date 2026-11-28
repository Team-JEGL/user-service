# user-service

Phase 05 프로필 이미지 저장소 선행 작업. Kotlin, Java 25, Spring Boot 4 기반이며 외부 API와 이벤트는 계약 확정 후 추가한다.

## 저장소 포트

`ProfileImageStorage`는 업로드, 조회, 삭제, 서명된 GET URL 발급을 제공한다. 키는
`user-service/profile-images/{userId}/{imageId}` 형식이다. 두 ID는 소문자 정규형 UUIDv7이다.
호출자는 인증 및 이미지 소유권을 검증한 뒤 포트를 호출하고, 발급된 URL 대신 객체 식별자를 보관한다.
서명 URL은 만료까지 사용할 수 있는 비밀 값이므로 로그에 남기지 않는다.

업로드는 바이트 크기, 설정된 형식 허용 목록, 파일 시그니처를 검사한다. 지원 가능한 형식은
`PNG`와 `JPEG`다. 시그니처 검사는 이미지 전체 디코딩을 대신할 수 없다.
운영 크기 제한, 허용 형식, URL 수명, 공개 범위 및 이미지 정규화 정책은 확정 후 적용한다.

## 설정

| 환경 변수 | 설명 |
| --- | --- |
| `PROFILE_IMAGES_ENDPOINT` | S3 호환 서비스 URL. 경로 방식으로 연결한다. 운영은 HTTPS를 사용한다. |
| `PROFILE_IMAGES_REGION` | 서명 리전 |
| `PROFILE_IMAGES_BUCKET` | user-service 전용 프라이빗 버킷 |
| `PROFILE_IMAGES_ACCESS_KEY` | 전용 서비스 계정의 접근 키. 비밀 관리 시스템에서 주입한다. |
| `PROFILE_IMAGES_SECRET_KEY` | 전용 서비스 계정의 비밀 키. 비밀 관리 시스템에서 주입한다. |
| `PROFILE_IMAGES_MAX_BYTES` | 허용 파일의 최대 바이트 수. 양의 정수 |
| `PROFILE_IMAGES_FORMATS` | 쉼표로 구분한 허용 형식. 예시는 `PNG,JPEG` |
| `PROFILE_IMAGES_PRESIGN_TTL` | GET 서명 URL 수명. 형식 예시는 `1m`. 기술 범위는 1초~7일 |

## 로컬과 CI

Java 25와 Docker가 준비된 환경에서 `./gradlew build`를 실행한다. Windows에서는
`gradlew.bat build`를 사용한다. Testcontainers가 태그와 digest로 고정된 SeaweedFS를 시작하고
임시 버킷과 임의의 테스트 자격 증명을 구성한다. CI는 동일 테스트와 Kover 80%, ktlint, detekt,
Gradle Wrapper 검증 및 Gitleaks 이력 검사를 실행한다.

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
