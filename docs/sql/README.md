# 프로필 검색 계획 비교 (#12)

새 로컬 임시 클러스터의 빈 DB 전용이다. 저장소 루트에서 임시 Unix 소켓 경로와
DB 이름을 지정한다. 기존 DB나 운영 환경에서는 실행하지 않는다.

```sh
psql -X -h "${TEMP_SOCKET:?}" -d "${TEMP_DB:?}" -f docs/sql/profile-search.sql
```

V1~V10과 합성 프로필 20만 건을 별도 스키마에 만들고 마지막에 롤백한다.
ProfileSearch.kt의 첫 페이지 SQL을 변경하면 PREPARE도 함께 확인한다.
custom, generic 순으로 각각 희소한 `user_12345`(7건), 흔한 `user_`(14만 건)를 실행한다.
스캔 노드의 Index Cond와 Buffers(shared hit + read)를 비교한다. 상위 노드와 중복 합산하지 않는다.
강제 계획은 기본 auto의 전환 여부를 보여주지 않는다. 버전, 통계, 캐시에 따라 결과가 달라진다.
