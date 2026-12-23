# 프로필 검색 계획 비교 (#12)

새 로컬 임시 클러스터의 빈 DB 전용이다. 저장소 루트에서 임시 Unix 소켓 경로와
DB 이름을 지정한다. 기존 DB나 운영 환경에서는 실행하지 않는다.

```sh
psql -X -h "${TEMP_SOCKET:?}" -d "${TEMP_DB:?}" -f docs/sql/profile-search.sql
```

V1~V10과 합성 프로필 20만 건을 별도 스키마에 만들고 마지막에 롤백한다.
ProfileSearch.kt의 첫 페이지 SQL을 변경하면 PREPARE도 함께 확인한다.
#12 이전의 LIKE 단독 형태(`legacy_page`)와 현재 범위 형태(`search_page`)를 차례로 실행한다.
각각 custom, generic 순으로 희소한 `user_12345`(7건), 흔한 `user_`(14만 건)를 실행한다.
현재 형태의 7번째 인자는 `prefixUpperBound`(마지막 코드포인트 + 1) 값이다.
스캔 노드의 Index Cond와 Buffers(shared hit + read)를 비교한다. 상위 노드와 중복 합산하지 않는다.

이어서 현재 형태를 auto에서 각 호출열마다 새로 PREPARE한다. S는 희소, B는 광범위 검색이다.
같은 5:5에서 첫 5회가 S 또는 B인 경우와 교대 호출을 비교하고 8:2, 2:8, 0:10도 확인한다.
10회 호출 후와 11번째 희소 조회(EXPLAIN ANALYZE) 후의 custom_plans, generic_plans 중
증가한 값이 해당 조회의 계획이다. 마지막에 `rolled_back`이 `t`인지 확인한다.

단일 psql 세션의 합성 분포이며 JDBC 준비 시점, 연결 풀, 운영 호출 분포는 재현하지 않는다.
버전과 통계에 따라 계획이, 캐시 상태에 따라 버퍼 hit/read가 달라질 수 있다.
