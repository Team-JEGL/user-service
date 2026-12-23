# 큰 테이블 마이그레이션 규칙 (#12)

`profile`처럼 트래픽을 받는 큰 테이블에 Flyway 마이그레이션을 추가할 때의 규칙이다.
목표는 테이블 전체를 읽거나 다시 쓰는 작업을 강한 잠금과 분리하는 것이다.

## V4에서 관측한 잠금

V1~V3 위에 프로필 20만 건을 만든 로컬 임시 PostgreSQL 17에서 V4 문장을 트랜잭션 안에서 실행하고
`pg_locks`를 조회했다.

| 문장 | `profile` 잠금 | 막는 것 |
| --- | --- | --- |
| `alter table profile add column ... check (...)` | `AccessExclusiveLock` | 모든 읽기·쓰기. `CHECK`는 잠금을 쥔 채 전체 행을 검사한다. |
| `create index ... on profile (...)` | `ShareLock` | `insert`/`update`/`delete`. 인덱스를 다 만들 때까지 쓰기가 멈춘다. |
| `alter table profile validate constraint ...` | `ShareUpdateExclusiveLock` | 다른 DDL·`VACUUM`만. 읽기·쓰기는 계속된다. |

Flyway는 기본적으로 한 파일을 한 트랜잭션으로 실행하므로, 앞 문장이 얻은 잠금은 파일이 끝날 때까지
유지된다. V4는 두 잠금을 한 트랜잭션에서 잡아 끝날 때까지 `AccessExclusiveLock`이 남는다.
`AccessExclusiveLock`은 대기만 해도 뒤에 오는 일반 `select`까지 줄을 세운다.

## 규칙

1. 잠금 대기 시간을 제한한다. 파일 첫 줄에 `set lock_timeout = '5s';`를 두고, 실패하면
   한가한 시간에 재시도한다. 긴 트랜잭션이 잠금을 쥐고 있으면 마이그레이션이 그 뒤에서 모든 요청을 막는다.
2. 제약은 `NOT VALID`로 추가하고 검증은 별도 마이그레이션에서 한다.
   - `alter table t add constraint c check (...) not valid;` 와 외래 키의 `not valid`는 짧은
     잠금만 잡고 기존 행을 검사하지 않는다. 새로 쓰는 행에는 바로 적용된다.
   - 다음 버전 파일에서 `alter table t validate constraint c;`를 실행한다.
     `ShareUpdateExclusiveLock`이라 읽기·쓰기를 막지 않는다.
   - `NOT NULL`을 붙일 때는 `check (col is not null) not valid` → `validate` →
     `alter column col set not null` 순서로 한다. 검증된 `CHECK`가 있으면 `set not null`이
     전체 스캔을 생략한다. 그 뒤 `CHECK`는 지워도 된다.
3. 인덱스는 `create index concurrently`로, 트랜잭션 밖에서 만든다.
   - `CONCURRENTLY`는 트랜잭션 블록 안에서 실행할 수 없다. 그 문장 하나만 담은 파일을 만들고
     같은 이름의 스크립트 설정 파일(`V13__profile_x_idx.sql.conf`)에 `executeInTransaction=false`를 둔다.
   - 실패하면 `INVALID` 인덱스가 남는다. 다음 시도 전에 `drop index concurrently if exists`로 지운다.
     파일은 `create index concurrently if not exists`로 쓰지 말고, 남은 인덱스 상태를 확인한 뒤 다시 만든다.
   - 지울 때도 `drop index concurrently`를 쓴다.
4. 컬럼 추가는 `null` 허용 또는 상수 기본값으로 한다. PostgreSQL 11 이상에서 상수 기본값은
   테이블을 다시 쓰지 않는다. `random()`, `gen_random_uuid()` 같은 휘발성 기본값과 타입 변경은
   테이블을 다시 쓰므로 새 컬럼 + 배치 백필 + 전환으로 나눈다.
5. 한 파일에 강한 잠금 문장 하나만 둔다. 잠금이 다른 문장을 섞으면 가장 강한 잠금이 파일 끝까지 유지된다.
6. 백필은 기본 키 범위로 나눈 배치로 하고, 하나의 큰 `update`를 마이그레이션에 넣지 않는다.

## 예: V4를 지금 쓴다면 (번호는 예시)

```sql
-- V13: 짧은 AccessExclusiveLock. 상수 기본값이라 재작성 없음.
set lock_timeout = '5s';
alter table profile add column nickname_visibility varchar(9) not null default 'PUBLIC';
alter table profile add constraint profile_nickname_visibility_check
    check (nickname_visibility in ('PUBLIC', 'FOLLOWERS', 'PRIVATE')) not valid;
```

```sql
-- V14: ShareUpdateExclusiveLock. 읽기·쓰기 계속.
alter table profile validate constraint profile_nickname_visibility_check;
```

```sql
-- V15 (+ V15__profile_searchable_nickname_idx.sql.conf: executeInTransaction=false)
create index concurrently profile_searchable_nickname_idx
    on profile (nickname varchar_pattern_ops) where searchable;
```

이미 적용된 V1~V12는 체크섬 때문에 수정하지 않는다. 이 규칙은 새 마이그레이션부터 적용한다.

## 검증

잠금은 로컬 임시 DB에서 `begin;` 후 문장을 실행하고 다음으로 확인한다. 운영 DB에서 실행하지 않는다.

```sql
select c.relname, l.mode
from pg_locks l join pg_class c on c.oid = l.relation
where l.pid = pg_backend_pid();
```
