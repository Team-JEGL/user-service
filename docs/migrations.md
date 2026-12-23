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

V4에는 `validate constraint`가 없다. 아래 규칙 2에서 쓰는 `alter table profile validate constraint ...`는
따로 PostgreSQL 18.7에서 같은 방법으로 확인했다. 이 문장은 `ShareUpdateExclusiveLock`을 잡으며,
다른 DDL과 `VACUUM`만 막고 읽기·쓰기는 막지 않는다.

Flyway는 기본적으로 한 파일을 한 트랜잭션으로 실행하므로, 앞 문장이 얻은 잠금은 파일이 끝날 때까지
유지된다. V4는 두 잠금을 한 트랜잭션에서 잡아 끝날 때까지 `AccessExclusiveLock`이 남는다.
`AccessExclusiveLock`은 대기만 해도 뒤에 오는 일반 `select`까지 줄을 세운다.

## 규칙

1. 잠금 대기 시간을 제한한다. 실패하면 한가한 시간에 재시도한다. 긴 트랜잭션이 잠금을 쥐고 있으면
   마이그레이션이 그 뒤에서 모든 요청을 막는다.
   - 트랜잭션 안에서 실행되는 파일(기본값)은 첫 줄에 `set local lock_timeout = '5s';`를 둔다.
     `set local`은 그 파일의 트랜잭션이 끝나면 원래 값으로 돌아간다.
   - `set lock_timeout`(`local` 없음)은 세션 단위다. Flyway는 한 번의 실행에서 같은 연결로 파일을
     차례로 실행하므로 값이 다음 파일까지 남는다. 그러면 뒤 파일, 특히 아래 규칙 3의
     `create index concurrently`가 의도치 않게 5초 만에 실패할 수 있다.
   - 트랜잭션 밖에서 실행되는 파일(`executeInTransaction=false`)에서는 `set local`이 경고만 내고
     효과가 없다. 이런 파일에서 `set lock_timeout`을 쓰면 값이 같은 실행의 다음 파일로 이어진다.
     그래서 이런 파일에서 `set lock_timeout`을 썼다면 항상 파일 끝에 `reset lock_timeout;`을 둔다.
     문장이 실패하면 실행이 거기서 멈추므로 값이 다음 파일로 넘어가지 않는다.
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
   - `executeInTransaction=false`만으로는 부족하다. `spring.flyway.postgresql.transactional-lock: false`도
     필요하다. 아직 `application.yml`에는 넣지 않았다. 첫 `CONCURRENTLY` 마이그레이션을 추가하는 PR에서
     함께 넣는다.
     - 이유: Flyway 12.11은 PostgreSQL에서 기본으로(`transactional-lock: true`) 별도 연결에 트랜잭션을
       열고 그 안에서 advisory lock(`pg_try_advisory_xact_lock`을 재시도)을 잡는다. 이 트랜잭션은 마이그레이션이 끝날
       때까지 열려 있다. `create index concurrently`는 먼저 시작한 트랜잭션이 모두 끝나기를
       기다리므로(`Lock:virtualxid`) Flyway의 잠금 트랜잭션을 기다린다. Flyway는 인덱스 생성이 끝나야
       잠금을 놓으므로 둘이 서로를 기다리고 마이그레이션이 멈춘다. `lock_timeout`이 걸려 있으면 멈추는
       대신 `canceling statement due to lock timeout`으로 실패하고 `INVALID` 인덱스가 남는다.
     - 영향: `false`이면 Flyway가 트랜잭션 대신 세션 advisory lock(`pg_try_advisory_lock`을 재시도)을 쓴다. 이 잠금은
       Flyway가 풀거나 연결이 끊기면 풀린다. 그래서 동시에 뜬 여러 인스턴스가 마이그레이션을 한 번만
       실행하는 동작은 그대로다. 다만 PgBouncer의 transaction pooling처럼 세션을 다른 클라이언트와
       나누는 연결에서는 세션 잠금을 믿을 수 없다. 마이그레이션은 DB에 직접 연결해 실행한다.
     - 멈춘 프로세스를 강제로 끝내면 서버에서 인덱스 생성이 마저 끝나도 `flyway_schema_history`에는
       기록되지 않을 수 있다. 다시 실행하기 전에 인덱스 상태를 확인한다.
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
set local lock_timeout = '5s';
alter table profile add column nickname_visibility varchar(9) not null default 'PUBLIC';
alter table profile add constraint profile_nickname_visibility_check
    check (nickname_visibility in ('PUBLIC', 'FOLLOWERS', 'PRIVATE')) not valid;
```

```sql
-- V14: ShareUpdateExclusiveLock. 읽기·쓰기 계속.
set local lock_timeout = '5s';
alter table profile validate constraint profile_nickname_visibility_check;
```

```sql
-- V15 (+ V15__profile_searchable_nickname_idx.sql.conf: executeInTransaction=false)
-- spring.flyway.postgresql.transactional-lock: false 가 필요하다 (규칙 3).
create index concurrently profile_searchable_nickname_idx
    on profile (nickname varchar_pattern_ops) where searchable;
```

일회용 PostgreSQL 18.7에 V1~V12를 적용한 뒤 Flyway 12.11로 위 세 파일을 실행했다(V4와 이름이
겹치지 않도록 컬럼·제약·인덱스 이름만 바꿨다).

| 조건 | 결과 |
| --- | --- |
| 기본 설정(`transactional-lock: true`) | V15에서 60초 동안 진행 없음(강제 종료). `create index concurrently`가 `Lock:virtualxid`로 Flyway의 `idle in transaction` 연결을 기다림 |
| 기본 설정 + V13에 `set lock_timeout`(`local` 없음) | 값이 V14·V15까지 남아 V15가 5초 뒤 `canceling statement due to lock timeout`로 실패. `INVALID` 인덱스가 남음 |
| `transactional-lock: false` + 위 예시 | 성공. V14 시작 시점의 `lock_timeout`은 `0`(기본값), 인덱스 `indisvalid = t`, 제약 `convalidated = t` |

이미 적용된 V1~V12는 체크섬 때문에 수정하지 않는다. 이 규칙은 새 마이그레이션부터 적용한다.

## 검증

잠금은 로컬 임시 DB에서 `begin;` 후 문장을 실행하고 다음으로 확인한다. 운영 DB에서 실행하지 않는다.

```sql
select c.relname, l.mode
from pg_locks l join pg_class c on c.oid = l.relation
where l.pid = pg_backend_pid();
```
