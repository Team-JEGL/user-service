-- Run only in a fresh disposable local database with psql -X.
\set ON_ERROR_STOP on
begin;
create schema search_probe;
set local search_path = search_probe;
set local statement_timeout = '60s';
select version();
select datcollate from pg_database where datname = current_database();
\ir ../../src/main/resources/db/migration/V1__profile.sql
\ir ../../src/main/resources/db/migration/V2__profile_image.sql
\ir ../../src/main/resources/db/migration/V3__profile_events.sql

insert into profile (user_id, nickname, locale, time_zone, level, created_at, updated_at)
select md5(i::text)::uuid,
       case when i % 10 < 8 then 'user_' else 'alt_' end || lpad(i::text, 6, '0'),
       'ko', 'Asia/Seoul', 1, now(), now()
from generate_series(1, 200000) i;

\ir ../../src/main/resources/db/migration/V4__profile_privacy.sql

\ir ../../src/main/resources/db/migration/V5__profile_search_rate_limit.sql
\ir ../../src/main/resources/db/migration/V6__random_initial_nicknames.sql
\ir ../../src/main/resources/db/migration/V7__badge_equipment_and_profile_columns.sql
\ir ../../src/main/resources/db/migration/V8__title_equipment_and_public_profile_card.sql
\ir ../../src/main/resources/db/migration/V9__ai_internal_profile_support.sql
\ir ../../src/main/resources/db/migration/V10__channel_profile.sql

update profile set searchable = false where nickname like '%7';
analyze profile;

-- ProfileSearch.search, first page, limit 20 plus one lookahead row.
prepare search_page(varchar, uuid, varchar, integer, uuid, integer) as
select * from (
    select profile.*, case when nickname = $1 then 0 else 1 end as match_rank
    from profile
    where searchable and (nickname_visibility = 'PUBLIC' or user_id = $2)
        and nickname like $3 escape '!'
) matches
where (match_rank, user_id) > ($4, $5)
order by match_rank, user_id limit $6;

\set zero '00000000-0000-0000-0000-000000000000'
set local plan_cache_mode = force_custom_plan;
explain (analyze, buffers) execute search_page('user_12345', :'zero', 'user!_12345%', -1, :'zero', 21);
explain (analyze, buffers) execute search_page('user_', :'zero', 'user!_%', -1, :'zero', 21);

set local plan_cache_mode = force_generic_plan;
explain (analyze, buffers) execute search_page('user_12345', :'zero', 'user!_12345%', -1, :'zero', 21);
explain (analyze, buffers) execute search_page('user_', :'zero', 'user!_%', -1, :'zero', 21);
deallocate search_page;
rollback;
