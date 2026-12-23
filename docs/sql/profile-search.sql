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
-- $7 is prefixUpperBound($1): the query with its last code point incremented.
select $sql$
prepare search_page(varchar, uuid, varchar, integer, uuid, integer, varchar) as
select * from (
    select profile.*, case when nickname = $1 then 0 else 1 end as match_rank
    from profile
    where searchable and (nickname_visibility = 'PUBLIC' or user_id = $2)
        and nickname ~>=~ $1 and nickname ~<~ $7
        and nickname like $3 escape '!'
) matches
where (match_rank, user_id) > ($4, $5)
order by match_rank, user_id limit $6
$sql$ as prepare_sql \gset

-- Form before #12: LIKE only. Kept to compare custom and generic plans.
prepare legacy_page(varchar, uuid, varchar, integer, uuid, integer) as
select * from (
    select profile.*, case when nickname = $1 then 0 else 1 end as match_rank
    from profile
    where searchable and (nickname_visibility = 'PUBLIC' or user_id = $2)
        and nickname like $3 escape '!'
) matches
where (match_rank, user_id) > ($4, $5)
order by match_rank, user_id limit $6;
:prepare_sql;

\set zero '00000000-0000-0000-0000-000000000000'
\echo '== legacy (LIKE only): custom then generic'
set local plan_cache_mode = force_custom_plan;
explain (analyze, buffers) execute legacy_page('user_12345', :'zero', 'user!_12345%', -1, :'zero', 21);
explain (analyze, buffers) execute legacy_page('user_', :'zero', 'user!_%', -1, :'zero', 21);
set local plan_cache_mode = force_generic_plan;
explain (analyze, buffers) execute legacy_page('user_12345', :'zero', 'user!_12345%', -1, :'zero', 21);
explain (analyze, buffers) execute legacy_page('user_', :'zero', 'user!_%', -1, :'zero', 21);
deallocate legacy_page;

\echo '== current (range + LIKE): custom then generic'
set local plan_cache_mode = force_custom_plan;
explain (analyze, buffers) execute search_page('user_12345', :'zero', 'user!_12345%', -1, :'zero', 21, 'user_12346');
explain (analyze, buffers) execute search_page('user_', :'zero', 'user!_%', -1, :'zero', 21, 'user`');

set local plan_cache_mode = force_generic_plan;
explain (analyze, buffers) execute search_page('user_12345', :'zero', 'user!_12345%', -1, :'zero', 21, 'user_12346');
explain (analyze, buffers) execute search_page('user_', :'zero', 'user!_%', -1, :'zero', 21, 'user`');
deallocate search_page;

set local plan_cache_mode = auto;
-- Execute the same prepared statement without printing the warm-up rows.
create function warm_up(calls text) returns void language plpgsql as $$
declare
    term text;
    upper text;
    viewer constant uuid := '00000000-0000-0000-0000-000000000000';
begin
    for i in 1..length(calls) loop
        term := case substr(calls, i, 1) when 'S' then 'user_12345' else 'user_' end;
        upper := case substr(calls, i, 1) when 'S' then 'user_12346' else 'user`' end;
        execute format('execute search_page(%L, %L, %L, -1, %L, 21, %L)',
                       term, viewer, replace(term, '_', '!_') || '%', viewer, upper);
    end loop;
end;
$$;

-- psql executes each row left to right. S = selective, B = broad.
select :'prepare_sql',
       format('select %L as calls, warm_up(%L)', calls, calls),
       counts,
       format('explain (analyze, buffers) execute search_page(%L, %L, %L, -1, %L, 21, %L)',
              'user_12345', :'zero', 'user!_12345%', :'zero', 'user_12346'),
       counts,
       'deallocate search_page'
from (values ('SSSSSBBBBB'), ('BBBBBSSSSS'), ('BSBSBSBSBS'),
             ('SSSSSSSSBB'), ('BBBBBBBBSS'), ('BBBBBBBBBB')) cases(calls)
cross join (values ($q$select custom_plans, generic_plans from pg_prepared_statements
                       where name = 'search_page'$q$)) stats(counts)
\gexec
rollback;
select to_regnamespace('search_probe') is null as rolled_back;
