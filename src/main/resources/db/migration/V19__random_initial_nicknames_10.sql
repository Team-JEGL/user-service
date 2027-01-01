-- R-20: keep auto-generated initial nicknames within the 2-10 character human nickname rule
-- while preserving existing profiles that already hold longer nicknames.
set local lock_timeout = '5s';

alter table profile alter column nickname set default
    ('u_' || right(replace(gen_random_uuid()::text, '-', ''), 8));
