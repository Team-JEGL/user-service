set local lock_timeout = '5s';

alter table profile
    add column actor_tags text[] not null default '{}'::text[];

alter table profile
    add constraint profile_actor_tags_check check (
        (actor_kind = 'HUMAN' and actor_tags = '{}'::text[]) or
        (actor_kind = 'AI' and (actor_tags = '{}'::text[] or actor_tags = array['GOD']::text[]))
    ) not valid;
