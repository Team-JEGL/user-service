create table profile_search_budget (
    window_start timestamptz not null,
    subject text not null,
    requests integer not null,
    primary key (window_start, subject)
);

create table profile_search_cursor_key (
    singleton boolean primary key default true check (singleton),
    signing_key bytea not null
);

insert into profile_search_cursor_key (signing_key)
values (uuid_send(gen_random_uuid()) || uuid_send(gen_random_uuid()));
