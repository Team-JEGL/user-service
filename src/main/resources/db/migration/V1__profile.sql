create table profile (
    user_id uuid primary key,
    nickname varchar(64) not null,
    bio varchar(1000),
    locale varchar(6) not null,
    time_zone varchar(64) not null,
    initial_level integer not null check (initial_level >= 0),
    revision bigint not null default 0,
    created_at timestamptz not null,
    updated_at timestamptz not null
);

create table profile_inbox (
    event_id uuid primary key,
    processed_at timestamptz not null default current_timestamp
);
