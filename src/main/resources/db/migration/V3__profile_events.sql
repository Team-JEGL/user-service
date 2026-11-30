create table profile_outbox (
    sequence_number bigint generated always as identity primary key,
    id uuid not null unique,
    partition_key varchar(36) not null,
    payload text not null,
    published_at timestamptz
);

create index profile_outbox_pending on profile_outbox(sequence_number) where published_at is null;

create table profile_reward_inbox (
    event_id uuid primary key
);

create table profile_growth (
    user_id uuid primary key,
    level integer check (level >= 0),
    total_experience bigint not null check (total_experience >= 0)
);
