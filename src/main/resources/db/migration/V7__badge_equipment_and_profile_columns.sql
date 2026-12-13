alter table profile
    add column appearance_mode varchar(6) not null default 'SYSTEM'
        check (appearance_mode in ('LIGHT', 'DARK', 'SYSTEM')),
    add column actor_kind varchar(16) not null default 'HUMAN'
        check (actor_kind in ('HUMAN', 'AI'));

create table profile_badge_inbox (
    event_id uuid primary key,
    processed_at timestamptz not null default current_timestamp
);

create table profile_badge_ownership (
    award_id uuid primary key,
    badge_id uuid not null,
    user_id uuid not null,
    tier varchar(64),
    badge_visibility varchar(16) not null check (badge_visibility in ('PUBLIC', 'HIDDEN')),
    award_sequence integer not null check (award_sequence >= 1),
    source_type varchar(32) not null,
    source_id uuid not null,
    status varchar(16) not null default 'ACTIVE'
        check (status in ('ACTIVE', 'REVOKED', 'EXPIRED', 'INACTIVE')),
    granted_at timestamptz not null,
    status_updated_at timestamptz not null default current_timestamp
);

create index profile_badge_ownership_user_active_idx
    on profile_badge_ownership (user_id, badge_id, award_sequence desc, granted_at desc, award_id desc)
    where status = 'ACTIVE';

create table profile_equipment (
    equipment_id uuid primary key,
    user_id uuid not null references profile(user_id),
    scope_kind varchar(16) not null default 'GLOBAL' check (scope_kind in ('GLOBAL')),
    badge_slot_count integer not null default 1 check (badge_slot_count = 1),
    primary_slot_index integer not null default 0 check (primary_slot_index = 0),
    version bigint not null default 0 check (version >= 0),
    updated_at timestamptz not null default current_timestamp,
    unique (user_id, scope_kind)
);

create table profile_badge_slot (
    equipment_id uuid not null references profile_equipment(equipment_id) on delete cascade,
    slot_index integer not null check (slot_index = 0),
    award_id uuid not null references profile_badge_ownership(award_id),
    badge_id uuid not null,
    equipped_at timestamptz not null default current_timestamp,
    primary key (equipment_id, slot_index),
    unique (equipment_id, award_id),
    unique (equipment_id, badge_id)
);

create index profile_badge_slot_award_idx on profile_badge_slot (award_id);
