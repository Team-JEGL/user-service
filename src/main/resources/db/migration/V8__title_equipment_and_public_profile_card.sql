alter table profile
    add column representative_badge_visibility varchar(9) not null default 'PUBLIC'
        check (representative_badge_visibility in ('PUBLIC', 'FOLLOWERS', 'PRIVATE'));

create table profile_title_inbox (
    event_id uuid primary key,
    processed_at timestamptz not null default current_timestamp
);

create table profile_title_ownership (
    award_id uuid primary key,
    title_id uuid not null,
    user_id uuid not null,
    event_version bigint not null default 1 check (event_version >= 1),
    status varchar(16) not null default 'ACTIVE'
        check (status in ('ACTIVE', 'REVOKED', 'EXPIRED', 'INACTIVE')),
    granted_at timestamptz not null,
    status_updated_at timestamptz not null default current_timestamp,
    unique (award_id, user_id, title_id)
);

create index profile_title_ownership_user_active_idx
    on profile_title_ownership (user_id, granted_at desc, award_id desc)
    where status = 'ACTIVE';

alter table profile_equipment
    add column equipped_title_award_id uuid,
    add column equipped_title_id uuid,
    add constraint profile_equipment_title_pair_check
        check ((equipped_title_award_id is null) = (equipped_title_id is null)),
    add constraint profile_equipment_title_ownership_fk
        foreign key (equipped_title_award_id, user_id, equipped_title_id)
        references profile_title_ownership (award_id, user_id, title_id);

create index profile_equipment_title_award_idx
    on profile_equipment (equipped_title_award_id)
    where equipped_title_award_id is not null;
