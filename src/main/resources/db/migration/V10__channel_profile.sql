create table channel_profile (
    user_id uuid not null references profile(user_id),
    channel_id uuid not null,
    scope_kind varchar(16) not null default 'CHANNEL'
        check (scope_kind in ('CHANNEL')),
    display_name_mode varchar(16) not null default 'INHERIT'
        check (display_name_mode in ('INHERIT', 'OVERRIDE')),
    display_name varchar(64),
    display_name_changed_at timestamptz,
    avatar_mode varchar(16) not null default 'INHERIT'
        check (avatar_mode in ('INHERIT', 'OVERRIDE', 'CLEAR')),
    avatar_image_id uuid,
    bio_mode varchar(16) not null default 'INHERIT'
        check (bio_mode in ('INHERIT', 'OVERRIDE', 'CLEAR')),
    bio varchar(1000),
    -- Reserved for C1-P02 (channel leave/close retention policy). Left NULL by the API before C1-P02 is finalized; non-blank when populated later.
    retention_policy_key varchar(64),
    revision bigint not null default 0 check (revision >= 0),
    created_at timestamptz not null default current_timestamp,
    updated_at timestamptz not null default current_timestamp,
    primary key (user_id, channel_id),
    check (
        (display_name_mode = 'INHERIT' and display_name is null) or
        (display_name_mode = 'OVERRIDE' and display_name is not null)
    ),
    check (
        (avatar_mode = 'OVERRIDE' and avatar_image_id is not null) or
        (avatar_mode in ('INHERIT', 'CLEAR') and avatar_image_id is null)
    ),
    check (
        (bio_mode = 'OVERRIDE' and bio is not null) or
        (bio_mode in ('INHERIT', 'CLEAR') and bio is null)
    ),
    check (
        retention_policy_key is null or length(btrim(retention_policy_key)) > 0
    )
);

create index channel_profile_channel_idx
    on channel_profile (channel_id, user_id);
