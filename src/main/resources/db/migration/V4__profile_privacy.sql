alter table profile
    add column nickname_visibility varchar(9) not null default 'PUBLIC' check (nickname_visibility in ('PUBLIC', 'FOLLOWERS', 'PRIVATE')),
    add column image_visibility varchar(9) not null default 'PUBLIC' check (image_visibility in ('PUBLIC', 'FOLLOWERS', 'PRIVATE')),
    add column bio_visibility varchar(9) not null default 'PUBLIC' check (bio_visibility in ('PUBLIC', 'FOLLOWERS', 'PRIVATE')),
    add column level_visibility varchar(9) not null default 'PUBLIC' check (level_visibility in ('PUBLIC', 'FOLLOWERS', 'PRIVATE')),
    add column searchable boolean not null default true,
    add column privacy_updated_at timestamptz,
    add column nickname_changed_at timestamptz;

create index profile_searchable_nickname_idx on profile (nickname varchar_pattern_ops) where searchable;
