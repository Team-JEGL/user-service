-- Latest known exposure state per badge/title definition (D-V41-132), not per award.
-- A definition without a row has no known state and must be treated as HIDDEN, never as PUBLIC,
-- so visibility deliberately has no default.
set local lock_timeout = '5s';

create table profile_definition_exposure (
    award_kind varchar(8) not null check (award_kind in ('BADGE', 'TITLE')),
    definition_id uuid not null,
    visibility varchar(8) not null check (visibility in ('PUBLIC', 'HIDDEN')),
    version bigint not null check (version >= 1),
    updated_at timestamptz not null default current_timestamp,
    primary key (award_kind, definition_id)
);
