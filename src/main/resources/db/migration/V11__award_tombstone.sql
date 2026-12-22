-- Records an award that was revoked/deactivated before its grant event arrived.
-- A later (or re-delivered) grant for the same award is stored in this terminal status
-- instead of ACTIVE, so out-of-order delivery cannot resurrect a revoked award.
create table profile_award_tombstone (
    award_kind varchar(8) not null check (award_kind in ('BADGE', 'TITLE')),
    award_id uuid not null,
    status varchar(16) not null check (status in ('REVOKED', 'EXPIRED', 'INACTIVE')),
    -- Version of the revocation event once a revocation event contract exists (R1); null until then.
    event_version bigint check (event_version is null or event_version >= 1),
    occurred_at timestamptz not null default current_timestamp,
    primary key (award_kind, award_id)
);
