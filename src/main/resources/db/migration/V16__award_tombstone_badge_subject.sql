-- Extends profile_award_tombstone so badge.award.revoked.v1 tombstones can also record
-- who and what was revoked, matching V12 for titles.
set local lock_timeout = '5s';

alter table profile_award_tombstone
    add column badge_id uuid;

alter table profile_award_tombstone
    drop constraint profile_award_tombstone_subject_check;

alter table profile_award_tombstone
    add constraint profile_award_tombstone_subject_check
        check (
            (award_kind = 'TITLE' and badge_id is null and (user_id is null) = (title_id is null)) or
            (award_kind = 'BADGE' and title_id is null and (user_id is null) = (badge_id is null))
        ) not valid;
