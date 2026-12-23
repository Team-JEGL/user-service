-- A revocation event that arrives before its grant (title.award.revoked.v1) records who and what it
-- revoked, so the late grant can be checked against it and sent to the DLT on a mismatch.
-- Rows written before this migration, and tombstones from internal deactivation, keep null here.
alter table profile_award_tombstone
    add column user_id uuid,
    add column title_id uuid,
    add constraint profile_award_tombstone_subject_check
        check ((user_id is null) = (title_id is null));
