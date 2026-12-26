set local lock_timeout = '5s';

alter table profile_badge_ownership
    validate constraint profile_badge_ownership_event_version_check;

alter table profile_award_tombstone
    validate constraint profile_award_tombstone_subject_check;
