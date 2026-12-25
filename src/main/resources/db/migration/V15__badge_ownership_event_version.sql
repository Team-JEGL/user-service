set local lock_timeout = '5s';

alter table profile_badge_ownership
    add column event_version bigint not null default 1;

alter table profile_badge_ownership
    add constraint profile_badge_ownership_event_version_check
        check (event_version >= 1) not valid;
