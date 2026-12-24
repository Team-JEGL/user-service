set local lock_timeout = '5s';

alter table profile
    validate constraint profile_actor_tags_check;
