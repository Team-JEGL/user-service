alter table profile alter column nickname set default
    ('user_' || right(replace(gen_random_uuid()::text, '-', ''), 15));

-- The legacy prefix was configurable. User-chosen nicknames cannot be as long as a UUID.
update profile
set nickname = default, revision = revision + 1, updated_at = statement_timestamp()
where nickname_changed_at is null
    and right(nickname, 36) = user_id::text;
