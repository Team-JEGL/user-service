alter table profile alter column nickname set default
    ('user_' || right(replace(gen_random_uuid()::text, '-', ''), 15));

-- Only replace defaults on untouched profiles. Older edits did not record nickname provenance.
update profile
set nickname = default, revision = revision + 1, updated_at = statement_timestamp()
where revision = 0
    and nickname_changed_at is null
    and right(nickname, 36) = user_id::text;
