alter table profile
    add column ai_config_version bigint;

update profile
set ai_config_version = 1
where actor_kind = 'AI'
  and ai_config_version is null;

alter table profile
    add constraint profile_ai_config_version_check check (
        (actor_kind = 'HUMAN' and ai_config_version is null) or
        (actor_kind = 'AI' and ai_config_version is not null and ai_config_version >= 1)
    );

create function enforce_profile_ai_invariants()
returns trigger
language plpgsql
as $$
begin
    if new.actor_kind <> old.actor_kind then
        raise exception 'profile.actor_kind is immutable' using errcode = '23514';
    end if;
    if old.actor_kind = 'AI' and new.ai_config_version < old.ai_config_version then
        raise exception 'profile.ai_config_version cannot decrease' using errcode = '23514';
    end if;
    return new;
end;
$$;

create trigger profile_ai_invariants
    before update on profile
    for each row
    execute function enforce_profile_ai_invariants();
