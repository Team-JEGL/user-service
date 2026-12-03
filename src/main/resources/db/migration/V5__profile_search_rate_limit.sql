create table profile_search_budget (
    window_start timestamptz not null,
    subject text not null,
    requests integer not null,
    primary key (window_start, subject)
);
