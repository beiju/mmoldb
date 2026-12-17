-- sysadmin is responsible for ensuring there are no nulls
alter table data.consumption_contests
    alter column batting_team_tokens drop not null,
    alter column defending_team_tokens drop not null;

create table data.temporary_corruptions (
    -- bookkeeping
    id bigserial primary key not null,
    event_id bigint references data.events on delete cascade not null,
    on_fair_ball boolean not null,

    -- actual data
    player_name text not null,

    unique (event_id, on_fair_ball)
);

create table data.wither_eruptions (
    -- bookkeeping
    id bigserial primary key not null,
    event_id bigint references data.events on delete cascade not null,
    on_fair_ball boolean not null,

    -- actual data
    player_name text not null,

    unique (event_id, on_fair_ball)
);
