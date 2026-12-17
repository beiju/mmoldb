-- sysadmin is responsible for ensuring there are no nulls
alter table data.consumption_contests
    alter column batting_team_tokens drop not null,
    alter column defending_team_tokens drop not null;

create table data.temporary_corruptions (
    -- bookkeeping
    id bigserial primary key not null,
    event_id bigint references data.events on delete cascade not null,

    -- actual data
    player_name text not null,

    unique (event_id)
);

create table data.wither_eruptions (
    -- bookkeeping
    id bigserial primary key not null,
    event_id bigint references data.events on delete cascade not null,

    -- actual data
    player_name text not null,

    unique (event_id)
);

create table data.judgment_laws (
    -- bookkeeping
    id bigserial primary key not null,
    game_id bigint references data.games on delete cascade not null,
    inning integer not null,
    top_of_inning boolean not null,

    -- actual data
    banned_fair_ball_type bigint references taxa.fair_ball_type, -- null => this law doesn't ban a fair ball type
    banned_event_type bigint references taxa.event_type, -- null => this law doesn't ban an event type
    banned_hit_base integer, -- null => this law doesn't ban a hit base
    banned_sacrifice_flies boolean not null, -- doesn't have to be nullable because false == null
    banned_balls_in_play boolean not null, -- doesn't have to be nullable because false == null
    tokens_for_runs integer, -- null => this law doesn't score tokens for runs

    unique (game_id, inning, top_of_inning)
);
