-- the new consumption contest message doesn't say how many tokens were earned
alter table data.consumption_contests
    alter column batting_team_tokens set not null,
    alter column defending_team_tokens set not null;