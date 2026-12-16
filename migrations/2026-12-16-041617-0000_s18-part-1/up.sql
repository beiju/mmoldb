-- sysadmin is responsible for ensuring there are no nulls
alter table data.consumption_contests
    alter column batting_team_tokens drop not null,
    alter column defending_team_tokens drop not null;