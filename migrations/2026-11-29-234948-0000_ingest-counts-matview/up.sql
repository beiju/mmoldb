create function info.start_of_history()
    returns timestamp without time zone
    language SQL
    immutable
AS $$
select timestamp without time zone '2025-04-22T20:14:09.908000Z'
$$;

create materialized view info.ingest_counts as
with versions_with_issues as (
    select vil.kind, vil.entity_id, vil.valid_from
    from info.version_ingest_log vil
    where vil.log_level < 3
    group by vil.kind, vil.entity_id, vil.valid_from
), games_with_issues as (
    select eil.game_id, eil.log_level=0 as is_fatal
    from info.event_ingest_log eil
    where eil.log_level < 3
    group by eil.game_id, is_fatal
)
select fee.kind, bucket_index, fee.processed, fee.skipped, fee.has_issues, count(*) as count
from (select fe.subject_type || '_feed_event' as kind,
             timespan_bucket(fe.timestamp, info.start_of_history(),
                             (now() - info.start_of_history()) / 800) as bucket_index,
             fep.event_id is not null as processed,
             coalesce(fep.skipped, false) as skipped,
             -- versions_with_issues has kind=subject_type || '_feed', entity_id=event_id, and valid_from=timestamp
             exists(select 1 from versions_with_issues vwi where vwi.kind=fe.subject_type || '_feed' and vwi.entity_id=fe.event_id and vwi.valid_from=fe.timestamp) as has_issues
      from data.feed_events fe
               left join data.feed_events_processed fep on fep.event_id=fe.event_id
     ) fee
group by fee.kind, bucket_index, fee.processed, fee.skipped, fee.has_issues

union all

select vee.kind, bucket_index, vee.processed, vee.skipped, vee.has_issues, count(*) as count
from (select ve.kind,
             timespan_bucket(ve.valid_from, info.start_of_history(),
                             (now() - info.start_of_history()) / 800) as bucket_index,
             vp.entity_id is not null as processed,
             coalesce(vp.skipped, false) as skipped,
             exists(select 1 from versions_with_issues vwi where vwi.kind=ve.kind and vwi.entity_id=ve.entity_id and vwi.valid_from=ve.valid_from) as has_issues
      from data.versions ve
               left join data.versions_processed vp on vp.kind=ve.kind and vp.entity_id=ve.entity_id and vp.valid_from=ve.valid_from
     ) vee
group by vee.kind, bucket_index, vee.processed, vee.skipped, vee.has_issues

union all

select 'game' as kind, bucket_index, ene.processed, ene.skipped, ene.has_issues, count(*) as count
from (select timespan_bucket(en.valid_from, info.start_of_history(),
                             (now() - info.start_of_history()) / 800) as bucket_index,
             g.id is not null as processed,
             coalesce(g.is_ongoing, false) as skipped,
             exists(select 1 from games_with_issues gwi where gwi.game_id=g.id) as has_issues
      from data.entities en
               left join data.games g on g.mmolb_game_id=en.entity_id and g.from_version=en.valid_from
     ) ene
group by bucket_index, ene.processed, ene.skipped, ene.has_issues;

-- index is necessary to enable concurrent refresh
create unique index ingest_counts_unique on info.ingest_counts(
    kind,
    bucket_index,
    processed,
    skipped,
    has_issues
);