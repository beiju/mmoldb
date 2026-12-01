// entities.rs and versions.rs (as of this writing) contain exactly equivalent functions
// for the two different tables. They do need to be different tables because there are
// database-layer functions that treat them differently.

use crate::QueryError;
use crate::data_schema::data::feed_event_versions::dsl as feed_event_versions_dsl;
use crate::data_schema::data::feed_events::dsl as feed_events_dsl;
use crate::data_schema::data::versions::dsl as versions_dsl;
use crate::models::{DbFeedEvent, DbVersionIngestLog, NewFeedEvent, NewFeedEventVersion, NewVersion, OwningNewFeedEvent};
use chron::ChronEntity;
use chrono::NaiveDateTime;
use diesel::{PgConnection, prelude::*};
use itertools::Itertools;
use tracing::{error, info};

pub fn get_latest_raw_version_cursor(
    conn: &mut PgConnection,
    kind: &str,
) -> QueryResult<Option<(NaiveDateTime, String)>> {
    versions_dsl::versions
        .filter(versions_dsl::kind.eq(kind))
        .select((versions_dsl::valid_from, versions_dsl::entity_id))
        .order_by((
            versions_dsl::valid_from.desc(),
            versions_dsl::entity_id.desc(),
        ))
        .limit(1)
        .get_result(conn)
        .optional()
}

pub fn get_latest_combined_feed_event_version_cursor(
    conn: &mut PgConnection,
) -> QueryResult<Option<(NaiveDateTime, String)>> {
    feed_events_dsl::feed_events
        .select((feed_events_dsl::timestamp, feed_events_dsl::event_id))
        .order_by((
            feed_events_dsl::timestamp.desc(),
            feed_events_dsl::event_id.desc(),
        ))
        .limit(1)
        .get_result(conn)
        .optional()
}

pub fn insert_versions_one_error<'v>(
    conn: &mut PgConnection,
    versions: &'v [ChronEntity<serde_json::Value>],
) -> Result<usize, (&'v ChronEntity<serde_json::Value>, QueryError)> {
    match insert_versions(conn, versions) {
        Ok(result) => Ok(result),
        Err(e) => {
            error!("Narrowing down version insert error: {:?}", e);
            let split_at = versions.len() / 2;
            let first_half = &versions[..split_at];
            let second_half = &versions[split_at..];
            assert_eq!(first_half.len() + second_half.len(), versions.len());
            if first_half.is_empty() {
                info!(
                    "Error inserting batch of {} versions. Trying to insert one...",
                    versions.len()
                );
                // Then second_half must contain the one and only version
                assert_eq!(second_half.len(), 1);
                insert_versions(conn, second_half).map_err(|e| (&second_half[0], e))
            } else {
                info!(
                    "Error inserting batch of {} versions. Trying to insert the first {}...",
                    versions.len(),
                    first_half.len()
                );
                let size1 = insert_versions_one_error(conn, first_half)?;
                info!(
                    "First half succeeded. Trying to insert the last {}...",
                    second_half.len()
                );
                let size2 = insert_versions_one_error(conn, second_half)?;
                error!(
                    "Both halves succeeded, but we're already in the error branch. One of the halves should have failed!"
                );
                Ok(size1 + size2)
            }
        }
    }
}

pub fn insert_versions(
    conn: &mut PgConnection,
    versions: &[ChronEntity<serde_json::Value>],
) -> QueryResult<usize> {
    let new_versions = versions
        .iter()
        .map(|v| NewVersion {
            kind: &v.kind,
            entity_id: &v.entity_id,
            valid_from: v.valid_from.naive_utc(),
            data: &v.data,
        })
        .collect_vec();

    diesel::copy_from(versions_dsl::versions)
        .from_insertable(&new_versions)
        .execute(conn)
}

pub fn insert_feed_event_versions(
    conn: &mut PgConnection,
    kind: &str,
    versions: &[(String, i32, NaiveDateTime, serde_json::Value)],
) -> QueryResult<usize> {
    let new_versions = versions
        .iter()
        .map(|(id, idx, dt, v)| NewFeedEventVersion {
            kind,
            entity_id: id,
            feed_event_index: *idx,
            valid_from: *dt,
            data: v,
        })
        .collect_vec();

    diesel::copy_from(feed_event_versions_dsl::feed_event_versions)
        .from_insertable(&new_versions)
        .execute(conn)
}

pub fn insert_feed_events(
    conn: &mut PgConnection,
    versions: &[(String, String, String, NaiveDateTime, serde_json::Value)],
) -> QueryResult<usize> {
    let new_versions = versions
        .iter()
        .map(
            |(event_id, subject_type, subject_id, timestamp, data)| NewFeedEvent {
                event_id,
                subject_type,
                subject_id,
                timestamp: *timestamp,
                data,
            },
        )
        .collect_vec();

    diesel::copy_from(feed_events_dsl::feed_events)
        .from_insertable(&new_versions)
        .execute(conn)
}

pub fn insert_lost_feed_events(
    conn: &mut PgConnection,
    versions: &[OwningNewFeedEvent],
) -> QueryResult<usize> {
    diesel::insert_into(feed_events_dsl::feed_events)
        .values(versions)
        .on_conflict_do_nothing()
        .execute(conn)
}


fn add_issues_to_feed_events(conn: &mut PgConnection, version_kind: &str, events: impl IntoIterator<Item = DbFeedEvent>, ids: &[String]) -> QueryResult<Vec<(DbFeedEvent, Vec<DbVersionIngestLog>)>> {
    use crate::info_schema::info::version_ingest_log::dsl as vil_dsl;

    // Note that it's not enough to de-distinct the query that returns ids_with_issues,
    // because we want to also include info logs from events that have error logs
    let mut logs_for_events_with_issues = vil_dsl::version_ingest_log
        .filter(vil_dsl::kind.eq(&version_kind))
        .filter(vil_dsl::entity_id.eq_any(ids))
        .select(DbVersionIngestLog::as_select())
        .order((
            // The order must match that of events_with_issues so we can
            // associate events with logs, BUT IN REVERSE BECAUSE WE'RE POPPING
            vil_dsl::entity_id.desc(),
            vil_dsl::valid_from.desc(),
            // After that, order by log index for proper display (in reverse,
            // because associating logs with events also reverses event order
            vil_dsl::log_index.desc(),
        ))
        .get_results::<DbVersionIngestLog>(conn)?;

    let events_and_logs = events.into_iter()
        .map(|event| {
            let mut logs_for_this_event = Vec::new();
            while let Some(log) = logs_for_events_with_issues.pop_if(|l| l.entity_id == event.event_id) {
                logs_for_this_event.push(log);
            }
            (event, logs_for_this_event)
        })
        .collect();

    assert_eq!(logs_for_events_with_issues.len(), 0);

    Ok(events_and_logs)
}

pub fn feed_events(
    conn: &mut PgConnection,
    kind: &str,
    limit: i64,
) -> QueryResult<Vec<(DbFeedEvent, Vec<DbVersionIngestLog>)>> {
    let version_kind = format!("{kind}_feed");

    let events = feed_events_dsl::feed_events
        .select(DbFeedEvent::as_select())
        // Ordering is important to associate events with logs
        // Timestamp should be redundant but it can't hurt
        .order((feed_events_dsl::event_id.asc(), feed_events_dsl::timestamp.asc()))
        .limit(limit)
        .get_results::<DbFeedEvent>(conn)?;

    // TODO Do this without clone
    let ids = events.iter().map(|event| event.event_id.clone()).collect::<Vec<_>>();

    add_issues_to_feed_events(conn, &version_kind, events, &ids)
}

pub fn feed_events_with_issues(
    conn: &mut PgConnection,
    kind: &str,
    limit: i64,
) -> QueryResult<Vec<(DbFeedEvent, Vec<DbVersionIngestLog>)>> {
    use crate::info_schema::info::version_ingest_log::dsl as vil_dsl;

    let version_kind = format!("{kind}_feed");

    // Don't know how to do CTE with diesel (or even if you can), so I'm doing it in the app logic
    let ids_with_issues = vil_dsl::version_ingest_log
        .filter(vil_dsl::kind.eq(&version_kind))
        .filter(vil_dsl::log_level.lt(3))
        .select(vil_dsl::entity_id)
        .distinct()
        .limit(limit)
        .order(vil_dsl::entity_id.asc())
        .get_results::<String>(conn)?;

    let events_with_issues = feed_events_dsl::feed_events
        .filter(feed_events_dsl::event_id.eq_any(&ids_with_issues))
        .select(DbFeedEvent::as_select())
        // Ordering is important to associate events with logs
        // Timestamp should be redundant but it can't hurt
        .order((feed_events_dsl::event_id.asc(), feed_events_dsl::timestamp.asc()))
        .get_results::<DbFeedEvent>(conn)?;

    add_issues_to_feed_events(conn, &version_kind, events_with_issues, &ids_with_issues)
}