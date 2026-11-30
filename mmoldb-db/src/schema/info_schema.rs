// @generated automatically by Diesel CLI.

pub mod info {
    diesel::view! {
        info.entities_count {
            kind -> Nullable<Text>,
            count -> Nullable<Int8>,
        }
    }

    diesel::view! {
        info.entities_with_issues_count {
            kind -> Nullable<Text>,
            entities_with_issues -> Nullable<Int8>,
        }
    }

    diesel::table! {
        info.event_ingest_log (id) {
            id -> Int8,
            game_id -> Int8,
            game_event_index -> Nullable<Int4>,
            log_index -> Int4,
            log_level -> Int4,
            log_text -> Text,
        }
    }

    diesel::view! {
        info.ingest_counts {
            kind -> Nullable<Text>,
            bucket_index -> Nullable<Int4>,
            processed -> Nullable<Bool>,
            skipped -> Nullable<Bool>,
            has_issues -> Nullable<Bool>,
            count -> Nullable<Int8>,
        }
    }

    diesel::view! {
        info.raw_events {
            valid_from -> Nullable<Timestamp>,
            mmolb_game_id -> Nullable<Text>,
            game_event_index -> Nullable<Int8>,
            event_text -> Nullable<Text>,
            game_raw -> Nullable<Jsonb>,
            event_raw -> Nullable<Jsonb>,
        }
    }

    diesel::table! {
        info.version_ingest_log (id) {
            id -> Int8,
            kind -> Text,
            entity_id -> Text,
            valid_from -> Timestamp,
            log_index -> Int4,
            log_level -> Int4,
            log_text -> Text,
        }
    }

    diesel::joinable!(event_ingest_log -> crate::data_schema::data::games (game_id));

    diesel::allow_tables_to_appear_in_same_query!(
        entities_count,
        entities_with_issues_count,
        event_ingest_log,
        ingest_counts,
        raw_events,
        version_ingest_log,
    );
}
