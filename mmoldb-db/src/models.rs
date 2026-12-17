use chrono::NaiveDateTime;
use diesel::prelude::*;
use one_au::OneAu;
use serde::Serialize;

#[derive(Insertable)]
#[diesel(table_name = crate::data_schema::data::versions)]
#[diesel(treat_none_as_default_value = false, primary_key(kind, entity_id))]
pub struct NewVersion<'a> {
    pub kind: &'a str,
    pub entity_id: &'a str,
    pub valid_from: NaiveDateTime,
    // New versions always have null valid_until, and it's set later by a database function
    pub data: &'a serde_json::Value,
}

#[derive(Debug, Identifiable, Queryable, Selectable, QueryableByName)]
#[diesel(table_name = crate::data_schema::data::versions)]
#[diesel(check_for_backend(diesel::pg::Pg), primary_key(kind, entity_id))]
pub struct DbVersion {
    pub kind: String,
    pub entity_id: String,
    pub valid_from: NaiveDateTime,
    // TODO Rename this column valid_until in the database
    pub valid_to: Option<NaiveDateTime>,
    pub data: serde_json::Value,
}

#[derive(Insertable)]
#[diesel(table_name = crate::data_schema::data::feed_event_versions)]
#[diesel(
    treat_none_as_default_value = false,
    primary_key(kind, entity_id, feed_event_index)
)]
pub struct NewFeedEventVersion<'a> {
    pub kind: &'a str,
    pub entity_id: &'a str,
    pub feed_event_index: i32,
    pub valid_from: NaiveDateTime,
    pub data: &'a serde_json::Value,
}

#[derive(Debug, Identifiable, Queryable, Selectable, QueryableByName)]
#[diesel(table_name = crate::data_schema::data::feed_event_versions)]
#[diesel(
    check_for_backend(diesel::pg::Pg),
    primary_key(kind, entity_id, feed_event_index)
)]
pub struct DbFeedEventVersion {
    pub kind: String,
    pub entity_id: String,
    pub feed_event_index: i32,
    pub valid_from: NaiveDateTime,
    pub data: serde_json::Value,
}

#[derive(Insertable)]
#[diesel(table_name = crate::data_schema::data::feed_events)]
#[diesel(treat_none_as_default_value = false, primary_key(event_id, timestamp))]
pub struct NewFeedEvent<'a> {
    pub event_id: &'a str,
    pub subject_type: &'a str,
    pub subject_id: &'a str,
    pub timestamp: NaiveDateTime,
    pub data: &'a serde_json::Value,
}

#[derive(Insertable, Debug)]
#[diesel(table_name = crate::data_schema::data::feed_events)]
#[diesel(treat_none_as_default_value = false, primary_key(event_id, timestamp))]
pub struct OwningNewFeedEvent {
    pub event_id: String,
    pub subject_type: &'static str,
    pub subject_id: String,
    pub timestamp: NaiveDateTime,
    pub data: serde_json::Value,
}

#[derive(Debug, Identifiable, Queryable, Selectable, QueryableByName, Serialize)]
#[diesel(table_name = crate::data_schema::data::feed_events)]
#[diesel(check_for_backend(diesel::pg::Pg), primary_key(event_id, timestamp))]
pub struct DbFeedEvent {
    pub event_id: String,
    pub subject_type: String,
    pub subject_id: String,
    pub timestamp: NaiveDateTime,
    pub data: serde_json::Value,
}

#[derive(Debug, Insertable)]
#[diesel(table_name = crate::data_schema::data::weather)]
pub struct NewWeather<'a> {
    pub name: &'a str,
    pub emoji: &'a str,
    pub tooltip: &'a str,
}

#[derive(Debug, Clone, Identifiable, Queryable, Selectable, QueryableByName, Serialize)]
#[diesel(table_name = crate::data_schema::data::weather)]
#[diesel(check_for_backend(diesel::pg::Pg))]
pub struct DbWeather {
    pub id: i64,
    pub name: String,
    pub emoji: String,
    pub tooltip: String,
}

#[derive(Debug, Insertable)]
#[diesel(table_name = crate::data_schema::data::games)]
pub struct NewGame<'a> {
    pub mmolb_game_id: &'a str,
    pub weather: i64,
    pub season: i32,
    pub day: Option<i32>,
    pub superstar_day: Option<i32>,
    pub away_team_emoji: &'a str,
    pub away_team_name: &'a str,
    pub away_team_mmolb_id: &'a str,
    pub away_team_final_score: Option<i32>,
    pub away_manager_name: Option<&'a str>,
    pub home_team_emoji: &'a str,
    pub home_team_name: &'a str,
    pub home_team_mmolb_id: &'a str,
    pub home_team_final_score: Option<i32>,
    pub home_manager_name: Option<&'a str>,
    pub is_ongoing: bool,
    pub stadium_name: Option<&'a str>,
    pub from_version: NaiveDateTime,
    pub home_team_earned_coins: Option<i32>,
    pub away_team_earned_coins: Option<i32>,
    pub home_team_photo_contest_top_scorer: Option<&'a str>,
    pub home_team_photo_contest_score: Option<i32>,
    pub away_team_photo_contest_top_scorer: Option<&'a str>,
    pub away_team_photo_contest_score: Option<i32>,
    pub pollen_count: Option<i64>,
}

#[derive(Identifiable, Queryable, Selectable, QueryableByName)]
#[diesel(table_name = crate::data_schema::data::games)]
#[diesel(check_for_backend(diesel::pg::Pg))]
pub struct DbGame {
    pub id: i64,
    pub mmolb_game_id: String,
    pub season: i32,
    pub day: Option<i32>,
    pub superstar_day: Option<i32>,
    pub away_team_emoji: String,
    pub away_team_name: String,
    pub away_team_mmolb_id: String,
    pub away_manager_name: Option<String>,
    pub home_team_emoji: String,
    pub home_team_name: String,
    pub home_team_mmolb_id: String,
    pub home_manager_name: Option<String>,
    pub is_ongoing: bool,
    pub stadium_name: Option<String>,
    pub from_version: NaiveDateTime,
    pub home_team_final_score: Option<i32>,
    pub away_team_final_score: Option<i32>,
    pub home_team_earned_coins: Option<i32>,
    pub away_team_earned_coins: Option<i32>,
    pub home_team_photo_contest_top_scorer: Option<String>,
    pub home_team_photo_contest_score: Option<i32>,
    pub away_team_photo_contest_top_scorer: Option<String>,
    pub away_team_photo_contest_score: Option<i32>,
    pub pollen_count: Option<i64>,
}

#[derive(Insertable)]
#[diesel(table_name = crate::data_schema::data::events)]
#[diesel(treat_none_as_default_value = false)]
pub struct NewEvent<'a> {
    pub game_id: i64,
    pub game_event_index: i32,
    pub fair_ball_event_index: Option<i32>,
    pub inning: i32,
    pub top_of_inning: bool,
    pub event_type: i64,
    pub hit_base: Option<i64>,
    pub fair_ball_type: Option<i64>,
    pub fair_ball_direction: Option<i64>,
    pub fair_ball_fielder_name: Option<&'a str>,
    pub fielding_error_type: Option<i64>,
    pub pitch_type: Option<i64>,
    pub pitch_speed: Option<f64>,
    pub pitch_zone: Option<i32>,
    pub described_as_sacrifice: Option<bool>,
    pub is_toasty: Option<bool>,
    pub balls_before: i32,
    pub strikes_before: i32,
    pub outs_before: i32,
    pub outs_after: i32,
    pub errors_before: i32,
    pub errors_after: i32,
    pub away_team_score_before: i32,
    pub away_team_score_after: i32,
    pub home_team_score_before: i32,
    pub home_team_score_after: i32,
    pub pitcher_name: &'a str,
    pub pitcher_count: i32,
    pub batter_name: &'a str,
    pub batter_count: i32,
    pub batter_subcount: i32,
    pub home_run_distance: Option<i32>,
    pub is_surprise_strike: Option<bool>,
}
#[derive(Queryable, Selectable, Identifiable)]
#[diesel(table_name = crate::data_schema::data::events)]
#[diesel(check_for_backend(diesel::pg::Pg))]
pub struct DbEvent {
    pub id: i64,
    pub game_id: i64,
    pub game_event_index: i32,
    pub fair_ball_event_index: Option<i32>,
    pub inning: i32,
    pub top_of_inning: bool,
    pub event_type: i64,
    pub hit_base: Option<i64>,
    pub fair_ball_type: Option<i64>,
    pub fair_ball_direction: Option<i64>,
    pub fair_ball_fielder_name: Option<String>,
    pub fielding_error_type: Option<i64>,
    pub pitch_type: Option<i64>,
    pub pitch_speed: Option<f64>,
    pub pitch_zone: Option<i32>,
    pub described_as_sacrifice: Option<bool>,
    pub is_toasty: Option<bool>,
    pub balls_before: i32,
    pub strikes_before: i32,
    pub away_team_score_before: i32,
    pub away_team_score_after: i32,
    pub home_team_score_before: i32,
    pub home_team_score_after: i32,
    pub outs_before: i32,
    pub outs_after: i32,
    pub errors_before: i32,
    pub errors_after: i32,
    pub pitcher_name: String,
    pub pitcher_count: i32,
    pub batter_name: String,
    pub batter_count: i32,
    pub batter_subcount: i32,
    pub home_run_distance: Option<i32>,
    pub is_surprise_strike: Option<bool>,
}

#[derive(Insertable)]
#[diesel(table_name = crate::info_schema::info::event_ingest_log)]
#[diesel(treat_none_as_default_value = false)]
pub struct NewEventIngestLog<'a> {
    // Compound key
    pub game_id: i64,
    pub game_event_index: Option<i32>,
    pub log_index: i32,

    // Data
    pub log_level: i32,
    pub log_text: &'a str,
}

#[derive(Identifiable, Queryable, Selectable)]
#[diesel(table_name = crate::info_schema::info::event_ingest_log)]
#[diesel(check_for_backend(diesel::pg::Pg))]
pub struct DbEventIngestLog {
    pub id: i64,
    pub game_id: i64,
    pub game_event_index: Option<i32>,
    pub log_index: i32,
    pub log_level: i32,
    pub log_text: String,
}

#[derive(Insertable)]
#[diesel(table_name = crate::data_schema::data::event_baserunners)]
#[diesel(treat_none_as_default_value = false)]
pub struct NewBaserunner<'a> {
    pub event_id: i64,
    pub baserunner_name: &'a str,
    pub base_before: Option<i64>,
    pub base_after: i64,
    pub is_out: bool,
    pub base_description_format: Option<i64>,
    pub steal: bool,
    pub source_event_index: Option<i32>,
    pub is_earned: bool,
    pub assassinated_by: Option<&'a str>,
    pub assassinated_on_fair_ball: Option<bool>,
}

#[derive(Identifiable, Queryable, Selectable, Associations)]
#[diesel(belongs_to(DbEvent, foreign_key = event_id))]
#[diesel(table_name = crate::data_schema::data::event_baserunners)]
#[diesel(check_for_backend(diesel::pg::Pg))]
pub struct DbRunner {
    pub id: i64,
    pub event_id: i64,
    pub baserunner_name: String,
    pub base_before: Option<i64>,
    pub base_after: i64,
    pub is_out: bool,
    pub base_description_format: Option<i64>,
    pub steal: bool,
    pub source_event_index: Option<i32>,
    pub is_earned: bool,
    pub assassinated_by: Option<String>,
    pub assassinated_on_fair_ball: Option<bool>,
}

#[derive(Insertable)]
#[diesel(table_name = crate::data_schema::data::event_fielders)]
#[diesel(treat_none_as_default_value = false)]
pub struct NewFielder<'a> {
    pub event_id: i64,
    pub fielder_name: &'a str,
    pub fielder_slot: i64,
    pub play_order: i32,
    pub was_double_trouble: Option<bool>,
    pub used_jetpack: Option<bool>,
}

#[derive(Identifiable, Queryable, Selectable, Associations)]
#[diesel(belongs_to(DbEvent, foreign_key = event_id))]
#[diesel(table_name = crate::data_schema::data::event_fielders)]
#[diesel(check_for_backend(diesel::pg::Pg))]
pub struct DbFielder {
    pub id: i64,
    pub event_id: i64,
    pub fielder_name: String,
    pub fielder_slot: i64,
    pub play_order: i32,
    pub was_double_trouble: Option<bool>,
    pub used_jetpack: Option<bool>,
}

#[derive(Queryable, Selectable, Serialize)]
#[diesel(table_name = crate::meta_schema::meta::schemata)]
#[diesel(check_for_backend(diesel::pg::Pg))]
pub struct DbSchema {
    pub catalog_name: Option<String>,
    pub schema_name: Option<String>,
}

#[derive(Queryable, Selectable)]
#[diesel(table_name = crate::meta_schema::meta::tables)]
#[diesel(check_for_backend(diesel::pg::Pg))]
pub struct RawDbTable {
    pub table_catalog: Option<String>,
    pub table_schema: Option<String>,
    pub table_name: Option<String>,
    pub table_type: Option<String>,
}

#[derive(Queryable, Selectable)]
#[diesel(table_name = crate::meta_schema::meta::columns)]
#[diesel(check_for_backend(diesel::pg::Pg))]
pub struct RawDbColumn {
    pub table_catalog: Option<String>,
    pub table_schema: Option<String>,
    pub table_name: Option<String>,
    pub column_name: Option<String>,
    pub ordinal_position: Option<i32>,
    pub column_default: Option<String>,
    pub column_is_nullable: Option<String>,
    pub data_type: Option<String>,
    pub character_maximum_length: Option<i32>,
    pub character_octet_length: Option<i32>,
    pub numeric_precision: Option<i32>,
    pub numeric_precision_radix: Option<i32>,
    pub numeric_scale: Option<i32>,
    pub datetime_precision: Option<i32>,
    pub interval_type: Option<String>,
    pub interval_precision: Option<i32>,
}

#[derive(Debug, Insertable)]
#[diesel(table_name = crate::data_schema::data::modifications)]
#[diesel(treat_none_as_default_value = false)]
pub struct NewModification<'a> {
    pub name: &'a str,
    pub emoji: &'a str,
    pub description: &'a str,
}

#[derive(Debug, Clone, Identifiable, Queryable, Selectable, QueryableByName, Serialize)]
#[diesel(table_name = crate::data_schema::data::modifications)]
#[diesel(check_for_backend(diesel::pg::Pg))]
pub struct DbModification {
    pub id: i64,
    pub name: String,
    pub emoji: String,
    pub description: String,
}

#[derive(Clone, Debug, Insertable, PartialEq, Default, OneAu)]
#[diesel(table_name = crate::data_schema::data::player_modification_versions)]
#[diesel(treat_none_as_default_value = false)]
pub struct NewPlayerModificationVersion<'a> {
    pub mmolb_player_id: &'a str,
    pub valid_from: NaiveDateTime,
    pub valid_until: Option<NaiveDateTime>,
    pub modification_type: i64,
    pub modification_index: i32,
    pub modification_id: i64,
}

#[derive(Debug, Clone, Identifiable, Queryable, Selectable, QueryableByName, Serialize)]
#[diesel(table_name = crate::data_schema::data::player_modification_versions)]
#[diesel(check_for_backend(diesel::pg::Pg))]
pub struct DbPlayerModificationVersion {
    pub id: i64,
    pub mmolb_player_id: String,
    pub valid_from: NaiveDateTime,
    pub valid_until: Option<NaiveDateTime>,
    pub modification_type: i64,
    pub modification_index: i32,
    pub modification_id: i64,
}

#[derive(Clone, Debug, Insertable, PartialEq, Default, OneAu)]
#[diesel(table_name = crate::data_schema::data::player_versions)]
#[diesel(treat_none_as_default_value = false)]
pub struct NewPlayerVersion<'a> {
    pub mmolb_player_id: &'a str,
    pub valid_from: NaiveDateTime,
    pub valid_until: Option<NaiveDateTime>,
    pub first_name: &'a str,
    pub last_name: &'a str,
    pub batting_handedness: Option<i64>,
    pub pitching_handedness: Option<i64>,
    pub home: &'a str,
    pub birthseason: i32,
    pub birthday_type: Option<i64>,
    pub birthday_day: Option<i32>,
    pub birthday_superstar_day: Option<i32>,
    pub likes: &'a str,
    pub dislikes: &'a str,
    pub number: i32,
    pub mmolb_team_id: Option<&'a str>,
    pub slot: Option<i64>,
    pub durability: Option<f64>,
    pub lesser_durability: Option<i32>,
    pub greater_durability: Option<i32>,
    pub priority: Option<f64>,
    pub xp: Option<i32>,
    pub name_suffix: Option<&'a str>,
    pub level: Option<i32>,
    pub planned_level: Option<i32>,
    pub play_level: Option<i32>,
    pub friends: Vec<&'a str>,
    pub num_modifications: i32,
    pub num_greater_boons: i32,
    pub num_lesser_boons: i32,
    pub num_pitch_types: i32,
    pub occupied_equipment_slots: Vec<&'a str>,
    pub included_report_categories: Vec<i64>,
    pub included_pitch_type_bonuses: Vec<i64>,
    pub included_pitch_category_bonuses: Vec<i64>,
}

#[derive(Debug, Clone, Identifiable, Queryable, Selectable, QueryableByName, Serialize)]
#[diesel(table_name = crate::data_schema::data::player_versions)]
#[diesel(check_for_backend(diesel::pg::Pg))]
pub struct DbPlayerVersion {
    pub id: i64,
    pub mmolb_player_id: String,
    pub valid_from: NaiveDateTime,
    pub valid_until: Option<NaiveDateTime>,
    pub first_name: String,
    pub last_name: String,
    pub batting_handedness: Option<i64>,
    pub pitching_handedness: Option<i64>,
    pub home: String,
    pub birthseason: i32,
    pub birthday_type: Option<i64>,
    pub birthday_day: Option<i32>,
    pub birthday_superstar_day: Option<i32>,
    pub likes: String,
    pub dislikes: String,
    pub number: i32,
    pub mmolb_team_id: Option<String>,
    pub slot: Option<i64>,
    pub durability: Option<f64>,
    pub lesser_durability: Option<i32>,
    pub greater_durability: Option<i32>,
    pub priority: Option<f64>,
    pub xp: Option<i32>,
    pub name_suffix: Option<String>,
    pub level: Option<i32>,
    pub planned_level: Option<i32>,
    pub play_level: Option<i32>,
    pub friends: Vec<Option<String>>,
    pub num_modifications: i32,
    pub num_greater_boons: i32,
    pub num_lesser_boons: i32,
    pub num_pitch_types: i32,
    pub occupied_equipment_slots: Vec<Option<String>>,
    pub included_report_categories: Vec<Option<i64>>,
    pub included_pitch_type_bonuses: Vec<Option<i64>>,
    pub included_pitch_category_bonuses: Vec<Option<i64>>,
}

#[derive(Debug, Identifiable, Queryable, Selectable, QueryableByName)]
#[diesel(table_name = crate::data_schema::data::player_attribute_augments)]
#[diesel(check_for_backend(diesel::pg::Pg))]
pub struct DbPlayerAttributeAugment {
    pub id: i64,
    pub mmolb_player_id: String,
    pub feed_event_id: String,
    pub time: NaiveDateTime,
    pub season: i32,
    pub day_type: Option<i64>,
    pub day: Option<i32>,
    pub superstar_day: Option<i32>,
    pub player_name: String,
    pub attribute: i64,
    pub value: i32,
}

#[derive(Clone, Debug, Insertable, PartialEq)]
#[diesel(table_name = crate::data_schema::data::player_attribute_augments)]
#[diesel(treat_none_as_default_value = false)]
pub struct NewPlayerAttributeAugment<'a> {
    pub mmolb_player_id: &'a str,
    pub feed_event_id: &'a str,
    pub time: NaiveDateTime,
    pub season: i32,
    pub day_type: Option<i64>,
    pub day: Option<i32>,
    pub superstar_day: Option<i32>,
    pub player_name: &'a str,
    pub attribute: i64,
    pub value: i32,
}

#[derive(Debug, Identifiable, Queryable, Selectable, QueryableByName)]
#[diesel(table_name = crate::data_schema::data::player_paradigm_shifts)]
#[diesel(check_for_backend(diesel::pg::Pg))]
pub struct DbPlayerParadigmShift {
    pub id: i64,
    pub mmolb_player_id: String,
    pub feed_event_id: String,
    pub time: NaiveDateTime,
    pub season: i32,
    pub day_type: Option<i64>,
    pub day: Option<i32>,
    pub superstar_day: Option<i32>,
    pub player_name: String,
    pub attribute: i64,
}

#[derive(Clone, Debug, Insertable, PartialEq)]
#[diesel(table_name = crate::data_schema::data::player_paradigm_shifts)]
#[diesel(treat_none_as_default_value = false)]
pub struct NewPlayerParadigmShift<'a> {
    pub mmolb_player_id: &'a str,
    pub feed_event_id: &'a str,
    pub time: NaiveDateTime,
    pub season: i32,
    pub day_type: Option<i64>,
    pub day: Option<i32>,
    pub superstar_day: Option<i32>,
    pub player_name: &'a str,
    pub attribute: i64,
}

#[derive(Debug, Identifiable, Queryable, Selectable, QueryableByName)]
#[diesel(table_name = crate::data_schema::data::player_recompositions)]
#[diesel(check_for_backend(diesel::pg::Pg))]
pub struct DbPlayerRecomposition {
    pub id: i64,
    pub mmolb_player_id: String,
    pub feed_event_id: String,
    pub inferred_event_index: Option<i32>,
    pub time: NaiveDateTime,
    pub season: i32,
    pub day_type: Option<i64>,
    pub day: Option<i32>,
    pub superstar_day: Option<i32>,
    pub player_name_before: String,
    pub player_name_after: String,
    pub reverts_recomposition: Option<NaiveDateTime>,
}

#[derive(Clone, Debug, Insertable, PartialEq)]
#[diesel(table_name = crate::data_schema::data::player_recompositions)]
#[diesel(treat_none_as_default_value = false)]
pub struct NewPlayerRecomposition<'a> {
    pub mmolb_player_id: &'a str,
    pub feed_event_id: &'a str,
    pub inferred_event_index: Option<i32>,
    pub time: NaiveDateTime,
    pub season: i32,
    pub day_type: Option<i64>,
    pub day: Option<i32>,
    pub superstar_day: Option<i32>,
    pub player_name_before: &'a str,
    pub player_name_after: &'a str,
    pub reverts_recomposition: Option<NaiveDateTime>,
}

#[derive(Debug, Identifiable, Queryable, Selectable, QueryableByName)]
#[diesel(table_name = crate::data_schema::data::player_report_versions)]
#[diesel(check_for_backend(diesel::pg::Pg))]
pub struct DbPlayerReportVersion {
    pub id: i64,
    pub mmolb_player_id: String,
    pub category: i64,
    pub valid_from: NaiveDateTime,
    pub valid_until: Option<NaiveDateTime>,
    pub season: Option<i32>,
    pub day_type: Option<i64>,
    pub day: Option<i32>,
    pub superstar_day: Option<i32>,
    pub quote: Option<String>,
    pub included_attributes: Vec<Option<i64>>,
}

#[derive(Clone, Debug, Insertable, PartialEq, Default, OneAu)]
#[diesel(table_name = crate::data_schema::data::player_report_versions)]
#[diesel(treat_none_as_default_value = false)]
pub struct NewPlayerReportVersion<'a> {
    pub mmolb_player_id: &'a str,
    pub category: i64,
    pub valid_from: NaiveDateTime,
    pub valid_until: Option<NaiveDateTime>,
    pub season: Option<i32>,
    pub day_type: Option<i64>,
    pub day: Option<i32>,
    pub superstar_day: Option<i32>,
    pub quote: Option<&'a str>,
    pub included_attributes: Vec<i64>,
}

#[derive(Debug, Identifiable, Queryable, Selectable, QueryableByName)]
#[diesel(table_name = crate::data_schema::data::player_report_attribute_versions)]
#[diesel(check_for_backend(diesel::pg::Pg))]
pub struct DbPlayerReportAttributeVersion {
    pub id: i64,
    pub mmolb_player_id: String,
    pub category: i64,
    pub attribute: i64,
    pub valid_from: NaiveDateTime,
    pub valid_until: Option<NaiveDateTime>,
    pub base_stars: Option<i32>,
    pub base_total: Option<f64>,
    pub base_subtotal: Option<f64>,
    pub modified_stars: Option<i32>,
    pub modified_total: Option<f64>,
}

#[derive(Clone, Debug, Insertable, PartialEq, Default, OneAu)]
#[diesel(table_name = crate::data_schema::data::player_report_attribute_versions)]
#[diesel(treat_none_as_default_value = false)]
pub struct NewPlayerReportAttributeVersion<'a> {
    pub mmolb_player_id: &'a str,
    pub category: i64,
    pub attribute: i64,
    pub valid_from: NaiveDateTime,
    pub valid_until: Option<NaiveDateTime>,
    pub base_stars: Option<i32>,
    pub base_total: Option<f64>,
    pub base_subtotal: Option<f64>,
    pub modified_stars: Option<i32>,
    pub modified_total: Option<f64>,
}

#[derive(Debug, Identifiable, Queryable, Selectable, QueryableByName)]
#[diesel(table_name = crate::data_schema::data::player_equipment_versions)]
#[diesel(check_for_backend(diesel::pg::Pg))]
pub struct DbPlayerEquipmentVersion {
    pub id: i64,
    pub mmolb_player_id: String,
    pub equipment_slot: String,
    pub valid_from: NaiveDateTime,
    pub valid_until: Option<NaiveDateTime>,
    pub emoji: String,
    pub name: String,
    pub special_type: Option<String>,
    pub description: Option<String>,
    pub rare_name: Option<String>,
    pub cost: Option<i32>,
    pub prefixes: Vec<Option<String>>,
    pub suffixes: Vec<Option<String>>,
    pub rarity: Option<String>,
    pub num_effects: i32,
    pub durability: Option<i32>,
    pub prefix_position_type: Option<i64>,
    pub specialized: Option<bool>,
    pub corrupted: bool,
}

#[derive(Clone, Debug, Insertable, PartialEq, Default, OneAu)]
#[diesel(table_name = crate::data_schema::data::player_equipment_versions)]
#[diesel(treat_none_as_default_value = false)]
pub struct NewPlayerEquipmentVersion<'a> {
    pub mmolb_player_id: &'a str,
    pub equipment_slot: String,
    pub valid_from: NaiveDateTime,
    pub valid_until: Option<NaiveDateTime>,
    pub emoji: String,
    pub name: String,
    pub special_type: Option<String>,
    pub description: Option<String>,
    pub rare_name: Option<String>,
    pub cost: Option<i32>,
    pub prefixes: Vec<String>,
    pub suffixes: Vec<String>,
    pub rarity: Option<String>,
    pub num_effects: i32,
    pub durability: Option<i32>,
    pub prefix_position_type: Option<i64>,
    pub specialized: Option<bool>,
    pub corrupted: bool,
}

#[derive(Debug, Identifiable, Queryable, Selectable, QueryableByName)]
#[diesel(table_name = crate::data_schema::data::player_equipment_effect_versions)]
#[diesel(check_for_backend(diesel::pg::Pg))]
pub struct DbPlayerEquipmentEffectVersion {
    pub id: i64,
    pub mmolb_player_id: String,
    pub equipment_slot: String,
    pub effect_index: i32,
    pub valid_from: NaiveDateTime,
    pub valid_until: Option<NaiveDateTime>,
    pub attribute: i64,
    pub effect_type: i64,
    pub value: f64,
    pub tier: Option<i32>,
    pub implicit: bool,
    pub zone: Option<i32>,
    pub phase: Option<i64>,
}

#[derive(Clone, Debug, Insertable, PartialEq, Default, OneAu)]
#[diesel(table_name = crate::data_schema::data::player_equipment_effect_versions)]
#[diesel(treat_none_as_default_value = false)]
pub struct NewPlayerEquipmentEffectVersion<'a> {
    pub mmolb_player_id: &'a str,
    pub equipment_slot: String,
    pub effect_index: i32,
    pub valid_from: NaiveDateTime,
    pub valid_until: Option<NaiveDateTime>,
    pub attribute: i64,
    pub effect_type: i64,
    pub value: f64,
    pub tier: Option<i32>,
    pub implicit: bool,
    pub zone: Option<i32>,
    pub phase: Option<i64>,
}

#[derive(Debug, Identifiable, Queryable, Selectable, QueryableByName)]
#[diesel(table_name = crate::data_schema::data::ejections)]
#[diesel(check_for_backend(diesel::pg::Pg))]
pub struct DbEjection {
    pub id: i64,
    pub event_id: i64,
    pub team_emoji: String,
    pub team_name: String,
    pub ejected_player_name: String,
    pub ejected_player_slot: i64,
    pub violation_type: String,
    pub reason: String,
    pub replacement_player_name: String,
    pub replacement_player_slot: Option<i64>,
}

#[derive(Clone, Debug, Insertable, PartialEq)]
#[diesel(table_name = crate::data_schema::data::ejections)]
#[diesel(treat_none_as_default_value = false)]
pub struct NewEjection<'a> {
    pub event_id: i64,
    pub team_emoji: &'a str,
    pub team_name: &'a str,
    pub ejected_player_name: &'a str,
    pub ejected_player_slot: i64,
    pub violation_type: String,
    pub reason: String,
    pub replacement_player_name: &'a str,
    pub replacement_player_slot: Option<i64>,
}

#[derive(Debug, Identifiable, Queryable, Selectable, QueryableByName)]
#[diesel(table_name = crate::data_schema::data::failed_ejections)]
#[diesel(check_for_backend(diesel::pg::Pg))]
pub struct DbFailedEjection {
    pub id: i64,
    pub event_id: i64,
    pub player_name_1: String,
    pub player_name_2: String,
}

#[derive(Clone, Debug, Insertable, PartialEq)]
#[diesel(table_name = crate::data_schema::data::failed_ejections)]
#[diesel(treat_none_as_default_value = false)]
pub struct NewFailedEjection<'a> {
    pub event_id: i64,
    pub player_name_1: &'a str,
    pub player_name_2: &'a str,
}

#[derive(Debug, Identifiable, Queryable, Selectable, QueryableByName)]
#[diesel(table_name = crate::data_schema::data::aurora_photos)]
#[diesel(check_for_backend(diesel::pg::Pg))]
pub struct DbAuroraPhoto {
    pub id: i64,
    pub event_id: i64,
    pub is_listed_first: bool,
    pub team_emoji: String,
    pub player_slot: i64,
    pub player_name: String,
}

#[derive(Clone, Debug, Insertable, PartialEq)]
#[diesel(table_name = crate::data_schema::data::aurora_photos)]
#[diesel(treat_none_as_default_value = false)]
pub struct NewAuroraPhoto<'a> {
    pub is_listed_first: bool,
    pub event_id: i64,
    pub team_emoji: &'a str,
    pub player_slot: i64,
    pub player_name: &'a str,
}

#[derive(Debug, Identifiable, Queryable, Selectable, QueryableByName, Serialize)]
#[diesel(table_name = crate::info_schema::info::version_ingest_log)]
#[diesel(check_for_backend(diesel::pg::Pg))]
pub struct DbVersionIngestLog {
    pub id: i64,
    pub kind: String,
    pub entity_id: String,
    pub valid_from: NaiveDateTime,
    pub log_index: i32,
    pub log_level: i32,
    pub log_text: String,
}

#[derive(Clone, Debug, Insertable, PartialEq)]
#[diesel(table_name = crate::info_schema::info::version_ingest_log)]
#[diesel(treat_none_as_default_value = false)]
pub struct NewVersionIngestLog<'a> {
    pub kind: &'a str,
    pub entity_id: &'a str,
    pub valid_from: NaiveDateTime,
    pub log_index: i32,
    pub log_level: i32,
    pub log_text: String,
}

#[derive(Clone, Debug, Insertable, PartialEq, Default, OneAu)]
#[diesel(table_name = crate::data_schema::data::team_versions)]
#[diesel(treat_none_as_default_value = false)]
pub struct NewTeamVersion<'a> {
    pub mmolb_team_id: &'a str,
    pub valid_from: NaiveDateTime,
    pub valid_until: Option<NaiveDateTime>,
    pub name: &'a str,
    pub emoji: &'a str,
    pub color: &'a str,
    pub location: &'a str,
    pub full_location: Option<&'a str>,
    pub abbreviation: Option<&'a str>,
    pub championships: Option<i32>,
    pub mmolb_league_id: Option<&'a str>,
    pub ballpark_name: Option<String>,
    pub manager_name: Option<&'a str>,
    pub num_players: i32,
    pub has_configured_ballpark: bool,
}

#[derive(Debug, Clone, Identifiable, Queryable, Selectable, QueryableByName, Serialize)]
#[diesel(table_name = crate::data_schema::data::team_versions)]
#[diesel(check_for_backend(diesel::pg::Pg))]
pub struct DbTeamVersion {
    pub id: i64,
    pub mmolb_team_id: String,
    pub valid_from: NaiveDateTime,
    pub valid_until: Option<NaiveDateTime>,
    pub name: String,
    pub emoji: String,
    pub color: String,
    pub location: String,
    pub full_location: Option<String>,
    pub abbreviation: Option<String>,
    pub championships: Option<i32>,
    pub mmolb_league_id: Option<String>,
    pub ballpark_name: Option<String>,
    pub manager_name: Option<String>,
    pub num_players: i32,
    pub has_configured_ballpark: bool,
}

#[derive(Clone, Debug, Insertable, PartialEq, Default, OneAu)]
#[diesel(table_name = crate::data_schema::data::team_player_versions)]
#[diesel(treat_none_as_default_value = false)]
pub struct NewTeamPlayerVersion<'a> {
    pub mmolb_team_id: &'a str,
    pub team_player_index: i32,
    pub valid_from: NaiveDateTime,
    pub valid_until: Option<NaiveDateTime>,
    pub first_name: &'a str,
    pub last_name: &'a str,
    pub name_suffix: Option<&'a str>,
    pub number: i32,
    pub slot: Option<i64>,
    pub mmolb_player_id: Option<&'a str>,
}

#[derive(Debug, Clone, Identifiable, Queryable, Selectable, QueryableByName, Serialize)]
#[diesel(table_name = crate::data_schema::data::team_player_versions)]
#[diesel(check_for_backend(diesel::pg::Pg))]
pub struct DbTeamPlayerVersion {
    pub id: i64,
    pub mmolb_team_id: String,
    pub valid_from: NaiveDateTime,
    pub valid_until: Option<NaiveDateTime>,
    pub first_name: String,
    pub last_name: String,
    pub name_suffix: Option<String>,
    pub number: i32,
    pub slot: Option<i64>,
    pub mmolb_player_id: Option<String>,
}

#[derive(Clone, Debug, Insertable, PartialEq)]
#[diesel(table_name = crate::data_schema::data::door_prizes)]
#[diesel(treat_none_as_default_value = false)]
pub struct NewDoorPrize<'a> {
    pub event_id: i64,
    pub door_prize_index: i32,
    pub player_name: &'a str,
    pub tokens: Option<i32>,
}

#[derive(Debug, Clone, Identifiable, Queryable, Selectable, QueryableByName, Serialize)]
#[diesel(table_name = crate::data_schema::data::door_prizes)]
#[diesel(check_for_backend(diesel::pg::Pg))]
pub struct DbDoorPrize {
    pub id: i64,
    pub event_id: i64,
    pub door_prize_index: i32,
    pub player_name: String,
    pub tokens: Option<i32>,
}

#[derive(Clone, Debug, Insertable, PartialEq)]
#[diesel(table_name = crate::data_schema::data::door_prize_items)]
#[diesel(treat_none_as_default_value = false)]
pub struct NewDoorPrizeItem<'a> {
    pub event_id: i64,
    pub door_prize_index: i32,
    pub item_index: i32,
    pub emoji: &'a str,
    pub name: &'a str,
    pub rare_name: Option<&'a str>,
    pub prefixes: Vec<&'a str>,
    pub suffixes: Vec<&'a str>,
    pub equipped_by: Option<&'a str>,
    pub discarded_item_emoji: Option<&'a str>,
    pub discarded_item_name: Option<&'a str>,
    pub discarded_item_rare_name: Option<&'a str>,
    pub discarded_item_prefixes: Vec<&'a str>,
    pub discarded_item_suffixes: Vec<&'a str>,
    pub prize_discarded: Option<bool>,
}

#[derive(Debug, Clone, Identifiable, Queryable, Selectable, QueryableByName, Serialize)]
#[diesel(table_name = crate::data_schema::data::door_prize_items)]
#[diesel(check_for_backend(diesel::pg::Pg))]
pub struct DbDoorPrizeItem {
    pub id: i64,
    pub event_id: i64,
    pub door_prize_index: i32,
    pub item_index: i32,
    pub emoji: String,
    pub name: String,
    pub rare_name: Option<String>,
    // diesel enforces that elements in arrays must be nullable, because postgres
    // doesn't provide the tools necessary to ensure they're non-nullable
    pub prefixes: Vec<Option<String>>,
    pub suffixes: Vec<Option<String>>,
    pub equipped_by: Option<String>,
    pub discarded_item_emoji: Option<String>,
    pub discarded_item_name: Option<String>,
    pub discarded_item_rare_name: Option<String>,
    // see above about the Option
    pub discarded_item_prefixes: Vec<Option<String>>,
    pub discarded_item_suffixes: Vec<Option<String>>,
    pub prize_discarded: Option<bool>,
}

#[derive(Clone, Debug, Insertable, PartialEq)]
#[diesel(table_name = crate::data_schema::data::pitcher_changes)]
#[diesel(treat_none_as_default_value = false)]
pub struct NewPitcherChange<'a> {
    pub game_id: i64,
    pub game_event_index: i32,
    pub previous_game_event_index: Option<i32>,
    pub source: i64,
    pub inning: i32,
    pub top_of_inning: bool,
    pub pitcher_count: i32,
    pub pitcher_name: &'a str,
    pub pitcher_slot: i64,
    pub new_pitcher_name: Option<&'a str>,
    pub new_pitcher_slot: Option<i64>,
}

#[derive(Debug, Clone, Identifiable, Queryable, Selectable, QueryableByName, Serialize)]
#[diesel(table_name = crate::data_schema::data::pitcher_changes)]
#[diesel(check_for_backend(diesel::pg::Pg))]
pub struct DbPitcherChange {
    pub id: i64,
    pub game_event_index: i32,
    pub previous_game_event_index: Option<i32>,
    pub source: i64,
    pub inning: i32,
    pub top_of_inning: bool,
    pub pitcher_count: i32,
    pub pitcher_name: String,
    pub pitcher_slot: i64,
    pub new_pitcher_name: Option<String>,
    pub new_pitcher_slot: Option<i64>,
}

#[derive(Clone, Debug, Insertable, PartialEq)]
#[diesel(table_name = crate::data_schema::data::parties)]
#[diesel(treat_none_as_default_value = false)]
pub struct NewParty<'a> {
    pub game_id: i64,
    pub game_event_index: i32,
    pub is_pitcher: bool,
    pub top_of_inning: bool,
    pub player_name: &'a str,
    pub attribute: i64,
    pub value: i32,
    pub durability_loss: Option<i32>,
}

#[derive(Debug, Clone, Identifiable, Queryable, Selectable, QueryableByName, Serialize)]
#[diesel(table_name = crate::data_schema::data::parties)]
#[diesel(check_for_backend(diesel::pg::Pg))]
pub struct DbParty {
    pub id: i64,
    pub game_id: i64,
    pub game_event_index: i32,
    pub is_pitcher: bool,
    pub top_of_inning: bool,
    pub player_name: String,
    pub attribute: i64,
    pub value: i32,
    pub durability_loss: Option<i32>,
}

#[derive(Clone, Debug, Insertable, PartialEq)]
#[diesel(table_name = crate::data_schema::data::team_games_played)]
#[diesel(treat_none_as_default_value = false)]
pub struct NewTeamGamePlayed<'a> {
    pub feed_event_id: &'a str,
    pub mmolb_team_id: &'a str,
    pub time: NaiveDateTime,
    pub mmolb_game_id: &'a str,
}

#[derive(Clone, Debug, Insertable, PartialEq)]
#[diesel(table_name = crate::data_schema::data::wither)]
#[diesel(treat_none_as_default_value = false)]
pub struct NewWither<'a> {
    pub game_id: i64,
    pub attempt_game_event_index: i32,
    pub outcome_game_event_index: i32,
    pub team_emoji: &'a str,
    pub player_slot: i64,
    pub player_name: &'a str,
    pub source_player_name: Option<&'a str>,
    pub corrupted: bool,
    pub contain_attempted: bool,
    pub contain_replacement_player_name: Option<&'a str>,
}

#[derive(Debug, Clone, Identifiable, Queryable, Selectable, QueryableByName, Serialize)]
#[diesel(table_name = crate::data_schema::data::wither)]
#[diesel(check_for_backend(diesel::pg::Pg))]
pub struct DbWither {
    pub id: i64,
    pub game_id: i64,
    pub attempt_game_event_index: i32,
    pub outcome_game_event_index: i32,
    pub team_emoji: String,
    pub player_slot: i64,
    pub player_name: String,
    pub source_player_name: Option<String>,
    pub corrupted: bool,
    pub contain_attempted: bool,
    pub contain_replacement_player_name: Option<String>,
}

#[derive(Clone, Debug, Insertable, PartialEq)]
#[diesel(table_name = crate::data_schema::data::consumption_contests)]
#[diesel(treat_none_as_default_value = false)]
pub struct NewConsumptionContest<'a> {
    pub game_id: i64,
    pub first_game_event_index: i32,
    pub last_game_event_index: i32,
    pub food_emoji: &'a str,
    pub food: &'a str,

    pub batting_team_player_name: &'a str,
    pub batting_team_total_consumed: i32,
    pub batting_team_tokens: Option<i32>,
    pub batting_team_prize_emoji: Option<&'a str>,
    pub batting_team_prize_name: Option<&'a str>,
    pub batting_team_prize_rare_name: Option<&'a str>,
    pub batting_team_prize_prefixes: Vec<&'a str>,
    pub batting_team_prize_suffixes: Vec<&'a str>,

    pub defending_team_player_name: &'a str,
    pub defending_team_total_consumed: i32,
    pub defending_team_tokens: Option<i32>,
    pub defending_team_prize_emoji: Option<&'a str>,
    pub defending_team_prize_name: Option<&'a str>,
    pub defending_team_prize_rare_name: Option<&'a str>,
    pub defending_team_prize_prefixes: Vec<&'a str>,
    pub defending_team_prize_suffixes: Vec<&'a str>,
}

#[derive(Debug, Clone, Identifiable, Queryable, Selectable, QueryableByName, Serialize)]
#[diesel(table_name = crate::data_schema::data::consumption_contests)]
#[diesel(check_for_backend(diesel::pg::Pg))]
pub struct DbConsumptionContest {
    pub id: i64,
    pub game_id: i64,
    pub first_game_event_index: i32,
    pub last_game_event_index: i32,
    pub food_emoji: String,
    pub food: String,

    pub batting_team_player_name: String,
    pub batting_team_total_consumed: i32,
    pub batting_team_tokens: Option<i32>,
    pub batting_team_prize_emoji: Option<String>,
    pub batting_team_prize_name: Option<String>,
    pub batting_team_prize_rare_name: Option<String>,
    pub batting_team_prize_prefixes: Vec<Option<String>>,
    pub batting_team_prize_suffixes: Vec<Option<String>>,

    pub defending_team_player_name: String,
    pub defending_team_total_consumed: i32,
    pub defending_team_tokens: Option<i32>,
    pub defending_team_prize_emoji: Option<String>,
    pub defending_team_prize_name: Option<String>,
    pub defending_team_prize_rare_name: Option<String>,
    pub defending_team_prize_prefixes: Vec<Option<String>>,
    pub defending_team_prize_suffixes: Vec<Option<String>>,
}

#[derive(Clone, Debug, Insertable, PartialEq)]
#[diesel(table_name = crate::data_schema::data::consumption_contest_events)]
#[diesel(treat_none_as_default_value = false)]
pub struct NewConsumptionContestEvent {
    pub game_id: i64,
    pub first_game_event_index: i32,
    pub game_event_index: i32,
    pub batting_team_consumed: i32,
    pub defending_team_consumed: i32,
}

#[derive(Debug, Clone, Identifiable, Queryable, Selectable, QueryableByName, Serialize)]
#[diesel(table_name = crate::data_schema::data::consumption_contest_events)]
#[diesel(check_for_backend(diesel::pg::Pg))]
pub struct DbConsumptionContestEvent {
    pub id: i64,
    pub game_id: i64,
    pub first_game_event_index: i32,
    pub game_event_index: i32,
    pub batting_team_consumed: i32,
    pub defending_team_consumed: i32,
}

#[derive(Clone, Debug, Insertable, PartialEq, AsChangeset, Identifiable)]
#[diesel(table_name = crate::data_schema::data::feed_events_processed)]
#[diesel(treat_none_as_default_value = false, primary_key(event_id, timestamp))]
pub struct NewFeedEventProcessed<'a> {
    pub subject_type: &'a str,
    pub event_id: &'a str,
    pub timestamp: NaiveDateTime,
    pub skipped: bool,
    pub fatal_error: bool,
}

#[derive(Debug, Clone, Identifiable, Queryable, Selectable, QueryableByName, Serialize)]
#[diesel(table_name = crate::data_schema::data::feed_events_processed)]
#[diesel(check_for_backend(diesel::pg::Pg), primary_key(event_id, timestamp))]
pub struct DbFeedEventProcessed {
    pub subject_type: String,
    pub event_id: String,
    pub timestamp: NaiveDateTime,
    pub skipped: bool,
    pub fatal_error: bool,
}

#[derive(Clone, Debug, Insertable, PartialEq)]
#[diesel(table_name = crate::data_schema::data::efflorescence)]
#[diesel(treat_none_as_default_value = false)]
pub struct NewEfflorescence<'a> {
    pub event_id: i64,
    pub efflorescence_index: i32,
    pub player_name: &'a str,
    pub effloresced: bool,
}

#[derive(Debug, Clone, Identifiable, Queryable, Selectable, QueryableByName, Serialize)]
#[diesel(table_name = crate::data_schema::data::efflorescence)]
#[diesel(check_for_backend(diesel::pg::Pg))]
pub struct DbEfflorescence {
    pub id: i64,
    pub event_id: i64,
    pub efflorescence_index: i32,
    pub player_name: String,
    pub effloresced: bool,
}

#[derive(Clone, Debug, Insertable, PartialEq)]
#[diesel(table_name = crate::data_schema::data::efflorescence_growth)]
#[diesel(treat_none_as_default_value = false)]
pub struct NewEfflorescenceGrowth {
    pub event_id: i64,
    pub efflorescence_index: i32,
    pub growth_index: i32,
    pub value: f64,
    pub attribute: i64,
}

#[derive(Debug, Clone, Identifiable, Queryable, Selectable, QueryableByName, Serialize)]
#[diesel(table_name = crate::data_schema::data::efflorescence_growth)]
#[diesel(check_for_backend(diesel::pg::Pg))]
pub struct DbEfflorescenceGrowth {
    pub id: i64,
    pub event_id: i64,
    pub efflorescence_index: i32,
    pub growth_index: i32,
    pub value: f64,
    pub attribute: i64,
}

#[derive(Clone, Debug, Insertable, PartialEq, Default, OneAu)]
#[diesel(table_name = crate::data_schema::data::player_pitch_type_versions)]
#[diesel(treat_none_as_default_value = false)]
pub struct NewPlayerPitchTypeVersion<'a> {
    pub mmolb_player_id: &'a str,
    pub pitch_type_index: i32,
    pub valid_from: NaiveDateTime,
    pub valid_until: Option<NaiveDateTime>,
    pub pitch_type: Option<i64>,
    pub frequency: f64,
    pub expect_full_precision: bool,
}

#[derive(Debug, Clone, Identifiable, Queryable, Selectable, QueryableByName, Serialize)]
#[diesel(table_name = crate::data_schema::data::player_pitch_type_versions)]
#[diesel(check_for_backend(diesel::pg::Pg))]
pub struct DbPlayerPitchTypeVersion {
    pub id: i64,
    pub mmolb_player_id: String,
    pub pitch_type_index: i32,
    pub valid_from: NaiveDateTime,
    pub valid_until: Option<NaiveDateTime>,
    pub pitch_type: Option<i64>,
    pub frequency: f64,
    pub expect_full_precision: bool,
}

#[derive(Clone, Debug, Insertable, PartialEq, Default, OneAu)]
#[diesel(table_name = crate::data_schema::data::player_pitch_type_bonus_versions)]
#[diesel(treat_none_as_default_value = false)]
pub struct NewPlayerPitchTypeBonusVersion<'a> {
    pub mmolb_player_id: &'a str,
    pub pitch_type: i64,
    pub valid_from: NaiveDateTime,
    pub valid_until: Option<NaiveDateTime>,
    pub bonus: f64,
}

#[derive(Debug, Clone, Identifiable, Queryable, Selectable, QueryableByName, Serialize)]
#[diesel(table_name = crate::data_schema::data::player_pitch_type_bonus_versions)]
#[diesel(check_for_backend(diesel::pg::Pg))]
pub struct DbPlayerPitchTypeBonusVersion {
    pub id: i64,
    pub mmolb_player_id: String,
    pub pitch_type: i64,
    pub valid_from: NaiveDateTime,
    pub valid_until: Option<NaiveDateTime>,
    pub bonus: f64,
}

#[derive(Clone, Debug, Insertable, PartialEq, Default, OneAu)]
#[diesel(table_name = crate::data_schema::data::player_pitch_category_bonus_versions)]
#[diesel(treat_none_as_default_value = false)]
pub struct NewPlayerPitchCategoryBonusVersion<'a> {
    pub mmolb_player_id: &'a str,
    pub pitch_category: i64,
    pub valid_from: NaiveDateTime,
    pub valid_until: Option<NaiveDateTime>,
    pub bonus: f64,
}

#[derive(Debug, Clone, Identifiable, Queryable, Selectable, QueryableByName, Serialize)]
#[diesel(table_name = crate::data_schema::data::player_pitch_category_bonus_versions)]
#[diesel(check_for_backend(diesel::pg::Pg))]
pub struct DbPlayerPitchCategoryBonusVersion {
    pub id: i64,
    pub mmolb_player_id: String,
    pub pitch_category: i64,
    pub valid_from: NaiveDateTime,
    pub valid_until: Option<NaiveDateTime>,
    pub bonus: f64,
}

#[derive(Clone, Debug, Insertable, PartialEq, AsChangeset, Identifiable)]
#[diesel(table_name = crate::data_schema::data::versions_processed)]
#[diesel(treat_none_as_default_value = false, primary_key(kind, entity_id))]
pub struct NewVersionProcessed<'a> {
    pub kind: &'a str,
    pub entity_id: &'a str,
    pub valid_from: NaiveDateTime,
    pub skipped: bool,
    pub fatal_error: bool,
}

#[derive(Debug, Clone, Identifiable, Queryable, Selectable, QueryableByName, Serialize)]
#[diesel(table_name = crate::data_schema::data::versions_processed)]
#[diesel(check_for_backend(diesel::pg::Pg), primary_key(kind, entity_id))]
pub struct DbVersionProcessed {
    pub kind: String,
    pub entity_id: String,
    pub valid_from: NaiveDateTime,
    pub skipped: bool,
    pub fatal_error: bool,
}

#[derive(Clone, Debug, Insertable, PartialEq, Default, OneAu)]
#[diesel(table_name = crate::data_schema::data::cheers)]
#[diesel(treat_none_as_default_value = false)]
pub struct NewCheer<'a> {
    pub cheer: &'a str,
}

#[derive(Debug, Clone, Identifiable, Queryable, Selectable, QueryableByName, Serialize)]
#[diesel(table_name = crate::data_schema::data::cheers)]
#[diesel(check_for_backend(diesel::pg::Pg))]
pub struct DbCheer {
    pub id: i64,
    pub cheer: String,
}

#[derive(Clone, Debug, Insertable, PartialEq, Default, OneAu)]
#[diesel(table_name = crate::data_schema::data::event_cheers)]
#[diesel(treat_none_as_default_value = false)]
pub struct NewEventCheer {
    pub event_id: i64,
    pub cheer_id: i64,
}

#[derive(Debug, Clone, Identifiable, Queryable, Selectable, QueryableByName, Serialize)]
#[diesel(table_name = crate::data_schema::data::event_cheers)]
#[diesel(check_for_backend(diesel::pg::Pg))]
pub struct DbEventCheer {
    pub id: i64,
    pub event_id: i64,
    pub cheer_id: i64,
}

#[derive(Clone, Debug, Insertable, PartialEq, Default, OneAu)]
#[diesel(table_name = crate::data_schema::data::balk_reasons)]
#[diesel(treat_none_as_default_value = false)]
pub struct NewBalkReason<'a> {
    pub balk_reason: &'a str,
}

#[derive(Debug, Clone, Identifiable, Queryable, Selectable, QueryableByName, Serialize)]
#[diesel(table_name = crate::data_schema::data::balk_reasons)]
#[diesel(check_for_backend(diesel::pg::Pg))]
pub struct DbBalkReason {
    pub id: i64,
    pub balk_reason: String,
}

#[derive(Clone, Debug, Insertable, PartialEq, Default, OneAu)]
#[diesel(table_name = crate::data_schema::data::event_balk_reasons)]
#[diesel(treat_none_as_default_value = false)]
pub struct NewEventBalkReason {
    pub event_id: i64,
    pub balk_reason_id: i64,
}

#[derive(Debug, Clone, Identifiable, Queryable, Selectable, QueryableByName, Serialize)]
#[diesel(table_name = crate::data_schema::data::event_balk_reasons)]
#[diesel(check_for_backend(diesel::pg::Pg))]
pub struct DbEventBalkReasons {
    pub id: i64,
    pub event_id: i64,
    pub balk_reason_id: i64,
}

#[derive(Clone, Debug, Insertable, PartialEq, Default, OneAu)]
#[diesel(table_name = crate::data_schema::data::modification_effects)]
#[diesel(
    treat_none_as_default_value = false,
    primary_key(modification_name, valid_from, attribute, effect_type)
)]
pub struct NewModificationEffects<'a> {
    pub modification_name: &'a str,
    pub valid_from: NaiveDateTime,
    pub valid_until: Option<NaiveDateTime>,
    pub attribute: i64,
    pub effect_type: i64,
    pub value: f64,
    pub league: Option<i64>,
}

#[derive(Debug, Clone, Identifiable, Queryable, Selectable, QueryableByName, Serialize)]
#[diesel(table_name = crate::data_schema::data::modification_effects)]
#[diesel(
    check_for_backend(diesel::pg::Pg),
    primary_key(modification_name, valid_from, attribute, effect_type)
)]
pub struct DbModificationEffects {
    pub modification_name: String,
    pub valid_from: NaiveDateTime,
    pub valid_until: Option<NaiveDateTime>,
    pub attribute: i64,
    pub effect_type: i64,
    pub value: f64,
    pub league: Option<i64>,
}

#[derive(Clone, Debug, Insertable, PartialEq, Default, OneAu)]
#[diesel(table_name = crate::data_schema::data::time_versions)]
#[diesel(treat_none_as_default_value = false)]
pub struct NewTimeVersion {
    pub valid_from: NaiveDateTime,
    pub valid_until: Option<NaiveDateTime>,
    pub season: i32,
    pub day_type: Option<i64>,
    pub day: Option<i32>,
    pub superstar_day: Option<i32>,
    pub season_status: Option<i64>,
    pub pollen_count: Option<i64>,
}

#[derive(Debug, Clone, Identifiable, Queryable, Selectable, QueryableByName, Serialize)]
#[diesel(table_name = crate::data_schema::data::time_versions)]
#[diesel(check_for_backend(diesel::pg::Pg))]
pub struct DbTimeVersion {
    pub id: i64,
    pub valid_from: NaiveDateTime,
    pub valid_until: Option<NaiveDateTime>,
    pub season: i32,
    pub day_type: Option<i64>,
    pub day: Option<i32>,
    pub superstar_day: Option<i32>,
    pub season_status: Option<i64>,
    pub pollen_count: Option<i64>,
}

#[derive(Clone, Debug, Insertable, PartialEq, Default, OneAu)]
#[diesel(table_name = crate::data_schema::data::ballpark_config_versions)]
#[diesel(treat_none_as_default_value = false)]
pub struct NewBallparkConfigVersion<'a> {
    pub mmolb_team_id: &'a str,
    pub valid_from: NaiveDateTime,
    pub valid_until: Option<NaiveDateTime>,
    pub basepath_length: i32,
    pub center_field_depth: i32,
    pub foul_territory_line: i32,
    pub left_field_depth: i32,
    pub lighting: i32,
    pub playing_surface: i64,
    pub right_field_depth: i32,
    pub wall_height: i32,
}

#[derive(Debug, Clone, Identifiable, Queryable, Selectable, QueryableByName, Serialize)]
#[diesel(table_name = crate::data_schema::data::ballpark_config_versions)]
#[diesel(check_for_backend(diesel::pg::Pg))]
pub struct DbBallparkConfigVersion {
    pub id: i64,
    pub mmolb_team_id: String,
    pub valid_from: NaiveDateTime,
    pub valid_until: Option<NaiveDateTime>,
    pub basepath_length: i32,
    pub center_field_depth: i32,
    pub foul_territory_line: i32,
    pub left_field_depth: i32,
    pub lighting: i32,
    pub playing_surface: i64,
    pub right_field_depth: i32,
    pub wall_height: i32,
}

#[derive(Clone, Debug, Insertable, PartialEq, Default, OneAu)]
#[diesel(table_name = crate::data_schema::data::temporary_corruptions)]
#[diesel(treat_none_as_default_value = false)]
pub struct NewTemporaryCorruption<'a> {
    pub event_id: i64,
    pub player_name: &'a str,
}

#[derive(Debug, Clone, Identifiable, Queryable, Selectable, QueryableByName, Serialize)]
#[diesel(table_name = crate::data_schema::data::temporary_corruptions)]
#[diesel(check_for_backend(diesel::pg::Pg))]
pub struct DbTemporaryCorruption {
    pub id: i64,
    pub event_id: i64,
    pub player_name: String,
}

#[derive(Clone, Debug, Insertable, PartialEq, Default, OneAu)]
#[diesel(table_name = crate::data_schema::data::wither_eruptions)]
#[diesel(treat_none_as_default_value = false)]
pub struct NewWitherEruption<'a> {
    pub event_id: i64,
    pub player_name: &'a str,
}

#[derive(Debug, Clone, Identifiable, Queryable, Selectable, QueryableByName, Serialize)]
#[diesel(table_name = crate::data_schema::data::wither_eruptions)]
#[diesel(check_for_backend(diesel::pg::Pg))]
pub struct DbWitherEruption {
    pub id: i64,
    pub event_id: i64,
    pub player_name: String,
}

#[derive(Clone, Debug, Insertable, PartialEq, Default, OneAu)]
#[diesel(table_name = crate::data_schema::data::judgment_laws)]
#[diesel(treat_none_as_default_value = false)]
pub struct NewJudgmentLaw {
    pub game_id: i64,
    pub inning: i32,
    pub top_of_inning: bool,
    pub banned_fair_ball_type: Option<i64>,
    pub banned_event_type: Option<i64>,
    pub banned_hit_base: Option<i32>,
    pub banned_sacrifice_flies: bool,
    pub banned_balls_in_play: bool,
    pub tokens_for_runs: Option<i32>,
}

#[derive(Debug, Clone, Identifiable, Queryable, Selectable, QueryableByName, Serialize)]
#[diesel(table_name = crate::data_schema::data::judgment_laws)]
#[diesel(check_for_backend(diesel::pg::Pg))]
pub struct DbJudgmentLaw {
    pub id: i64,
    pub game_id: i64,
    pub inning: i32,
    pub top_of_inning: bool,
    pub banned_fair_ball_type: Option<i64>,
    pub banned_event_type: Option<i64>,
    pub banned_hit_base: Option<i32>,
    pub banned_sacrifice_flies: bool,
    pub banned_balls_in_play: bool,
    pub tokens_for_runs: Option<i32>,
}
