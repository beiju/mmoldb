use super::docs_pages::*;
use crate::Db;
use crate::records_cache::{Record, RecordsCache};
use crate::web::error::AppError;
use crate::web::utility_contexts::{DayContext, FormattedDateContext, GameContext};
use chrono::{DateTime, Utc};
use diesel::{Connection, PgConnection};
use lazy_static::lazy_static;
use log::warn;
use mmoldb_db::db;
use mmoldb_db::db::{EntityCount, GamesStats, PlayersStats, TeamsStats};
use mmoldb_db::models::DbEventIngestLog;
use num_format::{Locale, ToFormattedString};
use rocket::http::ContentType;
use rocket::http::uri::Origin;
use rocket::{State, get, uri};
use rocket_dyn_templates::{Template, context};
use serde::Serialize;
use std::fmt::Debug;

const PAGE_OF_GAMES_SIZE: usize = 100;

#[derive(Debug, Clone, Serialize)]
pub struct NavPage<'a> {
    name: &'a str,
    url: Origin<'a>,
}

impl NavPage<'_> {
    pub fn new<'a>(name: &'a str, url: Origin<'a>) -> NavPage<'a> {
        NavPage { name, url }
    }
}

lazy_static! {
    pub static ref PAGES: [NavPage<'static>; 5] = [
        NavPage::new("Home", uri!(index_page())),
        NavPage::new("Status", uri!(status_page())),
        NavPage::new("Docs", uri!(docs_page())),
        NavPage::new("Records", uri!(records_page())),
        NavPage::new("Lists", uri!(lists_page())),
    ];
}

#[get("/game/<mmolb_game_id>")]
pub async fn game_page(mmolb_game_id: String, db: Db) -> Result<Template, AppError> {
    #[derive(Serialize)]
    struct LogContext {
        level: &'static str,
        text: String,
    }

    impl From<DbEventIngestLog> for LogContext {
        fn from(value: DbEventIngestLog) -> Self {
            LogContext {
                level: match value.log_level {
                    0 => "critical",
                    1 => "error",
                    2 => "warning",
                    3 => "info",
                    4 => "debug",
                    5 => "trace",
                    _ => "unknown",
                },
                text: value.log_text,
            }
        }
    }

    #[derive(Serialize)]
    struct EventContext {
        game_event_index: usize,
        text: String,
        logs: Vec<LogContext>,
    }

    #[derive(Serialize)]
    struct GameContext {
        id: String,
        watch_uri: String,
        api_uri: String,
        season: i32,
        day: DayContext,
        away_team_emoji: String,
        away_team_name: String,
        away_team_mmolb_id: String,
        home_team_emoji: String,
        home_team_name: String,
        home_team_mmolb_id: String,
        game_wide_logs: Vec<LogContext>,
        events: Vec<EventContext>,
    }

    let full_game = db
        .run(move |conn| db::game_and_raw_events(conn, &mmolb_game_id))
        .await?;
    let watch_uri = format!("https://mmolb.com/watch/{}", full_game.game.mmolb_game_id);
    let api_uri = format!(
        "https://mmolb.com/api/game/{}",
        full_game.game.mmolb_game_id
    );
    let game = GameContext {
        id: full_game.game.mmolb_game_id,
        watch_uri,
        api_uri,
        season: full_game.game.season,
        day: (full_game.game.day, full_game.game.superstar_day).into(),
        away_team_emoji: full_game.game.away_team_emoji,
        away_team_name: full_game.game.away_team_name,
        away_team_mmolb_id: full_game.game.away_team_mmolb_id,
        home_team_emoji: full_game.game.home_team_emoji,
        home_team_name: full_game.game.home_team_name,
        home_team_mmolb_id: full_game.game.home_team_mmolb_id,
        game_wide_logs: full_game
            .game_wide_logs
            .into_iter()
            .map(Into::into)
            .collect(),
        events: full_game
            .raw_events_with_logs
            .into_iter()
            .enumerate()
            .map(|(game_event_index, (raw_event, logs))| EventContext {
                game_event_index,
                text: raw_event.message,
                logs: logs.into_iter().map(Into::into).collect(),
            })
            .collect(),
    };

    Ok(Template::render(
        "game.html",
        context! {
            index_url: uri!(index_page()),
            game: game,
        },
    ))
}

#[get("/games/page/<after_game_id>")]
pub async fn paginated_games_page(after_game_id: String, db: Db) -> Result<Template, AppError> {
    paginated_games(Some(after_game_id), db).await
}

#[get("/games")]
pub async fn games_page(db: Db) -> Result<Template, AppError> {
    paginated_games(None, db).await
}

async fn paginated_games(after_game_id: Option<String>, db: Db) -> Result<Template, AppError> {
    let page = db
        .run(move |conn| {
            conn.transaction(|conn| {
                db::page_of_games(conn, PAGE_OF_GAMES_SIZE, after_game_id.as_deref())
            })
        })
        .await?;

    Ok(Template::render(
        "games.html",
        paginated_games_context(
            page,
            |game_id| uri!(paginated_games_page(game_id)).to_string(),
            || uri!(games_page()).to_string(),
        ),
    ))
}

#[derive(Serialize)]
struct PaginatedGamesContext<'a> {
    index_url: String,
    subhead: &'a str,
    games: Vec<GameContext>,
    next_page_url: Option<String>,
    previous_page_url: Option<String>,
}

fn paginated_games_context(
    page: db::PageOfGames,
    paginated_uri_builder: impl Fn(&str) -> String,
    non_paginated_uri_builder: impl Fn() -> String,
) -> PaginatedGamesContext<'static> {
    PaginatedGamesContext {
        index_url: uri!(index_page()).to_string(),
        subhead: "Games",
        games: GameContext::from_db(page.games, |game_id| uri!(game_page(game_id)).to_string()),
        next_page_url: page.next_page.as_deref().map(&paginated_uri_builder),
        previous_page_url: page.previous_page.map(|previous_page| match previous_page {
            Some(page) => paginated_uri_builder(&page),
            None => non_paginated_uri_builder(),
        }),
    }
}

#[get("/games-with-issues/page/<after_game_id>")]
pub async fn paginated_games_with_issues_page(
    after_game_id: String,
    db: Db,
) -> Result<Template, AppError> {
    paginated_games_with_issues(Some(after_game_id), db).await
}

#[get("/games-with-issues")]
pub async fn games_with_issues_page(db: Db) -> Result<Template, AppError> {
    paginated_games_with_issues(None, db).await
}

async fn paginated_games_with_issues(
    after_game_id: Option<String>,
    db: Db,
) -> Result<Template, AppError> {
    let page = db
        .run(move |conn| {
            conn.transaction(|conn| {
                db::page_of_games_with_issues(conn, PAGE_OF_GAMES_SIZE, after_game_id.as_deref())
            })
        })
        .await?;

    Ok(Template::render(
        "games.html",
        paginated_games_context(
            page,
            |game_id| uri!(paginated_games_with_issues_page(game_id)).to_string(),
            || uri!(games_with_issues_page()).to_string(),
        ),
    ))
}

#[get("/debug-no-games")]
pub async fn debug_no_games_page() -> Result<Template, AppError> {
    let games = Vec::new();

    Ok(Template::render(
        "games.html",
        context! {
            index_url: uri!(index_page()),
            subhead: "[debug] No games",
            games: GameContext::from_db(games, |game_id| uri!(game_page(game_id)).to_string()),
        },
    ))
}

// Properly sentence casing arbitrary text is a problem that's more difficult
// than is warranted solving here. Hard-code the expected values and fall back
// to the input if anything else is passed.
fn sentence_case_kind(kind: &str) -> &str {
    match kind.to_lowercase().as_str() {
        "player" => "Player",
        "team" => "Team",
        _ => kind
    }
}

#[get("/events/<kind>")]
pub async fn events_page(kind: String, db: Db) -> Result<Template, AppError> {
    let subhead = format!("{} feed events", sentence_case_kind(&kind));

    let events = db.run(move |conn| {
        // TODO paginate
        db::feed_events(conn, &kind, 50)
    }).await?;

    Ok(Template::render(
        "events.html",
        context! {
            index_url: uri!(index_page()),
            subhead: subhead,
            events: events,
        },
    ))
}

#[get("/events-with-issues/<kind>")]
pub async fn events_with_issues_page(kind: String, db: Db) -> Result<Template, AppError> {
    let subhead = format!("{} feed events with issues", sentence_case_kind(&kind));

    let events = db.run(move |conn| {
        // TODO paginate
        db::feed_events_with_issues(conn, &kind, 50)
    }).await?;

    Ok(Template::render(
        "events.html",
        context! {
            index_url: uri!(index_page()),
            subhead: subhead,
            events: events,
        },
    ))
}


#[get("/status")]
pub async fn status_page(db: Db) -> Result<Template, AppError> {
    let counts = db
        .run(move |conn| {
            conn.transaction(|conn| {
                let counts = db::entity_counts(conn)?;
                Ok::<_, AppError>(counts)
            })
        })
        .await?;

    #[derive(Serialize)]
    struct IngestibleWithErrors<'a> {
        name: &'static str,
        count_total: i64,
        count_processed: i64,
        count_with_errors: i64,
        total_url: Option<Origin<'a>>,
        with_errors_url: Option<Origin<'a>>,
        progress_plot_url: Option<Origin<'a>>,
    }

    impl<'url> IngestibleWithErrors<'url> {
        #[allow(unused)]
        pub fn new(name: &'static str, counts: EntityCount) -> Self {
            Self {
                name,
                count_total: counts.total,
                count_processed: counts.processed,
                count_with_errors: counts.has_issues,
                total_url: None,
                with_errors_url: None,
                progress_plot_url: None,
            }
        }

        pub fn new_with_progress_plot(
            name: &'static str,
            counts: EntityCount,
            progress_plot_url: Origin<'url>,
        ) -> Self {
            Self {
                name,
                count_total: counts.total,
                count_processed: counts.processed,
                count_with_errors: counts.has_issues,
                total_url: None,
                with_errors_url: None,
                progress_plot_url: Some(progress_plot_url),
            }
        }

        pub fn new_with_urls(
            name: &'static str,
            counts: EntityCount,
            total_url: Origin<'url>,
            with_errors_url: Origin<'url>,
            progress_plot_url: Origin<'url>,
        ) -> Self {
            Self {
                name,
                count_total: counts.total,
                count_processed: counts.processed,
                count_with_errors: counts.has_issues,
                total_url: Some(total_url),
                with_errors_url: Some(with_errors_url),
                progress_plot_url: Some(progress_plot_url),
            }
        }
    }

    let ingestible_counts = [
        IngestibleWithErrors::new_with_urls(
            "games",
            counts.get("game").cloned().unwrap_or_default(),
            uri!(games_page()),
            uri!(games_with_issues_page()),
            uri!(games_progress_plot()),
        ),
        IngestibleWithErrors::new_with_progress_plot(
            "player versions",
            counts.get("player").cloned().unwrap_or_default(),
            uri!(player_versions_progress_plot()),
        ),
        IngestibleWithErrors::new_with_urls(
            "player feed events",
            counts.get("player_feed_event").cloned().unwrap_or_default(),
            uri!(events_page("player")),
            uri!(events_with_issues_page("player")),
            uri!(player_feed_events_progress_plot()),
        ),
        IngestibleWithErrors::new_with_progress_plot(
            "team versions",
            counts.get("team").cloned().unwrap_or_default(),
            uri!(team_versions_progress_plot()),
        ),
        IngestibleWithErrors::new_with_urls(
            "team feed events",
            counts.get("team_feed_event").cloned().unwrap_or_default(),
            uri!(events_page("team")),
            uri!(events_with_issues_page("team")),
            uri!(team_feed_events_progress_plot()),
        ),
        IngestibleWithErrors::new_with_progress_plot(
            "time versions",
            counts.get("time").cloned().unwrap_or_default(),
            uri!(time_versions_progress_plot()),
        ),
    ];

    Ok(Template::render(
        "status.html",
        context! {
            index_url: uri!(index_page()),
            pages: &*PAGES,
            ingestibles: ingestible_counts,
        },
    ))
}

#[derive(Serialize)]
struct Stat {
    title: &'static str,
    number: String,
}

impl Stat {
    pub fn new(title: &'static str, number: i64) -> Self {
        Self {
            title,
            number: number.to_formatted_string(&Locale::en),
        }
    }
}

#[derive(Serialize)]
struct StatCategory {
    title: &'static str,
    stats: Vec<Stat>,
}

fn games_health(conn: &mut PgConnection) -> Result<StatCategory, AppError> {
    let GamesStats {
        num_games,
        num_events,
        num_baserunners,
        num_fielders,
        num_pitcher_changes,
        num_aurora_photos,
        num_ejections,
        num_parties,
        num_games_with_issues,
    } = db::games_stats(conn)?;

    Ok(StatCategory {
        title: "Games",
        stats: vec![
            Stat::new("Games", num_games),
            Stat::new("Events", num_events),
            Stat::new("Baserunners", num_baserunners),
            Stat::new("Fielders", num_fielders),
            Stat::new("Pitcher changes", num_pitcher_changes),
            Stat::new("Aurora photos", num_aurora_photos),
            Stat::new("Ejections", num_ejections),
            Stat::new("Parties", num_parties),
            Stat::new("Games with issues", num_games_with_issues),
        ],
    })
}

fn players_health(conn: &mut PgConnection) -> Result<StatCategory, AppError> {
    let PlayersStats {
        num_player_versions,
        num_player_modification_versions,
        num_player_equipment_versions,
        num_player_equipment_effect_versions,
        num_player_report_versions,
        num_player_report_attribute_versions,
        num_player_attribute_augments,
        num_player_paradigm_shifts,
        num_player_recompositions,
        num_players_with_issues,
    } = db::players_stats(conn)?;

    Ok(StatCategory {
        title: "Players",
        stats: vec![
            Stat::new("Player versions", num_player_versions),
            Stat::new("Player mod versions", num_player_modification_versions),
            Stat::new("Player equipment versions", num_player_equipment_versions),
            Stat::new(
                "Player equipment effect versions",
                num_player_equipment_effect_versions,
            ),
            Stat::new("Player report versions", num_player_report_versions),
            Stat::new(
                "Player report attribute version",
                num_player_report_attribute_versions,
            ),
            Stat::new("Player attribute augments", num_player_attribute_augments),
            Stat::new("Player paradigm shifts", num_player_paradigm_shifts),
            Stat::new("Player recompositions", num_player_recompositions),
            Stat::new("Players with issues", num_players_with_issues),
        ],
    })
}

fn teams_health(conn: &mut PgConnection) -> Result<StatCategory, AppError> {
    let TeamsStats {
        num_team_versions,
        num_team_player_versions,
        num_team_games_played,
        num_teams_with_issues,
    } = db::teams_stats(conn)?;

    Ok(StatCategory {
        title: "Teams",
        stats: vec![
            Stat::new("Team versions", num_team_versions),
            Stat::new("Team player versions", num_team_player_versions),
            Stat::new("Team games played", num_team_games_played),
            Stat::new("Teams with issues", num_teams_with_issues),
        ],
    })
}

#[get("/health")]
pub async fn health_page(db: Db) -> Result<Template, AppError> {
    let stat_categories = db
        .run(|mut conn| {
            Ok::<_, AppError>(vec![
                games_health(&mut conn)?,
                players_health(&mut conn)?,
                teams_health(&mut conn)?,
            ])
        })
        .await?;

    Ok(Template::render(
        "health.html",
        context! {
            index_url: uri!(index_page()),
            pages: &*PAGES,
            stat_categories: stat_categories,
        },
    ))
}

#[get("/records")]
pub async fn records_page(records: &State<RecordsCache>) -> Result<Template, AppError> {
    let update = records
        .update_date()
        .map(|d| FormattedDateContext::from(&d.naive_utc()));
    let error = records.update_error();
    let records = records.latest();

    #[derive(Serialize)]
    struct LatestGameContext {
        date: DateTime<Utc>,
        date_display: String,
        mmolb_season: i32,
        mmolb_day_display: String,
    }

    #[derive(Serialize)]
    struct RecordsContext {
        latest_game: Option<LatestGameContext>,
        records: Vec<Record>,
    }

    let records_context = records.map(|r| RecordsContext {
        latest_game: r.latest_game.map(|g| LatestGameContext {
            date: g.time,
            date_display: g.time.format("%Y %b %e, %T UTC").to_string(),
            mmolb_season: g.season,
            mmolb_day_display: match (g.day, g.superstar_day) {
                (None, None) => "Unknown day".to_string(),
                (Some(day), None) => format!("Day {day}"),
                (None, Some(superstar_day)) => format!("Superstar Day {superstar_day}"),
                (Some(day), Some(superstar_day)) => {
                    warn!("Latest game had both a day and a superstar day");
                    format!("Day {day} Superstar Day {superstar_day}")
                }
            },
        }),
        records: r.records,
    });

    Ok(Template::render(
        "records.html",
        context! {
            index_url: uri!(index_page()),
            pages: &*PAGES,
            error: error,
            update: update,
            records: records_context,
        },
    ))
}

#[get("/lists")]
pub async fn lists_page(db: Db) -> Result<Template, AppError> {
    let (balk_reasons, weather, cheers, modifications, player_first_names, player_last_names) = rocket::futures::join!(
        db.run(|mut conn| db::balk_reasons(&mut conn)),
        db.run(|mut conn| db::weather(&mut conn)),
        db.run(|mut conn| db::cheers(&mut conn)),
        db.run(|mut conn| db::modifications(&mut conn)),
        db.run(|mut conn| db::player_first_names(&mut conn)),
        db.run(|mut conn| db::player_last_names(&mut conn)),
    );

    Ok(Template::render(
        "lists.html",
        context! {
            index_url: uri!(index_page()),
            pages: &*PAGES,
            // TODO: Make the template handle error segments, then remove the ?s
            balk_reasons: balk_reasons?,
            weather: weather?,
            cheers: cheers?,
            modifications: modifications?,
            player_first_names: player_first_names?,
            player_last_names: player_last_names?,
        },
    ))
}

fn svg_err(err: impl Debug) -> String {
    format!(
        "<svg width=\"800\" height=\"200\" viewBox=\"0 0 800 200\" xmlns=\"http://www.w3.org/2000/svg\">
        <rect x=\"0\" y=\"0\" width=\"800\" height=\"200\" opacity=\"1\" fill=\"#141414\" stroke=\"none\"/>
        <text x=\"20\" y=\"100\" dy=\"0.5ex\" text-anchor=\"start\" font-family=\"monospace\" font-size=\"12.903225806451614\" opacity=\"1\" fill=\"#FF0000\">
        Plot error: {:?}
        </text>
        </svg>",
        err,
    )
}

pub async fn progress_plot(db: Db, kind: &'static str, label: &str) -> (ContentType, String) {
    let content = match db.run(|mut conn| db::progress(&mut conn, kind)).await {
        Ok(progress) => crate::web::plots::plot(label, progress).unwrap_or_else(svg_err),
        Err(err) => svg_err(err),
    };

    (ContentType::SVG, content)
}

#[get("/games/progress_plot.svg")]
pub async fn games_progress_plot(db: Db) -> (ContentType, String) {
    progress_plot(db, "game", "Game").await
}

#[get("/player_versions/progress_plot.svg")]
pub async fn player_versions_progress_plot(db: Db) -> (ContentType, String) {
    progress_plot(db, "player", "Player version").await
}

#[get("/player_feed_events/progress_plot.svg")]
pub async fn player_feed_events_progress_plot(db: Db) -> (ContentType, String) {
    progress_plot(db, "player_feed_event", "Player feed event").await
}

#[get("/team_versions/progress_plot.svg")]
pub async fn team_versions_progress_plot(db: Db) -> (ContentType, String) {
    progress_plot(db, "team", "Team version").await
}

#[get("/team_feed_events/progress_plot.svg")]
pub async fn team_feed_events_progress_plot(db: Db) -> (ContentType, String) {
    progress_plot(db, "team_feed_event", "Team feed event").await
}

#[get("/time_versions/progress_plot.svg")]
pub async fn time_versions_progress_plot(db: Db) -> (ContentType, String) {
    progress_plot(db, "time", "Time version").await
}

#[get("/")]
pub async fn index_page() -> Template {
    Template::render(
        "index.html",
        context! {
            index_url: uri!(index_page()),
            pages: &*PAGES,
            // This markdown conversion could be cached
            changelog: markdown::to_html(
                include_str!(concat!(env!("CARGO_MANIFEST_DIR"), "/../changelog.md")),
            ),
        },
    )
}

#[get("/debug-always-error")]
pub async fn debug_always_error_page() -> Result<Template, AppError> {
    Err(AppError::TestError)
}
