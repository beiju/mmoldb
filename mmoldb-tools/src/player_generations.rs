use std::collections::hash_map::Entry;
use std::collections::HashMap;
use chrono::{NaiveDate, NaiveDateTime, NaiveTime};
use futures::{StreamExt, pin_mut};
use thiserror::Error;
use log::{error, info};
use nonempty::NonEmpty;
use mmoldb_db::{AsyncConnection, AsyncPgConnection, ConnectionError, QueryError};
use mmoldb_db::models::DbPlayerVersion;
const G_KNIGHT_CHANGE_DATE: NaiveDateTime = NaiveDateTime::new(
    NaiveDate::from_ymd_opt(2025, 6, 9).unwrap(),
    NaiveTime::from_hms_micro_opt(14, 52, 58, 189887).unwrap(),
);
const G_KNIGHT_REVERT_DATE: NaiveDateTime = NaiveDateTime::new(
    NaiveDate::from_ymd_opt(2025, 6, 9).unwrap(),
    NaiveTime::from_hms_micro_opt(17, 8, 46, 982282).unwrap(),
);
const G_KNIGHT_CHANGE_DATE_2: NaiveDateTime = NaiveDateTime::new(
    NaiveDate::from_ymd_opt(2025, 6, 12).unwrap(),
    NaiveTime::from_hms_micro_opt(15, 9, 37, 639184).unwrap(),
);
const STANLEY_DEMIR_I_DATE: NaiveDateTime = NaiveDateTime::new(
    NaiveDate::from_ymd_opt(2025, 7, 10).unwrap(),
    NaiveTime::from_hms_micro_opt(5, 4, 36, 687559).unwrap(),
);
const STANLEY_DEMIR_II_DATE: NaiveDateTime = NaiveDateTime::new(
    NaiveDate::from_ymd_opt(2025, 7, 10).unwrap(),
    NaiveTime::from_hms_micro_opt(5, 4, 37, 179831).unwrap(),
);
const STANLEY_DEMIR_III_DATE: NaiveDateTime = NaiveDateTime::new(
    NaiveDate::from_ymd_opt(2025, 7, 10).unwrap(),
    NaiveTime::from_hms_micro_opt(5, 4, 37, 313335).unwrap(),
);

#[derive(Debug, Error)]
pub enum PlayerGenerationsError {
    #[error("establishing {purpose} connection: {error}")]
    PgConnect {
        purpose: &'static str,
        error: ConnectionError,
    },

    #[error("starting {purpose} stream: {error}")]
    StartStream { purpose: &'static str, error: QueryError },

    #[error("fetching element from {purpose} stream: {error}")]
    FetchFromStream { purpose: &'static str, error: QueryError },

    #[error("player {player_id} at {valid_from} had name \"{observed_name}\", expected \"{expected_name}\"")]
    VersionMismatch {
        player_id: String,
        valid_from: NaiveDateTime,
        expected_name: String,
        observed_name: String,
    }
}

#[tokio::main]
async fn main() -> Result<(), PlayerGenerationsError> {
    env_logger::init();

    match player_generations().await {
        Ok(()) => Ok(()),
        Err(err) => {
            error!("Error: {}", err);
            Err(err)
        }
    }
}

fn format_full_name(first: &str, last: &str, suffix: Option<&str>) -> String {
    if let Some(suffix) = &suffix {
        format!("{} {} {}", first, last, suffix)
    } else {
        format!("{} {}", first, last)
    }
}

fn player_full_name(player: &DbPlayerVersion) -> String {
    format_full_name(&player.first_name, &player.last_name, player.name_suffix.as_deref())
}

enum PlayerGenerationSource {
    NewPlayer,
    Manual,
    AccidentalReversion,
}

struct PlayerGeneration {
    first_name: String,
    last_name: String,
    name_suffix: Option<String>,
    source: PlayerGenerationSource,
}

impl PlayerGeneration {
    pub fn new(version: DbPlayerVersion) -> Self {
        Self {
            first_name: version.first_name,
            last_name: version.last_name,
            name_suffix: version.name_suffix,
            source: PlayerGenerationSource::NewPlayer,
        }
    }

    pub fn matches(&self, version: &DbPlayerVersion) -> bool {
        version.first_name == self.first_name && version.last_name == self.last_name && version.name_suffix == self.name_suffix
    }

    pub fn full_name(&self) -> String {
        format_full_name(&self.first_name, &self.last_name, self.name_suffix.as_deref())
    }
}

struct PlayerGenerations {
    generations: NonEmpty<PlayerGeneration>,
}

impl PlayerGenerations {
    pub fn new(version: DbPlayerVersion) -> Self {
        Self {
            generations: NonEmpty::new(PlayerGeneration::new(version)),
        }
    }

    pub fn process(&mut self, player_version: DbPlayerVersion) -> Result<(), PlayerGenerationsError> {
        // Hard-coded manual fix
        if player_version.mmolb_player_id == "684148cee63d9bb872889e87" && player_version.valid_from == G_KNIGHT_CHANGE_DATE {
            self.generations.push(PlayerGeneration {
                first_name: "G.".to_string(),
                last_name: "Knight".to_string(),
                name_suffix: None,
                source: PlayerGenerationSource::Manual,
            });
            Ok(())
        } else if player_version.mmolb_player_id == "684148cee63d9bb872889e87" && player_version.valid_from == G_KNIGHT_REVERT_DATE {
            self.generations.push(PlayerGeneration {
                first_name: "G.".to_string(),
                last_name: "Roper".to_string(),
                name_suffix: None,
                source: PlayerGenerationSource::AccidentalReversion,
            });
            Ok(())
        } else if player_version.mmolb_player_id == "684148cee63d9bb872889e87" && player_version.valid_from == G_KNIGHT_CHANGE_DATE_2 {
            self.generations.push(PlayerGeneration {
                first_name: "G.".to_string(),
                last_name: "Knight".to_string(),
                name_suffix: None,
                source: PlayerGenerationSource::Manual,
            });
            Ok(())
        } else if player_version.mmolb_player_id == "686effaa39e97b879e2ae238" && player_version.valid_from == STANLEY_DEMIR_I_DATE {
            self.generations.push(PlayerGeneration {
                first_name: "Stanley".to_string(),
                // This was pre-`suffix`, so the I is part of the last name
                last_name: "Demir I".to_string(),
                name_suffix: None,
                source: PlayerGenerationSource::Manual,
            });
            Ok(())
        } else if player_version.mmolb_player_id == "686f120c39e97b879e2ae23e" && player_version.valid_from == STANLEY_DEMIR_II_DATE {
            self.generations.push(PlayerGeneration {
                first_name: "Stanley".to_string(),
                // This was pre-`suffix`, so the II is part of the last name
                last_name: "Demir II".to_string(),
                name_suffix: None,
                source: PlayerGenerationSource::Manual,
            });
            Ok(())
        } else if player_version.mmolb_player_id == "686f287739e97b879e2ae246" && player_version.valid_from == STANLEY_DEMIR_III_DATE {
            self.generations.push(PlayerGeneration {
                first_name: "Stanley".to_string(),
                // This was pre-`suffix`, so the III is part of the last name
                last_name: "Demir III".to_string(),
                name_suffix: None,
                source: PlayerGenerationSource::Manual,
            });
            Ok(())
        } else if !self.generations.last().matches(&player_version) {
            let observed_name = player_full_name(&player_version);
            Err(PlayerGenerationsError::VersionMismatch {
                player_id: player_version.mmolb_player_id,
                valid_from: player_version.valid_from,
                expected_name: self.generations.last().full_name(),
                observed_name,
            })
        } else {
            Ok(())
        }
    }
}

struct Players {
    generations: HashMap<String, PlayerGenerations>
}

impl Players {
    pub fn process(&mut self, player_version: DbPlayerVersion) -> Result<(), PlayerGenerationsError> {
        // TODO Don't clone
        match self.generations.entry(player_version.mmolb_player_id.clone()) {
            Entry::Occupied(mut entry) => {
                entry.get_mut().process(player_version)
            }
            Entry::Vacant(entry) => {
                entry.insert(PlayerGenerations::new(player_version));
                Ok(())
            }
        }
    }

    pub fn new() -> Self {
        Self {
            generations: HashMap::new()
        }
    }

}

async fn player_generations() -> Result<(), PlayerGenerationsError> {
    // TODO implement and then use an async pool
    let url = mmoldb_db::postgres_url_from_environment();
    info!("Postgres url is {url}");

    macro_rules! make_db_stream {
        ($url:expr, $purpose:expr, $stream_func:expr, $output:ident) => {
            let mut conn = AsyncPgConnection::establish($url).await
                .map_err(|error| PlayerGenerationsError::PgConnect { purpose: $purpose, error })?;
            let $output = ($stream_func)(&mut conn).await
                .map_err(|error| PlayerGenerationsError::StartStream { purpose: $purpose, error })?
                // Games doesn't need peekable, but the others do, because I was lazy in implementation
                .peekable();
            pin_mut!($output);
        };
    }

    // fmt: off
    make_db_stream!(&url, "player version", mmoldb_db::async_db::stream_all_player_versions, player_versions_stream);
    // fmt: on

    let mut players = Players::new();

    while let Some(next_player_version) = player_versions_stream.next().await {
        let player_version = next_player_version.map_err(|error| PlayerGenerationsError::FetchFromStream {
            purpose: "player version",
            error,
        })?;

        info!("Processing player {} from {}", player_version.mmolb_player_id, player_version.valid_from);
        players.process(player_version)?;
    }

    info!("Finished");

    Ok(())
}
