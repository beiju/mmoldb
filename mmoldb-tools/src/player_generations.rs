use std::collections::hash_map::Entry;
use std::collections::HashMap;
use chrono::{NaiveDate, NaiveDateTime, NaiveTime};
use futures::{StreamExt, pin_mut};
use thiserror::Error;
use log::{error, info};
use nonempty::NonEmpty;
use mmoldb_db::{AsyncConnection, AsyncPgConnection, ConnectionError, QueryError};
use mmoldb_db::models::{DbPlayerRecomposition, DbPlayerVersion};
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
    },

    #[error("received a recomposition for player {player_id} at {time}, but no such player exists")]
    RecompositionForUnknownPlayer {
        player_id: String,
        time: NaiveDateTime,
    },

    #[error("player {player_id} at {time} was recomposed from \"{observed_name}\", expected \"{expected_name}\"")]
    RecompositionForUnexpectedName {
        player_id: String,
        time: NaiveDateTime,
        expected_name: String,
        observed_name: String,
    },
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

struct NameComponents {
    first_name: String,
    last_name: String,
    name_suffix: Option<String>,
}

impl NameComponents {
    pub fn new(first_name: impl Into<String>, last_name: impl Into<String>, name_suffix: Option<impl Into<String>>) -> Self {
        Self {
            first_name: first_name.into(),
            last_name: last_name.into(),
            name_suffix: name_suffix.map(Into::into),
        }
    }

    pub fn from_version(version: DbPlayerVersion) -> Self {
        Self {
            first_name: version.first_name,
            last_name: version.last_name,
            name_suffix: version.name_suffix,
        }
    }

    pub fn cloning_from_version(version: &DbPlayerVersion) -> Self {
        Self {
            first_name: version.first_name.clone(),
            last_name: version.last_name.clone(),
            name_suffix: version.name_suffix.clone(),
        }
    }

    pub fn full_name(&self) -> String {
        format_full_name(&self.first_name, &self.last_name, self.name_suffix.as_deref())
    }
}

struct PlayerGeneration {
    // If name_components exists, this must match name_components.full_name()
    full_name: String,
    // These can be unknown, e.g. right after a recomposition where we only get the full name
    // from the event
    name_components: Option<NameComponents>,
    source: PlayerGenerationSource,
}

impl PlayerGeneration {
    pub fn manual(first_name: impl Into<String>, last_name: impl Into<String>, name_suffix: Option<impl Into<String>>) -> Self {
        let name_components = NameComponents::new(first_name, last_name, name_suffix);
        Self {
            full_name: name_components.full_name(),
            name_components: Some(name_components),
            source: PlayerGenerationSource::Manual,
        }
    }

    pub fn accidental_reversion(first_name: impl Into<String>, last_name: impl Into<String>, name_suffix: Option<impl Into<String>>) -> Self {
        let name_components = NameComponents::new(first_name, last_name, name_suffix);
        Self {
            full_name: name_components.full_name(),
            name_components: Some(name_components),
            source: PlayerGenerationSource::AccidentalReversion,
        }
    }

    pub fn from_version(version: DbPlayerVersion) -> Self {
        let name_components = NameComponents::from_version(version);
        Self {
            full_name: name_components.full_name(),
            name_components: Some(name_components),
            source: PlayerGenerationSource::NewPlayer,
        }
    }

    // Checks that the version is compatible with the name we have, and if it is and
    // we don't have the name's components, update ourselves with the name components
    // from this player
    pub fn match_and_update(&mut self, version: &DbPlayerVersion) -> bool {
        if let Some(components) = &self.name_components {
            version.first_name == components.first_name && version.last_name == components.last_name && version.name_suffix == components.name_suffix
        } else {
            let new_components = NameComponents::cloning_from_version(version);
            if new_components.full_name() == self.full_name {
                self.name_components = Some(new_components);
                true
            } else {
                false
            }
        }
    }
}

struct PlayerGenerations {
    generations: NonEmpty<PlayerGeneration>,
}

// Specifically-typed `None` for utility
#[allow(non_upper_case_globals)]
const NoSuffix: Option<&'static str> = None;

impl PlayerGenerations {
    pub fn new(version: DbPlayerVersion) -> Self {
        Self {
            generations: NonEmpty::new(PlayerGeneration::from_version(version)),
        }
    }

    pub fn current(&self) -> &PlayerGeneration {
        self.generations.last()
    }

    pub fn current_mut(&mut self) -> &mut PlayerGeneration {
        self.generations.last_mut()
    }

    pub fn version(&mut self, player_version: DbPlayerVersion) -> Result<(), PlayerGenerationsError> {
        // Hard-coded manual fix
        if player_version.mmolb_player_id == "684148cee63d9bb872889e87" && player_version.valid_from == G_KNIGHT_CHANGE_DATE {
            self.generations.push(PlayerGeneration::manual("G.", "Knight", NoSuffix));
            Ok(())
        } else if player_version.mmolb_player_id == "684148cee63d9bb872889e87" && player_version.valid_from == G_KNIGHT_REVERT_DATE {
            self.generations.push(PlayerGeneration::accidental_reversion("G.", "Roper", NoSuffix));
            Ok(())
        } else if player_version.mmolb_player_id == "684148cee63d9bb872889e87" && player_version.valid_from == G_KNIGHT_CHANGE_DATE_2 {
            self.generations.push(PlayerGeneration::manual("G.", "Knight", NoSuffix));
            Ok(())
        } else if player_version.mmolb_player_id == "686effaa39e97b879e2ae238" && player_version.valid_from == STANLEY_DEMIR_I_DATE {
            // This was pre-`suffix`, so the I is part of the last name
            self.generations.push(PlayerGeneration::manual("Stanley", "Demir I", NoSuffix));
            Ok(())
        } else if player_version.mmolb_player_id == "686f120c39e97b879e2ae23e" && player_version.valid_from == STANLEY_DEMIR_II_DATE {
            // This was pre-`suffix`, so the II is part of the last name
            self.generations.push(PlayerGeneration::manual("Stanley", "Demir II", NoSuffix));
            Ok(())
        } else if player_version.mmolb_player_id == "686f287739e97b879e2ae246" && player_version.valid_from == STANLEY_DEMIR_III_DATE {
            // This was pre-`suffix`, so the III is part of the last name
            self.generations.push(PlayerGeneration::manual("Stanley", "Demir III", NoSuffix));
            Ok(())
        } else if !self.generations.last_mut().match_and_update(&player_version) {
            let observed_name = player_full_name(&player_version);
            Err(PlayerGenerationsError::VersionMismatch {
                player_id: player_version.mmolb_player_id,
                valid_from: player_version.valid_from,
                expected_name: self.generations.last().full_name.clone(),
                observed_name,
            })
        } else {
            Ok(())
        }
    }

    pub fn recomposition(&mut self, recomposition: DbPlayerRecomposition) -> Result<(), PlayerGenerationsError> {
        if self.current().full_name != recomposition.player_name_before {
            return Err(PlayerGenerationsError::RecompositionForUnexpectedName {
                player_id: recomposition.mmolb_player_id,
                time: recomposition.time,
                expected_name: self.current().full_name.clone(),
                observed_name: recomposition.player_name_before,
            });
        }

        self.generations.push(PlayerGeneration {
            full_name: recomposition.player_name_after,
            name_components: None,
            source: PlayerGenerationSource::NewPlayer,
        });

        Ok(())
    }
}

struct Players {
    generations: HashMap<String, PlayerGenerations>
}

impl Players {
    pub fn version(&mut self, player_version: DbPlayerVersion) -> Result<(), PlayerGenerationsError> {
        // TODO Don't clone
        match self.generations.entry(player_version.mmolb_player_id.clone()) {
            Entry::Occupied(mut entry) => {
                entry.get_mut().version(player_version)
            }
            Entry::Vacant(entry) => {
                entry.insert(PlayerGenerations::new(player_version));
                Ok(())
            }
        }
    }

    pub fn recomposition(&mut self, recomposition: DbPlayerRecomposition) -> Result<(), PlayerGenerationsError> {
        let Some(generations) = self.generations.get_mut(&recomposition.mmolb_player_id) else {
            return Err(PlayerGenerationsError::RecompositionForUnknownPlayer {
                player_id: recomposition.mmolb_player_id,
                time: recomposition.time,
            });
        };

        generations.recomposition(recomposition)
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
    make_db_stream!(&url, "recompositions", mmoldb_db::async_db::stream_all_recompositions, player_recompositions_stream);
    // fmt: on

    let mut players = Players::new();

    while let Some(next_player_version) = player_versions_stream.next().await {
        let player_version = next_player_version.map_err(|error| PlayerGenerationsError::FetchFromStream {
            purpose: "player version",
            error,
        })?;

        while let Some(next_recomposition) = (&mut player_recompositions_stream).as_mut().next_if(|recomp| {
            // NOTE: The condition is written backwards and then inverted because there's no is_err_or
            // I have not thought carefully about > vs >=
            !recomp.as_ref().is_ok_and(|recomp| recomp.time > player_version.valid_from)
        }).await {
            let recomposition = next_recomposition.map_err(|error| PlayerGenerationsError::FetchFromStream {
                purpose: "recomposition",
                error,
            })?;

            info!("Processing recomposition for {} at {}", recomposition.mmolb_player_id, recomposition.time);
            players.recomposition(recomposition)?;
        }

        intentional syntax error!
        the current error is Graig Božić, who was un-recomposed. MMOLDB used to apply a hard-coded
            list of these; that functionality is currently disabled. TODO re-enable it

        info!("Processing player {} from {}", player_version.mmolb_player_id, player_version.valid_from);
        players.version(player_version)?;
    }

    info!("Finished");

    Ok(())
}
