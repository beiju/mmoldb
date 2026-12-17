use itertools::{EitherOrBoth, Itertools, PeekingNext};
use lazy_static::lazy_static;
use miette::Diagnostic;
use mmolb_parsing::enums::{
    Base, BaseNameVariant, BatterStat, Day, FairBallDestination, FairBallType, FoulType,
    GameOverMessage, HomeAway, MoundVisitType, NowBattingStats, Place, SeasonStatus, StrikeType,
    TopBottom,
};
use mmolb_parsing::game::{EventBatterVersions, EventPitcherVersions, MaybePlayer};
use mmolb_parsing::parsed_event::{Assassination, AugmentedWeather, BaseSteal, BasicPitcherSwap, Cheer, ContainResult, DoorPrize, Efflorescence, Ejection, EjectionReplacement, EmojiFood, EmojiPlayer, EmojiTeam, TeamEndGameIncome, FallingStarOutcome, FieldingAttempt, KnownBug, ParsedEventMessageDiscriminants, PartyDurabilityLoss, PlacedPlayer, RunnerAdvance, RunnerOut, SnappedPhotos, StartOfInningPitcher, WeatherConsumptionEvents, WitherResult, WitherStruggle};
use mmolb_parsing::{MaybeRecognizedResult, ParsedEventMessage};
use mmoldb_db::taxa::{AsInsertable, TaxaPitcherChangeSource, TaxaPollenCount};
use mmoldb_db::taxa::{
    TaxaBase, TaxaEventType, TaxaFairBallType, TaxaFielderLocation, TaxaFieldingErrorType, TaxaSlot,
};
use mmoldb_db::{BestEffortSlot, BestEffortSlottedPlayer, ConsumptionContestEventForDb, ConsumptionContestForDb, EventDetail, EventDetailFielder, EventDetailRunner, IngestLog, JudgmentLawForDb, PartyEvent, PerTeamConsumptionContestForDb, PitcherChange, WitherOutcome};
use std::cmp::Ordering;
use std::collections::{HashMap, VecDeque};
use std::fmt::Debug;
use std::fmt::Write;
use strum::IntoDiscriminant;
use thiserror::Error;
use tracing::warn;

lazy_static! {
    #[rustfmt::skip]
    static ref SILENT_ASSASSINATIONS: HashMap<(&'static str, usize), (&'static str, &'static str)> = {
        HashMap::from_iter(
            [
                // (entity id, feed event index), (victim name, assassin name)
                (("6a3e3fa0b3e16e990ba07566", 251), ("Cait Andersson", "Grace de Almeida")),
                (("6a3e5bc1b3e16e990ba0ddb5", 319), ("Fannie Carew", "Myrtle Saputra")),
                (("6a3e5bc1b3e16e990ba0ddb5", 364), ("Derek Krause", "Myrtle Saputra")),
                (("6a3e5bc1b3e16e990ba0ddb5", 376), ("Bonnie Marte", "Myrtle Saputra")),
                (("6a3ee860b3e16e990ba2e5cd", 159), ("Ziggy Birch", "Myrtle Saputra")),
                (("6a3ee860b3e16e990ba2e5cd", 210), ("Coyote Belmont", "Myrtle Saputra")),
                (("6a3f7501b3e16e990ba4f1c6", 89), ("Regina Mashaba", "Myrtle Saputra")),
                (("6a3fe581b3e16e990ba695af", 273), ("Cameron Nkurunziza", "Grace de Almeida")),
                (("6a3fe581b3e16e990ba695af", 277), ("George Maeda", "Grace de Almeida")),
                (("6a4001a1b3e16e990ba6fe8c", 26), ("Edward Park", "Myrtle Saputra")),
                (("6a4001a1b3e16e990ba6fe8c", 125), ("Wèi Oliver", "Myrtle Saputra")),
                (("6a4001a1b3e16e990ba6fe8c", 165), ("Edward Park", "Myrtle Saputra")),
                (("6a4001a1b3e16e990ba6fe8c", 214), ("Viola de Jesus", ",Myrtle Saputra")),
                (("6a408e41b3e16e990ba90cc7", 168), ("Lauren Binnington", "Myrtle Saputra")),
                (("6a411ae1b3e16e990bab1f04", 83), ("Regina Mashaba", "Myrtle Saputra")),
                (("6a41a782b3e16e990bad3280", 281), ("Novak Bray", "Myrtle Saputra")),
                (("6a423422b3e16e990baf4b91", 264), ("Yui Nakanishi", "Myrtle Saputra")),
                (("6a42a4a2b3e16e990bb0f804", 33), ("Cait Andersson", "Grace de Almeida")),
                (("6a42a4a2b3e16e990bb0f804", 115), ("Jesse Ono", "Grace de Almeida")),
                (("6a433143b3e16e990bb30ab6", 42), ("Al Santana", "Grace de Almeida")),
                (("6a43da02b3e16e990bb58bef", 27), ("Patsy Smoltz", "Myrtle Saputra")),
                // This is the one that happened in s16, the first time an
                // assassination was attempted on a HBP
                (("6a93aad25ba4c460e735cc59", 180), ("Purrsephone Wolfbox", "Grace de Almeida")),
            ]
        )
    };
}

#[derive(Debug, Error, Diagnostic)]
#[error("Parse error: {}", .0)]
pub struct ParseError(mmolb_parsing::parsed_event::GameEventParseError);

#[derive(Debug, Error, Diagnostic)]
pub enum SimStartupError {
    #[error("This game had no events")]
    NoEvents,

    #[error("Not enough events. Expected {expected:?} event after {previous:?}")]
    NotEnoughEvents {
        expected: &'static [ParsedEventMessageDiscriminants],
        previous: ParsedEventMessageDiscriminants,
    },

    #[error(transparent)]
    ParseError {
        #[diagnostic_source]
        source: ParseError,
    },

    #[error("Expected {expected:?} event after {previous:?}, but received {received:?}")]
    UnexpectedEventType {
        expected: &'static [ParsedEventMessageDiscriminants],
        previous: Option<ParsedEventMessageDiscriminants>,
        received: ParsedEventMessageDiscriminants,
    },

    #[error("Couldn't parse game day")]
    FailedToParseGameDay {
        source: mmolb_parsing::NotRecognized,
    },

    #[error("Couldn't parse starting pitcher \"{0}\"")]
    FailedToParseStartingPitcher(String),
}

#[derive(Debug, Error, Diagnostic)]
pub enum SimEventError {
    #[error(transparent)]
    ParseError {
        #[diagnostic_source]
        source: ParseError,
    },

    #[error("Expected {expected:?} event after {previous:?}, but received {received:?}")]
    UnexpectedEventType {
        expected: &'static [ParsedEventMessageDiscriminants],
        previous: Option<ParsedEventMessageDiscriminants>,
        received: ParsedEventMessageDiscriminants,
    },

    #[error("Expected the automatic runner to be set by inning {inning_num}")]
    MissingAutomaticRunner { inning_num: u8 },

    #[error("Event following bugged season 3 mound visit had no batter name ({0:?}).")]
    UnknownBatterNameAfterSeason3BuggedMoundVisit(MaybePlayer<String>),

    #[error("Wither event occurred during unexpected context ({0}).")]
    UnexpectedContextForWither(String),
}

// A utility to more conveniently build a Vec<IngestLog>
pub struct IngestLogs {
    game_event_index: i32,
    logs: Vec<IngestLog>,
}

impl IngestLogs {
    pub fn new(game_event_index: i32) -> Self {
        Self {
            game_event_index,
            logs: Vec::new(),
        }
    }

    pub fn critical(&mut self, s: impl Into<String>) {
        self.logs.push(IngestLog {
            game_event_index: self.game_event_index,
            log_level: 0,
            log_text: s.into(),
        });
    }

    pub fn error(&mut self, s: impl Into<String>) {
        self.logs.push(IngestLog {
            game_event_index: self.game_event_index,
            log_level: 1,
            log_text: s.into(),
        });
    }

    pub fn warn(&mut self, s: impl Into<String>) {
        self.logs.push(IngestLog {
            game_event_index: self.game_event_index,
            log_level: 2,
            log_text: s.into(),
        });
    }

    pub fn info(&mut self, s: impl Into<String>) {
        self.logs.push(IngestLog {
            game_event_index: self.game_event_index,
            log_level: 3,
            log_text: s.into(),
        });
    }

    pub fn debug(&mut self, s: impl Into<String>) {
        self.logs.push(IngestLog {
            game_event_index: self.game_event_index,
            log_level: 4,
            log_text: s.into(),
        });
    }

    #[allow(dead_code)]
    pub fn trace(&mut self, s: impl Into<String>) {
        self.logs.push(IngestLog {
            game_event_index: self.game_event_index,
            log_level: 5,
            log_text: s.into(),
        });
    }

    pub fn into_vec(self) -> Vec<IngestLog> {
        self.logs
    }
}

#[derive(Debug, Copy, Clone)]
struct Pitch {
    pitch_type: mmolb_parsing::enums::PitchType,
    pitch_speed: f32,
    pitch_zone: u8,
}

#[derive(Debug, Clone)]
struct FairBall<'g> {
    game_event_index: usize,
    fair_ball_type: FairBallType,
    fair_ball_destination: FairBallDestination,
    pitch: Option<Pitch>,
    cheer: Option<Cheer>,
    aurora_photos: Option<SnappedPhotos<&'g str>>,
    door_prizes: Vec<DoorPrize<&'g str>>,
    efflorescences: Vec<Efflorescence<&'g str>>,
    fair_ball_assassinations: Vec<EventDetailRunner<&'g str>>,
    temporary_corruption: Option<&'g str>,
    wither_eruption: Option<&'g str>,
}

#[derive(Debug, Copy, Clone)]
enum ContextAfterMoundVisitOutcome<'g> {
    ExpectNowBatting,
    ExpectPitch {
        batter_name: &'g str,
        first_pitch_of_plate_appearance: bool,
    },
}

fn is_during_now_batting_bug_window(season: i64, day: Day, game_event_index: usize) -> bool {
    // Only during s3
    if season != 3 {
        return false;
    }

    // Only on regular days
    let Day::Day(day) = day else {
        return false;
    };

    day < 5 || (day == 5 && game_event_index < 461)
}

impl<'g> ContextAfterMoundVisitOutcome<'g> {
    pub fn to_event_context(
        self,
        season: i64,
        day: Day,
        game_event_index: usize,
    ) -> EventContext<'g> {
        match self {
            ContextAfterMoundVisitOutcome::ExpectNowBatting => {
                if is_during_now_batting_bug_window(season, day, game_event_index) {
                    EventContext::ExpectMissingNowBattingBug
                } else {
                    EventContext::ExpectNowBatting
                }
            }
            ContextAfterMoundVisitOutcome::ExpectPitch {
                batter_name,
                first_pitch_of_plate_appearance,
            } => EventContext::ExpectPitch {
                batter_name,
                first_pitch_of_plate_appearance,
            },
        }
    }
}

#[derive(Debug, Copy, Clone)]
enum ContextAfterWitherOutcome<'g> {
    ExpectNowBatting,
    ExpectInningEnd,
    // There has in fact been a walkoff steal of home corruption attempt:
    // https://mmolb.com/watch/6903b5f9b6db8e5cf5bd1d8e?event=469
    ExpectGameEnd,
    ExpectPitch { batter_name: &'g str },
}

impl<'g> ContextAfterWitherOutcome<'g> {
    pub fn to_event_context(self) -> EventContext<'g> {
        match self {
            ContextAfterWitherOutcome::ExpectNowBatting => EventContext::ExpectNowBatting,
            ContextAfterWitherOutcome::ExpectInningEnd => EventContext::ExpectInningEnd,
            ContextAfterWitherOutcome::ExpectGameEnd => EventContext::ExpectGameEnd,
            ContextAfterWitherOutcome::ExpectPitch { batter_name } => EventContext::ExpectPitch {
                batter_name,
                // Wither can never happen between a NowBatting and the first pitch
                first_pitch_of_plate_appearance: false,
            },
        }
    }
}

#[derive(Debug, Copy, Clone)]
enum ContextAfterConsumptionContest {
    ExpectNowBatting,
    ExpectGameEnd,
}

impl ContextAfterConsumptionContest {
    pub fn to_event_context(self) -> EventContext<'static> {
        match self {
            ContextAfterConsumptionContest::ExpectNowBatting => EventContext::ExpectNowBatting,
            ContextAfterConsumptionContest::ExpectGameEnd => EventContext::ExpectGameEnd,
        }
    }
}

#[derive(Debug, Clone)]
enum EventContext<'g> {
    ExpectInningStart,
    ExpectNowBatting,
    // From s3d1 to s3d5, the game didn't publish NowBatting events
    // after pitcher swaps. We have to resolve those ourselves.
    ExpectMissingNowBattingBug,
    ExpectPitch {
        batter_name: &'g str,
        first_pitch_of_plate_appearance: bool,
    },
    ExpectFairBallOutcome(&'g str, FairBall<'g>),
    ExpectFallingStarOutcome {
        falling_star_hit_player: &'g str,
        batter_name: &'g str,
        first_pitch_of_plate_appearance: bool,
    },
    ExpectWitherOutcome {
        struggle: WitherStruggle<&'g str>,
        attempt_game_event_index: usize,
        context_after: ContextAfterWitherOutcome<'g>,
    },
    ExpectInningEnd,
    ExpectMoundVisitOutcome {
        mound_visit_type: MoundVisitType,
        context_after: ContextAfterMoundVisitOutcome<'g>,
    },
    ExpectGameEnd,
    ExpectFinalScore,
    Finished,
    ExpectConsumptionContest {
        first_game_event_index: usize,
        batting_team_player: EmojiPlayer<&'g str>,
        pitching_team_player: EmojiPlayer<&'g str>,
        emoji_food: EmojiFood<&'g str>,
        updates: Vec<ConsumptionContestEventForDb>,
        context_after: ContextAfterConsumptionContest,
    },
}

impl<'g> EventContext<'g> {
    pub fn after_wither_outcome(&self) -> Result<ContextAfterWitherOutcome<'g>, SimEventError> {
        Ok(match self {
            EventContext::ExpectPitch {
                batter_name,
                first_pitch_of_plate_appearance: _,
            } => ContextAfterWitherOutcome::ExpectPitch { batter_name },
            EventContext::ExpectNowBatting => ContextAfterWitherOutcome::ExpectNowBatting,
            EventContext::ExpectInningEnd => ContextAfterWitherOutcome::ExpectInningEnd,
            EventContext::ExpectGameEnd => ContextAfterWitherOutcome::ExpectGameEnd,
            other => {
                return Err(SimEventError::UnexpectedContextForWither(format!(
                    "{other:?}"
                )));
            }
        })
    }
}

#[derive(Debug, Default)]
pub struct BatterStats {
    hits: u8,
    at_bats: u8,
    stats: Vec<()>,
}

impl BatterStats {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn is_empty(&self) -> bool {
        self.stats.is_empty() && self.hits == 0 && self.at_bats == 0
    }
}

#[derive(Debug)]
pub struct TeamInGame<'g> {
    team_name: &'g str,
    team_emoji: &'g str,
    manager_name: Option<&'g str>,
    // I need another field to store the automatic runner because it's
    // not always the batter who most recently stepped up, in the case
    // of automatic runners after an inning-ending CS
    automatic_runner: Option<&'g str>,
    // Need to store the team's active pitcher to facilitate upgrading
    // old games' positions (e.g. "P") into the newer slots (e.g. "RP").
    // This does need to be an Option because the change that made it
    // unnecessary also made it unavailable, but take care to not set
    // it to None out of convenience, because it might lead to runtime
    // errors.
    active_pitcher: BestEffortSlottedPlayer<&'g str>,
    currently_swept_pitcher_name: Option<&'g str>,
    batter_stats: HashMap<&'g str, BatterStats>,
    fielder_locations: HashMap<TaxaFielderLocation, &'g str>,
    pitcher_count: i32,
    batter_count: i32,
    batter_subcount: i32,
    advance_to_next_batter: bool,
    has_seen_first_batter: bool,
}

impl<'g> TeamInGame<'g> {
    pub fn fielder_at(&self, loc: TaxaFielderLocation) -> Option<&'g str> {
        match loc {
            TaxaFielderLocation::Pitcher => Some(self.active_pitcher.name),
            other => self.fielder_locations.get(&other).map(|v| *v),
        }
    }

    pub fn manager_name(&self) -> Option<&'g str> {
        self.manager_name
    }
}

#[derive(Debug, Clone)]
struct RunnerOn<'g> {
    runner_name: &'g str,
    base: TaxaBase,
    source_event_index: Option<i32>,
    is_earned: bool,
}

#[derive(Debug, Clone)]
struct GameState<'g> {
    prev_event_type: ParsedEventMessageDiscriminants,
    context: EventContext<'g>,
    home_score: u8,
    away_score: u8,
    inning_number: u8,
    inning_half: TopBottom,
    count_balls: u8,
    count_strikes: u8,
    outs: i32,
    errors: i32,
    game_finished: bool,
    runners_on: VecDeque<RunnerOn<'g>>,
}

impl<'g> GameState<'g> {
    fn runner_on_this_event_is_earned(&self, is_error: bool) -> bool {
        // A runner is earned if:
        // 1. They are not a ghost runner (irrelevant here), and
        // 2. This event is not an error, and
        // 3. This event is not after 3 events+errors
        !is_error && (self.outs + self.errors < 3)
    }
}

#[derive(Debug)]
pub struct Game<'g> {
    // Does not change
    pub game_id: &'g str,
    pub season: i64,
    pub day: Day,
    pub season_status: MaybeRecognizedResult<SeasonStatus>,
    pub stadium_name: Option<&'g str>,
    pub away_team_final_score: Option<i32>,
    pub home_team_final_score: Option<i32>,
    pub home_team_earned_coins: Option<i32>,
    pub away_team_earned_coins: Option<i32>,
    pub home_team_photo_contest_top_scorer: Option<&'g str>,
    pub home_team_photo_contest_score: Option<i32>,
    pub away_team_photo_contest_top_scorer: Option<&'g str>,
    pub away_team_photo_contest_score: Option<i32>,
    pub pollen_count: Option<TaxaPollenCount>,
    pub last_game_event_index_with_event_detail: Option<usize>,

    // Aggregates
    away: TeamInGame<'g>,
    home: TeamInGame<'g>,

    // Changes all the time
    state: GameState<'g>,
}

#[derive(Debug)]
struct ParsedEventMessageIter<'g: 'a, 'a, IterT: Iterator<Item = &'a ParsedEventMessage<&'g str>>> {
    inner: &'a mut IterT,
    prev_event_type: Option<ParsedEventMessageDiscriminants>,
}

impl<'g: 'a, 'a, IterT> ParsedEventMessageIter<'g, 'a, IterT>
where
    IterT: Iterator<Item = &'a ParsedEventMessage<&'g str>>,
{
    pub fn new(iter: &'a mut IterT) -> Self {
        Self {
            prev_event_type: None,
            inner: iter,
        }
    }

    pub fn next(
        &mut self,
        expected: &'static [ParsedEventMessageDiscriminants],
    ) -> Result<&'a ParsedEventMessage<&'g str>, SimStartupError> {
        match self.inner.next() {
            Some(val) => {
                self.prev_event_type = Some(val.discriminant());
                Ok(val)
            }
            None => match self.prev_event_type {
                None => Err(SimStartupError::NoEvents),
                Some(previous) => Err(SimStartupError::NotEnoughEvents { expected, previous }),
            },
        }
    }
}

// This macro accepts an iterator over game events, and is meant for
// use in Game::new. See game_event! for the equivalent that's meant
// for use in Game::next.
macro_rules! extract_next_game_event {
    // This arm matches when there isn't a trailing comma, adds the
    // trailing comma, and forwards to the other arm
    ($iter:expr, $([$expected:expr] $p:pat => $e:expr,)+) => {
        extract_next_game_event!($iter, $([$expected] $p => $e),+)
    };
    // This arm matches when there is a trailing comma
    ($iter:expr, $([$expected:expr] $p:pat => $e:expr),+) => {{
        let previous = $iter.prev_event_type;
        let expected = &[$($expected,)*];
        match $iter.next(expected)? {
            $($p => Ok($e),)*
            ParsedEventMessage::ParseError { error, .. } => Err(SimStartupError::ParseError {
                source: ParseError(error.clone()),
            }),
            other => Err(SimStartupError::UnexpectedEventType {
                expected,
                previous,
                received: other.discriminant(),
            }),
        }
    }};
}

// This macro accepts a Game and a game event, and is meant for
// use in Game::next. See extract_next_game_event! for the equivalent
// that's meant for use in Game::new.

macro_rules! game_event {
    // This is the main arm, and matches when there is a trailing comma.
    // It needs to be first, otherwise the other two arms will be
    // infinitely mutually recursive.
    (($previous_event:expr, $event:expr), $([$expected:expr] $p:pat => $e:expr,)*) => {{
        // This is wrapped in Some because SimError::UnexpectedEventType
        // takes an Option to handle the case when the error is at the
        // first event (and therefore there is no previous event).
        // However, this macro is only used on a fully-constructed Game,
        // which must have a previous event. So prev_event_type is not
        // an Option, but previous must be.
        let previous: Option<ParsedEventMessageDiscriminants> = Some($previous_event);
        let expected: &[ParsedEventMessageDiscriminants] = &[$($expected,)*];

        match $event {
            $($p => {
                Ok($e)
            })*
            ParsedEventMessage::ParseError { error, .. } => Err(SimEventError::ParseError {
                source: ParseError(error.clone()),
            }),
            other => Err(SimEventError::UnexpectedEventType {
                expected,
                previous,
                received: other.discriminant(),
            }),
        }
    }};
    // This arm matches when there isn't a trailing comma, adds the
    // trailing comma, and forwards to the main arm
    (($previous_event:expr, $event:expr), $([$expected:expr] $p:pat => $e:expr),*) => {
        game_event!(($previous_event, $event), $([$expected] $p => $e,)*)
    };
    // This arm matches when there are no patterns provided and no
    // trailing comma (no patterns with trailing comma is captured by
    // the previous arm)
    (($previous_event:expr, $event:expr)) => {
        game_event!(($previous_event, $event),)
    };
}

fn is_matching_advance<'g>(prev_runner: &RunnerOn<'g>, advance: &RunnerAdvance<&'g str>) -> bool {
    if prev_runner.runner_name != advance.runner {
        // If it's not the same runner, no match
        false
    } else if !(prev_runner.base < advance.base.into()) {
        // If the base they advanced to isn't ahead of the base they started on, no match
        false
    } else {
        true
    }
}

fn is_matching_runner_out<'g>(prev_runner: &RunnerOn<'g>, out: &RunnerOut<&'g str>) -> bool {
    if prev_runner.runner_name != out.runner {
        // If it's not the same runner, no match
        false
    } else if !(prev_runner.base <= out.base.into()) && out.base != BaseNameVariant::Home {
        // If the base they got out at to is behind the base they started on, no match
        false
    } else {
        true
    }
}

fn is_matching_steal<'g>(prev_runner: &RunnerOn<'g>, steal: &BaseSteal<&'g str>) -> bool {
    if prev_runner.runner_name != steal.runner {
        // If it's not the same runner, no match
        false
    } else if !(prev_runner.base < steal.base.into()) && steal.base != Base::Home {
        // If the base they advanced to isn't ahead of the base they started on, no match
        // This could be restricted to the very next base but I don't think that's necessary
        false
    } else {
        true
    }
}

struct EventDetailBuilder<'g> {
    raw_event: &'g mmolb_parsing::game::Event,
    prev_game_state: GameState<'g>,
    game_event_index: usize,
    fair_ball_event_index: Option<usize>,
    pitcher: BestEffortSlottedPlayer<&'g str>,
    fair_ball_type: Option<TaxaFairBallType>,
    fair_ball_direction: Option<TaxaFielderLocation>,
    fair_ball_fielder_name: Option<&'g str>,
    hit_base: Option<TaxaBase>,
    fielding_error_type: Option<TaxaFieldingErrorType>,
    pitch: Option<Pitch>,
    described_as_sacrifice: Option<bool>,
    is_toasty: Option<bool>,
    home_run_distance: Option<i32>,
    balk_reason: Option<&'g str>,
    fielders: Vec<EventDetailFielder<&'g str>>,
    advances: Vec<RunnerAdvance<&'g str>>,
    scores: Vec<&'g str>,
    steals: Vec<BaseSteal<&'g str>>,
    runner_added: Option<(&'g str, TaxaBase)>,
    runners_out: Vec<RunnerOut<&'g str>>,
    batter_scores: bool,
    cheer: Option<Cheer>,
    aurora_photos: Option<SnappedPhotos<&'g str>>,
    ejection: Option<Ejection<&'g str>>,
    door_prizes: Vec<DoorPrize<&'g str>>,
    wither: Option<WitherStruggle<&'g str>>,
    efflorescence: Vec<Efflorescence<&'g str>>,
    temporary_corruption: Option<&'g str>,
    wither_eruption: Option<&'g str>,
    is_surprise_strike: Option<bool>,
    fair_ball_assassinations: Vec<EventDetailRunner<&'g str>>,
    assassinations: Vec<Assassination<&'g str>>,
}

impl<'g> EventDetailBuilder<'g> {
    fn home_run_distance(mut self, home_run_distance: Option<u32>) -> Self {
        self.home_run_distance = home_run_distance.map(|d| d as i32);
        self
    }

    fn balk_reason(mut self, balk_reason: &'g str) -> Self {
        self.balk_reason = Some(balk_reason);
        self
    }

    fn fair_ball(mut self, fair_ball: FairBall<'g>, team: &TeamInGame<'g>) -> Self {
        self = self.pitch(fair_ball.pitch);
        self.fair_ball_event_index = Some(fair_ball.game_event_index);
        self.fair_ball_type = Some(fair_ball.fair_ball_type.into());
        let fielder_location = fair_ball.fair_ball_destination.into();
        self.fair_ball_direction = Some(fielder_location);
        self.fair_ball_fielder_name = team.fielder_at(fielder_location);
        // Cheer and aurora photos can't happen on a FairBallOutcome,
        // so it's ok to use the same fields
        self = self.cheer(fair_ball.cheer);
        self = self.aurora_photos(fair_ball.aurora_photos);
        // Ditto door prizes, etc
        self = self.door_prizes(fair_ball.door_prizes);
        self = self.efflorescence(fair_ball.efflorescences);
        self.fair_ball_assassinations = fair_ball.fair_ball_assassinations;
        // assuming that if there's temporary corruption or wither eruption on an event type that
        // has fair balls, it's always attached to the fair ball event
        self.temporary_corruption = fair_ball.temporary_corruption;
        self.wither_eruption = fair_ball.wither_eruption;

        self
    }

    fn hit_base(mut self, base: TaxaBase) -> Self {
        self.hit_base = Some(base);
        self
    }

    fn fielding_error_type(mut self, fielding_error_type: TaxaFieldingErrorType) -> Self {
        self.fielding_error_type = Some(fielding_error_type);
        self
    }

    //noinspection RsSelfConvention
    fn described_as_sacrifice(mut self, described_as_sacrifice: bool) -> Self {
        self.described_as_sacrifice = Some(described_as_sacrifice);
        self
    }

    //noinspection RsSelfConvention
    fn is_toasty(mut self, is_toasty: bool) -> Self {
        self.is_toasty = Some(is_toasty);
        self
    }

    fn placed_player_slot(
        &self,
        player: PlacedPlayer<&'g str>,
        ingest_logs: &mut IngestLogs,
    ) -> Result<TaxaSlot, SimEventError> {
        Ok(match player.place {
            Place::Pitcher => {
                if self.pitcher.name != player.name {
                    ingest_logs.info(format!(
                        "Event pitcher name ({}) does not match our stored pitcher's name ({}). The \
                        only known cause of this mismatch is an augment firing during a game, in which \
                        case the active pitcher's position is still correct. Therefore this is not a \
                        warning.",
                        player.name, self.pitcher.name,
                    ));
                }
                self.pitcher.slot.into()
            }
            Place::Catcher => TaxaSlot::Catcher,
            Place::FirstBaseman => TaxaSlot::FirstBase,
            Place::SecondBaseman => TaxaSlot::SecondBase,
            Place::ThirdBaseman => TaxaSlot::ThirdBase,
            Place::ShortStop => TaxaSlot::Shortstop,
            Place::LeftField => TaxaSlot::LeftField,
            Place::CenterField => TaxaSlot::CenterField,
            Place::RightField => TaxaSlot::RightField,
            Place::StartingPitcher(None) => TaxaSlot::StartingPitcher,
            Place::StartingPitcher(Some(1)) => TaxaSlot::StartingPitcher1,
            Place::StartingPitcher(Some(2)) => TaxaSlot::StartingPitcher2,
            Place::StartingPitcher(Some(3)) => TaxaSlot::StartingPitcher3,
            Place::StartingPitcher(Some(4)) => TaxaSlot::StartingPitcher4,
            Place::StartingPitcher(Some(5)) => TaxaSlot::StartingPitcher5,
            Place::StartingPitcher(Some(other)) => {
                ingest_logs.warn(format!(
                    "Unexpected starting pitcher number: {other} (expected 1-5). Falling back to \
                    un-numbered starting pitcher type.",
                ));
                TaxaSlot::StartingPitcher
            }
            Place::ReliefPitcher(None) => TaxaSlot::ReliefPitcher,
            Place::ReliefPitcher(Some(1)) => TaxaSlot::ReliefPitcher1,
            Place::ReliefPitcher(Some(2)) => TaxaSlot::ReliefPitcher2,
            Place::ReliefPitcher(Some(3)) => TaxaSlot::ReliefPitcher3,
            Place::ReliefPitcher(Some(other)) => {
                ingest_logs.warn(format!(
                    "Unexpected relief pitcher number: {other} (expected 1-3). Falling back to \
                    un-numbered relief pitcher type.",
                ));
                TaxaSlot::ReliefPitcher
            }
            Place::Closer => TaxaSlot::Closer,
            Place::DesignatedHitter => TaxaSlot::DesignatedHitter,
        })
    }

    fn fielder(
        mut self,
        fielder: PlacedPlayer<&'g str>,
        ingest_logs: &mut IngestLogs,
    ) -> Result<Self, SimEventError> {
        if !self.fielders.is_empty() {
            warn!("EventDetailBuilder overwrote existing fielders");
        }

        self.fielders = vec![EventDetailFielder {
            name: fielder.name,
            slot: self.placed_player_slot(fielder, ingest_logs)?,
            was_double_trouble: None,
            used_jetpack: None,
        }];

        Ok(self)
    }

    fn fielder_with_possible_jetpack(
        mut self,
        fielder: PlacedPlayer<&'g str>,
        jetpack: bool,
        ingest_logs: &mut IngestLogs,
    ) -> Result<Self, SimEventError> {
        if !self.fielders.is_empty() {
            warn!("EventDetailBuilder overwrote existing fielders");
        }

        self.fielders = vec![EventDetailFielder {
            name: fielder.name,
            slot: self.placed_player_slot(fielder, ingest_logs)?,
            was_double_trouble: None,
            used_jetpack: Some(jetpack),
        }];

        Ok(self)
    }

    fn fielders_no_double_trouble(
        mut self,
        fielders: impl IntoIterator<Item = PlacedPlayer<&'g str>>,
        ingest_logs: &mut IngestLogs,
    ) -> Result<Self, SimEventError> {
        if !self.fielders.is_empty() {
            warn!("EventDetailBuilder overwrote existing fielders");
        }

        self.fielders = fielders
            .into_iter()
            .map(|f| {
                self.placed_player_slot(f, ingest_logs)
                    .map(|slot| EventDetailFielder {
                        name: f.name,
                        slot,
                        was_double_trouble: None,
                        used_jetpack: None,
                    })
            })
            .collect::<Result<_, _>>()?;

        Ok(self)
    }

    fn fielders(
        mut self,
        fielders: impl IntoIterator<Item = (PlacedPlayer<&'g str>, bool)>,
        ingest_logs: &mut IngestLogs,
    ) -> Result<Self, SimEventError> {
        if !self.fielders.is_empty() {
            warn!("EventDetailBuilder overwrote existing fielders");
        }

        self.fielders = fielders
            .into_iter()
            .map(|(f, was_double_trouble)| {
                self.placed_player_slot(f, ingest_logs)
                    .map(|slot| EventDetailFielder {
                        name: f.name,
                        slot,
                        was_double_trouble: Some(was_double_trouble),
                        used_jetpack: None,
                    })
            })
            .collect::<Result<_, _>>()?;

        Ok(self)
    }

    fn set_batter_scores(mut self) -> Self {
        self.batter_scores = true;
        self
    }

    fn runner_changes(
        mut self,
        advances: Vec<RunnerAdvance<&'g str>>,
        scores: Vec<&'g str>,
    ) -> Self {
        if !self.advances.is_empty() {
            warn!("EventDetailBuilder overwrote existing advances");
        }

        if !self.scores.is_empty() {
            warn!("EventDetailBuilder overwrote existing scores");
        }

        if !self.steals.is_empty() {
            warn!("Called runner_changes() and steals() on the same EventDetailBuilder");
        }

        self.advances = advances;
        self.scores = scores;
        self
    }

    fn steals(mut self, steals: Vec<BaseSteal<&'g str>>) -> Self {
        if !self.advances.is_empty() {
            warn!("Called runner_changes() and steals() on the same EventDetailBuilder");
        }

        if !self.scores.is_empty() {
            warn!("Called runner_changes() and steals() on the same EventDetailBuilder");
        }

        if !self.steals.is_empty() {
            warn!("EventDetailBuilder overwrote existing steals");
        }

        self.steals = steals;
        self
    }

    fn add_runner(mut self, runner_name: &'g str, to_base: TaxaBase) -> Self {
        self.runner_added = Some((runner_name, to_base));
        self
    }

    fn add_out(mut self, runner_out: RunnerOut<&'g str>) -> Self {
        self.runners_out.push(runner_out);
        self
    }

    fn pitch(mut self, pitch: Option<Pitch>) -> Self {
        self.pitch = pitch;
        self
    }

    fn cheer(mut self, cheer: Option<Cheer>) -> Self {
        self.cheer = cheer;
        self
    }

    fn aurora_photos(mut self, aurora_photos: Option<SnappedPhotos<&'g str>>) -> Self {
        self.aurora_photos = aurora_photos;
        self
    }

    fn ejection(mut self, ejection: Option<Ejection<&'g str>>) -> Self {
        self.ejection = ejection;
        self
    }

    fn wither(mut self, wither: Option<WitherStruggle<&'g str>>) -> Self {
        self.wither = wither;
        self
    }

    fn efflorescence(mut self, efflorescence: Vec<Efflorescence<&'g str>>) -> Self {
        self.efflorescence = efflorescence;
        self
    }

    fn door_prizes(mut self, door_prizes: Vec<DoorPrize<&'g str>>) -> Self {
        self.door_prizes = door_prizes;
        self
    }

    fn runner_on_this_event_is_earned(&self, is_error: bool) -> bool {
        self.prev_game_state
            .runner_on_this_event_is_earned(is_error)
    }

    fn surprise_strike(mut self, is_surprise_strike: bool) -> Self {
        self.is_surprise_strike = Some(is_surprise_strike);
        self
    }

    fn assassinations(mut self, assassinations: Vec<Assassination<&'g str>>) -> Self {
        self.assassinations = assassinations;
        self
    }

    fn temporary_corruption(mut self, temporary_corruption: Option<&'g str>) -> Self {
        self.temporary_corruption = temporary_corruption;
        self
    }

    fn wither_eruption(mut self, wither_eruption: Option<&'g str>) -> Self {
        self.wither_eruption = wither_eruption;
        self
    }

    pub fn build_some(
        self,
        game: &Game<'g>,
        batter_name: &'g str,
        ingest_logs: &mut IngestLogs,
        type_detail: TaxaEventType,
    ) -> Option<EventForTable<&'g str>> {
        Some(EventForTable::EventDetail(self.build(
            game,
            ingest_logs,
            type_detail,
            batter_name,
        )))
    }

    pub fn build(
        self,
        game: &Game<'g>,
        ingest_logs: &mut IngestLogs,
        type_detail: TaxaEventType,
        // Note: this *cannot* be replaced with the batter name from the
        // RawEvent, because that name is sometimes incorrect following a
        // player Retirement. See game 687464a0336fee7c9e05b0f6 event 70.
        batter_name: &'g str,
    ) -> EventDetail<&'g str> {
        let is_error = type_detail.as_insertable().is_error;
        let runner_on_this_event_is_earned = self.runner_on_this_event_is_earned(is_error);

        // Note: game.state.runners_on gets cleared if this event is an
        // inning-ending out. As of writing this comment the code below
        // doesn't use game.state.runners_on at all, but if it is used
        // in the future keep that in mind.
        let mut scores = self.scores.into_iter();
        let mut advances = self.advances.into_iter().peekable();
        let mut runners_out = self.runners_out.into_iter().peekable();
        let mut steals = self.steals.into_iter().peekable();
        let mut assassinations = self.assassinations.into_iter().peekable();

        let advances_ref = &mut advances;
        let runners_out_ref = &mut runners_out;
        let mut baserunners: Vec<_> = self
            .prev_game_state
            .runners_on
            .into_iter()
            .map(|prev_runner| {
                if let Some(steal) = steals.peeking_next(|s| is_matching_steal(&prev_runner, s)) {
                    // There can't be steals and scorers in the same event so we're safe to do this first
                    EventDetailRunner {
                        name: prev_runner.runner_name,
                        base_before: Some(prev_runner.base),
                        base_after: steal.base.into(),
                        is_out: steal.caught,
                        base_description_format: None,
                        is_steal: true,
                        source_event_index: prev_runner.source_event_index,
                        is_earned: prev_runner.is_earned,
                        assassinated_by: None, // Can't be assassinated and then steal a base
                        assassinated_on_fair_ball: None,
                    }
                } else if let Some(_scorer_name) = {
                    // Tapping into the if-else chain so I can do some
                    // processing between the call to .next() and the
                    // `if let` match
                    if let Some(scorer_name) = scores.next() {
                        // If there are any scores left, they MUST be in runner order.
                        if scorer_name != prev_runner.runner_name {
                            ingest_logs.error(format!(
                                "Runner {scorer_name} scored, but the farthest runner was {}. \
                                Ignoring the score.",
                                prev_runner.runner_name,
                            ));
                            None
                        } else {
                            Some(scorer_name)
                        }
                    } else {
                        None
                    }
                } {
                    EventDetailRunner {
                        name: prev_runner.runner_name,
                        base_before: Some(prev_runner.base),
                        base_after: TaxaBase::Home,
                        is_out: false,
                        base_description_format: None,
                        is_steal: false,
                        source_event_index: prev_runner.source_event_index,
                        is_earned: prev_runner.is_earned,
                        assassinated_by: None, // Can't be assassinated and then score
                        assassinated_on_fair_ball: None,
                    }
                } else if let Some(advance) =
                    advances_ref.peeking_next(|a| is_matching_advance(&prev_runner, a))
                {
                    // If the runner didn't score, they may have advanced
                    EventDetailRunner {
                        name: prev_runner.runner_name,
                        base_before: Some(prev_runner.base),
                        base_after: advance.base.into(),
                        is_out: false,
                        base_description_format: None,
                        is_steal: false,
                        source_event_index: prev_runner.source_event_index,
                        is_earned: prev_runner.is_earned,
                        assassinated_by: None, // Can't be assassinated and then advance
                        assassinated_on_fair_ball: None,
                    }
                } else if let Some(out) =
                    runners_out_ref.peeking_next(|o| is_matching_runner_out(&prev_runner, o))
                {
                    // If the runner didn't score or advance, they may have gotten out
                    EventDetailRunner {
                        name: prev_runner.runner_name,
                        base_before: Some(prev_runner.base),
                        base_after: out.base.into(),
                        is_out: true,
                        base_description_format: Some(out.base.into()),
                        is_steal: false,
                        source_event_index: prev_runner.source_event_index,
                        is_earned: prev_runner.is_earned,
                        assassinated_by: None, // Can't be assassinated and then get out
                        assassinated_on_fair_ball: None,
                    }
                } else {
                    // If the runner didn't score, advance, or get out they just stayed on base
                    // TODO Use bases occupied fields to disambiguate multiple potential assassination victims with the same name
                    let assassinated_by = assassinations
                        .peeking_next(|ass| ass.victim_name == prev_runner.runner_name)
                        .map(|ass| ass.assassin_name);
                    EventDetailRunner {
                        name: prev_runner.runner_name,
                        base_before: Some(prev_runner.base),
                        base_after: prev_runner.base,
                        is_out: false,
                        base_description_format: None,
                        is_steal: false,
                        source_event_index: prev_runner.source_event_index,
                        is_earned: prev_runner.is_earned,
                        assassinated_by,
                        // Any assassination that comes from this code did not happen on a fair
                        // ball. Assassinations from fair ball events are handled elsewhere.
                        assassinated_on_fair_ball: assassinated_by.map(|_| false),
                    }
                }
            })
            .chain(
                // Add runners who made it to base this event
                self.runner_added
                    .into_iter()
                    .map(|(name, base)| EventDetailRunner {
                        name,
                        base_before: None,
                        base_after: base,
                        is_out: false,
                        base_description_format: None,
                        is_steal: false,
                        // Since they made it to base this event, their source event
                        // index is this event's index
                        source_event_index: Some(self.game_event_index as i32),
                        is_earned: runner_on_this_event_is_earned,
                        assassinated_by: None, // Can't be assassinated as the batter-runner, I think
                        assassinated_on_fair_ball: None,
                    }),
            )
            .collect();

        // Semantically I want this to be a .chain(), but it has to be .extend() for lifetime
        // reasons
        baserunners.extend(
            // The remaining runners out should be batter-runners who got out this event, but
            // who have a baserunner entry because we need to record which base they got out
            // at. This should be mutually exclusive with runners_added, so their relative
            // order doesn't matter.
            runners_out_ref.map(|out| {
                if out.runner != batter_name {
                    ingest_logs.warn(format!(
                        "Got a batter-runner entry in `baserunners` that has the wrong name \
                        ({}, expected {})",
                        out.runner, batter_name,
                    ));
                }

                EventDetailRunner {
                    name: out.runner,
                    base_before: None,
                    base_after: out.base.into(),
                    is_out: true,
                    base_description_format: Some(out.base.into()),
                    is_steal: false,
                    source_event_index: Some(self.game_event_index as i32),
                    is_earned: runner_on_this_event_is_earned,
                    assassinated_by: None, // Can't be assassinated and then get out
                    assassinated_on_fair_ball: None,
                }
            }),
        );

        // Another thing that could be a chain but for lifetimes
        baserunners.extend(
            // There can be "advances" that put a runner on base
            advances_ref.map(|advance| {
                if advance.runner != batter_name {
                    ingest_logs.warn(format!(
                        "Got a stray advance ({}) that doesn't match the batter name ({})",
                        advance.runner, batter_name,
                    ));
                }

                EventDetailRunner {
                    name: advance.runner,
                    base_before: None,
                    base_after: advance.base.into(),
                    is_out: false,
                    base_description_format: None,
                    is_steal: false,
                    source_event_index: Some(self.game_event_index as i32),
                    is_earned: runner_on_this_event_is_earned,
                    assassinated_by: None, // Can't be assassinated and then advance
                    assassinated_on_fair_ball: None,
                }
            }),
        );

        // Runners who were assassinated on the fair ball event won't have been in
        // runners_on, so we need to add them here
        baserunners.extend(self.fair_ball_assassinations);

        // Finally, on a home run the batter scores
        if self.batter_scores {
            baserunners.push(EventDetailRunner {
                name: batter_name,
                base_before: None,
                base_after: TaxaBase::Home,
                is_out: false,
                base_description_format: None,
                is_steal: false,
                source_event_index: Some(self.game_event_index as i32),
                is_earned: runner_on_this_event_is_earned,
                assassinated_by: None, // Can't be assassinated on a home run
                assassinated_on_fair_ball: None,
            })
        }

        // Check that we processed every change to existing runners
        let extra_steals = steals.collect::<Vec<_>>();
        if !extra_steals.is_empty() {
            ingest_logs.error(format!("Stealing runner(s) not found: {:?}", extra_steals));
        }
        let extra_scores = scores.collect::<Vec<_>>();
        if !extra_scores.is_empty() {
            ingest_logs.error(format!("Scoring runner(s) not found: {:?}", extra_scores));
        }
        let extra_advances = advances.collect::<Vec<_>>();
        if !extra_advances.is_empty() {
            ingest_logs.error(format!(
                "Advancing runner(s) not found: {:?}",
                extra_advances
            ));
        }
        let extra_runners_out = runners_out.collect::<Vec<_>>();
        if !extra_runners_out.is_empty() {
            ingest_logs.error(format!("Runner(s) out not found: {:?}", extra_runners_out));
        }
        let extra_assassinations = assassinations.collect::<Vec<_>>();
        if !extra_assassinations.is_empty() {
            ingest_logs.error(format!(
                "Assassination(s) not found: {:?}",
                extra_assassinations
            ));
        }

        let pitcher = match &self.raw_event.pitcher {
            EventPitcherVersions::New(pitcher) => &pitcher.name,
            EventPitcherVersions::Old(name) => name,
        };

        let pitcher_name = match pitcher {
            MaybePlayer::Player(pitcher_name) => pitcher_name,
            MaybePlayer::EmptyString | MaybePlayer::Null => {
                // TODO Correct error handling
                panic!("Must have a pitcher when building an EventDetail");
            }
        };

        // When the active pitcher is ejected, MMOLB updates the name
        // in the event data on that event, even though the previous
        // pitcher is responsible for what happened in that event.
        let pitcher_name = if let Some(Ejection::Ejection {
            replacement,
            ejected_player,
            ..
        }) = &self.ejection
        {
            let replacement_name = match replacement {
                EjectionReplacement::BenchPlayer { player_name } => player_name,
                EjectionReplacement::RosterPlayer { player } => player.name,
            };
            if replacement_name == pitcher_name {
                ejected_player.name
            } else {
                pitcher_name
            }
        } else {
            pitcher_name
        };

        EventDetail {
            game_event_index: self.game_event_index,
            fair_ball_event_index: self.fair_ball_event_index,
            inning: game.state.inning_number,
            top_of_inning: game.state.inning_half.is_top(),
            balls_before: self.prev_game_state.count_balls,
            strikes_before: self.prev_game_state.count_strikes,
            outs_before: self.prev_game_state.outs,
            outs_after: game.state.outs,
            errors_before: self.prev_game_state.errors,
            errors_after: game.state.errors,
            away_team_score_before: self.prev_game_state.away_score,
            away_team_score_after: game.state.away_score,
            home_team_score_before: self.prev_game_state.home_score,
            home_team_score_after: game.state.home_score,
            batter_name,
            pitcher_name,
            fielders: self.fielders,
            detail_type: type_detail,
            hit_base: self.hit_base,
            fair_ball_type: self.fair_ball_type,
            fair_ball_direction: self.fair_ball_direction,
            fair_ball_fielder_name: self.fair_ball_fielder_name,
            fielding_error_type: self.fielding_error_type,
            pitch_type: self.pitch.map(|pitch| pitch.pitch_type.into()),
            pitch_speed: self.pitch.map(|pitch| pitch.pitch_speed as f64),
            pitch_zone: self.pitch.map(|pitch| pitch.pitch_zone as i32),
            described_as_sacrifice: self.described_as_sacrifice,
            is_toasty: self.is_toasty,
            home_run_distance: self.home_run_distance,
            balk_reason: self.balk_reason,
            baserunners,
            pitcher_count: game.defending_team().pitcher_count,
            batter_count: game.batting_team().batter_count,
            batter_subcount: game.batting_team().batter_subcount,
            cheer: self.cheer,
            aurora_photos: self.aurora_photos,
            ejection: self.ejection,
            door_prizes: self.door_prizes,
            wither: self.wither,
            efflorescences: self.efflorescence,
            temporary_corruption: self.temporary_corruption,
            wither_eruption: self.wither_eruption,
            is_surprise_strike: self.is_surprise_strike,
        }
    }
}

// This is only used as a structured way to pass parameters into Game::update_runners
#[derive(Debug, Default)]
struct RunnerUpdate<'g, 'a> {
    pub steals: &'a [BaseSteal<&'g str>],
    pub scores: &'a [&'g str],
    pub advances: &'a [RunnerAdvance<&'g str>],
    pub runners_out: &'a [RunnerOut<&'g str>],
    pub runners_out_may_include_batter: Option<&'g str>,
    pub runner_added: Option<(&'g str, TaxaBase)>,
    pub runner_added_forces_advances: bool,
    pub runner_advances_may_include_batter: Option<&'g str>,
}

// Returns true for events that happen in the ExpectPitch context but
// don't have an associated pitch
fn is_pitchless_pitch(ty: ParsedEventMessageDiscriminants) -> bool {
    ty == ParsedEventMessageDiscriminants::MoundVisit
        || ty == ParsedEventMessageDiscriminants::Balk
        || ty == ParsedEventMessageDiscriminants::FallingStar
        || ty == ParsedEventMessageDiscriminants::Party
        || ty == ParsedEventMessageDiscriminants::PartyFriendship
}

pub enum EventForTable<StrT: Clone> {
    EventDetail(EventDetail<StrT>),
    PitcherChange(PitcherChange<StrT>),
    Party(PartyEvent<StrT>),
    WitherOutcome(WitherOutcome<StrT>),
    ConsumptionContest(ConsumptionContestForDb<StrT>),
    JudgmentLaw(JudgmentLawForDb),
}

fn map_fielder_location(place: Place) -> Option<TaxaFielderLocation> {
    match place {
        Place::Pitcher => None,
        Place::Catcher => Some(TaxaFielderLocation::Catcher),
        Place::FirstBaseman => Some(TaxaFielderLocation::FirstBase),
        Place::SecondBaseman => Some(TaxaFielderLocation::SecondBase),
        Place::ThirdBaseman => Some(TaxaFielderLocation::ThirdBase),
        Place::ShortStop => Some(TaxaFielderLocation::Shortstop),
        Place::LeftField => Some(TaxaFielderLocation::LeftField),
        Place::CenterField => Some(TaxaFielderLocation::CenterField),
        Place::RightField => Some(TaxaFielderLocation::RightField),
        Place::StartingPitcher(_) => None,
        Place::ReliefPitcher(_) => None,
        Place::Closer => None,
        Place::DesignatedHitter => None,
    }
}

// Returns true if the second Place is a possibly-more-general version than the first.
// Note this will _not_ return true if the first is more general than the second.
fn place_is_compatible(canonical_place: Place, test_place: Place) -> bool {
    if canonical_place == test_place {
        return true;
    }

    match test_place {
        Place::Pitcher => match canonical_place {
            Place::StartingPitcher(_) | Place::ReliefPitcher(_) | Place::Closer => true,
            _ => false,
        },
        Place::StartingPitcher(_) => match canonical_place {
            Place::StartingPitcher(_) => true,
            _ => false,
        },
        Place::ReliefPitcher(_) => match canonical_place {
            Place::ReliefPitcher(_) => true,
            _ => false,
        },

        Place::Closer => match canonical_place {
            Place::Closer => true,
            _ => false,
        },
        // Any other match should be covered by the equality check, so if we
        // got this far it's false
        _ => false,
    }
}

#[derive(Debug, PartialEq)]
struct HomeLast(Base);

impl PartialOrd for HomeLast {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        fn num(base: Base) -> i32 {
            match base {
                Base::Home => 1000,
                Base::First => 1,
                Base::Second => 2,
                Base::Third => 3,
            }
        }
        num(self.0).partial_cmp(&num(other.0))
    }
}

impl<'g> Game<'g> {
    pub fn new<'a, IterT>(
        game_id: &'g str,
        game_data: &'g mmolb_parsing::Game,
        events: &'a mut IterT,
    ) -> Result<(Game<'g>, Vec<Vec<IngestLog>>), SimStartupError>
    where
        'g: 'a,
        IterT: Iterator<Item = &'a ParsedEventMessage<&'g str>>,
    {
        let mut events = ParsedEventMessageIter::new(events);
        let mut ingest_logs = Vec::new();

        let mut game_event_index = 0;
        let (
            away_team_name,
            away_team_emoji,
            home_team_name,
            home_team_emoji,
            stadium_name,
            weather,
        ) = extract_next_game_event!(
            events,
            [ParsedEventMessageDiscriminants::LiveNow]
            ParsedEventMessage::LiveNow {
                away_team,
                home_team,
                stadium,
                weather,
            } => (
                away_team.name,
                away_team.emoji,
                home_team.name,
                home_team.emoji,
                stadium,
                weather,
            )
        )?;

        ingest_logs.push({
            let mut logs = IngestLogs::new(game_event_index);
            logs.debug(format!(
                "Set home team to name: \"{home_team_name}\", emoji: \"{home_team_emoji}\""
            ));
            logs.debug(format!(
                "Set away team to name: \"{away_team_name}\", emoji: \"{away_team_emoji}\""
            ));

            if let Some(stadium_name) = stadium_name {
                if game_data.season < 3 {
                    logs.warn(format!(
                        "Pre-s3 game was played in a stadium: {stadium_name}"
                    ));
                } else if game_data.season >= 15 {
                    logs.warn(format!("Post-s15 game named its stadium: {stadium_name}"));
                } else {
                    logs.debug(format!("Set stadium name to {stadium_name}"));
                }
            } else {
                if game_data.season < 3 {
                    logs.debug("Pre-s3 game was not played in a stadium");
                } else if game_data.season >= 15 {
                    logs.debug("Post-s15 game did not name its stadium");
                } else {
                    logs.warn("Post-s3, pre-s15 game was not played in a stadium");
                }
            }

            if let Some(weather) = weather {
                if game_data.season < 15 {
                    logs.warn(format!("Pre-s15 game had weather {weather}"));
                } else {
                    logs.debug(format!("Post-s15 game had weather {weather}"));
                }

                if game_data.weather.name != weather.name() {
                    logs.error(format!(
                        "Weather from LiveNow event ({}) did not match weather from \
                        game metadata ({})",
                        weather.name(),
                        game_data.weather.name,
                    ));
                }
            } else {
                if game_data.season < 15 {
                    logs.debug("Pre-s15 game had no weather");
                } else {
                    logs.warn("Post-s15 game had no weather");
                }
            }

            logs.into_vec()
        });

        game_event_index += 1;
        let (
            home_pitcher_name,
            away_pitcher_name,
            away_team_name_2,
            away_team_emoji_2,
            home_team_name_2,
            home_team_emoji_2,
        ) = extract_next_game_event!(
            events,
            [ParsedEventMessageDiscriminants::PitchingMatchup]
            ParsedEventMessage::PitchingMatchup {
                home_pitcher,
                away_pitcher,
                away_team,
                home_team,
            } => (
                home_pitcher,
                away_pitcher,
                away_team.name,
                away_team.emoji,
                home_team.name,
                home_team.emoji,
            )
        )?;
        let mut event_ingest_logs = IngestLogs::new(game_event_index);
        if away_team_name_2 != away_team_name {
            event_ingest_logs.warn(format!(
                "Away team name from PitchingMatchup ({away_team_name_2}) did \
                not match the one from LiveNow ({away_team_name})"
            ));
        }
        if away_team_emoji_2 != away_team_emoji {
            event_ingest_logs.warn(format!(
                "Away team emoji from PitchingMatchup ({away_team_emoji_2}) did \
                not match the one from LiveNow ({away_team_emoji})"
            ));
        }
        if home_team_name_2 != home_team_name {
            event_ingest_logs.warn(format!(
                "Home team name from PitchingMatchup ({home_team_name_2}) did \
                not match the one from LiveNow ({home_team_name})"
            ));
        }
        if home_team_emoji_2 != home_team_emoji {
            event_ingest_logs.warn(format!(
                "Home team emoji from PitchingMatchup ({home_team_emoji_2}) did \
                not match the one from LiveNow ({home_team_emoji})"
            ));
        }
        event_ingest_logs.debug(format!(
            "Set home team pitcher to name: \"{home_pitcher_name}\""
        ));
        event_ingest_logs.debug(format!(
            "Set away team pitcher to name: \"{away_pitcher_name}\""
        ));
        ingest_logs.push(event_ingest_logs.into_vec());

        game_event_index += 1;
        let (away_manager_name, away_lineup) = extract_next_game_event!(
            events,
            [ParsedEventMessageDiscriminants::Lineup]
            ParsedEventMessage::Lineup { side: HomeAway::Away, manager_name, players } => (manager_name, players)
        )?;
        ingest_logs.push({
            let mut logs = IngestLogs::new(game_event_index);
            logs.debug(format!(
                "Set away lineup to: {}",
                format_lineup(&away_lineup)
            ));
            if let Some(away_manager_name) = away_manager_name {
                logs.debug(format!("Set away manager name to: {away_manager_name}"));
            }
            logs.into_vec()
        });
        let away_batter_stats = away_lineup
            .iter()
            .map(|player| (player.name, BatterStats::new()))
            .collect();
        let away_fielder_locations = away_lineup
            .iter()
            .filter_map(|player| map_fielder_location(player.place).map(|loc| (loc, player.name)))
            .collect();

        game_event_index += 1;
        let (home_manager_name, home_lineup) = extract_next_game_event!(
            events,
            [ParsedEventMessageDiscriminants::Lineup]
            ParsedEventMessage::Lineup { side: HomeAway::Home, manager_name, players } => (manager_name, players)
        )?;
        ingest_logs.push({
            let mut logs = IngestLogs::new(game_event_index);
            logs.debug(format!(
                "Set home lineup to: {}",
                format_lineup(&home_lineup)
            ));
            if let Some(home_manager_name) = home_manager_name {
                logs.debug(format!("Set home manager name to: {home_manager_name}"));
            }
            logs.into_vec()
        });
        let home_batter_stats = home_lineup
            .iter()
            .map(|player| (player.name, BatterStats::new()))
            .collect();
        let home_fielder_locations = home_lineup
            .iter()
            .filter_map(|player| map_fielder_location(player.place).map(|loc| (loc, player.name)))
            .collect();

        #[allow(unused)] // I want this to still be correct if I have to add more startup events
        {
            game_event_index += 1;
        }
        extract_next_game_event!(
            events,
            [ParsedEventMessageDiscriminants::PlayBall]
            ParsedEventMessage::PlayBall => ()
        )?;
        ingest_logs.push(Vec::new());

        let game = Self {
            game_id,
            season: game_data.season.into(),
            day: match &game_data.day {
                Ok(day) => *day,
                Err(error) => {
                    return Err(SimStartupError::FailedToParseGameDay {
                        source: error.clone(),
                    });
                }
            },
            season_status: game_data.season_status.clone(),
            stadium_name: *stadium_name,
            away_team_final_score: None,
            home_team_final_score: None,
            home_team_earned_coins: None,
            away_team_earned_coins: None,
            home_team_photo_contest_top_scorer: None,
            home_team_photo_contest_score: None,
            away_team_photo_contest_top_scorer: None,
            away_team_photo_contest_score: None,
            pollen_count: weather.as_ref().and_then(|weather| match weather {
                AugmentedWeather::Pollen { pollen_count } => Some((*pollen_count).into()),
                AugmentedWeather::WeatherName(_) => None,
            }),
            last_game_event_index_with_event_detail: None,
            away: TeamInGame {
                team_name: away_team_name,
                team_emoji: away_team_emoji,
                manager_name: *away_manager_name,
                automatic_runner: None,
                active_pitcher: BestEffortSlottedPlayer {
                    name: away_pitcher_name,
                    slot: game_data.away_sp.parse().map_err(|_| {
                        SimStartupError::FailedToParseStartingPitcher(game_data.away_sp.clone())
                    })?,
                },
                currently_swept_pitcher_name: None,
                batter_stats: away_batter_stats,
                fielder_locations: away_fielder_locations,
                pitcher_count: 0,
                batter_count: 0,
                batter_subcount: 0,
                advance_to_next_batter: false,
                has_seen_first_batter: false,
            },
            home: TeamInGame {
                team_name: home_team_name,
                team_emoji: home_team_emoji,
                manager_name: *home_manager_name,
                automatic_runner: None,
                active_pitcher: BestEffortSlottedPlayer {
                    name: home_pitcher_name,
                    slot: game_data.home_sp.parse().map_err(|_| {
                        SimStartupError::FailedToParseStartingPitcher(game_data.home_sp.clone())
                    })?,
                },
                currently_swept_pitcher_name: None,
                batter_stats: home_batter_stats,
                fielder_locations: home_fielder_locations,
                pitcher_count: 0,
                batter_count: 0,
                batter_subcount: 0,
                advance_to_next_batter: false,
                has_seen_first_batter: false,
            },
            state: GameState {
                prev_event_type: ParsedEventMessageDiscriminants::PlayBall,
                context: EventContext::ExpectInningStart,
                home_score: 0,
                away_score: 0,
                inning_number: 0,
                inning_half: TopBottom::Bottom,
                count_balls: 0,
                count_strikes: 0,
                outs: 0,
                errors: 0,
                game_finished: false,
                runners_on: Default::default(),
            },
        };
        Ok((game, ingest_logs))
    }

    pub fn automatic_runner_rule_is_active(&self) -> bool {
        match self.season_status {
            Ok(SeasonStatus::Offseason) => return true,
            _ => {}
        }

        let day_threshold = if self.season == 0 {
            // s0 was 120 days of every team playing every day
            120
        } else {
            // s1 and onwards will be 240 days of teams playing every even (lesser league) or odd
            // (greater league) day
            240
        };

        // Danny told me the superstar game doesn't have the automatic runner but he lied.
        // The other special types of day shouldn't have any games.
        match self.day {
            Day::Day(day) => day <= day_threshold,
            Day::SuperstarDay(_, _) | Day::PostseasonRound(_) => false,
            _ => true,
        }
    }

    pub fn away_team(&self) -> &TeamInGame<'g> {
        &self.away
    }
    pub fn home_team(&self) -> &TeamInGame<'g> {
        &self.home
    }

    fn batting_team(&self) -> &TeamInGame<'g> {
        match self.state.inning_half {
            TopBottom::Top => &self.away,
            TopBottom::Bottom => &self.home,
        }
    }

    fn batting_team_mut(&mut self) -> &mut TeamInGame<'g> {
        match self.state.inning_half {
            TopBottom::Top => &mut self.away,
            TopBottom::Bottom => &mut self.home,
        }
    }

    fn defending_team(&self) -> &TeamInGame<'g> {
        match self.state.inning_half {
            TopBottom::Top => &self.home,
            TopBottom::Bottom => &self.away,
        }
    }

    fn defending_team_mut(&mut self) -> &mut TeamInGame<'g> {
        match self.state.inning_half {
            TopBottom::Top => &mut self.home,
            TopBottom::Bottom => &mut self.away,
        }
    }

    fn check_count(&self, (balls, strikes): (u8, u8), ingest_logs: &mut IngestLogs) {
        if self.state.count_balls != balls {
            ingest_logs.warn(format!(
                "Unexpected number of balls: expected {}, but saw {balls}",
                self.state.count_balls
            ));
        }
        if self.state.count_strikes != strikes {
            ingest_logs.warn(format!(
                "Unexpected number of strikes: expected {}, but saw {strikes}",
                self.state.count_strikes
            ));
        }
    }

    fn active_automatic_runner(&self) -> Option<&'g str> {
        match self.state.inning_half {
            TopBottom::Top => self.away.automatic_runner,
            TopBottom::Bottom => self.home.automatic_runner,
        }
    }

    fn active_automatic_runner_mut(&mut self) -> &mut Option<&'g str> {
        match self.state.inning_half {
            TopBottom::Top => &mut self.away.automatic_runner,
            TopBottom::Bottom => &mut self.home.automatic_runner,
        }
    }

    fn batter_stats(&self, batter_name: &'g str) -> Option<&BatterStats> {
        match self.state.inning_half {
            TopBottom::Top => self.away.batter_stats.get(batter_name),
            TopBottom::Bottom => self.home.batter_stats.get(batter_name),
        }
    }

    fn batter_stats_mut(&mut self, batter_name: &'g str) -> &mut BatterStats {
        let entry = match self.state.inning_half {
            TopBottom::Top => self.away.batter_stats.entry(batter_name),
            TopBottom::Bottom => self.home.batter_stats.entry(batter_name),
        };

        entry.or_default()
    }

    fn check_defending_team_manager_name(
        &self,
        manager_name: Option<&str>,
        ingest_logs: &mut IngestLogs,
    ) {
        // If manager_name is None, there's nothing to check
        let Some(incoming_manager_name) = manager_name else {
            return;
        };
        let team = self.defending_team();
        if let Some(stored_manager_name) = team.manager_name {
            if stored_manager_name != incoming_manager_name {
                ingest_logs.error(format!(
                    "Expected the defending team's manager's stored name to be \
                    {incoming_manager_name}, but it was {stored_manager_name}."
                ));
            }
        } else {
            ingest_logs.error(format!(
                "Expected the defending team's manager's stored name to be \
                {incoming_manager_name}, but there was no stored manager name."
            ));
        }
    }

    fn check_batter(
        &self,
        expected_batter_name: &str,
        observed_batter_name: &str,
        ingest_logs: &mut IngestLogs,
    ) {
        if expected_batter_name != observed_batter_name {
            ingest_logs.warn(format!(
                "Unexpected batter name: Expected {}, but saw {}",
                expected_batter_name, observed_batter_name,
            ));
        }
    }

    fn check_pitcher(&self, observed_pitcher_name: &str, ingest_logs: &mut IngestLogs) {
        if self.defending_team().active_pitcher.name != observed_pitcher_name {
            ingest_logs.warn(format!(
                "Unexpected pitcher name: Expected {}, but saw {}",
                self.defending_team().active_pitcher.name,
                observed_pitcher_name,
            ));
        }
    }

    fn check_fair_ball_type(
        &self,
        fair_ball_from_previous_event: &FairBall,
        fair_ball_type_from_this_event: FairBallType,
        ingest_logs: &mut IngestLogs,
    ) {
        if fair_ball_from_previous_event.fair_ball_type != fair_ball_type_from_this_event {
            ingest_logs.warn(format!(
                "Mismatched fair ball type: expected {} but saw {}",
                fair_ball_from_previous_event.fair_ball_type, fair_ball_type_from_this_event,
            ));
        }
    }

    fn check_fair_ball_destination(
        &self,
        fair_ball_from_previous_event: &FairBall,
        fair_ball_destination_from_this_event: FairBallDestination,
        ingest_logs: &mut IngestLogs,
    ) {
        if fair_ball_from_previous_event.fair_ball_destination
            != fair_ball_destination_from_this_event
        {
            ingest_logs.warn(format!(
                "Mismatched fair ball destination: expected {} but saw {}",
                fair_ball_from_previous_event.fair_ball_destination,
                fair_ball_destination_from_this_event,
            ));
        }
    }

    fn check_fielder(
        &self,
        fair_ball_from_previous_event: &FairBall,
        fielders: &Vec<PlacedPlayer<&str>>,
        event_type: ParsedEventMessageDiscriminants,
        ingest_logs: &mut IngestLogs,
    ) {
        if let Some(fielder) = fielders.first() {
            self.check_placed_fielder(fair_ball_from_previous_event, fielder, ingest_logs);
        } else {
            ingest_logs.warn(format!(
                "Expected at least one fielder in {event_type} event",
            ))
        }
    }

    fn check_placed_fielder(
        &self,
        fair_ball_from_previous_event: &FairBall,
        fielder: &PlacedPlayer<&str>,
        ingest_logs: &mut IngestLogs,
    ) {
        let mut warn = |mut message| {
            if self.season == 0 {
                message += "\n\nThis warning is downgraded to info for Season 0 because mid-game \
                    augments often cause fielder errors.";
                ingest_logs.info(message);
            } else {
                message += "\n\nThis warning is downgraded to info temporarily. Fielder ID \
                    handling (planned for future inclusion) should handle it.";
                ingest_logs.info(message)
            }
        };

        let loc = fair_ball_from_previous_event.fair_ball_destination.into();
        let expected_fielder = self.defending_team().fielder_at(loc);
        if let Some(expected_fielder) = expected_fielder {
            if expected_fielder != fielder.name {
                warn(format!(
                    "Unexpected fielder name: Expected {}, but saw {}",
                    expected_fielder, fielder.name,
                ));
            } else if loc == TaxaFielderLocation::Pitcher {
                // This error is technically separate from the name one, but if the names
                // mismatch it's not useful to know that this mismatches too
                let pitcher_slot = self.defending_team().active_pitcher.slot;
                if !(place_is_compatible(pitcher_slot.into(), fielder.place) ||
                    // Some ways of getting a pitcher (I think just pre-s3 ones) just
                    // identify the pitcher as P, so we have to allow that too
                    // TODO Remove this, and instead update the stored pitcher slot
                    //   with the additional specificity (or just do player IDs and
                    //   get it that way)
                    pitcher_slot == BestEffortSlot::GenericPitcher ||
                    // Sometimes (possibly just in historical games), the pitcher is
                    // identified as "P" when acting as a fielder. Most of the time this
                    // is accepted by the place_is_compatible call, but not when a
                    // position player is pitching.
                    fielder.place == Place::Pitcher)
                {
                    warn(format!(
                        "Expected ball hit to {} to be fielded by {} (the current pitcher), \
                        but it was fielded by {}.",
                        fair_ball_from_previous_event.fair_ball_destination,
                        pitcher_slot,
                        fielder.place,
                    ));
                }
            } else if Ok(loc) != fielder.place.try_into() {
                // This error also is technically separate from the name one, etc. etc.
                warn(format!(
                    "Expected ball hit to {} to be fielded by {}, but it was fielded by {}",
                    fair_ball_from_previous_event.fair_ball_destination, loc, fielder.place,
                ));
            }
        } else {
            warn(format!("Couldn't get fielder at {loc}"))
        }
    }

    fn check_named_fielder(
        &self,
        fair_ball_from_previous_event: &FairBall,
        fielder_name: &str,
        ingest_logs: &mut IngestLogs,
    ) {
        let mut warn = |mut message| {
            // TODO Implement player-object-based fielder tracking and then re-enable these warnings
            if self.season == 0 {
                message += " This warning is downgraded to info for Season 0 because mid-game \
                    augments often cause fielder errors.";
                ingest_logs.info(message);
            } else {
                message += " This warning is downgraded to info for now. Planned work on fielder \
                    IDs should .";
                ingest_logs.info(message)
            }
        };

        let loc = fair_ball_from_previous_event.fair_ball_destination.into();
        let expected_fielder = self.defending_team().fielder_at(loc);
        if let Some(expected_fielder) = expected_fielder {
            if expected_fielder != fielder_name {
                warn(format!(
                    "Unexpected fielder name: Expected {}, but saw {}",
                    expected_fielder, fielder_name,
                ));
            }
        } else {
            warn(format!("Couldn't get fielder at {loc}"))
        }
    }

    fn detail_builder(
        &self,
        prev_game_state: GameState<'g>,
        game_event_index: usize,
        raw_event: &'g mmolb_parsing::game::Event,
    ) -> EventDetailBuilder<'g> {
        EventDetailBuilder {
            raw_event,
            prev_game_state,
            fair_ball_event_index: None,
            game_event_index,
            pitcher: self.defending_team().active_pitcher,
            fielders: Vec::new(),
            advances: Vec::new(),
            hit_base: None,
            fair_ball_type: None,
            fair_ball_direction: None,
            fair_ball_fielder_name: None,
            fielding_error_type: None,
            pitch: None,
            described_as_sacrifice: None,
            is_toasty: None,
            home_run_distance: None,
            balk_reason: None,
            scores: Vec::new(),
            steals: Vec::new(),
            runner_added: None,
            runners_out: Vec::new(),
            batter_scores: false,
            cheer: None,
            aurora_photos: None,
            ejection: None,
            door_prizes: Vec::new(),
            wither: None,
            efflorescence: Vec::new(),
            temporary_corruption: None,
            wither_eruption: None,
            is_surprise_strike: None,
            fair_ball_assassinations: Vec::new(),
            assassinations: Vec::new(),
        }
    }

    // Note: Must happen after all outs for this event are added
    pub fn finish_pa(&mut self, batter_name: &'g str) {
        // Automatic runner is the most recent runner to have finished a PA
        *self.active_automatic_runner_mut() = Some(batter_name);

        // Occam's razor: assume "at bats" is actually PAs until proven
        // otherwise
        self.batter_stats_mut(batter_name).at_bats += 1;

        self.state.count_strikes = 0;
        self.state.count_balls = 0;
        self.batting_team_mut().advance_to_next_batter = true;

        if self.is_walkoff() {
            // If it's the bottom of a 9th or later, and the score is
            // now in favor of the home team, it's a walk-off
            self.end_game();
        } else if self.state.outs >= 3 {
            // Otherwise, if there's 3 outs, the inning ends
            self.state.context = EventContext::ExpectInningEnd;
        } else {
            // Otherwise just go to the next batter
            self.state.context = EventContext::ExpectNowBatting;
        }
    }

    fn end_game(&mut self) {
        self.state.runners_on.clear();
        self.state.game_finished = true;
        self.state.context = EventContext::ExpectGameEnd;
    }

    fn is_walkoff(&self) -> bool {
        self.state.inning_number >= 9
            && self.state.inning_half == TopBottom::Bottom
            && self.state.home_score > self.state.away_score
    }

    pub fn add_outs(&mut self, num_outs: i32) {
        self.state.outs += num_outs;

        // This is usually redundant with finish_pa, but not in the case of inning-ending
        // caught stealing
        if self.state.outs >= 3 {
            self.state.context = EventContext::ExpectInningEnd;
            self.state.runners_on.clear();
        }
    }

    pub fn add_out(&mut self) {
        self.add_outs(1)
    }

    pub fn add_errors(&mut self, num_errors: i32) {
        self.state.errors += num_errors;
    }

    pub fn add_error(&mut self) {
        self.add_errors(1)
    }

    fn add_runs_to_batting_team(&mut self, runs: u8, ingest_logs: &mut IngestLogs) {
        match self.state.inning_half {
            TopBottom::Top => {
                self.state.away_score += runs;
            }
            TopBottom::Bottom => {
                self.state.home_score += runs;
            }
        }

        if self.is_walkoff() {
            // The first ever walkoff balk was bugged and the game didn't end when
            // it should. This game's actual end was at the end of a PA, which is
            // handled by a different function, so we can just ignore all walkoffs
            // for this game in this function.
            if self.game_id == "686662b85f5db4ab9490048d" {
                ingest_logs.info(
                    "This is the bugged walk-off balk game. The game should have ended at this \
                    event, but it didn't. Instead it ended when the PA ended.",
                );
            } else {
                self.end_game();
            }
        }
    }

    fn check_baserunner_consistency(
        &self,
        raw_event: &mmolb_parsing::game::Event,
        ingest_logs: &mut IngestLogs,
    ) {
        self.check_internal_baserunner_consistency(ingest_logs);

        let mut on_1b = false;
        let mut on_2b = false;
        let mut on_3b = false;

        for runner in &self.state.runners_on {
            match runner.base {
                TaxaBase::Home => {}
                TaxaBase::First => on_1b = true,
                TaxaBase::Second => on_2b = true,
                TaxaBase::Third => on_3b = true,
            }
        }

        fn test_on_base(
            log: &mut IngestLogs,
            which_base: &str,
            expected_value: bool,
            value_from_mmolb: bool,
        ) {
            if value_from_mmolb && !expected_value {
                log.error(format!(
                    "Observed a runner on {which_base} but we expected it to be empty"
                ));
            } else if !value_from_mmolb && expected_value {
                log.error(format!(
                    "Expected a runner on {which_base} but observed it to be empty"
                ));
            }
        }
        test_on_base(ingest_logs, "first", on_1b, raw_event.on_1b);
        test_on_base(ingest_logs, "second", on_2b, raw_event.on_2b);
        test_on_base(ingest_logs, "third", on_3b, raw_event.on_3b);
    }

    fn check_internal_baserunner_consistency(&self, ingest_logs: &mut IngestLogs) {
        if !self
            .state
            .runners_on
            .iter()
            .is_sorted_by(|a, b| a.base > b.base)
        {
            ingest_logs.error(format!(
                "Runners on base list was not sorted descending by base: {:?}",
                self.state.runners_on
            ));
        }

        if self.state.runners_on.iter().unique_by(|r| r.base).count() != self.state.runners_on.len()
        {
            ingest_logs.error(format!(
                "Runners on base list has multiple runners on the same base: {:?}",
                self.state.runners_on
            ));
        }

        if self
            .state
            .runners_on
            .iter()
            .any(|r| r.base == TaxaBase::Home)
        {
            ingest_logs.error(format!(
                "Runners on base list has a runner on Home: {:?}",
                self.state.runners_on
            ));
        }
    }

    fn update_runners(
        &mut self,
        game_event_index: usize,
        is_error: bool,
        updates: RunnerUpdate<'g, '_>,
        ingest_logs: &mut IngestLogs,
    ) {
        // For borrow checker reasons, we can't add runs as we go.
        // Instead, accumulate them here and add them at the end.
        let mut runs_to_add = 0;
        // Same applies to outs
        let mut outs_to_add = 0;

        if !updates
            .steals
            .iter()
            .rev()
            .is_sorted_by_key(|s| HomeLast(s.base.into()))
        {
            let mut msg = "Steals is not ordered descending by base".to_string();
            for s in updates.steals {
                msg = format!("{msg}, {} attempted steal of {}", s.runner, s.base);
            }
            ingest_logs.error(msg);
        }
        if !updates
            .advances
            .iter()
            .rev()
            .is_sorted_by_key(|a| HomeLast(a.base))
        {
            let mut msg = "Runner advances is not ordered descending by base".to_string();
            for a in updates.advances {
                msg = format!("{msg}, {} advanced to {}", a.runner, a.base);
            }
            ingest_logs.error(msg);
        }
        ingest_logs.debug(format!("Runners out: {:?}", updates.runners_out));
        if !updates
            .runners_out
            .iter()
            .rev()
            .is_sorted_by_key(|o| HomeLast(o.base.into()))
        {
            let mut msg = "Runners out is not ordered descending by base".to_string();
            for o in updates.runners_out {
                msg = format!("{msg}, {} out at {}", o.runner, o.base);
            }
            ingest_logs.error(msg);
        }

        let n_runners_on_before = self.state.runners_on.len();
        let n_caught_stealing = updates.steals.iter().filter(|steal| steal.caught).count();
        let n_stole_home = updates
            .steals
            .iter()
            .filter(|steal| !steal.caught && steal.base == Base::Home)
            .count();
        let n_scored = updates.scores.len();
        let n_runners_out = updates.runners_out.len();

        let mut scores_iter = updates.scores.iter().peekable();
        let mut steals_iter = updates.steals.iter().peekable();
        let mut advances_iter = updates.advances.iter().peekable();
        let mut runners_out_iter = updates.runners_out.iter().peekable();

        // Checking for eligible advances requires knowing which base
        // ahead of you is occupied
        let mut last_occupied_base = None;

        self.state.runners_on.retain_mut(|runner| {
            // Consistency check
            if last_occupied_base == Some(TaxaBase::Home) {
                ingest_logs.error(format!(
                    "When processing {} (on {:#?}), the previous occupied base was Home",
                    runner.runner_name, runner.base
                ));
            }

            // Runners can only score if there is no one ahead of them
            if last_occupied_base == None {
                if let Some(_) = scores_iter.peeking_next(|n| **n == runner.runner_name) {
                    // Then this is a score, and the runner should
                    // score a run and be removed from base.
                    runs_to_add += 1;
                    ingest_logs.debug(format!("{} scored", runner.runner_name));
                    return false;
                }
            }

            // Next, check if this is a steal. I don't think steals
            // ever happen on an event that has any other runner
            // updates, so the ordering doesn't matter (until it
            // does). But it's easier to reason about the logic
            // around in_scoring_phase if it's processed after
            // scores.
            if let Some(steal) = steals_iter.peeking_next(|s| {
                // A steal is eligible if the name matches and the base
                // they tried to steal is the one after the one they're
                // currently on. I tried to leave this open to a runner
                // stealing multiple bases in one attempt, in case that
                // ever gets added, but it turned out it has to be that
                // restrictive to properly handle the case when there's
                // multiple same-named baserunners on the basepaths.
                s.runner == runner.runner_name && s.base == runner.base.next_base().into()
            }) {
                return if steal.caught {
                    // Caught out: Add an out and remove the runner
                    outs_to_add += 1;
                    ingest_logs.debug(format!("{} caught stealing", runner.runner_name));
                    false
                } else if steal.base == Base::Home {
                    // Stole home: Add a run and remove the runner
                    ingest_logs.debug(format!("{} stole home", runner.runner_name));
                    runs_to_add += 1;
                    false
                } else {
                    // Stole any other base: Update the runner and
                    // retain them, also updating the last occupied
                    // base
                    ingest_logs.debug(format!("{} stole {}", runner.runner_name, steal.base));
                    runner.base = steal.base.into();
                    last_occupied_base = Some(runner.base);
                    true
                };
            }

            // Next, look for advances
            if let Some(advance) = advances_iter.peeking_next(|a| {
                // An advance is eligible if the name matches and
                // the next occupied base is later than the one
                // they advanced to and the base they're advancing
                // to is after the one they're at
                a.runner == runner.runner_name
                    && runner.base < a.base.into()
                    && last_occupied_base
                        .map_or(true, |occupied_base| occupied_base > a.base.into())
            }) {
                // For an advance, the only thing necessary is to
                // update the runner's base and the last occupied
                // base, then retain the runner
                ingest_logs.debug(format!(
                    "{} advanced from {} to {}",
                    runner.runner_name, runner.base, advance.base
                ));
                runner.base = advance.base.into();
                last_occupied_base = Some(runner.base);
                return true;
            }

            // Next, look for outs
            if let Some(out) = runners_out_iter.peeking_next(|o| {
                // A runner-out is eligible if the name matches and all bases behind
                // the one they got out at are clear. The one they got out at may be
                // occupied. This translates to a >= condition compared to the >
                // condition for other tests.
                if o.runner != runner.runner_name {
                    return false;
                }

                if let Some(occupied_base) = last_occupied_base {
                    if occupied_base >= o.base.into() {
                        if updates.runners_out_may_include_batter.is_some()
                            && runner.base == o.base.into()
                        {
                            ingest_logs.debug(format!(
                                "This is an event where the batter-runner may be listed as \
                                one of the outs. In this case, the Sizzle Udea problem means \
                                we must assume runners can't get out at the base they were \
                                already on. Assuming out for {} at {} does not refer to the \
                                existing runner.",
                                runner.runner_name, runner.base
                            ));
                            false
                        } else {
                            true
                        }
                    } else {
                        false
                    }
                } else {
                    true
                }
                // o.runner == runner.runner_name && last_occupied_base.map_or(true, |occupied_base| occupied_base >= o.base.into())
            }) {
                // Every runner out is an out (obviously), and
                // removes the runner from the bases
                ingest_logs.debug(format!("Runner {} out at {}", runner.runner_name, out.base));
                outs_to_add += 1;
                return false;
            }

            // If none of the above applies, the runner must not have moved
            last_occupied_base = Some(runner.base);
            ingest_logs.debug(format!(
                "{} didn't move from {}",
                runner.runner_name, runner.base
            ));
            true
        });

        // If the batter may be one of the outs, try to pop it from the
        // outs iterator.
        let mut batter_out = 0;
        if let Some(batter_name) = updates.runners_out_may_include_batter {
            // TODO Clean up difference between this and the version inside retain_mut()
            if let Some(_) = runners_out_iter.peeking_next(|o| {
                // A runner-out is eligible if the name matches and
                // all bases behind the one they got out at are
                // clear. The one they got out at may be occupied.
                // This translates to a >= condition compared to
                // the > condition for other tests.
                if o.runner != batter_name {
                    return false;
                }

                if let Some(occupied_base) = last_occupied_base {
                    if occupied_base >= o.base.into() {
                        true
                    } else {
                        false
                    }
                } else {
                    true
                }
                // o.runner == runner.runner_name && last_occupied_base.map_or(true, |occupied_base| occupied_base >= o.base.into())
            }) {
                // Every runner out is an out (obviously), and
                // removes the runner from the bases
                ingest_logs.debug(format!("Batter-runner {} out", batter_name));
                outs_to_add += 1;
                batter_out += 1;
            }
        }

        let mut batter_added = false;
        let mut new_runners = 0;
        if let Some(batter_name) = updates.runner_advances_may_include_batter {
            if let Some(new_runner) = advances_iter.peeking_next(|a| {
                // TODO Unify with other advances_iter.peeking_next
                if a.runner != batter_name {
                    return false;
                }
                if let Some(occupied_base) = last_occupied_base {
                    if occupied_base <= a.base.into() {
                        return false;
                    }
                }
                true
            }) {
                new_runners += 1;
                batter_added = true;
                self.state.runners_on.push_back(RunnerOn {
                    runner_name: new_runner.runner,
                    base: new_runner.base.into(),
                    source_event_index: Some(game_event_index as i32),
                    is_earned: self.state.runner_on_this_event_is_earned(is_error),
                });
            }
        }

        // Check that we processed every change to existing runners
        let extra_steals = steals_iter.collect::<Vec<_>>();
        if !extra_steals.is_empty() {
            ingest_logs.error(format!("Failed to apply steal(s): {:?}", extra_steals));
        }
        let extra_scores = scores_iter.collect::<Vec<_>>();
        if !extra_scores.is_empty() {
            ingest_logs.error(format!("Failed to apply score(s): {:?}", extra_scores));
        }
        let extra_advances = advances_iter.collect::<Vec<_>>();
        if !extra_advances.is_empty() {
            ingest_logs.error(format!("Failed to apply advance(s): {:?}", extra_advances));
        }
        let extra_runners_out = runners_out_iter.collect::<Vec<_>>();
        if !extra_runners_out.is_empty() {
            ingest_logs.error(format!(
                "Failed to apply runner(s) out: {:?}",
                extra_runners_out
            ));
        }

        // Consistency check
        let expected_n_runners_after = n_runners_on_before as isize
            - n_caught_stealing as isize
            - n_stole_home as isize
            - n_scored as isize
            - n_runners_out as isize
            // Batter out will be included in n_runners_out but doesn't
            // represent an existing runner being removed from base
            + batter_out as isize
            + new_runners as isize;
        if self.state.runners_on.len() as isize != expected_n_runners_after {
            ingest_logs.error(format!(
                "Inconsistent runner counting: With {n_runners_on_before} on to start, \
                {n_caught_stealing} caught stealing, {n_stole_home} stealing home, {n_scored} scoring\
                , and {n_runners_out} out, including {batter_out} batter outs, plus {new_runners} new \
                runners, expected {expected_n_runners_after} runners on but our records show {}",
                self.state.runners_on.len(),
            ));
        }

        if let Some((runner_name, base)) = updates.runner_added {
            if !batter_added {
                if updates.runner_added_forces_advances {
                    let mut base_to_clear = base;
                    for runner in self.state.runners_on.iter_mut().rev() {
                        if runner.base == base {
                            base_to_clear = base_to_clear.next_base();
                            runner.base = base_to_clear;
                        } else {
                            // As soon as one runner doesn't need advancing, no subsequent runners do
                            break;
                        }
                    }
                } else if let Some(last_runner) = self.state.runners_on.back() {
                    if last_runner.base == base {
                        ingest_logs.warn(format!(
                            "Putting batter-runner {} on {:#?} when {} is already on it",
                            runner_name, base, last_runner.runner_name,
                        ));
                    } else if last_runner.base < base {
                        ingest_logs.warn(format!(
                            "Putting batter-runner {} on {:#?} when {} is on {:#?}",
                            runner_name, base, last_runner.runner_name, last_runner.base,
                        ));
                    }
                }

                self.state.runners_on.push_back(RunnerOn {
                    runner_name,
                    base,
                    source_event_index: Some(game_event_index as i32),
                    is_earned: self.state.runner_on_this_event_is_earned(is_error),
                });
            }
        }

        self.add_runs_to_batting_team(runs_to_add, ingest_logs);
        self.add_outs(outs_to_add);
    }

    fn update_runners_steals_only(
        &mut self,
        game_event_index: usize,
        is_error: bool,
        steals: &[BaseSteal<&'g str>],
        ingest_logs: &mut IngestLogs,
    ) {
        self.update_runners(
            game_event_index,
            is_error,
            RunnerUpdate {
                steals,
                ..Default::default()
            },
            ingest_logs,
        );
    }

    fn process_mound_visit(
        &mut self,
        team: &EmojiTeam<&'g str>,
        ingest_logs: &mut IngestLogs,
        mound_visit_type: MoundVisitType,
        context_after: ContextAfterMoundVisitOutcome<'g>,
    ) {
        if team.name != self.defending_team().team_name {
            ingest_logs.info(format!(
                "Defending team name from MoundVisit ({}) did not match the one from \
                LiveNow ({}). Assuming this was a manual change.",
                team.name,
                self.defending_team().team_name,
            ));
            self.defending_team_mut().team_name = team.name;
        }
        if team.emoji != self.defending_team().team_emoji {
            ingest_logs.info(format!(
                "Defending team emoji from MoundVisit ({}) did not match the one \
                from LiveNow ({}). Assuming this was a manual change.",
                team.emoji,
                self.defending_team().team_emoji,
            ));
            self.defending_team_mut().team_emoji = team.emoji;
        }

        self.state.context = EventContext::ExpectMoundVisitOutcome {
            mound_visit_type,
            context_after,
        };
    }

    fn handle_ejection(
        &mut self,
        ejection: &Option<Ejection<&'g str>>,
        ingest_logs: &mut IngestLogs,
    ) {
        if let Some(ejection) = ejection {
            Game::handle_ejection_for_team(self.defending_team_mut(), ejection, ingest_logs);
            Game::handle_ejection_for_team(self.batting_team_mut(), ejection, ingest_logs);
        }
    }

    fn handle_ejection_for_team(
        team: &mut TeamInGame<'g>,
        ejection: &Ejection<&'g str>,
        ingest_logs: &mut IngestLogs,
    ) {
        let Ejection::Ejection {
            team: team_emoji_name,
            ejected_player,
            replacement,
            ..
        } = ejection
        else {
            return;
        };

        if team.team_emoji == team_emoji_name.emoji && team.team_name == team_emoji_name.name {
            if team.active_pitcher.name == ejected_player.name &&
                // I checked that the slots do match for all true ejections, even
                // down to e.g. SP vs SP5
                team.active_pitcher.slot == ejected_player.place.into()
            {
                // Assume the active pitcher was replaced
                ingest_logs.info(format!(
                    "A player who matches the active pitcher's team, name, and slot was ejected. \
                    Assuming it was the active pitcher and replacing {} {}'s {} with {}.",
                    team.team_emoji,
                    team.team_name,
                    team.active_pitcher,
                    match replacement {
                        EjectionReplacement::BenchPlayer { player_name } => {
                            format!("bench player {}", player_name)
                        }
                        EjectionReplacement::RosterPlayer { player } => player.to_string(),
                    }
                ));

                match &replacement {
                    EjectionReplacement::BenchPlayer { player_name } => {
                        // Assuming for now that the bench player always assumes the same slot
                        team.active_pitcher.name = player_name;
                    }
                    EjectionReplacement::RosterPlayer { player } => {
                        team.active_pitcher = (*player).into();
                    }
                }
            }
            // We need to allow the pitcher and fielder to be replaced in the same event:
            // https://mmolb.com/watch/68aa0ff1f2bc4821eed4aa29?event=447
            let maybe_loc = match ejected_player.place {
                Place::Pitcher => None,
                Place::Catcher => Some(TaxaFielderLocation::Catcher),
                Place::FirstBaseman => Some(TaxaFielderLocation::FirstBase),
                Place::SecondBaseman => Some(TaxaFielderLocation::SecondBase),
                Place::ThirdBaseman => Some(TaxaFielderLocation::ThirdBase),
                Place::ShortStop => Some(TaxaFielderLocation::Shortstop),
                Place::LeftField => Some(TaxaFielderLocation::LeftField),
                Place::CenterField => Some(TaxaFielderLocation::CenterField),
                Place::RightField => Some(TaxaFielderLocation::RightField),
                Place::StartingPitcher(_) => None,
                Place::ReliefPitcher(_) => None,
                Place::Closer => None,
                Place::DesignatedHitter => None,
            };
            if let Some(loc) = maybe_loc {
                if let Some(old_name) = team.fielder_locations.get_mut(&loc) {
                    if *old_name == ejected_player.name {
                        ingest_logs.info(format!(
                            "A player who matches the active {}'s team, name, and slot was \
                            ejected. Assuming it was the active {} and replacing {} {}'s {} \
                            with {}.",
                            loc,
                            loc,
                            team.team_emoji,
                            team.team_name,
                            loc,
                            match replacement {
                                EjectionReplacement::BenchPlayer { player_name } => {
                                    format!("bench player {}", player_name)
                                }
                                EjectionReplacement::RosterPlayer { player } => player.to_string(),
                            }
                        ));
                        *old_name = replacement.player_name();
                    }
                }
            }
        }
    }

    fn handle_surprise_strike(&mut self, is_surprise_strike: bool) {
        if is_surprise_strike {
            self.state.count_strikes += 1;
        }
    }

    fn handle_sourced_end_game_income(&mut self, incomes: &[TeamEndGameIncome<&'g str>], ingest_logs: &mut IngestLogs) {
        if incomes.len() < 2 {
            ingest_logs.error(format!(
                "Expected end game income to have at least 2 entries, but it had {}. \
                The earned coins for this game may be incorrect.",
                incomes.len(),
            ));
        }

        // Assume that the first team is the winning team and the last team is the
        // losing team. The call to handle_end_game_income will the
        let Some(first) = incomes.first() else {
            ingest_logs.error("End game income had 0 entries.");
            return;
        };

        let Some(last) = incomes.last() else {
            // This shouldn't ever fire because we already passed the first() check
            ingest_logs.error("End game income had 0 entries.");
            return;
        };

        let mut first_total = 0;
        let mut last_total = 0;

        for income in incomes {
            match (income.team == first.team, income.team == last.team) {
                (false, false) => {
                    ingest_logs.error(format!(
                        "Team {} did not match either the first team {} (assumed to be the home \
                        team) nor the last team {} (assumed to be the away team). Who earned this \
                        income?",
                        income.team, first.team, last.team
                    ));
                },
                (false, true) => {
                    ingest_logs.info(format!(
                        "Attributing {} tokens of income from {} to the last team {} (assumed to \
                        be the away team).",
                        income.tokens, income.source, last.team,
                    ));
                    last_total += income.tokens;
                }
                (true, false) => {
                    ingest_logs.info(format!(
                        "Attributing {} tokens of income from {} to the first team {} (assumed to \
                        be the home team).",
                        income.tokens, income.source, first.team,
                    ));
                    first_total += income.tokens;
                }
                (true, true) => {
                    ingest_logs.error(format!(
                        "Team {} matched both the first team {} (assumed to be the home team) and \
                        the last team {} (assumed to be the away team). Who earned this income?",
                        income.team, first.team, last.team
                    ));
                }
            }
        }

        if self.home_team().team_emoji != first.team.emoji {
            ingest_logs.warn(format!(
                "First team emoji from event text ({}) did not match stored home team emoji ({})",
                first.team.emoji,
                self.home_team().team_emoji,
            ));
        }
        if self.home_team().team_name != first.team.name {
            ingest_logs.warn(format!(
                "First team name from event text ({}) did not match stored home team name ({})",
                first.team.name,
                self.home_team().team_name,
            ));
        }
        if self.away_team().team_emoji != last.team.emoji {
            ingest_logs.warn(format!(
                "Last team emoji from event text ({}) did not match stored away team emoji ({})",
                last.team.emoji,
                self.away_team().team_emoji,
            ));
        }
        if self.away_team().team_name != last.team.name {
            ingest_logs.warn(format!(
                "Last team name from event text ({}) did not match stored away team name ({})",
                last.team.name,
                self.away_team().team_name,
            ));
        }

        *self.home_team_earned_coins.get_or_insert(0) += first_total as i32;
        *self.away_team_earned_coins.get_or_insert(0) += last_total as i32;
    }

    fn handle_end_game_income(
        &mut self,
        winning_team: &EmojiTeam<&'g str>,
        winning_team_income: u32,
        losing_team: &EmojiTeam<&'g str>,
        losing_team_income: u32,
        ingest_logs: &mut IngestLogs,
    ) {
        if self.state.home_score > self.state.away_score {
            ingest_logs.info("Score indicates that the winning team is the home team");
            if self.home_team().team_emoji != winning_team.emoji {
                ingest_logs.warn(format!(
                    "Winning team emoji from event text ({}) did not match stored home team emoji ({})",
                    winning_team.emoji,
                    self.home_team().team_emoji,
                ));
            }
            if self.home_team().team_name != winning_team.name {
                ingest_logs.warn(format!(
                    "Winning team name from event text ({}) did not match stored home team name ({})",
                    winning_team.name,
                    self.home_team().team_name,
                ));
            }
            if self.away_team().team_emoji != losing_team.emoji {
                ingest_logs.warn(format!(
                    "Losing team emoji from event text ({}) did not match stored away team emoji ({})",
                    losing_team.emoji,
                    self.away_team().team_emoji,
                ));
            }
            if self.away_team().team_name != losing_team.name {
                ingest_logs.warn(format!(
                    "Losing team name from event text ({}) did not match stored away team name ({})",
                    losing_team.name,
                    self.away_team().team_name,
                ));
            }

            *self.home_team_earned_coins.get_or_insert(0) += winning_team_income as i32;
            *self.away_team_earned_coins.get_or_insert(0) += losing_team_income as i32;
        } else {
            ingest_logs.info("Score indicates that the winning team is the away team");
            if self.away_team().team_emoji != winning_team.emoji {
                ingest_logs.warn(format!(
                    "Winning team emoji from event text ({}) did not match stored away team emoji ({})",
                    winning_team.emoji,
                    self.away_team().team_emoji,
                ));
            }
            if self.away_team().team_name != winning_team.name {
                ingest_logs.warn(format!(
                    "Winning team name from event text ({}) did not match stored away team name ({})",
                    winning_team.name,
                    self.away_team().team_name,
                ));
            }
            if self.home_team().team_emoji != losing_team.emoji {
                ingest_logs.warn(format!(
                    "Losing team emoji from event text ({}) did not match stored home team emoji ({})",
                    losing_team.emoji,
                    self.home_team().team_emoji,
                ));
            }
            if self.home_team().team_name != losing_team.name {
                ingest_logs.warn(format!(
                    "Losing team name from event text ({}) did not match stored home team name ({})",
                    losing_team.name,
                    self.home_team().team_name,
                ));
            }

            *self.away_team_earned_coins.get_or_insert(0) += winning_team_income as i32;
            *self.home_team_earned_coins.get_or_insert(0) += losing_team_income as i32;
        }
    }

    fn fielders_with_double_trouble(
        fielders: &Vec<PlacedPlayer<&'g str>>,
        mut double_trouble: Option<&PlacedPlayer<&str>>,
        ingest_logs: &mut IngestLogs,
    ) -> Vec<(PlacedPlayer<&'g str>, bool)> {
        let fielders_with_double_trouble = fielders
            .into_iter()
            .map(|f| {
                // This will take the first matching player, even if multiple players match
                if let Some(_) = double_trouble.take_if(|dt| *dt == f) {
                    (f.clone(), true)
                } else {
                    (f.clone(), false)
                }
            })
            .collect();

        if let Some(player) = double_trouble {
            ingest_logs.error(format!(
                "Double trouble player {player} didn't match any fielder"
            ));
        }

        fielders_with_double_trouble
    }

    fn handle_assassinations(
        &mut self,
        game_event_index: usize,
        assassinations: &Vec<Assassination<&'g str>>,
        ingest_logs: &mut IngestLogs,
    ) -> Vec<Assassination<&'g str>> {
        for assassination in assassinations {
            let candidates = self
                .state
                .runners_on
                .iter()
                .enumerate()
                .filter(|(_, runner)| runner.runner_name == assassination.victim_name)
                .exactly_one();
            match candidates {
                Ok((i, runner)) => {
                    ingest_logs.info(format!(
                        "{} was assassinated by {}",
                        runner.runner_name, assassination.assassin_name
                    ));
                    self.state.runners_on.remove(i);
                }
                Err(err) => {
                    let candidates = err.collect_vec();
                    if let Some((i, runner)) = candidates.first() {
                        ingest_logs.warn(format!(
                            "There are {} runners named {}, and we can't tell which was assassinated. \
                            Arbitrarily assuming it was the one on {}.",
                            candidates.len(),
                            assassination.victim_name,
                            runner.base,
                        ));
                        self.state.runners_on.remove(*i);
                    } else {
                        ingest_logs.warn(format!(
                            "A runner named {} was assassinated, but there are no runners with that name on base.",
                            assassination.victim_name,
                        ));
                    }
                }
            }
        }

        let mut assassinations = assassinations.clone();
        if let Some((victim_name, assassin_name)) =
            SILENT_ASSASSINATIONS.get(&(self.game_id, game_event_index))
        {
            let candidates = self
                .state
                .runners_on
                .iter()
                .enumerate()
                .filter(|(_, runner)| &runner.runner_name == victim_name)
                .exactly_one();
            match candidates {
                Ok((i, runner)) => {
                    ingest_logs.info(format!("{} was silently assassinated", runner.runner_name));
                    self.state.runners_on.remove(i);
                    assassinations.push(Assassination {
                        assassin_name,
                        victim_name,
                    });
                }
                Err(err) => {
                    let candidates = err.collect_vec();
                    if let Some((i, runner)) = candidates.first() {
                        ingest_logs.warn(format!(
                            "There are {} runners named {}, and we can't tell which was silently assassinated. \
                            Arbitrarily assuming it was the one on {}.",
                            candidates.len(),
                            victim_name,
                            runner.base,
                        ));
                        self.state.runners_on.remove(*i);
                    } else {
                        ingest_logs.warn(format!(
                            "A runner named {} was silently assassinated, but there are no runners with that name on base.",
                            victim_name,
                        ));
                    }
                }
            }
        }
        assassinations
    }

    pub fn next(
        &mut self,
        game_event_index: usize,
        event: &ParsedEventMessage<&'g str>,
        raw_event: &'g mmolb_parsing::game::Event,
        ingest_logs: &mut IngestLogs,
    ) -> Result<Option<EventForTable<&'g str>>, SimEventError> {
        let previous_event = self.state.prev_event_type;
        let this_event_discriminant = event.discriminant();

        self.handle_season_3_missing_now_batting_after_mound_visit(raw_event, ingest_logs)?;
        self.handle_season_3_duplicate_now_batting(event, ingest_logs)?;

        let detail_builder = self
            .detail_builder(self.state.clone(), game_event_index, raw_event)
            .home_run_distance(raw_event.home_run_distance);

        // Eclipse events appear to happen when the timer expires, no matter what is
        // happening at the time. Handle them separately.
        // TODO I don't want this to update previous_event, because the previous logical
        //   event is unchanged, but I do want error messages to also mention that there
        //   was a solar eclipse for maximum debugging help
        if matches!(event, 
            ParsedEventMessage::SolarEclipseLooms { .. } |
            ParsedEventMessage::SolarEclipsePlayerLooked { .. } |
            ParsedEventMessage::SolarEclipsePlayerEclipsed { .. }) {
            ingest_logs.info(
                "MMOLDB does not currently track eclipses. Leave a Github issue or contact \
                us in the mmoldb channel of the official MMOLB discord if you have a use \
                case that you think would benefit from adding eclipse support.",
            );
            return Ok(None);
        }

        let result = match self.state.context.clone() {
            EventContext::ExpectInningStart => game_event!(
                (previous_event, event),
                [ParsedEventMessageDiscriminants::InningStart]
                ParsedEventMessage::InningStart {
                    number,
                    side,
                    batting_team,
                    pitcher_status,
                    automatic_runner,
                } => {
                    if *side != self.state.inning_half.flip() {
                        ingest_logs.warn(format!(
                            "Unexpected inning side: expected {:?}, but saw {side:?}",
                            self.state.inning_half.flip(),
                        ));
                    }
                    self.state.inning_half = *side;

                    // If we just started a top, the number should increment
                    let expected_number = match self.state.inning_half {
                        TopBottom::Top => self.state.inning_number + 1,
                        TopBottom::Bottom => self.state.inning_number,
                    };

                    if *number != expected_number {
                        ingest_logs.warn(format!(
                            "Unexpected inning number: expected {}, but saw {}",
                            expected_number,
                            number,
                        ));
                    }
                    self.state.inning_number = *number;

                    if batting_team.name != self.batting_team().team_name {
                        ingest_logs.info(format!(
                            "Batting team name from InningStart ({}) did not \
                            match the one from LiveNow ({}). Assuming this was a manual change.",
                            batting_team.name,
                            self.batting_team().team_name,
                        ));
                        self.batting_team_mut().team_name = batting_team.name;
                    }
                    if batting_team.emoji != self.batting_team().team_emoji {
                        ingest_logs.info(format!(
                            "Batting team emoji from InningStart ({}) did not \
                            match the one from LiveNow ({}). Assuming this was a manual change.",
                            batting_team.emoji,
                            self.batting_team().team_emoji,
                        ));
                        self.batting_team_mut().team_emoji = batting_team.emoji;
                    }

                    // TODO Check pitcher fielding events to see if this is the correct time to do the replacement
                    // I do know from game 6a3d88f4b3e16e990b9dd199 that it at least happens before
                    // the next potential sweep
                    if let Some(swept_pitcher) = self.defending_team_mut().currently_swept_pitcher_name.take() {
                        ingest_logs.info(format!(
                            "Restoring previously-swept pitcher {swept_pitcher}"
                        ));
                        self.defending_team_mut().active_pitcher.name = swept_pitcher;
                    }

                    let picher_swap_result = match pitcher_status {
                        None => {
                            ingest_logs.info(
                                "Not incrementing pitcher_count because pitcher isn't mentioned in \
                                the start of inning event"
                            );
                            None
                        }
                        Some(StartOfInningPitcher::Same { emoji, name }) => {
                            ingest_logs.info(format!(
                                "Not incrementing pitcher_count on returning pitcher {} {}",
                                emoji, name
                            ));
                            let season = self.season; // for lifetime reasons
                            let defending_team = self.defending_team_mut();
                            if *name != defending_team.active_pitcher.name {
                                if season < 3 {
                                    // TODO Look into the pre-s3 failures here
                                    ingest_logs.info(format!(
                                        "Returning pitcher name {} does not match stored pitcher \
                                        name {}. This warning is temporarily downgraded to an info \
                                        message for seasons before season 3.",
                                        name, defending_team.active_pitcher.name,
                                    ));
                                } else if *number == 1 {
                                    // see:
                                    // https://mmolb.com/watch/6889c31c23b4f3b305e99e1b?event=5
                                    // https://mmolb.com/watch/6889c32323b4f3b305e99f7b?event=45
                                    ingest_logs.info(format!(
                                        "Returning pitcher name {} does not match stored pitcher \
                                        name {} in inning 1. Assuming this was a late-firing \
                                        recompose.",
                                        name, defending_team.active_pitcher.name,
                                    ));
                                    // Recompose can't have changed the player's slot
                                    defending_team.active_pitcher.name = name;
                                } else {
                                    ingest_logs.warn(format!(
                                        "Returning pitcher name {} does not match stored pitcher \
                                        name {}.",
                                        name, defending_team.active_pitcher.name,
                                    ));
                                }
                            }
                            None
                        }
                        Some(StartOfInningPitcher::Different { leaving_emoji: _, leaving_pitcher, arriving_emoji: _, arriving_pitcher }) => {
                            let defending_team = self.defending_team();
                            // The pitcher_count we report should be before the change
                            let pitcher_count = defending_team.pitcher_count;
                            if leaving_pitcher.name != defending_team.active_pitcher.name {
                                if self.season < 3 {
                                    // TODO Look into the pre-s3 failures here
                                    ingest_logs.info(format!(
                                        "Leaving pitcher name {} does not match stored pitcher \
                                        name {}. This warning is temporarily downgraded to an info \
                                        message for seasons before season 3.",
                                        leaving_pitcher.name, defending_team.active_pitcher.name,
                                    ));
                                }  else {
                                    ingest_logs.warn(format!(
                                        "Leaving pitcher name {} does not match stored pitcher \
                                        name {}",
                                        leaving_pitcher.name, defending_team.active_pitcher.name,
                                    ));
                                }
                            }
                            self.defending_team_mut().active_pitcher = (*arriving_pitcher).into();
                            self.defending_team_mut().pitcher_count += 1;
                            ingest_logs.info(format!("Incrementing pitcher_count as {leaving_pitcher} is replaced by {arriving_pitcher}."));
                            Some(EventForTable::PitcherChange(PitcherChange {
                                game_event_index,
                                previous_game_event_index: self.last_game_event_index_with_event_detail,
                                source: TaxaPitcherChangeSource::InningChange,
                                inning: self.state.inning_number,
                                top_of_inning: self.state.inning_half.is_top(),
                                pitcher_count,
                                pitcher_name: leaving_pitcher.name,
                                pitcher_slot: leaving_pitcher.place.into(),
                                new_pitcher_name: Some(arriving_pitcher.name),
                                new_pitcher_slot: Some(arriving_pitcher.place.into()),
                            }))
                        }
                        Some(StartOfInningPitcher::Flooded { swept_pitcher_name, incoming_pitcher_name, preemption }) => {
                            if *swept_pitcher_name != self.defending_team().active_pitcher.name {
                                ingest_logs.warn(format!(
                                    "Pitcher who got swept away, {}, was not the active pitcher, {}",
                                    swept_pitcher_name,
                                    self.defending_team().active_pitcher,
                                ));
                            }

                            if let Some(BasicPitcherSwap { leaving_pitcher, arriving_pitcher}) = preemption {
                                ingest_logs.info(format!(
                                    "Incrementing pitcher count, not because {swept_pitcher_name} \
                                    was swept, but because {} was replaced by {}",
                                    leaving_pitcher,
                                    arriving_pitcher,
                                ));

                                if &leaving_pitcher.name != swept_pitcher_name {
                                    ingest_logs.warn(format!(
                                        "Leaving pitcher {} did not match the swept pitcher, {}. This may mean a MMOLB \
                                        bug was fixed, and MMOLDB needs to be updated to handle the fix. In the \
                                        meantime, the wrong pitcher may return next inning.",
                                        leaving_pitcher,
                                        swept_pitcher_name,
                                    ));
                                }

                                // As of mid-s14, when a pitcher is removed from the mound by the manager and swept
                                // away on the same event, the pitcher is still considered swept-away and will return
                                // at the start of the next inning. I have reported this as a bug and it is officially
                                // considered to be "interesting".
                                // https://discord.com/channels/1136709081319604324/1519957460880851034/1521056466251943936
                                self.defending_team_mut().currently_swept_pitcher_name = Some(swept_pitcher_name);

                                Some(EventForTable::PitcherChange(PitcherChange {
                                    game_event_index,
                                    previous_game_event_index: self.last_game_event_index_with_event_detail,
                                    source: TaxaPitcherChangeSource::InningChange,
                                    inning: self.state.inning_number,
                                    top_of_inning: self.state.inning_half.is_top(),
                                    pitcher_count: self.defending_team().pitcher_count,
                                    // Danny has confirmed that the semantics here is that the swept-away
                                    // pitcher is still the one being replaced. It makes me a little sad
                                    // that it's not considered to be a replacement of the player who just
                                    // came in to replace the one who got swept away, but fealty to the
                                    // game is more important than goofs.
                                    // https://discord.com/channels/1136709081319604324/1519957460880851034/1520068212153253898
                                    pitcher_name: leaving_pitcher.name,
                                    pitcher_slot: leaving_pitcher.place.into(),
                                    new_pitcher_name: Some(arriving_pitcher.name),
                                    new_pitcher_slot: Some(arriving_pitcher.place.into()),
                                }))
                            } else {
                                ingest_logs.info(
                                    "Not incrementing pitcher_count on pitcher sweep — pitcher_count only \
                                    increments for swaps the manager calls for",
                                );

                                if let Some(currently_swept_pitcher_name) = self.defending_team().currently_swept_pitcher_name {
                                    ingest_logs.error(format!(
                                        "There was already an active pitcher swept away ({}) when \
                                        this pitcher ({}) was swept. They will be overwritten.",
                                        currently_swept_pitcher_name,
                                        self.defending_team().active_pitcher,
                                    ));
                                }

                                self.defending_team_mut().currently_swept_pitcher_name = Some(swept_pitcher_name);
                                self.defending_team_mut().active_pitcher.name = incoming_pitcher_name;

                                None
                            }
                        }
                    };

                    // Add the automatic runner to our state without emitting a db event for it.
                    // This way they will just show up on base without having an event that put
                    // them there, which I think is the correct interpretation.
                    if *number > 9 && self.automatic_runner_rule_is_active() {
                        // Before a certain point the automatic runner wasn't announced
                        // in the event. You just had to figure out who it was based on the
                        // lineup. There were two events in this period where mote timing
                        // means we predict the wrong automatic runner. Since it's only two,
                        // and going forward the game will announce the automatic runner, we
                        // just hard-code fixes for the mispredictions.
                        // It's just a coincidence that they're both  bottoms of 10ths... or
                        // is it...
                        let stored_automatic_runner = if self.game_id == "680b4f1d11f35e62dba3ebb2" && *number == 10 && *side == TopBottom::Bottom {
                            "Victoria Persson"
                        } else if self.game_id == "6812571a17b36c4c9b40e06d" && *number == 10 && *side == TopBottom::Bottom {
                            "Hassan Espinosa"
                        } else {
                            self.active_automatic_runner()
                                .ok_or_else(|| SimEventError::MissingAutomaticRunner {
                                    inning_num: *number
                                })?
                        };

                        let runner_name = if let Some(runner_name) = automatic_runner {
                            // The automatic runner from the message should always take
                            // priority, because certain things (like augments firing during
                            // a game) can cause the stored runner to be incorrect. Those
                            // cases have already been detected and overridden for all games
                            // that happened before the automatic runner was announced.
                            runner_name
                        } else {
                            // Automatic runner announcements were added partway through season
                            // 0 or 1, I can't remember.
                            if self.season > 1 {
                                ingest_logs.warn(
                                    "Adding an inferred automatic runner after season 1. This is \
                                    probably incorrect."
                                );
                            }
                            stored_automatic_runner
                        };

                        ingest_logs.debug(format!("Adding automatic runner {runner_name}"));

                        self.state.runners_on.push_back(RunnerOn {
                            runner_name,
                            base: TaxaBase::Second, // Automatic runners are always placed on second
                            source_event_index: None, // Automatic runners have no source
                            is_earned: false, // Automatic runners are never earned
                        })
                    }

                    self.state.outs = 0;
                    self.state.errors = 0;
                    self.state.context = EventContext::ExpectNowBatting;

                    picher_swap_result
                },
                [ParsedEventMessageDiscriminants::MoundVisit]
                ParsedEventMessage::MoundVisit { team, manager_name, mound_visit_type } => {
                    self.check_defending_team_manager_name(*manager_name, ingest_logs);
                    self.process_mound_visit(team, ingest_logs, *mound_visit_type, ContextAfterMoundVisitOutcome::ExpectNowBatting);
                    None
                },
            ),
            EventContext::ExpectPitch {
                batter_name,
                first_pitch_of_plate_appearance,
            } => {
                // After this pitch it will no longer be the first pitch of the PA
                self.state.context = EventContext::ExpectPitch {
                    batter_name,
                    first_pitch_of_plate_appearance: false,
                };

                let pitch = raw_event.pitch.as_ref().and_then(|p| {
                    Some(Pitch {
                        pitch_speed: p.speed,
                        pitch_type: p.pitch_type.as_ref().copied().ok()?,
                        pitch_zone: p.zone,
                    })
                });

                if !is_pitchless_pitch(event.discriminant()) {
                    if raw_event.pitch.is_none() {
                        ingest_logs.error("Event is missing a pitch");
                    } else if pitch.is_none() {
                        ingest_logs.error("Pitch type wasn't recognized");
                    }
                }

                game_event!(
                    (previous_event, event),
                    [ParsedEventMessageDiscriminants::Ball]
                    ParsedEventMessage::Ball { count, steals, cheer, aurora_photos, ejection, door_prizes, wither, efflorescence, assassinations, temporary_corruption, wither_eruption } => {
                        let assassinations = self.handle_assassinations(game_event_index, assassinations, ingest_logs); // assassinations happen first

                        self.state.count_balls += 1;
                        self.check_count(*count, ingest_logs);
                        self.update_runners(
                            game_event_index,
                            false,
                                RunnerUpdate {
                                steals,
                                ..Default::default()
                            },
                            ingest_logs,
                        );
                        self.handle_ejection(ejection, ingest_logs);

                        if let Some(struggle) = wither {
                            self.state.context = EventContext::ExpectWitherOutcome {
                                struggle: struggle.clone(),
                                attempt_game_event_index: game_event_index,
                                context_after: self.state.context.after_wither_outcome()?,
                            }
                        }

                        detail_builder
                            .pitch(pitch)
                            .cheer(cheer.clone())
                            .aurora_photos(aurora_photos.clone())
                            .ejection(ejection.clone())
                            .door_prizes(door_prizes.clone())
                            .steals(steals.clone())
                            .wither(wither.clone())
                            .efflorescence(efflorescence.clone())
                            .assassinations(assassinations.clone())
                            .temporary_corruption(temporary_corruption.clone())
                            .wither_eruption(wither_eruption.clone())
                            .build_some(self, batter_name, ingest_logs, TaxaEventType::Ball)
                    },
                    [ParsedEventMessageDiscriminants::Strike]
                    ParsedEventMessage::Strike { strike, count, steals, cheer, aurora_photos, ejection, door_prizes, wither, efflorescence, surprise_strike, assassinations, temporary_corruption, wither_eruption } => {
                        let assassinations = self.handle_assassinations(game_event_index, assassinations, ingest_logs); // assassinations happen first

                        self.state.count_strikes += 1;
                        self.handle_surprise_strike(*surprise_strike);
                        self.check_count(*count, ingest_logs);

                        self.update_runners_steals_only(game_event_index, false, steals, ingest_logs);
                        self.handle_ejection(ejection, ingest_logs);

                        if let Some(struggle) = wither {
                            self.state.context = EventContext::ExpectWitherOutcome {
                                struggle: struggle.clone(),
                                attempt_game_event_index: game_event_index,
                                context_after: self.state.context.after_wither_outcome()?,
                            }
                        }

                        detail_builder
                            .pitch(pitch)
                            .cheer(cheer.clone())
                            .aurora_photos(aurora_photos.clone())
                            .ejection(ejection.clone())
                            .door_prizes(door_prizes.clone())
                            .steals(steals.clone())
                            .wither(wither.clone())
                            .efflorescence(efflorescence.clone())
                            .surprise_strike(*surprise_strike)
                            .assassinations(assassinations.clone())
                            .temporary_corruption(temporary_corruption.clone())
                            .wither_eruption(wither_eruption.clone())
                            .build_some(self, batter_name, ingest_logs, match strike {
                                StrikeType::Looking => { TaxaEventType::CalledStrike }
                                StrikeType::Swinging => { TaxaEventType::SwingingStrike }
                            })
                    },
                    [ParsedEventMessageDiscriminants::StrikeOut]
                    ParsedEventMessage::StrikeOut { foul, batter, strike, steals, cheer, aurora_photos, ejection, wither, assassinations, temporary_corruption, wither_eruption } => {
                        let assassinations = self.handle_assassinations(game_event_index, assassinations, ingest_logs);

                        self.check_batter(batter_name, batter, ingest_logs);
                        if self.state.count_strikes < 2 {
                            ingest_logs.warn(format!(
                                "Unexpected strikeout: expected 2 strikes in the count, but \
                                there were {}",
                                self.state.count_strikes,
                            ));
                        }

                        self.update_runners_steals_only(game_event_index, false, steals, ingest_logs);
                        self.add_out();
                        self.finish_pa(batter);

                        let event_type = match (foul, strike) {
                            (None, StrikeType::Looking) => { TaxaEventType::CalledStrikeout }
                            (None, StrikeType::Swinging) => { TaxaEventType::SwingingStrikeout }
                            (Some(FoulType::Ball), _) => {
                                ingest_logs.error(
                                    "Can't strike out on a foul ball. \
                                    Recording this as a foul tip instead.",
                                );
                                TaxaEventType::FoulTipStrikeout
                            }
                            (Some(FoulType::Tip), StrikeType::Looking) => {
                                ingest_logs.warn("Can't have a foul tip on a called strike.");
                                TaxaEventType::FoulTipStrikeout
                            }
                            (Some(FoulType::Tip), StrikeType::Swinging) => { TaxaEventType::FoulTipStrikeout }
                        };
                        self.handle_ejection(ejection, ingest_logs);

                        if let Some(struggle) = wither {
                            self.state.context = EventContext::ExpectWitherOutcome {
                                struggle: struggle.clone(),
                                attempt_game_event_index: game_event_index,
                                context_after: self.state.context.after_wither_outcome()?,
                            }
                        }

                        detail_builder
                            .pitch(pitch)
                            .cheer(cheer.clone())
                            .aurora_photos(aurora_photos.clone())
                            .ejection(ejection.clone())
                            .steals(steals.clone())
                            .wither(wither.clone())
                            .assassinations(assassinations.clone())
                            .temporary_corruption(temporary_corruption.clone())
                            .wither_eruption(wither_eruption.clone())
                            .build_some(self, batter, ingest_logs, event_type)
                    },
                    [ParsedEventMessageDiscriminants::Foul]
                    ParsedEventMessage::Foul { foul, steals, count, cheer, aurora_photos, door_prizes, wither, efflorescence, assassinations, temporary_corruption, wither_eruption } => {
                        let assassinations = self.handle_assassinations(game_event_index, assassinations, ingest_logs);

                        // Falsehoods...
                        if !(*foul == FoulType::Ball && self.state.count_strikes >= 2) {
                            self.state.count_strikes += 1;
                        }
                        self.check_count(*count, ingest_logs);

                        self.update_runners_steals_only(game_event_index, false, steals, ingest_logs);

                        if let Some(struggle) = wither {
                            self.state.context = EventContext::ExpectWitherOutcome {
                                struggle: struggle.clone(),
                                attempt_game_event_index: game_event_index,
                                context_after: self.state.context.after_wither_outcome()?,
                            }
                        }

                        detail_builder
                            .pitch(pitch)
                            .cheer(cheer.clone())
                            .aurora_photos(aurora_photos.clone())
                            .door_prizes(door_prizes.clone())
                            .steals(steals.clone())
                            .wither(wither.clone())
                            .efflorescence(efflorescence.clone())
                            .assassinations(assassinations.clone())
                            .temporary_corruption(temporary_corruption.clone())
                            .wither_eruption(wither_eruption.clone())
                            .build_some(self, batter_name, ingest_logs, match foul {
                                FoulType::Tip => TaxaEventType::FoulTip,
                                FoulType::Ball => TaxaEventType::FoulBall,
                            })
                    },
                    [ParsedEventMessageDiscriminants::FairBall]
                    ParsedEventMessage::FairBall { batter, fair_ball_type, destination, cheer, aurora_photos, door_prizes, efflorescence, assassinations, temporary_corruption, wither_eruption } => {
                        let assassinations = self.handle_assassinations(game_event_index, assassinations, ingest_logs); // assassinations happen first

                        self.check_batter(batter_name, batter, ingest_logs);

                        let mut assassinations = assassinations.iter().peekable();
                        let fair_ball_assassinations = detail_builder.prev_game_state.runners_on.iter()
                            .filter_map(|runner| {
                                assassinations.next_if(|ass| ass.victim_name == runner.runner_name)
                                    .map(|assassination| EventDetailRunner {
                                        name: runner.runner_name,
                                        base_before: Some(runner.base.into()),
                                        base_after: runner.base.into(),
                                        is_out: false, // An assassination is specifically not an out
                                        base_description_format: None,
                                        is_steal: false,
                                        source_event_index: runner.source_event_index,
                                        is_earned: runner.is_earned,
                                        assassinated_by: Some(assassination.assassin_name),
                                        assassinated_on_fair_ball: Some(true),
                                    })
                            })
                            .collect();

                        let extra_assassinations = assassinations.collect::<Vec<_>>();
                        if !extra_assassinations.is_empty() {
                            ingest_logs.error(format!("Fair ball assassination(s) not found: {:?}", extra_assassinations));
                        }

                        self.state.context = EventContext::ExpectFairBallOutcome(batter, FairBall {
                            game_event_index,
                            fair_ball_type: *fair_ball_type,
                            fair_ball_destination: *destination,
                            pitch,
                            cheer: cheer.clone(),
                            aurora_photos: aurora_photos.clone(),
                            door_prizes: door_prizes.clone(),
                            efflorescences: efflorescence.clone(),
                            fair_ball_assassinations,
                            temporary_corruption: *temporary_corruption,
                            wither_eruption: *wither_eruption,
                        });
                        None
                    },
                    [ParsedEventMessageDiscriminants::Walk]
                    ParsedEventMessage::Walk { batter, advances, scores, cheer, aurora_photos, ejection, wither, assassinations, temporary_corruption, wither_eruption } => {
                        let assassinations = self.handle_assassinations(game_event_index, assassinations, ingest_logs);

                        self.check_batter(batter_name, batter, ingest_logs);

                        self.update_runners(
                            game_event_index,
                            false,
                            RunnerUpdate {
                                scores,
                                advances,
                                runner_added: Some((batter, TaxaBase::First)),
                                ..Default::default()
                            },
                            ingest_logs,
                        );
                        self.finish_pa(batter);
                        self.handle_ejection(ejection, ingest_logs);

                        if let Some(struggle) = wither {
                            self.state.context = EventContext::ExpectWitherOutcome {
                                struggle: struggle.clone(),
                                attempt_game_event_index: game_event_index,
                                context_after: ContextAfterWitherOutcome::ExpectNowBatting,
                            }
                        }

                        detail_builder
                            .pitch(pitch)
                            .cheer(cheer.clone())
                            .aurora_photos(aurora_photos.clone())
                            .ejection(ejection.clone())
                            .runner_changes(advances.clone(), scores.clone())
                            .add_runner(batter, TaxaBase::First)
                            .wither(wither.clone())
                            .assassinations(assassinations.clone())
                            .temporary_corruption(temporary_corruption.clone())
                            .wither_eruption(wither_eruption.clone())
                            .build_some(self, batter, ingest_logs, TaxaEventType::Walk)
                    },
                    [ParsedEventMessageDiscriminants::HitByPitch]
                    ParsedEventMessage::HitByPitch { batter, advances, scores, cheer, aurora_photos, ejection, door_prizes, wither, efflorescence, temporary_corruption } => {
                        let assassinations = Vec::new(); // TODO parse HBP assassinations
                        let assassinations = self.handle_assassinations(game_event_index, &assassinations, ingest_logs);

                        self.check_batter(batter_name, batter, ingest_logs);

                        self.update_runners(
                            game_event_index,
                            false,
                            RunnerUpdate {
                                scores,
                                advances,
                                runner_added: Some((batter, TaxaBase::First)),
                                ..Default::default()
                            },
                            ingest_logs,
                        );
                        self.finish_pa(batter);
                        self.handle_ejection(ejection, ingest_logs);

                        if let Some(struggle) = wither {
                            self.state.context = EventContext::ExpectWitherOutcome {
                                struggle: struggle.clone(),
                                attempt_game_event_index: game_event_index,
                                context_after: ContextAfterWitherOutcome::ExpectNowBatting,
                            }
                        }

                        detail_builder
                            .pitch(pitch)
                            .cheer(cheer.clone())
                            .aurora_photos(aurora_photos.clone())
                            .ejection(ejection.clone())
                            .door_prizes(door_prizes.clone())
                            .runner_changes(advances.clone(), scores.clone())
                            .add_runner(batter, TaxaBase::First)
                            .wither(wither.clone())
                            .efflorescence(efflorescence.clone())
                            .assassinations(assassinations.clone())
                            .temporary_corruption(temporary_corruption.clone())
                            .build_some(self, batter, ingest_logs, TaxaEventType::HitByPitch)
                    },
                    [ParsedEventMessageDiscriminants::MoundVisit]
                    ParsedEventMessage::MoundVisit { manager_name, team, mound_visit_type } => {
                        self.check_defending_team_manager_name(*manager_name, ingest_logs);
                        self.process_mound_visit(team, ingest_logs, *mound_visit_type, ContextAfterMoundVisitOutcome::ExpectPitch {
                            batter_name,
                            // Mound visit isn't a pitch, so if we're currently expecting
                            // the first pitch, after the mound visit we will still
                            // expect the first pitch.
                            first_pitch_of_plate_appearance,
                        });
                        None
                    },
                    [ParsedEventMessageDiscriminants::Balk]
                    ParsedEventMessage::Balk { balk_reason, advances, pitcher, scores } => {
                        self.check_pitcher(pitcher, ingest_logs);

                        // A balk has perfectly predictable effects on the runners, but
                        // MMOLB tells us exactly what they were so I don't need to
                        // implement the logic
                        self.update_runners(
                            game_event_index,
                            false,
                            RunnerUpdate {
                                scores,
                                advances,
                                ..Default::default()
                            },
                            ingest_logs,
                        );

                        detail_builder
                            .balk_reason(balk_reason)
                            .pitch(pitch)
                            .runner_changes(advances.clone(), scores.clone())
                            .build_some(self, batter_name, ingest_logs, TaxaEventType::Balk)
                    },
                    [ParsedEventMessageDiscriminants::FallingStar]
                    ParsedEventMessage::FallingStar { player_name } => {
                        self.state.context = EventContext::ExpectFallingStarOutcome {
                            falling_star_hit_player: player_name,
                            batter_name,
                            first_pitch_of_plate_appearance,
                        };
                        None
                    },
                    [ParsedEventMessageDiscriminants::Party]
                    ParsedEventMessage::Party { pitcher_name, pitcher_amount_gained, pitcher_attribute, batter_name: event_batter_name, batter_amount_gained, batter_attribute, durability_loss } => {
                        self.check_batter(batter_name, event_batter_name, ingest_logs);

                        let (pitcher_durability_loss, batter_durability_loss) = match durability_loss {
                            PartyDurabilityLoss::Both(loss) => (Some(*loss as i32), Some(*loss as i32)),
                            PartyDurabilityLoss::OneProtected { protected_player_name, unprotected_player_name, durability_loss} => {
                                if *protected_player_name == batter_name && *unprotected_player_name == self.defending_team().active_pitcher.name {
                                    // Then the protected player is the batter and the unprotected player is the pitcher
                                    (Some(*durability_loss as i32), None)
                                } else if *protected_player_name == self.defending_team().active_pitcher.name && *unprotected_player_name == batter_name {
                                    // Then the protected player is the pitcher and the unprotected player is the batter
                                    (None, Some(*durability_loss as i32))
                                } else {
                                    ingest_logs.error(format!(
                                        "Party durability loss could not match players. Expected \
                                        {protected_player_name} and {unprotected_player_name} to \
                                        match {} and {} or vice versa.",
                                        batter_name,
                                        self.defending_team().active_pitcher.name,
                                    ));
                                    (None, None)
                                }
                            }
                        };

                        ingest_logs.info(format!("Recording parties for {pitcher_name} and {batter_name}"));
                        Some(EventForTable::Party(PartyEvent {
                            game_event_index,
                            top_of_inning: self.state.inning_half.is_top(),
                            pitcher_name: *pitcher_name,
                            pitcher_amount_gained: *pitcher_amount_gained as i32,
                            pitcher_attribute: (*pitcher_attribute).into(),
                            pitcher_durability_loss,
                            batter_name: *event_batter_name,
                            batter_amount_gained: *batter_amount_gained as i32,
                            batter_attribute: (*batter_attribute).into(),
                            batter_durability_loss,
                        }))
                    },
                    [ParsedEventMessageDiscriminants::PartyFriendship]
                    ParsedEventMessage::PartyFriendship { pitcher_name, batter_name: event_batter_name } => {
                        self.check_batter(batter_name, event_batter_name, ingest_logs);

                        if pitcher_name != &self.defending_team().active_pitcher.name {
                            ingest_logs.warn(format!(
                                "Unexpected pitcher name: Expected {}, but saw {}",
                                self.defending_team().active_pitcher.name, pitcher_name,
                            ));
                        }

                        ingest_logs.info(format!(
                            "{pitcher_name} and {batter_name} are now friends. This isn't stored \
                            anywhere in the database yet, but it's on my todo list.",
                        ));
                        None
                    },
                )
            }
            EventContext::ExpectMissingNowBattingBug => {
                panic!(
                    "ExpectMissingNowBattingBug event context must be resolved before processing \
                    the event.",
                );
            }
            EventContext::ExpectNowBatting => game_event!(
                (previous_event, event),
                [ParsedEventMessageDiscriminants::NowBatting]
                ParsedEventMessage::NowBatting { batter, stats, player_swept_away } => {
                    if let Some(psa) = player_swept_away {
                        // TODO add a table for flooding sweeps
                        ingest_logs.info(format!(
                            "{psa} was swept away. Flooding sweeps are not currently stored. \
                            I'm working on it.",
                        ));
                    } else if self.batter_stats(batter).is_none() {
                        ingest_logs.info(format!(
                            "Batter {batter} is new to this game. Assuming they were swapped in \
                            by an augment.",
                        ));
                    }

                    let team = self.batting_team_mut();
                    if team.advance_to_next_batter {
                        team.batter_count += 1;
                        team.batter_subcount = 0;
                        team.advance_to_next_batter = false;
                    } else if team.has_seen_first_batter {
                        team.batter_subcount += 1;
                    } else {
                        team.batter_count = 0;
                        team.batter_subcount = 0;
                        team.has_seen_first_batter = true;
                    }

                    check_now_batting_stats(&stats, self.batter_stats_mut(batter), ingest_logs);

                    self.state.context = EventContext::ExpectPitch {
                        batter_name: batter,
                        first_pitch_of_plate_appearance: true,
                    };
                    None
                },
                [ParsedEventMessageDiscriminants::MoundVisit]
                ParsedEventMessage::MoundVisit { manager_name, team, mound_visit_type } => {
                    self.check_defending_team_manager_name(*manager_name, ingest_logs);
                    self.process_mound_visit(team, ingest_logs, *mound_visit_type, ContextAfterMoundVisitOutcome::ExpectNowBatting);
                    None
                },
                [ParsedEventMessageDiscriminants::WeatherConsumption]
                ParsedEventMessage::WeatherConsumption(WeatherConsumptionEvents::StartContest { batting_team_player, pitching_team_player, emoji_food }) => {
                    self.state.context = EventContext::ExpectConsumptionContest {
                        context_after: ContextAfterConsumptionContest::ExpectNowBatting,
                        first_game_event_index: game_event_index,
                        batting_team_player: *batting_team_player,
                        pitching_team_player: *pitching_team_player,
                        emoji_food: *emoji_food,
                        updates: Vec::new(),
                    };
                    None
                },
                [ParsedEventMessageDiscriminants::SolarEclipseCountdown]
                ParsedEventMessage::SolarEclipseCountdown { seconds_until_totality: _ } => {
                    ingest_logs.info(
                        "MMOLDB does not currently track eclipses. Leave a Github issue or contact \
                        us in the mmoldb channel of the official MMOLB discord if you have a use \
                        case that you think would benefit from adding eclipse support",
                    );
                    None
                },
                [ParsedEventMessageDiscriminants::JudgmentLaw]
                ParsedEventMessage::JudgmentLaw { law } => {
                    let (banned_fair_ball_type, banned_event_type, banned_hit_base, banned_sacrifice_flies, banned_balls_in_play, tokens_for_runs) = match *law {
                        "FLY BALLS ARE BANNED" => (Some(TaxaFairBallType::FlyBall), None, None, false, false, None),
                        "LINE DRIVES ARE BANNED" => (Some(TaxaFairBallType::LineDrive), None, None, false, false, None),
                        "GROUND BALLS ARE BANNED" => (Some(TaxaFairBallType::GroundBall), None, None, false, false, None),
                        "POPUPS ARE BANNED" => (Some(TaxaFairBallType::Popup), None, None, false, false, None),
                        // Note: I presume this also bans errors on fielders choice
                        "FIELDER'S CHOICE IS BANNED" => (None, Some(TaxaEventType::FieldersChoice), None, false, false, None),
                        "BALLS ARE BANNED" => (None, Some(TaxaEventType::Ball), None, false, false, None),
                        "HIT BY PITCHES ARE BANNED" => (None, Some(TaxaEventType::HitByPitch), None, false, false, None),
                        "FOULS ARE BANNED" => (None, Some(TaxaEventType::FoulBall), None, false, false, None),
                        "FOUL TIPS ARE BANNED" => (None, Some(TaxaEventType::FoulTip), None, false, false, None),
                        "FIELD ERRORS ARE BANNED" => (None, Some(TaxaEventType::FieldingError), None, false, false, None),
                        "FORCE OUTS ARE BANNED" => (None, Some(TaxaEventType::ForceOut), None, false, false, None),
                        "HOME RUNS ARE BANNED" => (None, Some(TaxaEventType::HomeRun), None, false, false, None),
                        "FIELD OUTS ARE BANNED" => (None, Some(TaxaEventType::CaughtOut), None, false, false, None), // TODO I don't know if this is right
                        // Note: I presume this also bans swinging strikeouts
                        "SWINGING STRIKES ARE BANNED" => (None, Some(TaxaEventType::SwingingStrike), None, false, false, None),
                        // Note: I presume this also bans called strikeouts
                        "STRIKES LOOKING ARE BANNED" => (None, Some(TaxaEventType::CalledStrike), None, false, false, None),
                        "DOUBLE PLAYS ARE BANNED" => (None, Some(TaxaEventType::DoublePlay), None, false, false, None),
                        "SINGLES ARE BANNED" => (None, None, Some(1), false, false, None),
                        "DOUBLES ARE BANNED" => (None, None, Some(2), false, false, None),
                        "SACRIFICE FLIES ARE BANNED" => (None, None, Some(2), true, false, None),
                        "BALLS IN PLAY ARE BANNED" => (None, None, Some(2), false, true, None),
                        "EACH RUN EARNS 250 TOKENS FOR THE SCORING TEAM" => (None, None, Some(2), false, true, Some(250)),
                        other => {
                            ingest_logs.error(format!("Unrecognized judgment law \"{other}\""));
                            (None, None, None, false, false, None)
                        }
                    };
                    Some(EventForTable::JudgmentLaw(JudgmentLawForDb {
                        game_event_index,
                        inning: self.state.inning_number as _,
                        top_of_inning: self.state.inning_half.is_top(),
                        banned_fair_ball_type,
                        banned_event_type,
                        banned_hit_base,
                        banned_sacrifice_flies,
                        banned_balls_in_play,
                        tokens_for_runs,
                    }))
                },
            ),
            EventContext::ExpectFairBallOutcome(batter_name, fair_ball) => game_event!(
                (previous_event, event),
                [ParsedEventMessageDiscriminants::CaughtOut]
                ParsedEventMessage::CaughtOut { batter, fair_ball_type, caught_by, advances, scores, sacrifice, perfect, ejection, jetpack } => {
                    self.check_batter(batter_name, batter, ingest_logs);
                    self.check_fair_ball_type(&fair_ball, *fair_ball_type, ingest_logs);
                    self.check_placed_fielder(&fair_ball, caught_by, ingest_logs);

                    self.update_runners(
                        game_event_index,
                        false,
                        RunnerUpdate {
                            scores,
                            advances,
                            ..Default::default()
                        },
                        ingest_logs,
                    );
                    self.add_out();
                    self.finish_pa(batter_name);
                    self.handle_ejection(ejection, ingest_logs);

                    detail_builder
                        .fair_ball(fair_ball, self.defending_team())
                        .ejection(ejection.clone())
                        .described_as_sacrifice(*sacrifice)
                        .is_toasty(*perfect)
                        .fielder_with_possible_jetpack(*caught_by, *jetpack, ingest_logs)?
                        .runner_changes(advances.clone(), scores.clone())
                        .build_some(self, batter_name, ingest_logs, TaxaEventType::CaughtOut)
                },
                [ParsedEventMessageDiscriminants::GroundedOut]
                ParsedEventMessage::GroundedOut { batter, fielders, scores, advances, amazing, ejection, assassinations } => {
                    let assassinations = self.handle_assassinations(game_event_index, assassinations, ingest_logs); // assassinations happen first

                    self.check_batter(batter_name, batter, ingest_logs);
                    self.check_fielder(&fair_ball, fielders, event.discriminant(), ingest_logs);

                    self.update_runners(
                        game_event_index,
                        false,
                        RunnerUpdate {
                            scores,
                            advances,
                            ..Default::default()
                        },
                        ingest_logs,
                    );
                    self.add_out();
                    self.finish_pa(batter_name);
                    self.handle_ejection(ejection, ingest_logs);

                    detail_builder
                        .fair_ball(fair_ball, self.defending_team())
                        .ejection(ejection.clone())
                        .is_toasty(*amazing)
                        .fielders_no_double_trouble(fielders.clone(), ingest_logs)?
                        .runner_changes(advances.clone(), scores.clone())
                        .assassinations(assassinations.clone())
                        .build_some(self, batter_name, ingest_logs, TaxaEventType::GroundedOut)
                },
                [ParsedEventMessageDiscriminants::BatterToBase]
                ParsedEventMessage::BatterToBase { batter, distance, fair_ball_type, fielder, advances, scores, ejection } => {
                    self.check_batter(batter_name, batter, ingest_logs);
                    self.check_fair_ball_type(&fair_ball, *fair_ball_type, ingest_logs);
                    self.check_placed_fielder(&fair_ball, fielder, ingest_logs);

                    self.update_runners(
                        game_event_index,
                        false,
                        RunnerUpdate {
                            scores,
                            advances,
                            runner_added: Some((batter, (*distance).into())),
                            ..Default::default()
                        },
                        ingest_logs,
                    );

                    self.finish_pa(batter_name);
                    self.handle_ejection(ejection, ingest_logs);

                    detail_builder
                        .fair_ball(fair_ball, self.defending_team())
                        .ejection(ejection.clone())
                        .hit_base((*distance).into())
                        .fielder(*fielder, ingest_logs)?
                        .runner_changes(advances.clone(), scores.clone())
                        .add_runner(batter, (*distance).into())
                        .build_some(self, batter_name, ingest_logs, TaxaEventType::Hit)
                },
                [ParsedEventMessageDiscriminants::ReachOnFieldingError]
                ParsedEventMessage::ReachOnFieldingError { batter, fielder, error, scores, advances, ejection } => {
                    self.check_batter(batter_name, batter, ingest_logs);
                    self.check_placed_fielder(&fair_ball, fielder, ingest_logs);

                    self.update_runners(
                        game_event_index,
                        true,
                        RunnerUpdate {
                            scores,
                            advances,
                            runner_added: Some((batter, TaxaBase::First)),
                            ..Default::default()
                        },
                        ingest_logs,
                    );
                    self.add_error();
                    self.finish_pa(batter_name);
                    self.handle_ejection(ejection, ingest_logs);

                    detail_builder
                        .fair_ball(fair_ball, self.defending_team())
                        .ejection(ejection.clone())
                        .fielding_error_type((*error).into())
                        .fielder(*fielder, ingest_logs)?
                        .runner_changes(advances.clone(), scores.clone())
                        .add_runner(batter, TaxaBase::First)
                        .build_some(self, batter_name, ingest_logs, TaxaEventType::FieldingError)
                },
                [ParsedEventMessageDiscriminants::HomeRun]
                ParsedEventMessage::HomeRun { batter, fair_ball_type, destination, scores, grand_slam, ejection } => {
                    self.check_batter(batter_name, batter, ingest_logs);
                    self.check_fair_ball_type(&fair_ball, *fair_ball_type, ingest_logs);
                    self.check_fair_ball_destination(&fair_ball, *destination, ingest_logs);

                    if *grand_slam && scores.len() != 3 {
                        ingest_logs.warn(format!(
                            "Parsed a grand slam, but {} non-batter runners scored (expected 3)",
                            scores.len(),
                        ));
                    } else if !*grand_slam && scores.len() == 3 {
                        ingest_logs.warn("3 non-batter scored but we didn't parse a grand slam");
                    }

                    // This is the one situation where you can have
                    // scores but no advances, because after everyone
                    // scores there's no one left to advance
                    self.update_runners(
                        game_event_index,
                        false,
                        RunnerUpdate {
                            scores,
                            ..Default::default()
                        },
                        ingest_logs,
                    );
                    // Also the only situation where you have a score
                    // without an existing runner
                    self.add_runs_to_batting_team(1, ingest_logs);
                    self.finish_pa(batter_name);
                    self.handle_ejection(ejection, ingest_logs);

                    detail_builder
                        .fair_ball(fair_ball, self.defending_team())
                        .ejection(ejection.clone())
                        .hit_base(TaxaBase::Home)
                        .runner_changes(Vec::new(), scores.clone())
                        .set_batter_scores()
                        .build_some(self, batter_name, ingest_logs, TaxaEventType::HomeRun)
                },
                [ParsedEventMessageDiscriminants::DoublePlayCaught]
                ParsedEventMessage::DoublePlayCaught { batter, advances, scores, out_two, fair_ball_type, fielders, ejection, double_trouble } => {
                    self.check_batter(batter_name, batter, ingest_logs);
                    self.check_fair_ball_type(&fair_ball, *fair_ball_type, ingest_logs);
                    self.check_fielder(&fair_ball, fielders, event.discriminant(), ingest_logs);

                    self.update_runners(
                        game_event_index,
                        false,
                        RunnerUpdate {
                            scores,
                            advances,
                            runners_out: &[*out_two],
                            ..Default::default()
                        },
                        ingest_logs,
                    );
                    self.add_out(); // This is the out for the batter
                    self.finish_pa(batter_name);  // Must be after all outs are added
                    self.handle_ejection(ejection, ingest_logs);

                    let fielders_with_double_trouble = Self::fielders_with_double_trouble(fielders, double_trouble.as_ref(), ingest_logs);

                    detail_builder
                        .fair_ball(fair_ball, self.defending_team())
                        .ejection(ejection.clone())
                        .runner_changes(advances.clone(), scores.clone())
                        .add_out(*out_two)
                        .fielders(fielders_with_double_trouble, ingest_logs)?
                        .build_some(self, batter_name, ingest_logs, TaxaEventType::DoublePlay)
                },
                [ParsedEventMessageDiscriminants::DoublePlayGrounded]
                ParsedEventMessage::DoublePlayGrounded { batter, advances, scores, out_one, out_two, fielders, sacrifice, ejection, double_trouble } => {
                    self.check_batter(batter_name, batter, ingest_logs);
                    self.check_fielder(&fair_ball, fielders, event.discriminant(), ingest_logs);

                    self.update_runners(
                        game_event_index,
                        false,
                        RunnerUpdate {
                            scores,
                            advances,
                            runners_out: &[*out_one, *out_two],
                            runners_out_may_include_batter: Some(batter),
                            runner_advances_may_include_batter: Some(batter),
                            ..Default::default()
                        },
                        ingest_logs,
                    );
                    self.finish_pa(batter_name);
                    self.handle_ejection(ejection, ingest_logs);

                    let fielders_with_double_trouble = Self::fielders_with_double_trouble(fielders, double_trouble.as_ref(), ingest_logs);

                    detail_builder
                        .fair_ball(fair_ball, self.defending_team())
                        .ejection(ejection.clone())
                        .described_as_sacrifice(*sacrifice)
                        .runner_changes(advances.clone(), scores.clone())
                        .add_out(*out_one)
                        .add_out(*out_two)
                        .fielders(fielders_with_double_trouble, ingest_logs)?
                        .build_some(self, batter_name, ingest_logs, TaxaEventType::DoublePlay)
                },
                [ParsedEventMessageDiscriminants::ForceOut]
                ParsedEventMessage::ForceOut { batter, out, fielders, scores, advances, fair_ball_type, ejection } => {
                    self.check_batter(batter_name, batter, ingest_logs);
                    self.check_fair_ball_type(&fair_ball, *fair_ball_type, ingest_logs);
                    self.check_fielder(&fair_ball, fielders, event.discriminant(), ingest_logs);

                    self.update_runners(
                        game_event_index,
                        false,
                        RunnerUpdate {
                            scores,
                            advances,
                            runners_out: &[*out],
                            runner_added: Some((batter, TaxaBase::First)),
                            runner_added_forces_advances: true,
                            runner_advances_may_include_batter: Some(batter),
                            ..Default::default()
                        },
                        ingest_logs,
                    );
                    self.finish_pa(batter_name);
                    self.handle_ejection(ejection, ingest_logs);

                    let detail_builder = detail_builder
                        .fair_ball(fair_ball, self.defending_team())
                        .ejection(ejection.clone())
                        .runner_changes(advances.clone(), scores.clone())
                        .add_out(*out);

                    // The batter-runner making it to base will be listed in `advances` if
                    // any other runner advanced without getting out or scoring. That's a
                    // complicated condition to check, so instead we just check if there's
                    // already an advance to first (which should always be the batter)
                    let detail_builder = if advances.iter().any(|a| a.base == Base::First) {
                        detail_builder
                    } else {
                        detail_builder.add_runner(batter, TaxaBase::First)
                    };
                    self.handle_ejection(ejection, ingest_logs);

                    detail_builder
                        .fielders_no_double_trouble(fielders.clone(), ingest_logs)?
                        .build_some(self, batter_name, ingest_logs, TaxaEventType::ForceOut)
                },
                [ParsedEventMessageDiscriminants::ReachOnFieldersChoice]
                ParsedEventMessage::ReachOnFieldersChoice { batter, fielders, result, scores, advances, ejection } => {
                    self.check_batter(batter_name, batter, ingest_logs);
                    self.check_fielder(&fair_ball, fielders, event.discriminant(), ingest_logs);

                    match result {
                        FieldingAttempt::NoOut => {
                            self.update_runners(
                                game_event_index,
                                false,
                                RunnerUpdate {
                                    scores,
                                    advances,
                                    runner_added: Some((batter, TaxaBase::First)),
                                    runner_added_forces_advances: true,
                                    ..Default::default()
                                },
                                ingest_logs,
                            );

                            self.finish_pa(batter_name);
                            self.handle_ejection(ejection, ingest_logs);

                            detail_builder
                                .fair_ball(fair_ball, self.defending_team())
                                .ejection(ejection.clone())
                                .runner_changes(advances.clone(), scores.clone())
                                .add_runner(batter, TaxaBase::First)
                                .fielders_no_double_trouble(fielders.clone(), ingest_logs)?
                                .build_some(self, batter_name, ingest_logs, TaxaEventType::FieldersChoice)
                        }
                        FieldingAttempt::Out { out } => {
                            self.update_runners(
                                game_event_index,
                                false,
                                RunnerUpdate {
                                    scores,
                                    advances,
                                    runners_out: &[*out],
                                    runner_added: Some((batter, TaxaBase::First)),
                                    runner_added_forces_advances: true,
                                    ..Default::default()
                                },
                                ingest_logs,
                            );

                            self.finish_pa(batter_name);
                            self.handle_ejection(ejection, ingest_logs);

                            detail_builder
                                .fair_ball(fair_ball, self.defending_team())
                                .ejection(ejection.clone())
                                .runner_changes(advances.clone(), scores.clone())
                                .add_runner(batter, TaxaBase::First)
                                .add_out(*out)
                                .fielders_no_double_trouble(fielders.clone(), ingest_logs)?
                                .build_some(self, batter_name, ingest_logs, TaxaEventType::FieldersChoice)
                        }
                        FieldingAttempt::Error { fielder, error } => {
                            self.check_named_fielder(&fair_ball, fielder, ingest_logs);
                            self.update_runners(
                                game_event_index,
                                true,
                                RunnerUpdate {
                                    scores,
                                    advances,
                                    runner_added: Some((batter, TaxaBase::First)),
                                    runner_added_forces_advances: true,
                                    ..Default::default()
                                },
                                ingest_logs,
                            );

                            self.add_error();
                            self.finish_pa(batter_name);

                            if let Some((listed_fielder,)) = fielders.iter().collect_tuple() {
                                if listed_fielder.name != *fielder {
                                    ingest_logs.warn(format!("Fielder who made the error ({}) is not the one listed as fielding the ball ({})", fielder, listed_fielder.name));
                                }
                            } else {
                                ingest_logs.warn("Expected exactly one listed fielder in a fielder's choice with an error");
                            }
                            self.handle_ejection(ejection, ingest_logs);

                            detail_builder
                                .fair_ball(fair_ball, self.defending_team())
                                .ejection(ejection.clone())
                                .runner_changes(advances.clone(), scores.clone())
                                .add_runner(batter, TaxaBase::First)
                                .fielders_no_double_trouble(fielders.clone(), ingest_logs)?
                                .fielding_error_type((*error).into())
                                .build_some(self, batter_name, ingest_logs, TaxaEventType::ErrorOnFieldersChoice)
                        }
                    }
                },
                // TODO see if there's a way to make the error message say which bug(s) we
                //   were looking for
                [ParsedEventMessageDiscriminants::KnownBug]
                ParsedEventMessage::KnownBug { bug: KnownBug::FirstBasemanChoosesAGhost { batter, first_baseman } } => {
                    self.check_batter(batter_name, batter, ingest_logs);
                    self.check_named_fielder(&fair_ball, first_baseman, ingest_logs);
                    ingest_logs.debug("Known bug: FirstBasemanChoosesAGhost");

                    // This is a Weird Event:tm: that puts the batter on first and
                    // adds an out, even though no runner actually got out. It's only
                    // been observed with no runners on base.
                    if !self.state.runners_on.is_empty() {
                        ingest_logs.warn(format!(
                            "Observed FirstBasemanChoosesAGhost bug with runners {:?}. \
                            This bug is only expected when there are no runners.",
                            self.state.runners_on,
                        ));
                    }

                    self.add_outs(1);
                    self.state.runners_on.push_back(RunnerOn {
                        runner_name: batter,
                        base: TaxaBase::First,
                        source_event_index: Some(game_event_index as i32),
                        is_earned: self.state.runner_on_this_event_is_earned(false),
                    });
                    self.finish_pa(batter_name);

                    let fielders = vec![PlacedPlayer {
                        name: *first_baseman,
                        place: Place::FirstBaseman,
                    }];

                    detail_builder
                        .fair_ball(fair_ball, self.defending_team())
                        .add_runner(batter, TaxaBase::First)
                        .fielders_no_double_trouble(fielders, ingest_logs)?
                        .build_some(self, batter_name, ingest_logs, TaxaEventType::FieldersChoice)
                },
            ),
            EventContext::ExpectFallingStarOutcome {
                falling_star_hit_player,
                batter_name,
                first_pitch_of_plate_appearance,
            } => game_event!(
                (previous_event, event),
                [ParsedEventMessageDiscriminants::FallingStarOutcome]
                ParsedEventMessage::FallingStarOutcome { deflection, player_name, outcome } => {
                    // Deflected retirements were bugged at first. (Note we
                    // only know it was a deflection because Danny said so. The
                    // event message doesn't say who it was deflected off so we
                    // can't fill it in.)
                    let (player_name, outcome) = if self.game_id == "68741e50f86033e4ba111a3f" && falling_star_hit_player == "Mia Parks" {
                        ingest_logs.info(
                            "Manually corrected a bugged retirement. This event should have said \
                            that Mia Parks Retired and was replaced by Louise Galvan"
                        );
                        ("Mia Parks", FallingStarOutcome::Retired(Some("Louise Galvan")))
                    } else {
                        (*player_name, *outcome)
                    };

                    if let Some(player_name) = deflection {
                        if *player_name != falling_star_hit_player {
                            ingest_logs.warn(format!(
                                "Expected a falling star to be deflected off {}, but it was \
                                deflected off {}",
                                falling_star_hit_player,
                                player_name,
                            ));
                        }
                    } else {
                        if player_name != falling_star_hit_player {
                            ingest_logs.warn(format!(
                                "Expected a falling star to hit {}, but it hit {}",
                                falling_star_hit_player,
                                player_name,
                            ));
                        }
                    }

                    self.state.context = EventContext::ExpectPitch {
                        batter_name: self.batter_after_retirement(batter_name, player_name, outcome, ingest_logs),
                        first_pitch_of_plate_appearance,
                    };

                    None
                },
            ),
            EventContext::ExpectWitherOutcome {
                struggle,
                attempt_game_event_index,
                mut context_after,
            } => game_event!(
                (previous_event, event),
                [ParsedEventMessageDiscriminants::WeatherWither]
                ParsedEventMessage::WeatherWither { team_emoji, player, corrupted, contained } => {
                    if *team_emoji != struggle.team_emoji {
                        ingest_logs.warn(format!(
                            "Wither outcome had a different team emoji to the wither struggle. \
                            Outcome had {}, struggle had {}",
                            team_emoji,
                            struggle.team_emoji,
                        ));
                    }

                    if *player != struggle.target {
                        ingest_logs.warn(format!(
                            "Wither outcome had a different target to the wither struggle. \
                            Outcome had {}, struggle had {}",
                            player,
                            struggle.target,
                        ));
                    }

                    let (contain_attempted, contain_replacement_player_name) = match contained {
                        ContainResult::NoContain => (false, None),
                        ContainResult::SuccessfulContain { replacement_player_name, contained_player_name } => {
                            if let Some(source_name) = struggle.source_name {
                                if source_name != *contained_player_name {
                                    ingest_logs.warn(format!(
                                        "Contained player did not match the corruption spreader. \
                                        Contained {}, spreader was {}",
                                        contained_player_name,
                                        source_name,
                                    ));
                                }
                            }

                            if self.game_id == "6929ab2158ef3a953b52adbd" && game_event_index == 439 {
                                ingest_logs.info(
                                    "This is the infamous (to me) Biffle Orozco Contain Event. You \
                                    can see more details at https://discord.com/channels/1136709081319604324/1455990437629137007, \
                                    but the gist is that Biffle Orozco was on the batter's bench \
                                    but the Position in their player data was a pitching position. \
                                    So Biffle was selected to replace a contained batter, but \
                                    ended up replacing the pitcher instead. And somehow, this \
                                    resulted in the batter being advanced to the next batter in \
                                    line, Jared Butterfield.

                                    To handle this, MMOLDB is going to: (1) set the current \
                                    batting team's pitcher to Biffle Orozco, (2) set the batting \
                                    team's defender in the pitching spot to Biffle Orozco, (3) set \
                                    the active batter to Jared Butterfield. We do not increase \
                                    batter_count, since this is not a new PA."
                                );

                                self.batting_team_mut().active_pitcher.name = "Biffle Orozco";
                                self.batting_team_mut().fielder_locations.insert(TaxaFielderLocation::Pitcher, "Biffle Orozco");
                                // We don't track lineup order, instead relying on the Now Batting
                                // event to determine which player comes up to bat, so we can just
                                // set the current batter's name and be done with it.
                                // This is the awkwardly long way to set the current batter's name.
                                match &mut context_after {
                                    ContextAfterWitherOutcome::ExpectPitch { batter_name, .. } => {
                                        *batter_name = "Jared Butterfield";
                                    },
                                    other => {
                                        ingest_logs.error(format!(
                                            "In the hard-coded Biffle Orozco Contain Event, we \
                                            must be in ContextAfterWitherOutcome::ExpectPitch, but \
                                            instead we were in state {other:?}."
                                        ));
                                    }
                                };
                            } else {
                                // I'm just not going to worry about cases when the source and target have
                                // the exact same name. Hopefully that doesn't come back to bite me later.
                                if *contained_player_name == self.defending_team().active_pitcher.name {
                                    ingest_logs.info(format!(
                                        "Contained player name {} matches the active pitcher name. \
                                        Assuming the active pitcher was replaced by {}",
                                        contained_player_name,
                                        replacement_player_name,
                                    ));

                                    // No need to update the slot because contain assigns the outgoing
                                    // player's slot to the incoming player
                                    self.defending_team_mut().active_pitcher.name = replacement_player_name;
                                }

                                // Note that a fielder can get replaced even when the pitcher gets replaced
                                // because a fielder can be pitching and fielding at the same time
                                for (_, prev_fielder_name) in &mut self.defending_team_mut().fielder_locations {
                                    if *prev_fielder_name == *contained_player_name {
                                        ingest_logs.info(format!(
                                            "Contained player name {} matches defending team fielder. \
                                            Assuming this fielder was replaced by {}",
                                            contained_player_name,
                                            replacement_player_name,
                                        ));

                                        *prev_fielder_name = replacement_player_name;
                                    }
                                }

                                for (_, prev_fielder_name) in &mut self.batting_team_mut().fielder_locations {
                                    if *prev_fielder_name == *contained_player_name {
                                        ingest_logs.info(format!(
                                            "Contained player name {} matches batting team fielder. \
                                            Assuming this fielder was replaced by {}",
                                            contained_player_name,
                                            replacement_player_name,
                                        ));

                                        *prev_fielder_name = replacement_player_name;
                                    }
                                }

                                match &mut context_after {
                                    ContextAfterWitherOutcome::ExpectNowBatting => {}
                                    ContextAfterWitherOutcome::ExpectInningEnd => {}
                                    ContextAfterWitherOutcome::ExpectGameEnd => {}
                                    ContextAfterWitherOutcome::ExpectPitch { batter_name, .. } => {
                                        if *batter_name == *contained_player_name {
                                            ingest_logs.info(format!(
                                                "Contained player name {} matches the active batter name. \
                                                Assuming the active batter was replaced by {}",
                                                contained_player_name,
                                                replacement_player_name,
                                            ));

                                            *batter_name = replacement_player_name;
                                        }
                                    },
                                };
                            }
                            (true, Some(*replacement_player_name))
                        }
                        ContainResult::FailedContain { target_player_name } => {
                            if let Some(source_name) = struggle.source_name {
                                // Names are kinda confusing because the *corruption* source is
                                // also the *contain* target
                                if source_name != *target_player_name {
                                    ingest_logs.warn(format!(
                                        "Contain target did not match the corruption spreader. \
                                        Contain was attempted on {}, spreader was {}",
                                        target_player_name,
                                        source_name,
                                    ));
                                }
                            }

                            (true, None)
                        }
                    };

                    self.state.context = context_after.to_event_context();

                    Some(EventForTable::WitherOutcome(WitherOutcome {
                        attempt_game_event_index: attempt_game_event_index as i32,
                        outcome_game_event_index: game_event_index as i32,
                        team_emoji: struggle.team_emoji,
                        player_slot: struggle.target.place.into(),
                        player_name: struggle.target.name,
                        source_player_name: struggle.source_name,
                        corrupted: match corrupted {
                            WitherResult::Resisted |
                            WitherResult::ResistedEffloresced |
                            WitherResult::ResistedImmune => false,
                            WitherResult::Corrupted => true,
                        },
                        contain_attempted,
                        contain_replacement_player_name,
                    }))
                }
            ),
            EventContext::ExpectInningEnd => game_event!(
                (previous_event, event),
                [ParsedEventMessageDiscriminants::InningEnd]
                ParsedEventMessage::InningEnd { number, side } => {
                    if *number != self.state.inning_number {
                        ingest_logs.warn(format!(
                            "Unexpected inning number: expected {}, but saw {number}",
                            self.state.inning_number,
                        ));
                    }

                    if *side != self.state.inning_half {
                        ingest_logs.warn(format!(
                            "Unexpected inning side: expected {:?}, but saw {side:?}",
                            self.state.inning_half,
                        ));
                    }

                    // These get cleared at the end of a PA, but the PA doesn't end for an inning-
                    // ending caught stealing
                    self.state.count_balls = 0;
                    self.state.count_strikes = 0;

                    self.state.runners_on.clear();

                    let game_finished = if *number < 9 {
                        // Game never ends if inning number is less than 9
                        ingest_logs.info(format!(
                            "Game didn't end after the {side:#?} of the {number} because it was \
                            before the 9th inning",
                        ));
                        false
                    } else if *side == TopBottom::Top && self.state.home_score > self.state.away_score {
                        // Game ends after the top of the inning if it's 9 or later and the home
                        // team is winning
                        ingest_logs.info(format!(
                            "Game ended after the top of the {number} because the home team was \
                            winning ({}-{})",
                            self.state.away_score, self.state.home_score,
                        ));
                        true
                    } else if *side == TopBottom::Bottom && self.state.home_score != self.state.away_score {
                        // Game ends after the bottom of the inning if it's 9 or later and it's not
                        // a tie
                        ingest_logs.info(format!(
                            "Game ended after the bottom of the {number} because the score was not \
                            tied ({}-{})",
                            self.state.away_score, self.state.home_score,
                        ));
                        true
                    } else {
                        // Otherwise the game does not end
                        ingest_logs.info(format!(
                            "Game didn't end after the {side:#?} of the {number} \
                            (with score {}-{})",
                            self.state.away_score, self.state.home_score,
                        ));
                        false
                    };

                    if game_finished {
                        self.end_game();
                    } else {
                        self.state.context = EventContext::ExpectInningStart;
                    }
                    None
                },
            ),
            EventContext::ExpectMoundVisitOutcome {
                context_after,
                mound_visit_type,
            } => game_event!(
                (previous_event, event),
                [ParsedEventMessageDiscriminants::PitcherRemains]
                ParsedEventMessage::PitcherRemains { remaining_pitcher } => {
                    ingest_logs.info(format!("Not incrementing pitcher_count on remaining pitcher {remaining_pitcher}"));
                    self.state.context = context_after.to_event_context(self.season, self.day, game_event_index);
                    Some(EventForTable::PitcherChange(PitcherChange {
                        game_event_index,
                        previous_game_event_index: self.last_game_event_index_with_event_detail,
                        source: mound_visit_type.into(),
                        inning: self.state.inning_number,
                        top_of_inning: self.state.inning_half.is_top(),
                        pitcher_count: self.defending_team().pitcher_count,
                        pitcher_name: remaining_pitcher.name,
                        pitcher_slot: remaining_pitcher.place.into(),
                        new_pitcher_name: None,
                        new_pitcher_slot: None,
                    }))
                },
                [ParsedEventMessageDiscriminants::PitcherSwap]
                ParsedEventMessage::PitcherSwap { leaving_pitcher, leaving_pitcher_emoji, arriving_pitcher_name, arriving_pitcher_emoji, arriving_pitcher_place } => {
                    // The pitcher count we report should be before incrementing
                    let pitcher_count = self.defending_team().pitcher_count;
                    ingest_logs.debug(format!("Arriving pitcher {arriving_pitcher_emoji:?} {arriving_pitcher_name} with place {arriving_pitcher_place:?}"));
                    self.defending_team_mut().active_pitcher = BestEffortSlottedPlayer {
                        name: *arriving_pitcher_name,
                        slot: arriving_pitcher_place.map_or(BestEffortSlot::GenericPitcher, Into::into),
                    };
                    self.defending_team_mut().pitcher_count += 1;
                    ingest_logs.info(format!("Incrementing pitcher_count as {leaving_pitcher_emoji:?} {leaving_pitcher} is replaced by {arriving_pitcher_name}."));
                    self.state.context = context_after.to_event_context(self.season, self.day, game_event_index);
                    Some(EventForTable::PitcherChange(PitcherChange {
                        game_event_index,
                        previous_game_event_index: self.last_game_event_index_with_event_detail,
                        source: mound_visit_type.into(),
                        inning: self.state.inning_number,
                        top_of_inning: self.state.inning_half.is_top(),
                        pitcher_count,
                        pitcher_name: leaving_pitcher.name,
                        pitcher_slot: leaving_pitcher.place.into(),
                        new_pitcher_name: Some(arriving_pitcher_name),
                        new_pitcher_slot: arriving_pitcher_place.map(Into::into),
                    }))
                },
            ),
            EventContext::ExpectGameEnd => game_event!(
                (previous_event, event),
                [ParsedEventMessageDiscriminants::GameOver]
                ParsedEventMessage::GameOver { message } => {
                    match message {
                        GameOverMessage::GameOver => {
                            // This only happened in season 0 days 1 and 2
                            if let Day::Day(day) = self.day {  // day
                                if (self.season, day) > (0, 2) {
                                    ingest_logs.warn(
                                        "Old-style <em>Game Over.</em> message appeared after s0d2",
                                    );
                                }
                            } else {
                                ingest_logs.warn(
                                    "Old-style <em>Game Over.</em> message appeared after s0d2",
                                );
                            }
                        }
                        GameOverMessage::QuotedGAMEOVER => {
                            // This has happened since season 0 day 2
                            if let Day::Day(day) = self.day {  // day
                                if (self.season, day) <= (0, 2) {
                                    ingest_logs.warn(
                                        "New-style <em>\"GAME OVER.\"</em> message appeared on or \
                                        before s0d2",
                                    );
                                }
                            }
                        }
                    }

                    // Note: Not setting self.state.game_finished here,
                    // because proper baserunner accounting requires it
                    // be marked as finished before we finish
                    // processing the event that set the context to
                    // ExpectGameEnd
                    self.state.context = EventContext::ExpectFinalScore;
                    None
                },
                [ParsedEventMessageDiscriminants::WeatherConsumption]
                ParsedEventMessage::WeatherConsumption(WeatherConsumptionEvents::StartContest { batting_team_player, pitching_team_player, emoji_food }) => {
                    self.state.context = EventContext::ExpectConsumptionContest {
                        context_after: ContextAfterConsumptionContest::ExpectGameEnd,
                        first_game_event_index: game_event_index,
                        batting_team_player: *batting_team_player,
                        pitching_team_player: *pitching_team_player,
                        emoji_food: *emoji_food,
                        updates: Vec::new(),
                    };
                    None
                },
            ),
            EventContext::ExpectFinalScore => game_event!(
                (previous_event, event),
                [ParsedEventMessageDiscriminants::Recordkeeping]
                ParsedEventMessage::Recordkeeping { winning_score, winning_team, losing_score, losing_team } => {
                    macro_rules! warn_if_mismatch {
                        ($ingest_logs: expr, $winning_or_losing:expr, $comparison_description:expr, $home_or_away:expr, $actual:expr, $expected:expr $(,)?) => {
                            if $actual != $expected {
                                $ingest_logs.warn(format!(
                                    "Expected the {} {} to be {} ({} team) but it was {}",
                                    $winning_or_losing,
                                    $comparison_description,
                                    $expected,
                                    $home_or_away,
                                    $actual,
                                ));
                            }
                        };
                    }

                    if self.state.away_score < self.state.home_score {
                        warn_if_mismatch!(ingest_logs, "winning", "score", "home", *winning_score, self.state.home_score);
                        warn_if_mismatch!(ingest_logs, "winning", "team emoji", "home", winning_team.emoji, self.home.team_emoji);
                        warn_if_mismatch!(ingest_logs, "winning", "team name", "home", winning_team.name, self.home.team_name);

                        warn_if_mismatch!(ingest_logs, "losing", "score", "away", *losing_score, self.state.away_score);
                        warn_if_mismatch!(ingest_logs, "losing", "team emoji", "away", losing_team.emoji, self.away.team_emoji);
                        warn_if_mismatch!(ingest_logs, "losing", "team name", "away", losing_team.name, self.away.team_name);
                        self.home_team_final_score = Some(*winning_score as i32);
                        self.away_team_final_score = Some(*losing_score as i32);
                    } else {
                        warn_if_mismatch!(ingest_logs, "winning", "score", "away", *winning_score, self.state.away_score);
                        warn_if_mismatch!(ingest_logs, "winning", "team emoji", "away", winning_team.emoji, self.away.team_emoji);
                        warn_if_mismatch!(ingest_logs, "winning", "team name", "away", winning_team.name, self.away.team_name);

                        warn_if_mismatch!(ingest_logs, "losing", "score", "home", *losing_score, self.state.home_score);
                        warn_if_mismatch!(ingest_logs, "losing", "team emoji", "home", losing_team.emoji, self.home.team_emoji);
                        warn_if_mismatch!(ingest_logs, "losing", "team name", "home", losing_team.name, self.home.team_name);
                        self.home_team_final_score = Some(*losing_score as i32);
                        self.away_team_final_score = Some(*winning_score as i32);
                    }

                    self.state.context = EventContext::Finished;
                    None
                },
                [ParsedEventMessageDiscriminants::WeatherDelivery]
                ParsedEventMessage::WeatherDelivery { .. } => {
                    // TODO Don't ignore weather delivery
                    None
                },
                [ParsedEventMessageDiscriminants::WeatherShipment]
                ParsedEventMessage::WeatherShipment { .. } => {
                    // TODO Don't ignore weather shipment
                    None
                },
                [ParsedEventMessageDiscriminants::WeatherSpecialDelivery]
                ParsedEventMessage::WeatherSpecialDelivery { .. } => {
                    // TODO Don't ignore weather shipment
                    None
                },
                [ParsedEventMessageDiscriminants::WeatherProsperity]
                ParsedEventMessage::WeatherProsperity { away_income, home_income } => {
                    // If the home and away teams are indistinguishable, mmolb_parsing may
                    // incorrectly attribute the income.
                    // TODO Use winning and losing team info to fix this
                    // Temporarily, don't fill in the coins info if the teams are
                    // indistinguishable
                    if !(
                        self.away.team_emoji == self.home.team_emoji &&
                        self.away.team_name == self.home.team_name
                    ) {
                        *self.away_team_earned_coins.get_or_insert(0) += *away_income as i32;
                        *self.home_team_earned_coins.get_or_insert(0) += *home_income as i32;
                    } else {
                        ingest_logs.info(format!(
                            "Home team {} {} exactly matches away team {} {}, so we can't record \
                            the prosperity winnings for this game (TODO use final scores to figure \
                            it out).",
                            self.home.team_emoji, self.home.team_name,
                            self.away.team_emoji, self.away.team_name,
                        ));
                    }
                    None
                },
                [ParsedEventMessageDiscriminants::PhotoContest]
                ParsedEventMessage::PhotoContest { losing_player, losing_team, losing_score, losing_tokens, winning_player, winning_team, winning_score, winning_tokens } => {
                    // If the home and away teams are indistinguishable, mmolb_parsing may
                    // incorrectly attribute the income and winner. Unlike prosperity, there's
                    // not any easily accessible information we can use to fix this
                    if !(
                        self.away.team_emoji == self.home.team_emoji &&
                        self.away.team_name == self.home.team_name
                    ) {
                        // Check everything that should match for robustness
                        if losing_team.emoji == self.away.team_emoji &&
                            losing_team.name == self.away.team_name &&
                            winning_team.emoji == self.home.team_emoji &&
                            winning_team.name == self.home.team_name {
                            // Then losing is away and winning is home
                            *self.away_team_earned_coins.get_or_insert(0) += *losing_tokens as i32;
                            *self.home_team_earned_coins.get_or_insert(0) += *winning_tokens as i32;
                            self.away_team_photo_contest_top_scorer = Some(losing_player);
                            self.home_team_photo_contest_top_scorer = Some(winning_player);
                            self.away_team_photo_contest_score = Some(*losing_score as i32);
                            self.home_team_photo_contest_score = Some(*winning_score as i32);
                        } else if winning_team.emoji == self.away.team_emoji &&
                            winning_team.name == self.away.team_name &&
                            losing_team.emoji == self.home.team_emoji &&
                            losing_team.name == self.home.team_name {
                            // Then winning is away and losing is home
                            *self.away_team_earned_coins.get_or_insert(0) += *winning_tokens as i32;
                            *self.home_team_earned_coins.get_or_insert(0) += *losing_tokens as i32;
                            self.away_team_photo_contest_top_scorer = Some(winning_player);
                            self.home_team_photo_contest_top_scorer = Some(losing_player);
                            self.away_team_photo_contest_score = Some(*winning_score as i32);
                            self.home_team_photo_contest_score = Some(*losing_score as i32);
                        } else {
                            ingest_logs.warn(format!(
                                "Couldn't match winning team {} {} and losing team {} {} with home \
                                team {} {} and away team {} {}, so we can't record the photo \
                                contest results for this game.",
                                winning_team.emoji, winning_team.name,
                                losing_team.emoji, losing_team.name,
                                self.home.team_emoji, self.home.team_name,
                                self.away.team_emoji, self.away.team_name,
                            ));
                        }
                    } else {
                        ingest_logs.info(format!(
                            "Home team {} {} exactly matches away team {} {}, so we can't record \
                            the photo contest results for this game.",
                            self.home.team_emoji, self.home.team_name,
                            self.away.team_emoji, self.away.team_name,
                        ));
                    }
                    None
                },
                [ParsedEventMessageDiscriminants::WeatherReflection]
                ParsedEventMessage::WeatherReflection { .. } => {
                    // TODO Don't ignore reflection shatters
                    None
                },
                [ParsedEventMessageDiscriminants::LinealBeltTransfer]
                ParsedEventMessage::LinealBeltTransfer { .. } => {
                    // TODO Don't ignore lineal belt
                    None
                },
                [ParsedEventMessageDiscriminants::WeatherSimulacrum]
                ParsedEventMessage::WeatherSimulacrum { simulacrum_team, real_team, tokens_earnt } => {
                    if simulacrum_team.emoji == real_team.emoji &&
                        simulacrum_team.name == real_team.name {
                        ingest_logs.warn(format!(
                            "Can't tell who got the Simulacrum weather payout because \
                            {simulacrum_team} and {real_team} have the same name and emoji. \
                            Recording it as nobody."
                        ));
                    } else if real_team.emoji == self.home.team_emoji &&
                        real_team.name == self.home.team_name &&
                        simulacrum_team.emoji == self.away.team_emoji &&
                        simulacrum_team.name == self.away.team_name  {
                        if self.home_team_earned_coins.is_some() {
                            ingest_logs.warn(format!(
                                "Somehow the {real_team} earned coins before the end-of-game event \
                                during Simulacrum weather. The coins total will be incorrect.,\
                            "));
                        }
                        self.home_team_earned_coins = Some(*tokens_earnt as i32);
                    } else if real_team.emoji == self.away.team_emoji &&
                        real_team.name == self.away.team_name &&
                        simulacrum_team.emoji == self.home.team_emoji &&
                        simulacrum_team.name == self.home.team_name  {
                        if self.home_team_earned_coins.is_some() {
                            ingest_logs.warn(format!(
                                "Somehow the {real_team} earned coins before the end-of-game event \
                                during Simulacrum weather. The coins total will be incorrect.,\
                            "));
                        }
                        self.home_team_earned_coins = Some(*tokens_earnt as i32);
                    } else {
                        ingest_logs.warn(format!(
                            "Can't tell who got the Simulacrum weather payout because \
                            {simulacrum_team} and {real_team} do not match {} {} and {} {}. \
                            Recording it as nobody.",
                            self.home.team_emoji, self.home.team_name,
                            self.away.team_emoji, self.away.team_name,
                        ));
                    }
                    None
                },
                [ParsedEventMessageDiscriminants::WeatherSimulacrumOffseason]
                ParsedEventMessage::WeatherSimulacrumOffseason => {
                    // Nothing to do for this event type
                    None
                },
                [ParsedEventMessageDiscriminants::WeatherNoisy]
                ParsedEventMessage::WeatherNoisy { ump_team, player_team, tokens_earnt } => {
                    if ump_team.emoji == player_team.emoji &&
                        ump_team.name == player_team.name {
                        ingest_logs.warn(format!(
                            "Can't tell who got the Simulacrum weather payout because \
                            {ump_team} and {player_team} have the same name and emoji. \
                            Recording it as nobody."
                        ));
                    } else if player_team.emoji == self.home.team_emoji &&
                        player_team.name == self.home.team_name &&
                        ump_team.emoji == self.away.team_emoji &&
                        ump_team.name == self.away.team_name  {
                        if self.home_team_earned_coins.is_some() {
                            ingest_logs.warn(format!(
                                "Somehow the {player_team} earned coins before the end-of-game event \
                                during Simulacrum weather. The coins total will be incorrect.,\
                            "));
                        }
                        self.home_team_earned_coins = Some(*tokens_earnt as i32);
                    } else if player_team.emoji == self.away.team_emoji &&
                        player_team.name == self.away.team_name &&
                        ump_team.emoji == self.home.team_emoji &&
                        ump_team.name == self.home.team_name  {
                        if self.home_team_earned_coins.is_some() {
                            ingest_logs.warn(format!(
                                "Somehow the {player_team} earned coins before the end-of-game event \
                                during Simulacrum weather. The coins total will be incorrect.,\
                            "));
                        }
                        self.home_team_earned_coins = Some(*tokens_earnt as i32);
                    } else {
                        ingest_logs.warn(format!(
                            "Can't tell who got the Simulacrum weather payout because \
                            {ump_team} and {player_team} do not match {} {} and {} {}. \
                            Recording it as nobody.",
                            self.home.team_emoji, self.home.team_name,
                            self.away.team_emoji, self.away.team_name,
                        ));
                    }
                    None
                },
                [ParsedEventMessageDiscriminants::SourcedEndGameIncome]
                ParsedEventMessage::SourcedEndGameIncome { to_teams, to_league } => {
                    // tee bee aitch this is only a function so i can early-return from it
                    self.handle_sourced_end_game_income(to_teams, ingest_logs);
                    if to_league.is_some() {
                        ingest_logs.info("MMOLDB doesn't store league income (yet?)")
                    }

                    None
                },
                [ParsedEventMessageDiscriminants::EndGameIncome]
                ParsedEventMessage::EndGameIncome { winning_team, winning_team_income, losing_team, losing_team_income } => {
                    self.handle_end_game_income(winning_team, *winning_team_income, losing_team, *losing_team_income, ingest_logs);
                    None
                },
                [ParsedEventMessageDiscriminants::WeatherProsperityS13]
                ParsedEventMessage::WeatherProsperityS13 { winning_team, winning_team_income, losing_team, losing_team_income } => {
                    self.handle_end_game_income(winning_team, *winning_team_income, losing_team, *losing_team_income, ingest_logs);
                    None
                },
                [ParsedEventMessageDiscriminants::WeatherPollen]
                ParsedEventMessage::WeatherPollen { winning_team: _, winning_team_pollen: _, losing_team: _, losing_team_pollen: _ } => {
                    // As of s15, pollen always equals coins in pollen weather and there's no pollen
                    // otherwise, so I don't feel a pressing need to store it
                    None
                },
                // TODO see if there's a way to make the error message say which bug(s) we
                //   were looking for
                [ParsedEventMessageDiscriminants::KnownBug]
                ParsedEventMessage::KnownBug { bug: KnownBug::NoOneProspers } => {
                    self.away_team_earned_coins.get_or_insert(0);
                    self.home_team_earned_coins.get_or_insert(0);
                    None
                }
            ),
            EventContext::Finished => game_event!((previous_event, event)),
            EventContext::ExpectConsumptionContest {
                first_game_event_index,
                batting_team_player: contest_batting_team_player,
                pitching_team_player: contest_pitching_team_player,
                emoji_food: contest_emoji_food,
                mut updates,
                context_after,
            } => game_event!(
                (previous_event, event),
                [ParsedEventMessageDiscriminants::WeatherConsumption]
                ParsedEventMessage::WeatherConsumption(WeatherConsumptionEvents::Consumes {
                    batting_team_player,
                    batting_team_progress,
                    pitching_team_player,
                    pitching_team_progress,
                    food_emoji,
                    food,
                    batting_team_score,
                    pitching_team_score,
                }) => {
                    if contest_batting_team_player.emoji != batting_team_player.emoji {
                        ingest_logs.warn(format!(
                            "Mismatch in batting team emoji: Contest had {}, event had {}",
                            contest_batting_team_player.emoji,
                            batting_team_player.emoji,
                        ))
                    }
                    if contest_batting_team_player.name != batting_team_player.name {
                        ingest_logs.warn(format!(
                            "Mismatch in batting team player name: Contest had {}, event had {}",
                            contest_batting_team_player.name,
                            batting_team_player.name,
                        ))
                    }
                    if contest_pitching_team_player.emoji != pitching_team_player.emoji {
                        ingest_logs.warn(format!(
                            "Mismatch in defending team emoji: Contest had {}, event had {}",
                            contest_pitching_team_player.emoji,
                            pitching_team_player.emoji,
                        ))
                    }
                    if contest_pitching_team_player.name != pitching_team_player.name {
                        ingest_logs.warn(format!(
                            "Mismatch in defending team player name: Contest had {}, event had {}",
                            contest_pitching_team_player.name,
                            pitching_team_player.name,
                        ))
                    }
                    if let Some(food_emoji) = food_emoji {
                        if contest_emoji_food.food_emoji != *food_emoji {
                            ingest_logs.warn(format!(
                                "Mismatch in food emoji: Contest had {}, event had {}",
                                contest_emoji_food.food_emoji,
                                food_emoji,
                            ))
                        }
                    }
                    if contest_emoji_food.food != *food {
                        ingest_logs.warn(format!(
                            "Mismatch in food: Contest had {}, event had {}",
                            contest_emoji_food.food,
                            food,
                        ))
                    }

                    let batting_team_score_before: u32 = updates.iter()
                        .map(|updates| updates.batting_consumed)
                        .sum();
                    let pitching_team_score_before: u32 = updates.iter()
                        .map(|updates| updates.defending_consumed)
                        .sum();

                    if batting_team_score_before + batting_team_progress != *batting_team_score {
                        ingest_logs.warn(format!(
                            "Batting team score before ({batting_team_score_before}) plus batting \
                            team progress ({batting_team_progress}) did not equal batting team \
                            score after ({batting_team_score})",
                        ));
                    }
                    if pitching_team_score_before + pitching_team_progress != *pitching_team_score {
                        ingest_logs.warn(format!(
                            "Pitching team score before ({pitching_team_score_before}) plus \
                            pitching team progress ({pitching_team_progress}) did not equal \
                            pitching team score after ({pitching_team_score})",
                        ));
                    }

                    updates.push(ConsumptionContestEventForDb {
                        game_event_index,
                        batting_consumed: *batting_team_progress,
                        defending_consumed: *pitching_team_progress,
                    });

                    // The `updates` variable is a clone. We need to write it back to state.context,
                    // which also requires writing the rest of the context.
                    self.state.context = EventContext::ExpectConsumptionContest {
                        context_after,
                        first_game_event_index,
                        batting_team_player: contest_batting_team_player,
                        pitching_team_player: contest_pitching_team_player,
                        emoji_food: contest_emoji_food,
                        updates,
                    };

                    None
                },
                [ParsedEventMessageDiscriminants::WeatherConsumption]
                ParsedEventMessage::WeatherConsumption(WeatherConsumptionEvents::EndContest {
                    winning_score,
                    food_emoji,
                    food,
                    winning_player,
                    winning_team,
                    winning_tokens,
                    winning_prize,
                    losing_team,
                    losing_tokens
                }) => {
                    if let Some(food_emoji) = food_emoji {
                        if contest_emoji_food.food_emoji != *food_emoji {
                            ingest_logs.warn(format!(
                                "Mismatch in food emoji: Contest had {}, event had {}",
                                contest_emoji_food.food_emoji,
                                food_emoji,
                            ))
                        }
                    }
                    if contest_emoji_food.food != *food {
                        ingest_logs.warn(format!(
                            "Mismatch in food: Contest had {}, event had {}",
                            contest_emoji_food.food,
                            food,
                        ))
                    }

                    let batting_team_score: u32 = updates.iter()
                        .map(|updates| updates.batting_consumed)
                        .sum();
                    let pitching_team_score: u32 = updates.iter()
                        .map(|updates| updates.defending_consumed)
                        .sum();

                    let batting_team_matches_winner = *winning_score == batting_team_score &&
                        winning_player.emoji == contest_batting_team_player.emoji &&
                        winning_player.name == contest_batting_team_player.name;

                    let pitching_team_matches_winner = *winning_score == pitching_team_score &&
                        winning_player.emoji == contest_pitching_team_player.emoji &&
                        winning_player.name == contest_pitching_team_player.name;

                    let outcome = if batting_team_matches_winner && pitching_team_matches_winner {
                        ingest_logs.error(format!(
                            "Can't tell which team won the contest. Both the batting team \
                            ({contest_batting_team_player} with {batting_team_score}) and the \
                            pitching team ({contest_pitching_team_player} with \
                            {pitching_team_score}) match the winning player ({winning_player} with \
                            {winning_score})",
                        ));
                        None
                    } else if batting_team_matches_winner {
                        ingest_logs.info("Batting team won the contest");

                        if self.batting_team().team_emoji != winning_team.emoji {
                            ingest_logs.error(format!(
                                "We deduced that the batting team won, but the winning team's \
                                emoji ({}) did not match the current batting team's emoji \
                                emoji ({})",
                                winning_team.emoji,
                                self.batting_team().team_emoji,
                            ));
                        }

                        if self.batting_team().team_name != winning_team.name {
                            ingest_logs.error(format!(
                                "We deduced that the batting team won, but the winning team's \
                                name ({}) did not match the current batting team's name \
                                name ({})",
                                winning_team.name,
                                self.batting_team().team_name,
                            ));
                        }

                        if self.defending_team().team_emoji != losing_team.emoji {
                            ingest_logs.error(format!(
                                "We deduced that the defending team lost, but the losing team's \
                                emoji ({}) did not match the current defending team's emoji \
                                emoji ({})",
                                losing_team.emoji,
                                self.defending_team().team_emoji,
                            ));
                        }

                        if self.defending_team().team_name != losing_team.name {
                            ingest_logs.error(format!(
                                "We deduced that the defending team lost, but the losing team's \
                                name ({}) did not match the current defending team's name \
                                name ({})",
                                losing_team.name,
                                self.defending_team().team_name,
                            ));
                        }
                        Some((*winning_score, winning_tokens, Some(winning_prize), pitching_team_score, losing_tokens, None))
                    } else if pitching_team_matches_winner {
                        ingest_logs.info("Pitching team won the contest");

                        if self.defending_team().team_emoji != winning_team.emoji {
                            ingest_logs.error(format!(
                                "We deduced that the defending team won, but the winning team's \
                                emoji ({}) did not match the current defending team's emoji \
                                emoji ({})",
                                winning_team.emoji,
                                self.defending_team().team_emoji,
                            ));
                        }

                        if self.defending_team().team_name != winning_team.name {
                            ingest_logs.error(format!(
                                "We deduced that the defending team won, but the winning team's \
                                name ({}) did not match the current defending team's name \
                                name ({})",
                                winning_team.name,
                                self.defending_team().team_name,
                            ));
                        }

                        if self.batting_team().team_emoji != losing_team.emoji {
                            ingest_logs.error(format!(
                                "We deduced that the batting team lost, but the losing team's \
                                emoji ({}) did not match the current batting team's emoji \
                                emoji ({})",
                                losing_team.emoji,
                                self.batting_team().team_emoji,
                            ));
                        }

                        if self.batting_team().team_name != losing_team.name {
                            ingest_logs.error(format!(
                                "We deduced that the batting team lost, but the losing team's \
                                name ({}) did not match the current batting team's name \
                                name ({})",
                                losing_team.name,
                                self.batting_team().team_name,
                            ));
                        }
                        Some((batting_team_score, losing_tokens, None, *winning_score, winning_tokens, Some(winning_prize)))
                    } else {
                        ingest_logs.error(format!(
                            "Can't tell which team won the contest. Neither the batting team \
                            ({contest_batting_team_player} with {batting_team_score}) nor the \
                            pitching team ({contest_pitching_team_player} with \
                            {pitching_team_score}) match the winning player ({winning_player} with \
                            {winning_score})",
                        ));
                        None
                    };

                    if self.batting_team().team_emoji != contest_batting_team_player.emoji {
                        ingest_logs.error(format!(
                            "Batting team player's emoji ({}) did not match expected batting team \
                            emoji ({})",
                            contest_batting_team_player.emoji,
                            self.batting_team().team_emoji,
                        ));
                    }

                    if self.defending_team().team_emoji != contest_pitching_team_player.emoji {
                        ingest_logs.error(format!(
                            "Defending team player's emoji ({}) did not match expected defending \
                            team emoji ({})",
                            contest_pitching_team_player.emoji,
                            self.defending_team().team_emoji,
                        ));
                    }

                    self.state.context = context_after.to_event_context();

                    if let Some((batting_team_consumed, batting_tokens, batting_prize, defending_team_consumed, defending_tokens, defending_prize)) = outcome {
                        Some(EventForTable::ConsumptionContest(ConsumptionContestForDb {
                            first_game_event_index,
                            last_game_event_index: game_event_index,
                            food: contest_emoji_food,
                            batting: PerTeamConsumptionContestForDb {
                                player_name: contest_batting_team_player.name,
                                total_consumed: batting_team_consumed,
                                tokens: Some(*batting_tokens),
                                prize: batting_prize.cloned(),
                            },
                            defending: PerTeamConsumptionContestForDb {
                                player_name: contest_pitching_team_player.name,
                                total_consumed: defending_team_consumed,
                                tokens: Some(*defending_tokens),
                                prize: defending_prize.cloned(),
                            },
                            events: updates,
                        }))
                    } else {
                        None
                    }
                },
                [ParsedEventMessageDiscriminants::WeatherConsumption]
                ParsedEventMessage::WeatherConsumption(WeatherConsumptionEvents::EndContestTie {
                    final_score,
                    food_emoji,
                    food,
                    batting_team,
                    batting_team_tokens,
                    batting_team_prize,
                    pitching_team,
                    pitching_team_tokens,
                    pitching_team_prize
                }) => {
                    if let Some(food_emoji) = food_emoji {
                        if contest_emoji_food.food_emoji != *food_emoji {
                            ingest_logs.warn(format!(
                                "Mismatch in food emoji: Contest had {}, event had {}",
                                contest_emoji_food.food_emoji,
                                food_emoji,
                            ))
                        }
                    }
                    if contest_emoji_food.food != *food {
                        ingest_logs.warn(format!(
                            "Mismatch in food: Contest had {}, event had {}",
                            contest_emoji_food.food,
                            food,
                        ))
                    }

                    let batting_team_score: u32 = updates.iter()
                        .map(|updates| updates.batting_consumed)
                        .sum();
                    let pitching_team_score: u32 = updates.iter()
                        .map(|updates| updates.defending_consumed)
                        .sum();

                    if *final_score != batting_team_score {
                        ingest_logs.error(format!(
                            "The end contest message says the final score was a tie at \
                            {final_score}, but we counted {batting_team_score} for the batting \
                            team",
                        ));
                    }

                    if *final_score != pitching_team_score {
                        ingest_logs.error(format!(
                            "The end contest message says the final score was a tie at \
                            {final_score}, but we counted {pitching_team_score} for the defending \
                            team",
                        ));
                    }

                    if self.batting_team().team_emoji != batting_team.emoji {
                        ingest_logs.error(format!(
                            "Named batting team's emoji ({}) did not match the current batting \
                            team's emoji emoji ({})",
                            batting_team.emoji,
                            self.batting_team().team_emoji,
                        ));
                    }

                    if self.batting_team().team_name != batting_team.name {
                        ingest_logs.error(format!(
                            "Named batting team's name ({}) did not match the current batting \
                            team's name name ({})",
                            batting_team.name,
                            self.batting_team().team_name,
                        ));
                    }

                    if self.defending_team().team_emoji != pitching_team.emoji {
                        ingest_logs.error(format!(
                            "Named defending team's emoji ({}) did not match the current defending \
                            team's emoji emoji ({})",
                            pitching_team.emoji,
                            self.defending_team().team_emoji,
                        ));
                    }

                    if self.defending_team().team_name != pitching_team.name {
                        ingest_logs.error(format!(
                            "Named defending team's name ({}) did not match the current defending \
                            team's name name ({})",
                            pitching_team.name,
                            self.defending_team().team_name,
                        ));
                    }

                    if self.batting_team().team_emoji != contest_batting_team_player.emoji {
                        ingest_logs.error(format!(
                            "Batting team player's emoji ({}) did not match expected batting team \
                            emoji ({})",
                            contest_batting_team_player.emoji,
                            self.batting_team().team_emoji,
                        ));
                    }

                    if self.defending_team().team_emoji != contest_pitching_team_player.emoji {
                        ingest_logs.error(format!(
                            "Defending team player's emoji ({}) did not match expected defending \
                            team emoji ({})",
                            contest_pitching_team_player.emoji,
                            self.defending_team().team_emoji,
                        ));
                    }

                    self.state.context = context_after.to_event_context();

                    Some(EventForTable::ConsumptionContest(ConsumptionContestForDb {
                        first_game_event_index,
                        last_game_event_index: game_event_index,
                        food: contest_emoji_food,
                        batting: PerTeamConsumptionContestForDb {
                            player_name: contest_batting_team_player.name,
                            total_consumed: *final_score,
                            tokens: Some(*batting_team_tokens),
                            prize: Some(batting_team_prize.clone()),
                        },
                        defending: PerTeamConsumptionContestForDb {
                            player_name: contest_pitching_team_player.name,
                            total_consumed: *final_score,
                            tokens: Some(*pitching_team_tokens),
                            prize: Some(pitching_team_prize.clone()),
                        },
                        events: updates,
                    }))
                },
                [ParsedEventMessageDiscriminants::WeatherConsumption]
                ParsedEventMessage::WeatherConsumption(WeatherConsumptionEvents::EndContestSimple {
                    winning_score,
                    food_emoji,
                    food,
                    winning_player,
                }) => {
                    if let Some(food_emoji) = food_emoji {
                        if contest_emoji_food.food_emoji != *food_emoji {
                            ingest_logs.warn(format!(
                                "Mismatch in food emoji: Contest had {}, event had {}",
                                contest_emoji_food.food_emoji,
                                food_emoji,
                            ))
                        }
                    }
                    if contest_emoji_food.food != *food {
                        ingest_logs.warn(format!(
                            "Mismatch in food: Contest had {}, event had {}",
                            contest_emoji_food.food,
                            food,
                        ))
                    }

                    let batting_team_score: u32 = updates.iter()
                        .map(|updates| updates.batting_consumed)
                        .sum();
                    let pitching_team_score: u32 = updates.iter()
                        .map(|updates| updates.defending_consumed)
                        .sum();

                    let batting_team_matches_winner = *winning_score == batting_team_score &&
                        winning_player.emoji == contest_batting_team_player.emoji &&
                        winning_player.name == contest_batting_team_player.name;

                    let pitching_team_matches_winner = *winning_score == pitching_team_score &&
                        winning_player.emoji == contest_pitching_team_player.emoji &&
                        winning_player.name == contest_pitching_team_player.name;

                    if batting_team_matches_winner && pitching_team_matches_winner {
                        ingest_logs.warn(format!(
                            "Can't tell which team won the contest. Both the batting team \
                            ({contest_batting_team_player} with {batting_team_score}) and the \
                            pitching team ({contest_pitching_team_player} with \
                            {pitching_team_score}) match the winning player ({winning_player} with \
                            {winning_score})",
                        ));
                    } else if batting_team_matches_winner {
                        ingest_logs.info("Batting team won the contest");
                    } else if pitching_team_matches_winner {
                        ingest_logs.info("Pitching team won the contest");
                    } else {
                        ingest_logs.warn(format!(
                            "Can't tell which team won the contest. Neither the batting team \
                            ({contest_batting_team_player} with {batting_team_score}) nor the \
                            pitching team ({contest_pitching_team_player} with \
                            {pitching_team_score}) match the winning player ({winning_player} with \
                            {winning_score})",
                        ));
                    };

                    if self.batting_team().team_emoji != contest_batting_team_player.emoji {
                        ingest_logs.error(format!(
                            "Batting team player's emoji ({}) did not match expected batting team \
                            emoji ({})",
                            contest_batting_team_player.emoji,
                            self.batting_team().team_emoji,
                        ));
                    }

                    if self.defending_team().team_emoji != contest_pitching_team_player.emoji {
                        ingest_logs.error(format!(
                            "Defending team player's emoji ({}) did not match expected defending \
                            team emoji ({})",
                            contest_pitching_team_player.emoji,
                            self.defending_team().team_emoji,
                        ));
                    }

                    self.state.context = context_after.to_event_context();

                    Some(EventForTable::ConsumptionContest(ConsumptionContestForDb {
                        first_game_event_index,
                        last_game_event_index: game_event_index,
                        food: contest_emoji_food,
                        batting: PerTeamConsumptionContestForDb {
                            player_name: contest_batting_team_player.name,
                            total_consumed: batting_team_score,
                            // This subtype doesn't say how many tokens were won
                            // (it will be described at the end of the game)
                            tokens: None,
                            // This subtype never yields a prize
                            prize: None,
                        },
                        defending: PerTeamConsumptionContestForDb {
                            player_name: contest_pitching_team_player.name,
                            total_consumed: pitching_team_score,
                            // This subtype doesn't say how many tokens were won
                            // (it will be described at the end of the game)
                            tokens: None,
                            // This subtype never yields a prize
                            prize: None,
                        },
                        events: updates,
                    }))
                },
                [ParsedEventMessageDiscriminants::WeatherConsumption]
                ParsedEventMessage::WeatherConsumption(WeatherConsumptionEvents::EndContestSimpleTie {
                    final_score,
                    food_emoji,
                    food,
                }) => {
                    if let Some(food_emoji) = food_emoji {
                        if contest_emoji_food.food_emoji != *food_emoji {
                            ingest_logs.warn(format!(
                                "Mismatch in food emoji: Contest had {}, event had {}",
                                contest_emoji_food.food_emoji,
                                food_emoji,
                            ))
                        }
                    }
                    if contest_emoji_food.food != *food {
                        ingest_logs.warn(format!(
                            "Mismatch in food: Contest had {}, event had {}",
                            contest_emoji_food.food,
                            food,
                        ))
                    }

                    let batting_team_score: u32 = updates.iter()
                        .map(|updates| updates.batting_consumed)
                        .sum();
                    let pitching_team_score: u32 = updates.iter()
                        .map(|updates| updates.defending_consumed)
                        .sum();

                    if *final_score != batting_team_score {
                        ingest_logs.error(format!(
                            "The end contest message says the final score was a tie at \
                            {final_score}, but we counted {batting_team_score} for the batting \
                            team",
                        ));
                    }

                    if *final_score != pitching_team_score {
                        ingest_logs.error(format!(
                            "The end contest message says the final score was a tie at \
                            {final_score}, but we counted {pitching_team_score} for the defending \
                            team",
                        ));
                    }

                    if self.batting_team().team_emoji != contest_batting_team_player.emoji {
                        ingest_logs.error(format!(
                            "Batting team player's emoji ({}) did not match expected batting team \
                            emoji ({})",
                            contest_batting_team_player.emoji,
                            self.batting_team().team_emoji,
                        ));
                    }

                    if self.defending_team().team_emoji != contest_pitching_team_player.emoji {
                        ingest_logs.error(format!(
                            "Defending team player's emoji ({}) did not match expected defending \
                            team emoji ({})",
                            contest_pitching_team_player.emoji,
                            self.defending_team().team_emoji,
                        ));
                    }

                    self.state.context = context_after.to_event_context();

                    Some(EventForTable::ConsumptionContest(ConsumptionContestForDb {
                        first_game_event_index,
                        last_game_event_index: game_event_index,
                        food: contest_emoji_food,
                        batting: PerTeamConsumptionContestForDb {
                            player_name: contest_batting_team_player.name,
                            total_consumed: *final_score,
                            tokens: None,
                            prize: None,
                        },
                        defending: PerTeamConsumptionContestForDb {
                            player_name: contest_pitching_team_player.name,
                            total_consumed: *final_score,
                            tokens: None,
                            prize: None,
                        },
                        events: updates,
                    }))
                },

            ),
        }?;

        self.state.prev_event_type = this_event_discriminant;

        // In season 0 the game didn't clear the bases immediately
        // when the third inning is recorded, but Danny has said it
        // will. That means that for now, baserunner consistency
        // may be wrong after the 3rd out.
        if self.state.outs >= 3 {
            if !self.state.runners_on.is_empty() {
                ingest_logs.error("runners_on must be empty when there are 3 (or more) outs");
            }
        } else if self.state.game_finished {
            if !self.state.runners_on.is_empty() {
                ingest_logs.error("runners_on must be empty when the game is over");
            }
        } else {
            self.check_baserunner_consistency(raw_event, ingest_logs);
        }

        if let Some(EventForTable::EventDetail(e)) = &result {
            self.last_game_event_index_with_event_detail = Some(e.game_event_index);
        }

        Ok(result)
    }

    fn handle_season_3_missing_now_batting_after_mound_visit(
        &mut self,
        raw_event: &'g mmolb_parsing::game::Event,
        ingest_logs: &mut IngestLogs,
    ) -> Result<(), SimEventError> {
        // Handle a Season 3 bug where NowBatting events weren't sent
        // after a mound visit
        if let EventContext::ExpectMissingNowBattingBug = self.state.context {
            match &raw_event.event {
                Ok(mmolb_parsing::enums::EventType::Pitch) => {}
                other => {
                    ingest_logs.error(format!(
                        "Expected a Pitch after bugged season 3 mound visit, but saw {other:?}",
                    ));
                }
            }

            let event_batter = match &raw_event.batter {
                EventBatterVersions::New(batter) => &batter.name,
                EventBatterVersions::Old(batter_name) => batter_name,
            };

            if let MaybePlayer::Player(name) = event_batter {
                ingest_logs.info(format!(
                    "Inferred missing NowBatting event after a mound visit in season 3. \
                    Inferred batter name is {name}",
                ));
                self.state.context = EventContext::ExpectPitch {
                    batter_name: name,
                    first_pitch_of_plate_appearance: true,
                }
            } else {
                Err(
                    SimEventError::UnknownBatterNameAfterSeason3BuggedMoundVisit(
                        event_batter.to_owned(),
                    ),
                )?;
            }
        }
        Ok(())
    }

    fn handle_season_3_duplicate_now_batting(
        &mut self,
        event: &ParsedEventMessage<&'g str>,
        ingest_logs: &mut IngestLogs,
    ) -> Result<(), SimEventError> {
        // Only fix this in the expect-pitch context
        let EventContext::ExpectPitch {
            batter_name,
            first_pitch_of_plate_appearance,
        } = self.state.context
        else {
            return Ok(());
        };

        // Only fix this if we're still expecting the first pitch of the PA
        if !first_pitch_of_plate_appearance {
            return Ok(());
        }

        // Only fix this if the incoming event is a NowBatting
        let ParsedEventMessage::NowBatting { batter, .. } = event else {
            return Ok(());
        };

        // Warn if this happens on a different day
        if !(self.season == 3 && self.day == Day::Day(5)) {
            ingest_logs.warn("Saw a duplicate NowBatting event outside the expected day (s3d5)");
        }

        if *batter == batter_name {
            ingest_logs.info(format!("Ignoring duplicate NowBatting for {batter}"));

            // Reset the context to expecting the NowBatting event again.
            self.state.context = EventContext::ExpectNowBatting;
        } else {
            ingest_logs.error(format!(
                "Duplicate NowBatting did not match: Expected {batter_name} but saw {batter}",
            ));
        }

        Ok(())
    }

    fn batter_after_retirement(
        &self,
        batter_name: &'g str,
        hit_player_name: &str,
        outcome: FallingStarOutcome<&'g str>,
        ingest_logs: &mut IngestLogs,
    ) -> &'g str {
        // First: If the hit player doesn't match the batter name, it can't
        // be a batter replacement
        if batter_name != hit_player_name {
            return batter_name;
        }

        // Next: If it's not a Retired outcome, it can't be a batter
        // replacement
        let FallingStarOutcome::Retired(replacement_name) = outcome else {
            return batter_name;
        };

        // If we don't know the replacement's name, our only option is to
        // proceed as if the batter wasn't replaced, even if they were
        let Some(replacement_name) = replacement_name else {
            if self.game_id == "686ee660e52e01aa1b9eb7ca" && batter_name == "Vicki Nagai" {
                ingest_logs.info("Hard-coded player replacement: Norma Muñoz for Vicki Nagai");
                return "Norma Muñoz";
            } else if self.game_id == "686ee660e52e01aa1b9eb7ca" && batter_name == "Lena Vitale" {
                ingest_logs.info("Hard-coded player replacement: Ido Barrington for Lena Vitale");
                return "Ido Barrington";
            } else {
                ingest_logs.error(format!(
                    "MMOLB did not name {batter_name}'s replacement. This event requires manual \
                    correction. In the meantime, we'll act as if {batter_name} was not replaced."
                ));
                return batter_name;
            };
        };

        // Then, if we've gotten this far, we have to assume this is a
        // batter replacement.
        ingest_logs.info(format!(
            "Replacing stored batter {batter_name} with replacement player {replacement_name}.

            Note: MMOLB currently cannot detect cases when a different player with the same name \
            as the active batter is replaced. If you find an example of this, please let us know \
            so we can handle it manually.",
        ));

        replacement_name
    }
}

fn format_lineup(lineup: &[PlacedPlayer<impl AsRef<str>>]) -> String {
    let mut s = String::new();
    for player in lineup {
        write!(
            s,
            "\n    - name: \"{}\", place: \"{}\"",
            player.name.as_ref(),
            player.place
        )
        .unwrap();
    }
    s
}

// This can be disabled once the to-do is addressed
#[allow(unreachable_code, unused_variables)]
fn check_now_batting_stats(
    stats: &NowBattingStats,
    batter_stats: &BatterStats,
    ingest_logs: &mut IngestLogs,
) {
    return; // TODO Finish implementing this

    match stats {
        NowBattingStats::FirstPA => {
            if !batter_stats.is_empty() {
                ingest_logs.warn(
                    "In NowBatting, expected this batter to have no stats in the current game",
                );
            }
        }
        NowBattingStats::Stats(stats) => {
            let mut their_stats = stats.iter();

            match their_stats.next() {
                None => {
                    ingest_logs.warn("This NowBatting event had stats, but the vec was empty");
                }
                Some(BatterStat::HitsForAtBats { hits, at_bats }) => {
                    if *hits != batter_stats.hits {
                        ingest_logs.warn(format!(
                            "NowBatting said player has {hits} hits, but our records say {}",
                            batter_stats.hits
                        ));
                    }
                    if *at_bats != batter_stats.at_bats {
                        ingest_logs.warn(format!(
                            "NowBatting said player has {at_bats} at bats, but our records say {}",
                            batter_stats.at_bats
                        ));
                    }
                }
                Some(other) => {
                    ingest_logs.warn(format!(
                        "First item in stats was not HitsForAtBats {:?}",
                        other
                    ));
                }
            }

            let our_stats = batter_stats.stats.iter();

            for zipped in their_stats.zip_longest(our_stats) {
                match zipped {
                    EitherOrBoth::Left(theirs) => {
                        ingest_logs.warn(format!(
                            "NowBatting event had unexpected stat entry {:?}",
                            theirs
                        ));
                    }
                    EitherOrBoth::Right(ours) => {
                        ingest_logs
                            .warn(format!("NowBatting missing expected stat entry {:?}", ours));
                    }
                    EitherOrBoth::Both(theirs, ours) => {
                        todo!("Compare {:?} to {:?}", theirs, ours)
                    }
                }
            }
        }
        NowBattingStats::NoStats => {
            todo!("What does this mean?")
        }
    }
}
