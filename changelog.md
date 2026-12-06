Changelog
=========

Huge thanks to Astrid for Chron, without which none of this would be possible.

Another huge thanks to WoofyJack for `mmolb_parsing`, without which MMOLDB 
updates would be much slower. 

Contributors: WoofyJack, Ifhbiff, Centritide, Tuesday.

2026-12-06
----------
- Restores some historical feed events that were lost in the migration to the
  new MMOLB feed API (these are events that were overwritten due to MMOLB bugs,
  but we archived them before they disappeared). MMOLB's IDs for these events 
  were never available. In MMOLDB they are given synthetic event IDs formed by 
  concatenating the subject type, subject id, and timestamp. Event IDs 
  themselves are fairly new, so this is unlikely to affect users.
- Greatly speeds up the loading of the Status page.
- Adds visualization for feed event errors. Most feed event errors do not 
  affect data quality.
- Supports Solar Eclipse weather and related feed events.

2026-11-23
----------
- Adds `data.ballpark_config_versions` holding team ballpark configurations. 
  See docs for details. In particular, note that not all active teams in 
  Season 17 have an entry in this table -- teams who have not modified their
  ballpark do not have an entry.
- Retires the old Health page on the MMOLDB website, which never did anything
  useful anyway.
- Adds a new Lists page with a bunch of lists of things, from balk reasons to
  weathers to player first and last names.

2026-11-20
----------
- Adds the modification effects for the new Season 17 modifications (thanks 
  Tuesday!)
- Adds support for the concept of league-specific modification effects, and 
  specifically for the Lesser Old family of modifications
  - Adds `league` to `data.modification_effects`
  - Adds another parameter to the `data.modified_attribute_total` helper to 
    specify which league type you're asking about. If unspecified or `null`,
    you get the old behavior (excluding all league-specific modifications).
    Search the docs for `modified_attribute_total` for details.

2026-11-13
----------
- Reduces data.player_versions_extended's refresh rate. It now refreshes once
  every 3 hours. All other tables continue to refresh at the standard 30 minute
  interval. This should fix the periodic out-of-disk-space issues. 

2026-09-10
----------
- Supports Super 16 games and their new season_status
  - Technically, this update isn't what fixed Super 16 game ingest, but it 
    comes contemporaneously with the freecashews update that did
- Fixes parsing of "and Joe" and similar names in Party events (thanks 
  woofyjack!)
- Adds one last (hopefully) silent assassination to the hard-coded list

2026-08-28
----------
- Added `planned_level` and `play_level` to `data.player_versions`, 
  representing different definitions of player level to the existing `level`. 
  This value is only available for player versions after 2026-04-04 
  06:01:17.614712Z. See docs for details.
- Added `friends` to `data.player_versions`, recording player friends. See docs
  for details. 
- Worked around a rare bug that could cause games to be missed. Games that were
  previously missed due to this bug are now added.
  - Note: This bug can also affect players versions and team versions too. The 
    fix only affects games, so player and team versions may still be missing.
- Added `data.time_versions` with a best-effort gameday to real time mapping. 
  See documentation for details.
- Support fielders choices that are neither an error nor an out. These events 
  are still `event_type` `FieldersChoice`, which means that a `FieldersChoice` 
  is not always an out. Examine `outs_before` and `outs_after` to determine 
  whether a fielders choice caused an out, or check if there is a baserunner in 
  `data.event_base_runners` with `is_out = true`.

2026-08-10
----------
- Adds custom handling for [one bugged game][biffle-orozco-game] in Season 8. 
  With that, we are finally back to zero errors or warnings.

[biffle-orozco-game]: https://mmoldb.beiju.me/game/6929ab2158ef3a953b52adbd#event-439

2026-08-09
----------
- Overhauls feed event processing to reduce the burden on MMOLB's servers. 
  The biggest change is that feed events are now identified by an ID, rather 
  than a (team/player, index) pair. The specific side effects are:
  - All inferred and reverted recompositions have been (hopefully temporarily) 
    removed from `data.player_recompositons`. The latest inferred or reverted 
    recomposition was over one year ago, so don't worry about this if you only 
    use recent data (or if you don't use `data.player_recompositions`).
  - `data.feed_event_versions` is replaced with `data.feed_events`, and
    `data.feed_events_processed` is updated to now match `data.feed_events`.
    These tables are all for MMOLDB internal use and unlikely to be useful to
    MMOLDB users.
  - All tables that used to have a `feed_event_index` column (those which were
    derived from feed events) now have a `feed_event_id` column instead. This
    column is mainly for bookkeeping and unlikely to be useful to MMOLDB users.
- Now supports Season 15.
  - `data.games` has a new column, `pollen_count`, which has the pollen count 
    at the start of the game, if the game is in pollen weather. There is a new 
    taxa table, `taxa.pollen_count`, to represent the pollen count levels.
- Adds `player_name` to `data.player_attribute_augments` and 
  `data.player_paradigm_shifts`. This can help resolve race conditions between
  feed-event-derived and player-version-derived data.

2026-07-24
----------
- Now supports assassinations on strikeouts and walks.
- Fixes pitchers who get replaced and swept at the same inning start. MMOLDB 
  now faithfully reproduces MMOLB's bug.
- Fills in Assassinations that were missing from game logs. Thanks Centritide 
  for the help!
- Fixes player version deserialization errors.
- Fixes many feed event deserialization errors.
- Adds support for Luck augments, which needed special handling for reasons.
- Team ingest should hopefully go faster now.

2026-07-06
----------
- Adds support for most s13 mechanics. Silent assassinations (those without 
  any entry in the game log) are not supported yet. Flooding sweeps involving
  a pitcher who is replaced mid-inning are bugged in MMOLB and this bug is not
  yet handled in MMOLDB.
- Adds `is_surprise_strike` to `data.events` and updates the 
  `data.strikes_after` utility function to count surprise strikes. See docs for
  details.
- Adds `assassinated_by` and `assassinated_on_fair_ball` to 
  `data.event_baserunners`. See docs for details. Silent assassinations are not
  yet supported.
- Adds `was_double_trouble` to `data.event_fielders`. See docs for details.
- Adds `used_jetpack` to `data.event_fielders`. See docs for details.

2026-06-21
----------
- Fixes event_baserunners in double plays where the batter gets out while a 
  batter with the same name is on first (the Sizzle Udea problem). 
- Adds special handling for a new Balk reason which was too complex for the
  default handling.
- Adds support for Corrupted item modifiers. Turns out these were being 
  ignored the whole time. They're now included as additional effects in
  `data.player_equipment_effect_versions`, with the new `implicit` column
  indicating whether they came from a Corruption Orb (the term "implicit" 
  comes from the MMOLB API). Also, the new `corrupted` column on 
  `data.player_equipment_versions` indicates whether the item is corrupted. Not 
  all corrupted items have a corrupted item effect.
- Adds support for zone- and phase-specific equipment effects. Zone-specific 
  effects have the new `zone` column of `data.player_equipment_effect_versions`
  set to a non-null value, and similarly for phase-specific effects. "Phase" in
  this context means "Batting" or "Pitching".
- Adds a new `data.modification_effects` table with a volunteer-maintained 
  mapping of modification names to effects. Thanks to Tuesday for creating and 
  maintaining this mapping. See docs for details.
- Adds function `data.modified_attribute_total` which computes a player's 
  modified attribute total. See docs for `modified_total` in 
  `data.player_report_attribute_versions` for details.

2026-05-23
----------
- Ballpark names are now computed from parts for team versions where that was
  all that was available.
- The `cheer` column in `data.events` is removed. A new table `data.cheers`
  stores the list of possible cheer messages, and a second new table, 
  `data.event_cheers`, links this table to `data.events`. This is a space and
  possibly a performance optimization.
- A new `data.balk_reasons` table and `data.event_balk_reasons` table are
  added. This works the same as the new cheers system, and brings custom balk
  message support to MMOLDB.
- Reverse weather is now supported. Also, all new instances of superstar-style
  pitching (where the pitcher changes each inning) will be automatically 
  supported.
- Several deserialization errors are now fixed. 
- Several feed event errors are now fixed.
- `pg_stat_statements` is now available.

2026-05-16
----------
- Adds `manager_name` to `data.teams`. See docs for details.
- Adds `name_suffix` to `data.team_player_versions`, and adds an overload of
  the `player_full_name` function that accepts a `team_player_versions` row. 
  This should have been added a while ago, thanks to Bagyilisk for pointing out
  the oversight.
- Fixes issues involving duplicate handling for several tables. These issues 
  have meant  that, previously, some columns may have failed to update when 
  they should have:
  - `lesser_durability` and `greater_durability` on `data.player_versions`
  - `tier` on `data.player_equipment_effect_versions`
  Additionally, some entire rows didn't have their `valid_from` set when their
  version was deleted.
  - When a player number of Greater Boons decreased from X to Y (including by 
    recomposition), the first Y boons were replaced correctly, but the (Y+1)th
    to Xth boons were left as valid. They now have their `valid_from` updated
    correctly.
  - Same as above, but for Lesser Boons.
  - Same as above, but for equipment effects (if an equipment item with X 
    effects was replaced with one with Y<X effects).
- Improves ingest speed slightly.

2026-05-09
----------
- Backfills another reverted recomposition.
- Adds support for manager names in game logs.
- Increases the statement timeout from 30 minutes to 4 hours.
- Known issue: Newly-added columns `lesser_durability` and 
  `greater_durability` on relation `data.player_verisons`, as well as 
  `manager_name` on relation `data.team_versions`, are all unreliable. This 
  issue is planned to be addressed soon.

2026-04-30
----------
- Mutes some player ingest warnings that turn out not to affect data quality. 
  Thanks to starlitecho for doing the legwork to prove that it's safe to 
  ignore these warnings.
- Supports Noise weather (note that jeers in noise weather will be reported 
  in the cheer column of data.events).
- Supports a few more feed event types. The only effect of this is that these 
  events no longer increase the "with issues" count.
- Fixes a long-standing issue that could cause player and team versions to
  be missed during processing. The raw data was never affected, and the 
  database has now been rebuilt, fixing any versions that were missed in the
  past.
- Adds graphs to track ingest progress.

2026-04-29
----------
- Retroactively fixed all changelog dates from 2026 --- previously they were 
  labeled as 2025
- Implement continuous ingest. There are no longer discrete ingests --- 
  instead, each ingest task (each of fetch/processing for each of 
  teams/team_feeds/players/player_feeds/games) independently runs every 10 
  minutes. This will result in the status page being less informative than
  before until it is updated to show new information.

2026-04-20
----------
- Adds support for offseason Simulacrum games.
- Adds basic support for s11 player format. This has the following 
  consequences:
  - Unfortunately, since the API no longer provides modified values, 
    `modified_*` fields on player reports will be `null` in Season 11 and 
    forward for the time being. Only `base_total` and `base_subtotal` are 
    available (`base_stars` was also removed). MMOLDB may add recalculation of
    modified values in the future, and if so players will be backfilled where 
    possible.
  - `durability` will be `null` for S11+ players. Instead, `lesser_durability`
    and `greater_durability` have been added.
- Accidentally adds in a bunch of player feed events we unknowingly missed. 
  This affects `data.player_recompositions` and 
  `data.player_attribute_augments`. The bug that caused these events to be 
  missed is not fixed, so more events may go missing in the future. We will
  address this when we're able.
- Adds parsing for quite a few new feed type events. Most of this just 
  eliminates parsing error messages and does nothing else. One or two add to
  `data.team_games_played`, which makes `data.events_extended`'s 
  `game_end_time` column more reliable.

2026-04-04
----------
- Fix some parsing bugs in game ingest.
- S11 player support is still forthcoming, thanks for your patience.

2026-03-28
----------
- Adds support for Simulacrum weather (this just means adding the coins to the
  `(home|away)team_coins_earned` column of `data.games`).
- Fixes some parse errors due to "21th" and farther innings and due to players 
  whose name ends with "V". Thanks WoofyJack!

2026-01-25
----------
- Reinstates `data.player_versions_extended` with the following changes:
  - Adds `priority`, `xp`, `level`, and `name_suffix` columns. **In particular,
    note that building a player's full name from their 
    `player_versions_extended` row has changed.** This will affect any queries 
    that correlate player versions with game events. 
  - Removes `greater_boon`, `greater_boon_id`, `lesser_boon`, and 
    `lesser_boon_id` columns, as players can now have multiple of each. 
    Instead, those boons are in `modification_ids` and `modifications`, as well
    as the new `modification_types` which tells you whether this modification 
    is a boon. Note that boons have always been just a special category of 
    modifications.
  
  Further changes may come to `data.player_versions_extended` later on, for 
  example to add support for more than just base stars in attributes and/or
  player pitch type information.
- Adds a utility function `player_full_name` which builds a player's full name
  from a `data.player_versions` row, a `data.player_versions_extended` row, or
  a first name, last name, and name suffix as three separate arguments. This 
  function will be kept up to date with any changes to player name rendering,
  such as the addition of `name_suffix` in Season 10.
- If you don't keep up with the staging server, also take a look at the next
  two sections of changelogs, since those changes will be new to you as well.

2026-01-23 (staging only)
----------
- Fixes issues with closing out versions of boons and pitch types. These issues
  only ever existed on the staging server, so if you only use the connection 
  info from beiju.mmoldb.me you were unaffected.
- Adds `level` to `data.player_versions`, along with several columns that are
  meant for MMOLDB internal use. See docs for details.
- Adds `data.player_pitch_type_bonus_versions` and 
  `data.player_pitch_category_bonus_versions`, which contain the information 
  you would think. See docs for details.
- Adds `taxa.pitch_category`.
- Adds `category` column to `taxa.pitch_type`.

2026-01-19 (staging only)
----------

- Season 10 support! Season 10 is a major change to MMOLB and incited the 
  following changes in MMOLB:
  - Adds `priority`, `xp`, and `name_suffix` columns to `data.player_versions`.
    See docs for details. **In particular, note that building a player's full 
    name from their `player_versions` row has changed.** This will affect any
    queries that correlate player versions with game events.
  - Columns `greater_boon` and `lesser_boon` are removed from 
    `data.player_versions`, as you can now have multiple of each (at least 
    according to the API). 
  - Boons are now treated as a special category of modification (even more 
    than they already were). They show in `data.player_modification_versions`,
    which has gained a new column, `modification_type`, to indicate whether 
    this modification is a greater boon, a lesser boon, or neither.
  - Adds `taxa.modification_type` to support the above change.
  - Items earned from door prizes and consumption contests can now have 
    multiple of the same type of affix (i.e. multiple prefixes or multiple 
    suffixes). The following columns have been renamed to be plural and
    changed from a nullable text column to an array:
    - In `data.door_prize_items`: `prefix`, `suffix`, `discarded_item_prefix`,
      and `discarded_item_suffix`.
    - In `data.consumption_contests`: `batting_team_prize_prefix`, 
      `batting_team_prize_suffix`, `defending_team_prize_prefix`, and 
      `defending_team_prize_suffix`.
  - The Clubhouse is gone from MMOLB, and with it went quotes. The `quote` 
    column of `data.player_report_versions` is now nullable, and will be `null`
    for any player versions in s10 and later. The overall structure of player
    reports remains the same, even though "reports" aren't a discrete concept 
    any more, for backwards compatibility.
  - Adds new table `data.player_pitch_type_versions` with information on the
    player's pitch types and frequency. Pitch type and pitch category bonuses
    are not yet available. Let us know in the MMOLDB discord channel if you 
    want to use these bonuses so we know to prioritize that work.
  - Adds `durability`, `prefix_position_type`, and `specialized` columns to 
    `data.player_equipment_versions`. See docs for details.
  - Adds `tier` column to `data.player_equipment_effect_versions`. See docs 
    for details.
- Fix many deserialization and parse errors, huge thanks once more to 
  WoofyJack.

2025-12-31
----------
- Consumption contest support. See documentation for details.
- Fixed a bunch of parse errors. Thanks WoofyJack for the help!

2025-12-15 Hotfix
-----------------
- Poke `data.events_extended` until it realizes that `home_run_distance` exists

2025-12-13
----------
- Docs are updated to catch up with a bunch of undocumented changes. Sorry this
  took so long!
- New tables: `data.wither`, `data.efflorescence`, `data.efflorescence_growth`, 
  and `data.failed_ejections`. See docs. (`data.wither` was added a while ago, 
  but wasn't added to the changelog at the time.)
  - In `data.wither`, `player_position` was renamed to `player_slot` and 
    `struggle_event_index` was renamed to `attempt_event_index`.
- Add `home_run_distance` to `data.event`. 
- `info.raw_events` is now a view into `data.entities`. As a consequence, 
  `game_id` is no longer available. Use `mmolb_game_id` to join on instead.
  `data.games` provides the mapping from `game_id` to `mmolb_game_id`.
- Rename `stars` in `data.player_report_attribute_versions` to `base_stars` and
  add `base_total`, `modified_stars`, and `modified_total`. See the docs for 
  details. (This change is from a while ago, but wasn't added to the changelog
  at the time.)
- `full_location` and `abbreviation` have been removed from the MMOLB API. 
  Those columns are now nullable in `data.team_versions` and will be `null` for
  all versions going forward. (This change is from a while ago, but wasn't added 
  to the changelog at the time.)
- Dramatically improve ingest speed and storage required. There are still 
  high memory usage issues, particularly with team feed ingest.
  - This change also deletes the `data.team_feed_versions` and 
    `data.player_feed_versions` tables. Those were for internal use and didn't
    have anything useful in them anyway.
- Improve speed of status page (again), and make the with-issues count update
  during ingest.
- Fix almost all ingest errors

2025-10-05 Hotfix 1
-------------------
- Speed up status page so it doesn't time out

2025-10-05
----------
- Implement a temporary solution to allow ingesting games and player versions
  while Chron is frozen
- Support tense changes in parsing (thanks WoofyJack!)
- The speculative `taxa.attribute_effect_type` value `Additive` (short for 
  "additive multiplier") has been renamed to its now-known name `Multiplier`. 
  The speculative `Multiplicative` value (short for "multiplicative 
  multiplier") has been removed until its actual name is known.
- Remove an incorrect filter in `data.player_versions_extended`

2025-09-30
----------
- Add Records page

2025-09-24
----------
- Add the materialized view `data.player_versions_extended` and its 
  documentation. Big thanks to Ifhbiff for a doing a lot of work creating and 
  documenting this view.
- Raise statement timeout to 30 minutes

2025-09-15
----------
- Add recomposes to the player API
- Add reports to the player API
- Remove a lot of erroneous inferred recomposes (probably false positives 
  caused by the player feed moving outside player objects)
- Fix `data.player_report_attribute_versions` and 
  `data.player_equipment_effect_versions` getting corrupted when the equipment
  slot is cleared / when the report is removed.
- Clean up the code

2025-09-07
----------
- Add `data.team_games_played` with the feed events for games ending. This is
  primarily useful for the timestamp. It can be used to find the proper team 
  and player versions to use for a given game. It is not necessarily guaranteed
  that every game has an entry in `team_games_played`.
- Add `data.events_extended` view with a some useful fields for events, 
  including `game_end_timestamp` derived from `team_games_played`. 
- Add `data.defense_outcomes` and `data.offense_outcomes` materialized views,
  with a count of occurrences of each event type broken down by season, league,
  and fielding position. I would also like to break it down by day type 
  (Regular season/Postseason/Superstar/Special event/Kumite/Offseason), but
  MMOLB has been inconsistent about how days are notated so that will require 
  some special care. These are currently not documented on the Docs page.
- Speed up player pages
- Fix ingest to not crash when it aborts, and to report the error on the status
  page.

2025-09-01
----------
- Add `fair_ball_fielder_name` to `data.events`
- Add more info to the player pages. This also makes them load very slowly, 
  for now. I have ideas on how to speed this up.
- Add season filtering to the player page. Append `?season=`season to the URL.

2025-08-30
----------
- Home run challenge games no longer show as errors (they still aren't 
  supported)
- Add special handling for [the bugged walkoff balk game][balkoff], so it also
  no longer shows as an error
- Fix parsing errors for players with last name Jr. (thanks WoofyJack)
- Stop incorrectly adding an automatic runner in the superstar game

[balkoff]: https://mmolb.com/watch/686662b85f5db4ab9490048d?event=402

2025-08-23
----------
- Party support
- Fix for games with players named "Jr." (thanks WoofyJack)
- Documentation for door prizes
- Documentation for team ingest
- Add tablefunc (permanently)

2025-08-20
----------
- Support for door prizes in season 5 (not yet documented). Party support 
  coming soon.
- Team ingest (not yet documented).

2025-08-11
----------

- Remove `data.player_report_attributes` and replace it with 
  `data.player_report_versions` and `data.player_report_attribute_versions`.
  These use the same `valid_from` and `valid_until` system that other 
  `_versions` tables do, reflecting the fact that player reports are now 
  live-updating. This also adds recording of clubhouse talk quotes, which were
  previously not in the database.
- Add tracking of coins earned (in both Prosperity and Geomagnetic Storms 
  weathers) and photo contest outcomes. See the docs on `data.games` for info.

2025-08-10
----------

- Season 4 support! This includes aurora photos and ejections, both of which 
  have new tables. Thanks to WoofyJack for help on parsing. 
- Player ingest! Thanks to Centride on the MMOLB discord for data entry 
  assistance, and as usual big thanks to WoofyJack for work on parsing. Players
  have the following new tables, all documented in the docs page:
  - `data.modifications`
  - `data.player_versions`
  - `data.player_modification_versions`
  - `data.player_equipment_versions`
  - `data.player_equipment_effect_versions`
  - `data.player_feed_versions`
  - `data.player_attribute_augments`
  - `data.player_recompositions`
  - `data.player_paradigm_shifts`
  - `data.player_report_attributes`
- Fix HitByPitch erroneously being labeled as a ball in play

2025-07-20
----------

- Fix pagination on games-with-issues page
- Fix some incorrect metadata on taxa.event_type (thanks to Bagyilisk in the 
  MMOLB discord for pointing them out)
- Replace ingest. This shouldn't change anything for users of the public 
  database. The instructions for local copies will be wrong for the time being 
  though.
- Update mmolb-parsing to fix some game parsing issues. Thanks as always to 
  WoofyJack.

2025-07-18
----------

- Track runner attribution and earned runs for use in ERA queries

2025-07-18
----------

- Handle stadium names. Stadium name is now available on `data.games`.
- Handle cheers. Cheers are currently stored as text in `data.events`, but we
  plan to move to storing them in a child table like Weather.
- Handle the bug where NowBatting events were skipped after a mound visit at
  the beginning of Season 3.
- Handle the bug with duplicate NowBatting events on s3d5
- Handle prosperity weather messages

Known issues:
- Home run challenges are not parsed
- Walkoff balks are being left as an error until the MMOLB bug is confirmed
  resolved

2025-07-14
----------

- Fixed `hit_base` for home runs being `Third` for some reason
- Fixed foul ball handling relating to new `strikes_before` column
- Change `taxa.base` column `bases_achieved` from bigint to int again? I swear
  I did that in the last big update.
- Handle FallingStar events. We don't do anything with infusions, but we now 
  properly handle retirements.
- When the batter name parsed from the event doesn't match the stored batter 
  name, use the one from the event
- Don't use the batter name from the event metadata because it's wrong when a
  player has Retired
- Remove an unnecessary warning about the automatic runner that had lots of
  false positives
- Cheeky little CSS and HTML update after the deploy

2025-07-12 Hotfix 1
----------

- Added missing file to production build

2025-07-12
----------

- Added changelog.
- Added `abbreviation` to `taxa.pitch_type`.
- (Breaking) Deleted `taxa.hit_type`. Changed `data.events` column `hit_type` 
  to reference `taxa.base` instead and renamed it to `hit_base`.
- Change `taxa.base` column `bases_achieved` from bigint to int. It never 
  should have been a bigint in the first place.
- Added documentation for `taxa`, `data`, and `info` schemata.
- (Breaking) Renamed `home_team_id` and `away_team_id` to `home_team_mmolb_id` 
  and `away_team_mmolb_id` in `data.games`. 
- (Breaking) Removed `count_strikes` and `count_balls`, which used to store the 
  count after the event finished, which also means that it stored 0-0 for every
  PA-ending event.
- Added `strikes_before` and `balls_before`, which store the count at the
  beginning of the event. The count at the end of the event can be easily
  computed, and examples are included in the documentation.
- Added an index that will hopefully speed up queries that group by plate 
  appearance.
- Sprinkled a few more Postgres constraints into the db.
- Reordered `away_*` and `home_*` fields to put away first.
- Added the changelog to the index page.
