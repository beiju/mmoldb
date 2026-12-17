// @generated automatically by Diesel CLI.

pub mod data {
    diesel::table! {
        data.aurora_photos (id) {
            id -> Int8,
            event_id -> Int8,
            is_listed_first -> Bool,
            team_emoji -> Text,
            player_slot -> Int8,
            player_name -> Text,
        }
    }

    diesel::table! {
        data.balk_reasons (id) {
            id -> Int8,
            balk_reason -> Text,
        }
    }

    diesel::table! {
        data.ballpark_config_versions (id) {
            id -> Int8,
            mmolb_team_id -> Text,
            valid_from -> Timestamp,
            valid_until -> Nullable<Timestamp>,
            duplicates -> Int4,
            basepath_length -> Int4,
            center_field_depth -> Int4,
            foul_territory_line -> Int4,
            left_field_depth -> Int4,
            lighting -> Int4,
            playing_surface -> Int8,
            right_field_depth -> Int4,
            wall_height -> Int4,
        }
    }

    diesel::table! {
        data.cheers (id) {
            id -> Int8,
            cheer -> Text,
        }
    }

    diesel::table! {
        data.consumption_contest_events (id) {
            id -> Int8,
            game_id -> Int8,
            first_game_event_index -> Int4,
            game_event_index -> Int4,
            batting_team_consumed -> Int4,
            defending_team_consumed -> Int4,
        }
    }

    diesel::table! {
        data.consumption_contests (id) {
            id -> Int8,
            game_id -> Int8,
            first_game_event_index -> Int4,
            last_game_event_index -> Int4,
            food_emoji -> Text,
            food -> Text,
            batting_team_player_name -> Text,
            batting_team_total_consumed -> Int4,
            batting_team_tokens -> Nullable<Int4>,
            batting_team_prize_emoji -> Nullable<Text>,
            batting_team_prize_name -> Nullable<Text>,
            batting_team_prize_rare_name -> Nullable<Text>,
            defending_team_player_name -> Text,
            defending_team_total_consumed -> Int4,
            defending_team_tokens -> Nullable<Int4>,
            defending_team_prize_emoji -> Nullable<Text>,
            defending_team_prize_name -> Nullable<Text>,
            defending_team_prize_rare_name -> Nullable<Text>,
            batting_team_prize_prefixes -> Array<Nullable<Text>>,
            batting_team_prize_suffixes -> Array<Nullable<Text>>,
            defending_team_prize_prefixes -> Array<Nullable<Text>>,
            defending_team_prize_suffixes -> Array<Nullable<Text>>,
        }
    }

    diesel::table! {
        data.door_prize_items (id) {
            id -> Int8,
            event_id -> Int8,
            door_prize_index -> Int4,
            item_index -> Int4,
            emoji -> Text,
            name -> Text,
            rare_name -> Nullable<Text>,
            equipped_by -> Nullable<Text>,
            discarded_item_emoji -> Nullable<Text>,
            discarded_item_name -> Nullable<Text>,
            discarded_item_rare_name -> Nullable<Text>,
            prize_discarded -> Nullable<Bool>,
            prefixes -> Array<Nullable<Text>>,
            suffixes -> Array<Nullable<Text>>,
            discarded_item_prefixes -> Array<Nullable<Text>>,
            discarded_item_suffixes -> Array<Nullable<Text>>,
        }
    }

    diesel::table! {
        data.door_prizes (id) {
            id -> Int8,
            event_id -> Int8,
            door_prize_index -> Int4,
            player_name -> Text,
            tokens -> Nullable<Int4>,
        }
    }

    diesel::table! {
        data.efflorescence (id) {
            id -> Int8,
            event_id -> Int8,
            efflorescence_index -> Int4,
            player_name -> Text,
            effloresced -> Bool,
        }
    }

    diesel::table! {
        data.efflorescence_growth (id) {
            id -> Int8,
            event_id -> Int8,
            efflorescence_index -> Int4,
            growth_index -> Int4,
            value -> Float8,
            attribute -> Int8,
        }
    }

    diesel::table! {
        data.ejections (id) {
            id -> Int8,
            event_id -> Int8,
            team_emoji -> Text,
            team_name -> Text,
            ejected_player_name -> Text,
            ejected_player_slot -> Int8,
            violation_type -> Text,
            reason -> Text,
            replacement_player_name -> Text,
            replacement_player_slot -> Nullable<Int8>,
        }
    }

    diesel::table! {
        data.entities (kind, entity_id) {
            kind -> Text,
            entity_id -> Text,
            valid_from -> Timestamp,
            data -> Jsonb,
        }
    }

    diesel::table! {
        data.event_balk_reasons (id) {
            id -> Int8,
            event_id -> Int8,
            balk_reason_id -> Int8,
        }
    }

    diesel::table! {
        data.event_baserunners (id) {
            id -> Int8,
            event_id -> Int8,
            baserunner_name -> Text,
            base_before -> Nullable<Int8>,
            base_after -> Int8,
            is_out -> Bool,
            base_description_format -> Nullable<Int8>,
            steal -> Bool,
            source_event_index -> Nullable<Int4>,
            is_earned -> Bool,
            assassinated_by -> Nullable<Text>,
            assassinated_on_fair_ball -> Nullable<Bool>,
        }
    }

    diesel::table! {
        data.event_cheers (id) {
            id -> Int8,
            event_id -> Int8,
            cheer_id -> Int8,
        }
    }

    diesel::table! {
        data.event_fielders (id) {
            id -> Int8,
            event_id -> Int8,
            fielder_name -> Text,
            fielder_slot -> Int8,
            play_order -> Int4,
            was_double_trouble -> Nullable<Bool>,
            used_jetpack -> Nullable<Bool>,
        }
    }

    diesel::table! {
        data.events (id) {
            id -> Int8,
            game_id -> Int8,
            game_event_index -> Int4,
            fair_ball_event_index -> Nullable<Int4>,
            inning -> Int4,
            top_of_inning -> Bool,
            event_type -> Int8,
            hit_base -> Nullable<Int8>,
            fair_ball_type -> Nullable<Int8>,
            fair_ball_direction -> Nullable<Int8>,
            fielding_error_type -> Nullable<Int8>,
            pitch_type -> Nullable<Int8>,
            pitch_speed -> Nullable<Float8>,
            pitch_zone -> Nullable<Int4>,
            described_as_sacrifice -> Nullable<Bool>,
            is_toasty -> Nullable<Bool>,
            balls_before -> Int4,
            strikes_before -> Int4,
            outs_before -> Int4,
            outs_after -> Int4,
            away_team_score_before -> Int4,
            away_team_score_after -> Int4,
            home_team_score_before -> Int4,
            home_team_score_after -> Int4,
            pitcher_name -> Text,
            pitcher_count -> Int4,
            batter_name -> Text,
            batter_count -> Int4,
            batter_subcount -> Int4,
            errors_before -> Int4,
            errors_after -> Int4,
            fair_ball_fielder_name -> Nullable<Text>,
            home_run_distance -> Nullable<Int4>,
            is_surprise_strike -> Nullable<Bool>,
        }
    }

    diesel::view! {
        data.events_extended {
            id -> Nullable<Int8>,
            game_id -> Nullable<Int8>,
            game_event_index -> Nullable<Int4>,
            fair_ball_event_index -> Nullable<Int4>,
            inning -> Nullable<Int4>,
            top_of_inning -> Nullable<Bool>,
            event_type -> Nullable<Int8>,
            hit_base -> Nullable<Int8>,
            fair_ball_type -> Nullable<Int8>,
            fair_ball_direction -> Nullable<Int8>,
            fielding_error_type -> Nullable<Int8>,
            pitch_type -> Nullable<Int8>,
            pitch_speed -> Nullable<Float8>,
            pitch_zone -> Nullable<Int4>,
            described_as_sacrifice -> Nullable<Bool>,
            is_toasty -> Nullable<Bool>,
            balls_before -> Nullable<Int4>,
            strikes_before -> Nullable<Int4>,
            outs_before -> Nullable<Int4>,
            outs_after -> Nullable<Int4>,
            away_team_score_before -> Nullable<Int4>,
            away_team_score_after -> Nullable<Int4>,
            home_team_score_before -> Nullable<Int4>,
            home_team_score_after -> Nullable<Int4>,
            pitcher_name -> Nullable<Text>,
            pitcher_count -> Nullable<Int4>,
            batter_name -> Nullable<Text>,
            batter_count -> Nullable<Int4>,
            batter_subcount -> Nullable<Int4>,
            errors_before -> Nullable<Int4>,
            errors_after -> Nullable<Int4>,
            fair_ball_fielder_name -> Nullable<Text>,
            home_run_distance -> Nullable<Int4>,
            cheer -> Nullable<Text>,
            balk_reason -> Nullable<Text>,
            mmolb_game_id -> Nullable<Text>,
            weather -> Nullable<Int8>,
            season -> Nullable<Int4>,
            day -> Nullable<Int4>,
            superstar_day -> Nullable<Int4>,
            away_team_emoji -> Nullable<Text>,
            away_team_name -> Nullable<Text>,
            away_team_mmolb_id -> Nullable<Text>,
            away_team_final_score -> Nullable<Int4>,
            home_team_emoji -> Nullable<Text>,
            home_team_name -> Nullable<Text>,
            home_team_mmolb_id -> Nullable<Text>,
            home_team_final_score -> Nullable<Int4>,
            is_ongoing -> Nullable<Bool>,
            from_version -> Nullable<Timestamp>,
            stadium_name -> Nullable<Text>,
            home_team_earned_coins -> Nullable<Int4>,
            away_team_earned_coins -> Nullable<Int4>,
            home_team_photo_contest_top_scorer -> Nullable<Text>,
            home_team_photo_contest_score -> Nullable<Int4>,
            away_team_photo_contest_top_scorer -> Nullable<Text>,
            away_team_photo_contest_score -> Nullable<Int4>,
            away_manager_name -> Nullable<Text>,
            home_manager_name -> Nullable<Text>,
            batting_team_mmolb_id -> Nullable<Text>,
            defending_team_mmolb_id -> Nullable<Text>,
            game_end_time -> Nullable<Timestamp>,
        }
    }

    diesel::table! {
        data.failed_ejections (id) {
            id -> Int8,
            event_id -> Int8,
            player_name_1 -> Text,
            player_name_2 -> Text,
        }
    }

    diesel::table! {
        data.feed_event_versions (kind, entity_id, feed_event_index, valid_from) {
            kind -> Text,
            entity_id -> Text,
            feed_event_index -> Int4,
            valid_from -> Timestamp,
            valid_until -> Nullable<Timestamp>,
            data -> Jsonb,
        }
    }

    diesel::table! {
        data.feed_events (event_id, timestamp) {
            event_id -> Text,
            subject_type -> Text,
            subject_id -> Text,
            timestamp -> Timestamp,
            data -> Jsonb,
        }
    }

    diesel::table! {
        data.feed_events_processed (event_id, timestamp) {
            subject_type -> Text,
            event_id -> Text,
            timestamp -> Timestamp,
            skipped -> Bool,
            fatal_error -> Bool,
        }
    }

    diesel::table! {
        data.games (id) {
            id -> Int8,
            mmolb_game_id -> Text,
            weather -> Int8,
            season -> Int4,
            day -> Nullable<Int4>,
            superstar_day -> Nullable<Int4>,
            away_team_emoji -> Text,
            away_team_name -> Text,
            away_team_mmolb_id -> Text,
            away_team_final_score -> Nullable<Int4>,
            home_team_emoji -> Text,
            home_team_name -> Text,
            home_team_mmolb_id -> Text,
            home_team_final_score -> Nullable<Int4>,
            is_ongoing -> Bool,
            from_version -> Timestamp,
            stadium_name -> Nullable<Text>,
            home_team_earned_coins -> Nullable<Int4>,
            away_team_earned_coins -> Nullable<Int4>,
            home_team_photo_contest_top_scorer -> Nullable<Text>,
            home_team_photo_contest_score -> Nullable<Int4>,
            away_team_photo_contest_top_scorer -> Nullable<Text>,
            away_team_photo_contest_score -> Nullable<Int4>,
            away_manager_name -> Nullable<Text>,
            home_manager_name -> Nullable<Text>,
            pollen_count -> Nullable<Int8>,
        }
    }

    diesel::table! {
        data.judgment_laws (id) {
            id -> Int8,
            game_id -> Int8,
            inning -> Int4,
            top_of_inning -> Bool,
            banned_fair_ball_type -> Nullable<Int8>,
            banned_event_type -> Nullable<Int8>,
            banned_hit_base -> Nullable<Int4>,
            banned_sacrifice_flies -> Bool,
            banned_balls_in_play -> Bool,
            tokens_for_runs -> Nullable<Int4>,
        }
    }

    diesel::table! {
        data.modification_effects (modification_name, valid_from, attribute, effect_type) {
            modification_name -> Text,
            valid_from -> Timestamp,
            valid_until -> Nullable<Timestamp>,
            attribute -> Int8,
            effect_type -> Int8,
            value -> Float8,
            league -> Nullable<Int8>,
        }
    }

    diesel::table! {
        data.modifications (id) {
            id -> Int8,
            name -> Text,
            emoji -> Text,
            description -> Text,
        }
    }

    diesel::table! {
        data.parties (id) {
            id -> Int8,
            game_id -> Int8,
            game_event_index -> Int4,
            is_pitcher -> Bool,
            top_of_inning -> Bool,
            player_name -> Text,
            attribute -> Int8,
            value -> Int4,
            durability_loss -> Nullable<Int4>,
        }
    }

    diesel::table! {
        data.pitcher_changes (id) {
            id -> Int8,
            game_id -> Int8,
            game_event_index -> Int4,
            previous_game_event_index -> Nullable<Int4>,
            source -> Int8,
            inning -> Int4,
            top_of_inning -> Bool,
            pitcher_count -> Int4,
            pitcher_name -> Text,
            pitcher_slot -> Int8,
            new_pitcher_name -> Nullable<Text>,
            new_pitcher_slot -> Nullable<Int8>,
        }
    }

    diesel::table! {
        data.player_attribute_augments (id) {
            id -> Int8,
            mmolb_player_id -> Text,
            time -> Timestamp,
            attribute -> Int8,
            value -> Int4,
            season -> Int4,
            day_type -> Nullable<Int8>,
            day -> Nullable<Int4>,
            superstar_day -> Nullable<Int4>,
            feed_event_id -> Text,
            player_name -> Text,
        }
    }

    diesel::table! {
        data.player_equipment_effect_versions (id) {
            id -> Int8,
            mmolb_player_id -> Text,
            equipment_slot -> Text,
            effect_index -> Int4,
            valid_from -> Timestamp,
            valid_until -> Nullable<Timestamp>,
            duplicates -> Int4,
            attribute -> Int8,
            effect_type -> Int8,
            value -> Float8,
            tier -> Nullable<Int4>,
            implicit -> Bool,
            zone -> Nullable<Int4>,
            phase -> Nullable<Int8>,
        }
    }

    diesel::table! {
        data.player_equipment_versions (id) {
            id -> Int8,
            mmolb_player_id -> Text,
            equipment_slot -> Text,
            valid_from -> Timestamp,
            valid_until -> Nullable<Timestamp>,
            duplicates -> Int4,
            emoji -> Text,
            name -> Text,
            special_type -> Nullable<Text>,
            description -> Nullable<Text>,
            rare_name -> Nullable<Text>,
            cost -> Nullable<Int4>,
            prefixes -> Array<Nullable<Text>>,
            suffixes -> Array<Nullable<Text>>,
            rarity -> Nullable<Text>,
            num_effects -> Int4,
            durability -> Nullable<Int4>,
            prefix_position_type -> Nullable<Int8>,
            specialized -> Nullable<Bool>,
            corrupted -> Bool,
        }
    }

    diesel::table! {
        data.player_modification_versions (id) {
            id -> Int8,
            mmolb_player_id -> Text,
            modification_type -> Int8,
            modification_index -> Int4,
            valid_from -> Timestamp,
            valid_until -> Nullable<Timestamp>,
            duplicates -> Int4,
            modification_id -> Int8,
        }
    }

    diesel::table! {
        data.player_paradigm_shifts (id) {
            id -> Int8,
            mmolb_player_id -> Text,
            time -> Timestamp,
            attribute -> Int8,
            season -> Int4,
            day_type -> Nullable<Int8>,
            day -> Nullable<Int4>,
            superstar_day -> Nullable<Int4>,
            feed_event_id -> Text,
            player_name -> Text,
        }
    }

    diesel::table! {
        data.player_pitch_category_bonus_versions (id) {
            id -> Int8,
            mmolb_player_id -> Text,
            pitch_category -> Int8,
            valid_from -> Timestamp,
            valid_until -> Nullable<Timestamp>,
            duplicates -> Int4,
            bonus -> Float8,
        }
    }

    diesel::table! {
        data.player_pitch_type_bonus_versions (id) {
            id -> Int8,
            mmolb_player_id -> Text,
            pitch_type -> Int8,
            valid_from -> Timestamp,
            valid_until -> Nullable<Timestamp>,
            duplicates -> Int4,
            bonus -> Float8,
        }
    }

    diesel::table! {
        data.player_pitch_type_versions (id) {
            id -> Int8,
            mmolb_player_id -> Text,
            pitch_type_index -> Int4,
            valid_from -> Timestamp,
            valid_until -> Nullable<Timestamp>,
            duplicates -> Int4,
            pitch_type -> Nullable<Int8>,
            frequency -> Float8,
            expect_full_precision -> Bool,
        }
    }

    diesel::table! {
        data.player_recompositions (id) {
            id -> Int8,
            mmolb_player_id -> Text,
            time -> Timestamp,
            season -> Int4,
            day_type -> Nullable<Int8>,
            day -> Nullable<Int4>,
            superstar_day -> Nullable<Int4>,
            player_name_before -> Text,
            player_name_after -> Text,
            inferred_event_index -> Nullable<Int4>,
            reverts_recomposition -> Nullable<Timestamp>,
            feed_event_id -> Text,
        }
    }

    diesel::table! {
        data.player_report_attribute_versions (id) {
            id -> Int8,
            mmolb_player_id -> Text,
            category -> Int8,
            attribute -> Int8,
            valid_from -> Timestamp,
            valid_until -> Nullable<Timestamp>,
            base_stars -> Nullable<Int4>,
            base_total -> Nullable<Float8>,
            base_subtotal -> Nullable<Float8>,
            modified_stars -> Nullable<Int4>,
            modified_total -> Nullable<Float8>,
        }
    }

    diesel::table! {
        data.player_report_versions (id) {
            id -> Int8,
            mmolb_player_id -> Text,
            category -> Int8,
            valid_from -> Timestamp,
            valid_until -> Nullable<Timestamp>,
            season -> Nullable<Int4>,
            day_type -> Nullable<Int8>,
            day -> Nullable<Int4>,
            superstar_day -> Nullable<Int4>,
            quote -> Nullable<Text>,
            included_attributes -> Array<Nullable<Int8>>,
        }
    }

    diesel::table! {
        data.player_versions (id) {
            id -> Int8,
            mmolb_player_id -> Text,
            valid_from -> Timestamp,
            valid_until -> Nullable<Timestamp>,
            duplicates -> Int4,
            first_name -> Text,
            last_name -> Text,
            batting_handedness -> Nullable<Int8>,
            pitching_handedness -> Nullable<Int8>,
            home -> Text,
            birthseason -> Int4,
            birthday_type -> Nullable<Int8>,
            birthday_day -> Nullable<Int4>,
            birthday_superstar_day -> Nullable<Int4>,
            likes -> Text,
            dislikes -> Text,
            number -> Int4,
            mmolb_team_id -> Nullable<Text>,
            slot -> Nullable<Int8>,
            durability -> Nullable<Float8>,
            num_modifications -> Int4,
            occupied_equipment_slots -> Array<Nullable<Text>>,
            included_report_categories -> Array<Nullable<Int8>>,
            priority -> Nullable<Float8>,
            xp -> Nullable<Int4>,
            name_suffix -> Nullable<Text>,
            level -> Nullable<Int4>,
            num_greater_boons -> Int4,
            num_lesser_boons -> Int4,
            num_pitch_types -> Int4,
            included_pitch_type_bonuses -> Array<Nullable<Int8>>,
            included_pitch_category_bonuses -> Array<Nullable<Int8>>,
            lesser_durability -> Nullable<Int4>,
            greater_durability -> Nullable<Int4>,
            friends -> Array<Nullable<Text>>,
            play_level -> Nullable<Int4>,
            planned_level -> Nullable<Int4>,
        }
    }

    diesel::table! {
        data.team_games_played (id) {
            id -> Int8,
            mmolb_team_id -> Text,
            time -> Timestamp,
            mmolb_game_id -> Text,
            feed_event_id -> Text,
        }
    }

    diesel::table! {
        data.team_player_versions (id) {
            id -> Int8,
            mmolb_team_id -> Text,
            team_player_index -> Int4,
            valid_from -> Timestamp,
            valid_until -> Nullable<Timestamp>,
            duplicates -> Int4,
            first_name -> Text,
            last_name -> Text,
            number -> Int4,
            slot -> Nullable<Int8>,
            mmolb_player_id -> Nullable<Text>,
            name_suffix -> Nullable<Text>,
        }
    }

    diesel::table! {
        data.team_versions (id) {
            id -> Int8,
            mmolb_team_id -> Text,
            valid_from -> Timestamp,
            valid_until -> Nullable<Timestamp>,
            duplicates -> Int4,
            name -> Text,
            emoji -> Text,
            color -> Text,
            location -> Text,
            full_location -> Nullable<Text>,
            abbreviation -> Nullable<Text>,
            championships -> Nullable<Int4>,
            mmolb_league_id -> Nullable<Text>,
            ballpark_name -> Nullable<Text>,
            num_players -> Int4,
            manager_name -> Nullable<Text>,
            has_configured_ballpark -> Bool,
        }
    }

    diesel::table! {
        data.temporary_corruptions (id) {
            id -> Int8,
            event_id -> Int8,
            player_name -> Text,
        }
    }

    diesel::table! {
        data.time_versions (id) {
            id -> Int8,
            valid_from -> Timestamp,
            valid_until -> Nullable<Timestamp>,
            duplicates -> Int4,
            season -> Int4,
            day_type -> Nullable<Int8>,
            day -> Nullable<Int4>,
            superstar_day -> Nullable<Int4>,
            season_status -> Nullable<Int8>,
            pollen_count -> Nullable<Int8>,
        }
    }

    diesel::table! {
        data.versions (kind, entity_id, valid_from) {
            kind -> Text,
            entity_id -> Text,
            valid_from -> Timestamp,
            valid_to -> Nullable<Timestamp>,
            data -> Jsonb,
        }
    }

    diesel::table! {
        data.versions_processed (kind, entity_id, valid_from) {
            kind -> Text,
            entity_id -> Text,
            valid_from -> Timestamp,
            skipped -> Bool,
            fatal_error -> Bool,
        }
    }

    diesel::table! {
        data.weather (id) {
            id -> Int8,
            name -> Text,
            emoji -> Text,
            tooltip -> Text,
        }
    }

    diesel::table! {
        data.wither (id) {
            id -> Int8,
            game_id -> Int8,
            attempt_game_event_index -> Int4,
            outcome_game_event_index -> Int4,
            team_emoji -> Text,
            player_slot -> Int8,
            player_name -> Text,
            corrupted -> Bool,
            source_player_name -> Nullable<Text>,
            contain_attempted -> Bool,
            contain_replacement_player_name -> Nullable<Text>,
        }
    }

    diesel::table! {
        data.wither_eruptions (id) {
            id -> Int8,
            event_id -> Int8,
            player_name -> Text,
        }
    }

    diesel::joinable!(aurora_photos -> events (event_id));
    diesel::joinable!(aurora_photos -> crate::taxa_schema::taxa::slot (player_slot));
    diesel::joinable!(ballpark_config_versions -> crate::taxa_schema::taxa::playing_surface (playing_surface));
    diesel::joinable!(consumption_contest_events -> games (game_id));
    diesel::joinable!(consumption_contests -> games (game_id));
    diesel::joinable!(door_prize_items -> events (event_id));
    diesel::joinable!(door_prizes -> events (event_id));
    diesel::joinable!(efflorescence -> events (event_id));
    diesel::joinable!(efflorescence_growth -> crate::taxa_schema::taxa::attribute (attribute));
    diesel::joinable!(efflorescence_growth -> events (event_id));
    diesel::joinable!(ejections -> events (event_id));
    diesel::joinable!(event_balk_reasons -> balk_reasons (balk_reason_id));
    diesel::joinable!(event_balk_reasons -> events (event_id));
    diesel::joinable!(event_baserunners -> crate::taxa_schema::taxa::base_description_format (base_description_format));
    diesel::joinable!(event_baserunners -> events (event_id));
    diesel::joinable!(event_cheers -> cheers (cheer_id));
    diesel::joinable!(event_cheers -> events (event_id));
    diesel::joinable!(event_fielders -> events (event_id));
    diesel::joinable!(event_fielders -> crate::taxa_schema::taxa::slot (fielder_slot));
    diesel::joinable!(events -> crate::taxa_schema::taxa::base (hit_base));
    diesel::joinable!(events -> crate::taxa_schema::taxa::event_type (event_type));
    diesel::joinable!(events -> crate::taxa_schema::taxa::fair_ball_type (fair_ball_type));
    diesel::joinable!(events -> crate::taxa_schema::taxa::fielder_location (fair_ball_direction));
    diesel::joinable!(events -> crate::taxa_schema::taxa::fielding_error_type (fielding_error_type));
    diesel::joinable!(events -> games (game_id));
    diesel::joinable!(events -> crate::taxa_schema::taxa::pitch_type (pitch_type));
    diesel::joinable!(failed_ejections -> events (event_id));
    diesel::joinable!(games -> crate::taxa_schema::taxa::pollen_count (pollen_count));
    diesel::joinable!(games -> weather (weather));
    diesel::joinable!(judgment_laws -> crate::taxa_schema::taxa::event_type (banned_event_type));
    diesel::joinable!(judgment_laws -> crate::taxa_schema::taxa::fair_ball_type (banned_fair_ball_type));
    diesel::joinable!(judgment_laws -> games (game_id));
    diesel::joinable!(modification_effects -> crate::taxa_schema::taxa::attribute (attribute));
    diesel::joinable!(modification_effects -> crate::taxa_schema::taxa::attribute_effect_type (effect_type));
    diesel::joinable!(modification_effects -> crate::taxa_schema::taxa::league_type (league));
    diesel::joinable!(parties -> crate::taxa_schema::taxa::attribute (attribute));
    diesel::joinable!(parties -> games (game_id));
    diesel::joinable!(pitcher_changes -> games (game_id));
    diesel::joinable!(pitcher_changes -> crate::taxa_schema::taxa::pitcher_change_source (source));
    diesel::joinable!(player_attribute_augments -> crate::taxa_schema::taxa::attribute (attribute));
    diesel::joinable!(player_attribute_augments -> crate::taxa_schema::taxa::day_type (day_type));
    diesel::joinable!(player_equipment_effect_versions -> crate::taxa_schema::taxa::attribute (attribute));
    diesel::joinable!(player_equipment_effect_versions -> crate::taxa_schema::taxa::attribute_effect_phase (phase));
    diesel::joinable!(player_equipment_effect_versions -> crate::taxa_schema::taxa::attribute_effect_type (effect_type));
    diesel::joinable!(player_equipment_versions -> crate::taxa_schema::taxa::slot_type (prefix_position_type));
    diesel::joinable!(player_modification_versions -> crate::taxa_schema::taxa::modification_type (modification_type));
    diesel::joinable!(player_modification_versions -> modifications (modification_id));
    diesel::joinable!(player_paradigm_shifts -> crate::taxa_schema::taxa::attribute (attribute));
    diesel::joinable!(player_paradigm_shifts -> crate::taxa_schema::taxa::day_type (day_type));
    diesel::joinable!(player_pitch_category_bonus_versions -> crate::taxa_schema::taxa::pitch_category (pitch_category));
    diesel::joinable!(player_pitch_type_bonus_versions -> crate::taxa_schema::taxa::pitch_type (pitch_type));
    diesel::joinable!(player_pitch_type_versions -> crate::taxa_schema::taxa::pitch_type (pitch_type));
    diesel::joinable!(player_recompositions -> crate::taxa_schema::taxa::day_type (day_type));
    diesel::joinable!(player_report_attribute_versions -> crate::taxa_schema::taxa::attribute (attribute));
    diesel::joinable!(player_report_attribute_versions -> crate::taxa_schema::taxa::attribute_category (category));
    diesel::joinable!(player_report_versions -> crate::taxa_schema::taxa::attribute_category (category));
    diesel::joinable!(player_report_versions -> crate::taxa_schema::taxa::day_type (day_type));
    diesel::joinable!(player_versions -> crate::taxa_schema::taxa::day_type (birthday_type));
    diesel::joinable!(player_versions -> crate::taxa_schema::taxa::slot (slot));
    diesel::joinable!(team_player_versions -> crate::taxa_schema::taxa::slot (slot));
    diesel::joinable!(temporary_corruptions -> events (event_id));
    diesel::joinable!(time_versions -> crate::taxa_schema::taxa::day_type (day_type));
    diesel::joinable!(time_versions -> crate::taxa_schema::taxa::pollen_count (pollen_count));
    diesel::joinable!(time_versions -> crate::taxa_schema::taxa::season_status (season_status));
    diesel::joinable!(wither -> games (game_id));
    diesel::joinable!(wither -> crate::taxa_schema::taxa::slot (player_slot));
    diesel::joinable!(wither_eruptions -> events (event_id));

    diesel::allow_tables_to_appear_in_same_query!(
        aurora_photos,
        balk_reasons,
        ballpark_config_versions,
        cheers,
        consumption_contest_events,
        consumption_contests,
        door_prize_items,
        door_prizes,
        efflorescence,
        efflorescence_growth,
        ejections,
        entities,
        event_balk_reasons,
        event_baserunners,
        event_cheers,
        event_fielders,
        events,
        events_extended,
        failed_ejections,
        feed_event_versions,
        feed_events,
        feed_events_processed,
        games,
        judgment_laws,
        modification_effects,
        modifications,
        parties,
        pitcher_changes,
        player_attribute_augments,
        player_equipment_effect_versions,
        player_equipment_versions,
        player_modification_versions,
        player_paradigm_shifts,
        player_pitch_category_bonus_versions,
        player_pitch_type_bonus_versions,
        player_pitch_type_versions,
        player_recompositions,
        player_report_attribute_versions,
        player_report_versions,
        player_versions,
        team_games_played,
        team_player_versions,
        team_versions,
        temporary_corruptions,
        time_versions,
        versions,
        versions_processed,
        weather,
        wither,
        wither_eruptions,
    );
}
