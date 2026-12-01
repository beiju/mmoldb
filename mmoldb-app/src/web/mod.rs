mod docs_pages;
mod error;
mod pages;
mod player_pages;
mod plots;
mod utility_contexts;

pub fn routes() -> Vec<rocket::Route> {
    rocket::routes![
        pages::index_page,
        pages::status_page,
        pages::health_page,
        docs_pages::docs_page,
        docs_pages::docs_schema_page,
        docs_pages::docs_debug_page,
        pages::games_page,
        pages::paginated_games_page,
        pages::games_with_issues_page,
        pages::paginated_games_with_issues_page,
        pages::debug_no_games_page,
        pages::game_page,
        pages::events_page,
        pages::events_with_issues_page,
        pages::debug_always_error_page,
        pages::records_page,
        pages::lists_page,
        pages::games_progress_plot,
        pages::player_versions_progress_plot,
        pages::player_feed_events_progress_plot,
        pages::team_versions_progress_plot,
        pages::team_feed_events_progress_plot,
        pages::time_versions_progress_plot,
        player_pages::player,
    ]
}
