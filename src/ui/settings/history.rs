//! Settings ▸ History: the Bybit Futures candles kept on this computer (`service::history`), an
//! import of a freqtrade data folder, and a download of a span from Bybit.
//!
//! The work runs on `service::history::jobs::Jobs`, which the page's state owns; the page asks for
//! it with `HistoryAction`s that the host hands to it, and draws what `Jobs::snapshot` says.

use crate::format::group_thousands;
use crate::i18n::{tr, tr_c, tr_n};
use crate::model::{DataSource, InstrumentId, Timeframe};
use crate::platform;
use crate::service::history::cli::{date_time, parse_date};
use crate::service::history::jobs::{Finished, Jobs, Running, Scan};
use crate::service::history::{Series, SeriesInfo};
use crate::ui::icons::Icon;
use crate::ui::settings::storage::format_bytes;
use crate::ui::settings::window::{card, row, section, status_message};
use crate::ui::{kit, theme};
use eframe::egui;

/// The most markets the list draws; the filter finds the rest.
const LISTED: usize = 60;

pub struct HistoryState {
    pub jobs: Jobs,
    /// The store was asked for its listing on this visit to the page.
    requested: bool,
    /// Markets to import from the scanned folder, comma-separated; empty is all of them.
    import_symbols: String,
    filter: String,
    symbol: String,
    timeframe: String,
    from: String,
    /// The download form's error, until it is changed.
    form_error: Option<String>,
    /// A market whose deletion waits for an answer.
    confirming_delete: Option<String>,
}

impl Default for HistoryState {
    fn default() -> Self {
        Self {
            jobs: Jobs::default(),
            requested: false,
            import_symbols: String::new(),
            filter: String::new(),
            symbol: "BTCUSDT".to_owned(),
            timeframe: "1m".to_owned(),
            from: String::new(),
            form_error: None,
            confirming_delete: None,
        }
    }
}

impl HistoryState {
    /// The page is no longer showing: the next visit lists the store again.
    pub fn leave(&mut self) {
        self.requested = false;
        self.confirming_delete = None;
    }
}

#[derive(Clone, Debug, PartialEq)]
pub enum HistoryAction {
    /// List what the store holds.
    Refresh,
    /// Ask for a folder and look through it for candle files.
    ChooseFolder,
    /// Import the scanned files of these markets (all when empty).
    Import(Vec<String>),
    /// Forget the scanned folder.
    ClearScan,
    /// Download a span of one series from Bybit.
    Download { series: Series, from_ms: i64 },
    /// Stop the import or download after the file or page in hand.
    Stop,
    /// Delete every length kept of one market.
    Delete(String),
}

/// One market's kept candles, every length together.
struct Market {
    symbol: String,
    lengths: Vec<Timeframe>,
    candles: u64,
    bytes: u64,
    first_ms: Option<i64>,
}

fn markets(listing: &[SeriesInfo]) -> Vec<Market> {
    let mut out: Vec<Market> = Vec::new();
    for info in listing
        .iter()
        .filter(|info| info.series.source == DataSource::BybitFutures)
    {
        let market = match out
            .iter_mut()
            .find(|market| market.symbol == info.series.symbol)
        {
            Some(market) => market,
            None => {
                out.push(Market {
                    symbol: info.series.symbol.clone(),
                    lengths: Vec::new(),
                    candles: 0,
                    bytes: 0,
                    first_ms: None,
                });
                out.last_mut().expect("just pushed")
            }
        };
        market.lengths.push(info.series.timeframe);
        market.candles += info.rows;
        market.bytes += info.bytes;
        market.first_ms = match (market.first_ms, info.first_ms) {
            (Some(a), Some(b)) => Some(a.min(b)),
            (a, b) => a.or(b),
        };
    }
    for market in &mut out {
        market.lengths.sort();
    }
    out.sort_by(|a, b| a.symbol.cmp(&b.symbol));
    out
}

fn date(ms: i64) -> String {
    date_time(ms).chars().take(10).collect()
}

fn count(value: u64) -> String {
    group_thousands(&value.to_string())
}

/// The markets typed into a field: `BTCUSDT, eth` is `BTCUSDT` and `ETHUSDT`.
fn typed_markets(text: &str) -> Vec<String> {
    text.split([',', ' ', ';'])
        .map(str::trim)
        .filter(|symbol| !symbol.is_empty())
        .map(|symbol| InstrumentId::new(DataSource::BybitFutures, symbol).api_symbol())
        .collect()
}

pub fn body(ui: &mut egui::Ui, state: &mut HistoryState, actions: &mut Vec<HistoryAction>) {
    if !state.requested {
        state.requested = true;
        actions.push(HistoryAction::Refresh);
    }
    let snapshot = state.jobs.snapshot();
    let busy = snapshot.running.is_some();
    let markets = snapshot.listing.as_deref().map(markets);

    section(ui, tr!("Kept on this computer"), None, |ui| {
        card(ui, |ui| {
            match &markets {
                Some(markets) => {
                    let candles: u64 = markets.iter().map(|market| market.candles).sum();
                    let bytes: u64 = markets.iter().map(|market| market.bytes).sum();
                    value_row(ui, tr!("Markets"), &count(markets.len() as u64));
                    kit::divider(ui);
                    value_row(ui, tr!("Candles"), &count(candles));
                    kit::divider(ui);
                    value_row(ui, tr_c!("disk space", "Size"), &format_bytes(bytes));
                }
                None => value_row(ui, tr!("Markets"), tr!("Calculating…")),
            }
            if let Some(path) = crate::service::history::path() {
                kit::divider(ui);
                row(ui, tr!("Location"), |ui| {
                    if kit::push_button(ui, None, platform::show_in_file_manager(), true).clicked()
                        && let Some(folder) = path.parent()
                    {
                        let _ = std::fs::create_dir_all(folder);
                        platform::reveal_in_file_manager(folder);
                    }
                });
                caption(ui, &path.display().to_string());
            }
        });
    });

    if let Some(markets) = markets.as_ref().filter(|markets| !markets.is_empty()) {
        section(ui, tr!("Markets"), None, |ui| {
            if markets.len() > 8 {
                kit::field(
                    ui,
                    "history-filter",
                    tr!("Filter"),
                    None,
                    "BTCUSDT",
                    &mut state.filter,
                    false,
                );
                ui.add_space(10.0);
            }
            let needle = state.filter.trim().to_uppercase();
            let shown: Vec<&Market> = markets
                .iter()
                .filter(|market| needle.is_empty() || market.symbol.contains(&needle))
                .collect();
            card(ui, |ui| {
                for (index, market) in shown.iter().take(LISTED).enumerate() {
                    if index > 0 {
                        kit::divider(ui);
                    }
                    market_row(ui, market, busy, state);
                }
                if shown.len() > LISTED {
                    kit::divider(ui);
                    caption(
                        ui,
                        &tr_n!(
                            shown.len() - LISTED,
                            "{count} more market: filter to find it.",
                            "{count} more markets: filter to find them."
                        ),
                    );
                }
                if shown.is_empty() {
                    caption(ui, tr!("No market matches."));
                }
            });
        });
    }

    section(
        ui,
        tr!("Import freqtrade data"),
        Some(tr!(
            "Candle files of Bybit perpetuals as freqtrade keeps them (user_data/data/bybit/futures: .feather, .json, .jsongz) and CSV files named SYMBOL-1m.csv. One-minute files also make the longer lengths."
        )),
        |ui| import_card(ui, state, &snapshot.scan, &snapshot.running, busy, actions),
    );

    section(
        ui,
        tr!("Download from Bybit"),
        Some(tr!(
            "Every candle from a date to now. What is already kept is not downloaded again."
        )),
        |ui| download_card(ui, state, &snapshot.running, busy, actions),
    );

    if let Some(finished) = &snapshot.finished {
        let (text, is_error) = finished_text(finished);
        status_message(ui, &text, is_error);
        ui.add_space(10.0);
    }

    confirm_delete(ui.ctx(), state, actions);
}

fn market_row(ui: &mut egui::Ui, market: &Market, busy: bool, state: &mut HistoryState) {
    let lengths: Vec<String> = market.lengths.iter().map(|length| length.label()).collect();
    let detail = tr!(
        "{lengths} · since {date} · {size}",
        lengths = lengths.join(" "),
        date = market.first_ms.map(date).unwrap_or_default(),
        size = format_bytes(market.bytes)
    );
    row(ui, &market.symbol, |ui| {
        if kit::push_button(ui, Some(Icon::Trash), tr!("Delete…"), !busy).clicked() {
            state.confirming_delete = Some(market.symbol.clone());
        }
        ui.label(kit::text(
            detail,
            kit::size::CAPTION + 0.5,
            kit::REGULAR,
            theme::text_secondary(),
        ));
    });
}

fn import_card(
    ui: &mut egui::Ui,
    state: &mut HistoryState,
    scan: &Option<Scan>,
    running: &Option<Running>,
    busy: bool,
    actions: &mut Vec<HistoryAction>,
) {
    card(ui, |ui| {
        match running {
            Some(Running::Scanning) => caption(ui, tr!("Looking through the folder…")),
            Some(Running::Import {
                done,
                total,
                current,
            }) => {
                let current = current
                    .as_ref()
                    .map(|series| format!("{} {}", series.symbol, series.timeframe.label()))
                    .unwrap_or_default();
                row(
                    ui,
                    &tr!(
                        "Imported {done} of {total} files",
                        done = done.to_string(),
                        total = total.to_string()
                    ),
                    |ui| {
                        if kit::push_button(ui, None, tr_c!("history job", "Stop"), true).clicked()
                        {
                            actions.push(HistoryAction::Stop);
                        }
                        ui.label(kit::text(
                            current,
                            kit::size::CAPTION + 0.5,
                            kit::REGULAR,
                            theme::text_secondary(),
                        ));
                    },
                );
                return;
            }
            _ => {}
        }
        match scan {
            Some(scan) => {
                row(
                    ui,
                    &tr_n!(
                        scan.markets(),
                        "{files} files of {count} market · {size}",
                        "{files} files of {count} markets · {size}",
                        files = scan.found.len().to_string(),
                        size = format_bytes(scan.bytes)
                    ),
                    |ui| {
                        if kit::push_button(ui, None, tr!("Choose Another Folder…"), !busy)
                            .clicked()
                        {
                            actions.push(HistoryAction::ChooseFolder);
                        }
                    },
                );
                caption(ui, &scan.root.display().to_string());
                if scan.skipped > 0 {
                    caption(
                        ui,
                        &tr_n!(
                            scan.skipped,
                            "{count} other file is left out: mark prices, funding rates, open interest and spot pairs are not prices of a contract.",
                            "{count} other files are left out: mark prices, funding rates, open interest and spot pairs are not prices of a contract."
                        ),
                    );
                }
                kit::divider(ui);
                kit::field(
                    ui,
                    "history-import-markets",
                    tr!("Markets"),
                    Some(tr!("Empty imports every market of the folder.")),
                    "BTCUSDT, ETHUSDT",
                    &mut state.import_symbols,
                    false,
                );
                ui.add_space(10.0);
                ui.horizontal(|ui| {
                    let chosen = typed_markets(&state.import_symbols);
                    let files = scan
                        .found
                        .iter()
                        .filter(|found| chosen.is_empty() || chosen.contains(&found.series.symbol))
                        .count();
                    let label = tr_n!(files, "Import {count} File", "Import {count} Files");
                    if kit::push_button(ui, Some(Icon::Download), &label, !busy && files > 0)
                        .clicked()
                    {
                        actions.push(HistoryAction::Import(chosen));
                    }
                    if kit::push_button(ui, None, tr!("Cancel"), !busy).clicked() {
                        actions.push(HistoryAction::ClearScan);
                    }
                });
            }
            None => {
                row(ui, tr!("A freqtrade data folder"), |ui| {
                    if kit::push_button(ui, None, tr!("Choose Folder…"), !busy).clicked() {
                        actions.push(HistoryAction::ChooseFolder);
                    }
                });
            }
        }
    });
}

fn download_card(
    ui: &mut egui::Ui,
    state: &mut HistoryState,
    running: &Option<Running>,
    busy: bool,
    actions: &mut Vec<HistoryAction>,
) {
    card(ui, |ui| {
        if let Some(Running::Download { series, progress }) = running {
            row(
                ui,
                &format!("{} {}", series.symbol, series.timeframe.label()),
                |ui| {
                    if kit::push_button(ui, None, tr_c!("history job", "Stop"), true).clicked() {
                        actions.push(HistoryAction::Stop);
                    }
                    ui.label(kit::text(
                        tr!(
                            "{count} candles, back to {date}",
                            count = count(progress.candles),
                            date = progress.oldest_ms.map(date).unwrap_or_default()
                        ),
                        kit::size::CAPTION + 0.5,
                        kit::REGULAR,
                        theme::text_secondary(),
                    ));
                },
            );
            return;
        }
        let mut changed = false;
        changed |= kit::field(
            ui,
            "history-download-symbol",
            tr!("Contract"),
            None,
            "BTCUSDT",
            &mut state.symbol,
            false,
        )
        .changed();
        ui.add_space(10.0);
        changed |= kit::field(
            ui,
            "history-download-timeframe",
            tr!("Candle length"),
            Some(tr!(
                "One Bybit serves: 1m 3m 5m 15m 30m 1h 2h 4h 6h 12h 1D 1W 1M."
            )),
            "1m",
            &mut state.timeframe,
            false,
        )
        .changed();
        ui.add_space(10.0);
        changed |= kit::field(
            ui,
            "history-download-from",
            tr!("From"),
            Some(tr!("A UTC date, YYYY-MM-DD.")),
            "2024-01-01",
            &mut state.from,
            false,
        )
        .changed();
        if changed {
            state.form_error = None;
        }
        ui.add_space(10.0);
        if kit::push_button(ui, Some(Icon::Download), tr!("Download"), !busy).clicked() {
            match download_request(state) {
                Ok(action) => actions.push(action),
                Err(error) => state.form_error = Some(error),
            }
        }
        if let Some(error) = &state.form_error {
            status_message(ui, error, true);
        }
        caption(
            ui,
            tr!(
                "Bybit refuses some countries. If its candles do not load, set a proxy in Settings ▸ Network."
            ),
        );
    });
}

/// The download the form asks for, or what is wrong with it.
fn download_request(state: &HistoryState) -> Result<HistoryAction, String> {
    let source = DataSource::BybitFutures;
    let symbol = InstrumentId::new(source, state.symbol.trim()).api_symbol();
    if state.symbol.trim().is_empty() {
        return Err(tr!("Name a contract, such as BTCUSDT.").to_owned());
    }
    let timeframe = Timeframe::parse(state.timeframe.trim())
        .ok()
        .filter(|timeframe| source.natives().contains(timeframe))
        .ok_or_else(|| tr!("Bybit has no candles of that length.").to_owned())?;
    let from_ms = parse_date(&state.from)
        .ok_or_else(|| tr!("The date is not a YYYY-MM-DD date.").to_owned())?;
    if from_ms >= crate::clock::now_ms() {
        return Err(tr!("The date is not in the past.").to_owned());
    }
    Ok(HistoryAction::Download {
        series: Series::new(source, symbol, timeframe),
        from_ms,
    })
}

fn finished_text(finished: &Finished) -> (String, bool) {
    match finished {
        Finished::Imported {
            files,
            failed,
            candles,
            stopped,
        } => {
            let text = if *failed > 0 {
                tr_n!(
                    *failed,
                    "Imported {candles} candles from {files} files; {count} file could not be read.",
                    "Imported {candles} candles from {files} files; {count} files could not be read.",
                    candles = count(*candles),
                    files = files.to_string()
                )
            } else if *stopped {
                tr!(
                    "Stopped after {files} files: {candles} candles imported.",
                    files = files.to_string(),
                    candles = count(*candles)
                )
            } else {
                tr!(
                    "Imported {candles} candles from {files} files.",
                    candles = count(*candles),
                    files = files.to_string()
                )
            };
            (text, *failed > 0)
        }
        Finished::Downloaded {
            series,
            progress,
            stopped,
        } => {
            let market = format!("{} {}", series.symbol, series.timeframe.label());
            let date = progress.oldest_ms.map(date).unwrap_or_default();
            let text = if *stopped {
                tr!(
                    "Stopped: {market} is kept back to {date}.",
                    market = market,
                    date = date
                )
            } else {
                tr!(
                    "{market} is kept back to {date}: {count} candles.",
                    market = market,
                    date = date,
                    count = count(progress.candles)
                )
            };
            (text, false)
        }
        Finished::Failed(error) => (error.clone(), true),
    }
}

fn value_row(ui: &mut egui::Ui, title: &str, value: &str) {
    row(ui, title, |ui| {
        ui.label(kit::text(
            value,
            kit::size::BODY,
            kit::REGULAR,
            theme::text_secondary(),
        ));
    });
}

fn caption(ui: &mut egui::Ui, text: &str) {
    ui.add(
        egui::Label::new(kit::text(
            text,
            kit::size::CAPTION + 0.5,
            kit::REGULAR,
            theme::text_secondary(),
        ))
        .wrap()
        .selectable(true),
    );
}

fn confirm_delete(ctx: &egui::Context, state: &mut HistoryState, actions: &mut Vec<HistoryAction>) {
    let Some(symbol) = state.confirming_delete.clone() else {
        return;
    };
    match kit::confirm(
        ctx,
        egui::Id::new("settings-history-delete"),
        &kit::Confirm {
            icon: Icon::Trash,
            title: &tr!("Delete the candles of {market}?", market = symbol.as_str()),
            message: tr!(
                "Every length kept of this market is deleted. Charts download what they show again."
            ),
            destructive: tr!("Delete"),
        },
    ) {
        Some(kit::ConfirmOutcome::Confirmed) => {
            state.confirming_delete = None;
            actions.push(HistoryAction::Delete(symbol));
        }
        Some(kit::ConfirmOutcome::Cancelled) => state.confirming_delete = None,
        None => {}
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_typed_list_is_the_contracts_it_names() {
        assert_eq!(
            typed_markets("btcusdt, eth;  SOL/USDT:USDT"),
            ["BTCUSDT", "ETHUSDT", "SOLUSDT"]
        );
        assert!(typed_markets("  ").is_empty());
    }

    #[test]
    fn the_download_form_says_what_is_wrong() {
        let mut state = HistoryState {
            from: "2024-01-01".to_owned(),
            ..HistoryState::default()
        };
        assert!(matches!(
            download_request(&state),
            Ok(HistoryAction::Download { ref series, from_ms }) if series.symbol == "BTCUSDT"
                && series.timeframe == Timeframe::MINUTE_1
                && from_ms == 1_704_067_200_000
        ));
        state.timeframe = "8h".to_owned();
        assert!(download_request(&state).is_err());
        state.timeframe = "1h".to_owned();
        state.from = "yesterday".to_owned();
        assert!(download_request(&state).is_err());
    }

    /// The page with markets kept, a scanned folder and an import running, in both themes; with
    /// `DEGENVIEW_GALLERY_DIR` set it is written out to look at.
    #[test]
    fn the_page_draws_what_is_kept_a_scan_and_a_running_import() {
        use crate::service::history::coverage::Span;
        use crate::service::history::import::{Format, Found};
        use crate::service::history::jobs::Snapshot;
        use crate::ui::render_tests::{Screen, gallery_dir};
        use crate::ui::settings::window::{
            SIDEBAR_WIDTH, SettingsSection, WINDOW_SIZE, page_shell,
        };
        use crate::ui::theme::{self, AppTheme};
        let info = |symbol: &str, timeframe: Timeframe, rows: u64| SeriesInfo {
            series: Series::new(DataSource::BybitFutures, symbol, timeframe),
            rows,
            first_ms: Some(1_754_006_400_000),
            last_ms: Some(1_789_045_140_000),
            bytes: rows * 21,
            spans: vec![Span::new(1_754_006_400_000, 1_789_045_200_000)],
        };
        let found = |symbol: &str| Found {
            path: format!("/data/bybit/futures/{symbol}-1m-futures.feather").into(),
            series: Series::new(DataSource::BybitFutures, symbol, Timeframe::MINUTE_1),
            format: Format::Feather,
        };
        let _theme = crate::ui::theme::RestoreDefaultTheme;
        for (name, app_theme) in [("dark", AppTheme::Dark), ("light", AppTheme::Light)] {
            // Tall enough for the whole page, which in the window scrolls.
            let mut screen = Screen::new(eframe::egui::Vec2::new(
                WINDOW_SIZE.x - SIDEBAR_WIDTH,
                1_500.0,
            ));
            theme::apply(&screen.ctx, app_theme);
            let mut state = HistoryState::default();
            state.requested = true;
            state.jobs.show(Snapshot {
                listing: Some(vec![
                    info("BTCUSDT", Timeframe::MINUTE_1, 583_979),
                    info("BTCUSDT", Timeframe::HOUR_1, 33_600),
                    info("ETHUSDT", Timeframe::MINUTE_1, 583_980),
                ]),
                scan: Some(Scan {
                    root: "/Users/me/freqtrade/user_data/data/bybit/futures".into(),
                    found: vec![found("BTC_USDT_USDT"), found("ETH_USDT_USDT")],
                    skipped: 800,
                    bytes: 32_000_000,
                }),
                running: None,
                finished: Some(Finished::Imported {
                    files: 8,
                    failed: 0,
                    candles: 1_673_000,
                    stopped: false,
                }),
            });
            let mut actions = Vec::new();
            let mut last = None;
            for _ in 0..3 {
                last = Some(screen.run(Vec::new(), |ui| {
                    let mut page =
                        ui.new_child(eframe::egui::UiBuilder::new().max_rect(ui.max_rect()));
                    page_shell(
                        &mut page,
                        SettingsSection::History,
                        "Bybit Futures candles kept on this computer.",
                        |ui| body(ui, &mut state, &mut actions),
                    );
                }));
            }
            assert!(actions.is_empty(), "{name}: nothing was clicked");
            if gallery_dir().is_some() {
                screen.save(&format!("settings-history-{name}"), last.expect("a frame"));
            }
        }
    }
}
