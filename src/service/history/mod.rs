//! Candles kept on disk for good: what a chart of a kept source has fetched, what was downloaded on
//! purpose ([`download`]) and what was imported from files ([`import`]). A chart of such a source
//! reads the store first and asks the exchange only for what it lacks, so history once fetched
//! opens at once and scrolling back through it needs no network.
//!
//! Kept sources: Bybit Futures ([`keeps`]). The store is `history.sqlite` in the data directory
//! (`DEGENVIEW_HISTORY_PATH` overrides it), never the cache directory: an import is the user's
//! data, not something to regenerate, and Clear Cache leaves it.
//!
//! What is complete is tracked per series as spans ([`coverage`]): a span says every candle the
//! exchange has in it is stored. The forming candle is stored but never covered, so it is always
//! asked for again.

pub mod cli;
pub mod coverage;
pub mod import;
pub mod jobs;
mod store;

pub use store::{Series, SeriesInfo, Store, StoreError};

use crate::lock::lock;
use crate::model::market::bucket::bucket_start_ms;
use crate::model::{DataSource, Kline, Timeframe};
use crate::service::ProviderError;
use coverage::Span;
use std::path::PathBuf;
use std::sync::{Mutex, OnceLock};

/// Overrides where the store is kept (a scratch file for a dev run or the command line).
pub const PATH_ENV: &str = "DEGENVIEW_HISTORY_PATH";

/// How long after a bucket closes its candle is taken as final: the exchange may still be
/// writing the last trades of a minute when the next one opens.
const SETTLE_MS: i64 = 10_000;

/// Open times are positive: a span from here is "since the market's first candle".
const HISTORY_START: i64 = 0;

/// The most rows one request to an exchange asks for while a page is put together.
const MOST_ROWS_A_STEP: usize = 1_000;

/// Whether charts of `source` read and fill the store.
pub fn keeps(source: DataSource) -> bool {
    matches!(source, DataSource::BybitFutures)
}

/// Where the store is: [`PATH_ENV`], else `history.sqlite` in the data directory.
pub fn path() -> Option<PathBuf> {
    std::env::var_os(PATH_ENV)
        .filter(|value| !value.is_empty())
        .map(PathBuf::from)
        .or_else(|| crate::paths::data_dir().map(|dir| dir.join("history.sqlite")))
}

/// The app's store, opened on first use; `None` under `cfg!(test)` and when it cannot be opened
/// (then every page comes from the exchange, as for any other source).
pub fn global() -> Option<&'static Mutex<Store>> {
    static STORE: OnceLock<Option<Mutex<Store>>> = OnceLock::new();
    STORE
        .get_or_init(|| {
            if cfg!(test) {
                return None;
            }
            let path = path()?;
            match Store::open(&path) {
                Ok(store) => Some(Mutex::new(store)),
                Err(error) => {
                    eprintln!("history store at {} not opened: {error}", path.display());
                    None
                }
            }
        })
        .as_ref()
}

/// Up to `wanted` candles of `series` that open before `after`, oldest first; a short answer is
/// the start of the market's history, as for `fetch` itself. `fetch(after, wanted)` asks the
/// exchange in the same terms. Without a store this is `fetch`.
pub fn page(
    series: &Series,
    after: i64,
    wanted: usize,
    fetch: impl FnMut(i64, usize) -> Result<Vec<Kline>, ProviderError>,
) -> Result<Vec<Kline>, ProviderError> {
    match global() {
        Some(store) => page_in(store, series, after, wanted, crate::clock::now_ms(), fetch),
        None => {
            let mut fetch = fetch;
            fetch(after, wanted)
        }
    }
}

/// [`page`] on a given store at a given time. A store that fails is passed over: the exchange
/// answers, and nothing is kept.
pub fn page_in(
    store: &Mutex<Store>,
    series: &Series,
    after: i64,
    wanted: usize,
    now_ms: i64,
    mut fetch: impl FnMut(i64, usize) -> Result<Vec<Kline>, ProviderError>,
) -> Result<Vec<Kline>, ProviderError> {
    let base = series.timeframe;
    let Ok(Some(id)) = lock(store).series_id(series, true) else {
        return fetch(after, wanted);
    };
    // What closed before this is final; the forming candle and the one just closed are not.
    let settled = bucket_start_ms(base, now_ms - SETTLE_MS);
    let mut pages: Vec<Vec<Kline>> = Vec::new();
    let mut held = 0;
    let mut cursor = after;
    while held < wanted && cursor > HISTORY_START {
        let need = wanted - held;
        let Ok(spans) = lock(store).spans(id) else {
            pages.push(fetch(cursor, need)?);
            break;
        };
        if let Some(span) = coverage::containing(&spans, cursor - 1) {
            let rows = lock(store)
                .read_back(id, base, cursor, need, span.start)
                .unwrap_or_default();
            held += rows.len();
            let full = rows.len() == need;
            pages.push(rows);
            if full || span.start <= HISTORY_START {
                break;
            }
            cursor = span.start;
            continue;
        }
        // Not known here: ask the exchange back to where the store's knowledge resumes.
        let resumes = coverage::newest_end_before(&spans, cursor);
        let ask = match resumes {
            Some(end) => need.min(buckets_between(base, end, cursor)).max(1),
            None => need,
        }
        .min(MOST_ROWS_A_STEP);
        let rows: Vec<Kline> = match fetch(cursor, ask) {
            Ok(rows) => rows
                .into_iter()
                .filter(|candle| candle.open_time < cursor)
                .collect(),
            // The exchange cannot be reached (no network, a country it refuses): what the store
            // holds before the cursor is still the market's history, holes and all. Nothing is
            // covered, so the next request asks again.
            Err(error) => {
                let held = lock(store)
                    .read_back(id, base, cursor, need, HISTORY_START)
                    .unwrap_or_default();
                if held.is_empty() && pages.iter().all(Vec::is_empty) {
                    return Err(error);
                }
                pages.push(held);
                break;
            }
        };
        let short = rows.len() < ask;
        let from = match (short, rows.first()) {
            // Fewer than asked: the exchange has nothing older than what it sent, back to where
            // the store resumes or to the market's first candle.
            (true, _) => resumes.unwrap_or(HISTORY_START),
            (false, Some(first)) => first.open_time,
            (false, None) => cursor,
        };
        {
            let mut store = lock(store);
            if store.upsert(id, base, &rows).is_ok() {
                let _ = store.cover(id, Span::new(from, cursor.min(settled)));
            }
        }
        let oldest = rows.first().map(|candle| candle.open_time);
        held += rows.len();
        pages.push(rows);
        match (short, resumes, oldest) {
            (true, None, _) => break,
            (true, Some(end), _) => cursor = end.min(oldest.unwrap_or(end)),
            (false, _, Some(oldest)) if oldest < cursor => cursor = oldest,
            _ => break,
        }
    }
    let mut candles: Vec<Kline> = pages.into_iter().rev().flatten().collect();
    if candles.len() > wanted {
        candles.drain(..candles.len() - wanted);
    }
    Ok(candles)
}

/// How many buckets of `base` open in `[from, to)`, rounded up (months by their nominal length).
fn buckets_between(base: Timeframe, from: i64, to: i64) -> usize {
    let length = base.nominal_ms().max(1);
    ((to - from).max(0) as u64).div_ceil(length as u64) as usize
}

/// How far a download has come.
#[derive(Clone, Copy, Debug, Default, PartialEq)]
pub struct Progress {
    /// Candles read back so far (from the store or the exchange).
    pub candles: u64,
    /// The open time of the oldest of them.
    pub oldest_ms: Option<i64>,
}

/// Fills the store with every candle of `series` that opens in `[from_ms, to_ms)`, paging back
/// from `to_ms`: what the store already holds is read, the rest is asked for. `progress` is told
/// after every page and stops the download by answering `false`.
pub fn download(
    series: &Series,
    from_ms: i64,
    to_ms: i64,
    mut progress: impl FnMut(Progress) -> bool,
) -> Result<Progress, ProviderError> {
    let Some(store) = global() else {
        return Err(ProviderError::other(
            "The history store could not be opened.",
        ));
    };
    download_in(
        store,
        series,
        from_ms,
        to_ms,
        crate::clock::now_ms(),
        exchange(series)?,
        &mut progress,
    )
}

/// What asks the exchange of a kept source for a page of `series`.
fn exchange(
    series: &Series,
) -> Result<impl FnMut(i64, usize) -> Result<Vec<Kline>, ProviderError> + '_, ProviderError> {
    use crate::service::market::bybit::{Category, fetch_page};
    let category = Category::of(series.source)
        .filter(|_| keeps(series.source))
        .ok_or_else(|| ProviderError::other("This source keeps no history."))?;
    Ok(move |after: i64, wanted: usize| {
        fetch_page(
            category,
            &series.symbol,
            series.timeframe,
            wanted,
            Some(after - 1),
        )
    })
}

pub fn download_in(
    store: &Mutex<Store>,
    series: &Series,
    from_ms: i64,
    to_ms: i64,
    now_ms: i64,
    mut fetch: impl FnMut(i64, usize) -> Result<Vec<Kline>, ProviderError>,
    progress: &mut dyn FnMut(Progress) -> bool,
) -> Result<Progress, ProviderError> {
    let mut done = Progress::default();
    let mut cursor = to_ms;
    while cursor > from_ms {
        let rows = page_in(store, series, cursor, MOST_ROWS_A_STEP, now_ms, &mut fetch)?;
        let rows: Vec<&Kline> = rows
            .iter()
            .filter(|candle| candle.open_time >= from_ms)
            .collect();
        let Some(oldest) = rows.first().map(|candle| candle.open_time) else {
            break;
        };
        done.candles += rows.len() as u64;
        done.oldest_ms = Some(oldest);
        if !progress(done) || rows.len() < MOST_ROWS_A_STEP || oldest >= cursor {
            break;
        }
        cursor = oldest;
    }
    Ok(done)
}

/// The markets of `source` the app's store keeps candles of, for a search the exchange cannot
/// answer.
pub fn kept_symbols(source: DataSource) -> Vec<String> {
    global()
        .and_then(|store| lock(store).symbols(source).ok())
        .unwrap_or_default()
}

/// Every series in the app's store.
pub fn list() -> Result<Vec<SeriesInfo>, StoreError> {
    match global() {
        Some(store) => lock(store).list(),
        None => Ok(Vec::new()),
    }
}

/// Forgets a series in the app's store.
pub fn delete(series: &Series) -> Result<bool, StoreError> {
    match global() {
        Some(store) => lock(store).delete(series),
        None => Ok(false),
    }
}

#[cfg(test)]
mod tests {
    use super::store::tests::minutes;
    use super::*;
    use std::cell::RefCell;

    const MINUTE: i64 = 60_000;

    fn series() -> Series {
        Series::new(DataSource::BybitFutures, "BTCUSDT", Timeframe::MINUTE_1)
    }

    /// An exchange with one candle a minute from minute `first` to minute `last`, answering as
    /// Bybit does, and counting the rows it was asked for.
    struct Exchange {
        first: i64,
        last: i64,
        asked: RefCell<Vec<(i64, usize)>>,
    }

    impl Exchange {
        fn new(first: i64, last: i64) -> Self {
            Self {
                first,
                last,
                asked: RefCell::default(),
            }
        }

        fn fetch(&self) -> impl FnMut(i64, usize) -> Result<Vec<Kline>, ProviderError> + '_ {
            move |after, wanted| {
                self.asked.borrow_mut().push((after, wanted));
                let newest = ((after - 1).div_euclid(MINUTE)).min(self.last);
                let oldest = (newest - wanted as i64 + 1).max(self.first);
                Ok(if newest < oldest {
                    Vec::new()
                } else {
                    minutes(oldest * MINUTE, newest - oldest + 1)
                })
            }
        }

        fn rows_asked(&self) -> usize {
            self.asked.borrow().iter().map(|(_, wanted)| wanted).sum()
        }
    }

    fn store() -> Mutex<Store> {
        Mutex::new(Store::in_memory().unwrap())
    }

    #[test]
    fn a_page_the_store_holds_is_read_without_asking() {
        let store = store();
        let exchange = Exchange::new(0, 10_000);
        let now = 10_001 * MINUTE;
        let first = page_in(
            &store,
            &series(),
            5_000 * MINUTE,
            500,
            now,
            exchange.fetch(),
        )
        .unwrap();
        assert_eq!(first.len(), 500);
        assert_eq!(exchange.asked.borrow().len(), 1);
        let again = page_in(
            &store,
            &series(),
            5_000 * MINUTE,
            500,
            now,
            exchange.fetch(),
        )
        .unwrap();
        assert_eq!(again, first);
        assert_eq!(
            exchange.asked.borrow().len(),
            1,
            "the second page came from the store"
        );
    }

    #[test]
    fn only_what_is_missing_is_asked_for_and_the_forming_candle_always_is() {
        let store = store();
        let exchange = Exchange::new(0, 10_000);
        page_in(
            &store,
            &series(),
            9_000 * MINUTE,
            1_000,
            10_001 * MINUTE,
            exchange.fetch(),
        )
        .unwrap();
        // Later, the chart asks for the newest 1,000: the store holds 8,000..9,000 already.
        let exchange = Exchange::new(0, 9_100);
        let now = 9_100 * MINUTE + 30_000;
        let candles = page_in(&store, &series(), now + 1, 1_000, now, exchange.fetch()).unwrap();
        assert_eq!(candles.len(), 1_000);
        assert_eq!(candles.last().unwrap().open_time, 9_100 * MINUTE);
        assert_eq!(candles[0].open_time, 8_101 * MINUTE);
        assert!(
            candles
                .windows(2)
                .all(|pair| pair[1].open_time - pair[0].open_time == MINUTE)
        );
        assert_eq!(
            exchange.rows_asked(),
            101,
            "only the 101 minutes after the stored ones"
        );
        // The forming minute was not taken as final: it is asked for again.
        page_in(&store, &series(), now + 1, 10, now, exchange.fetch()).unwrap();
        assert!(exchange.asked.borrow().len() >= 2);
    }

    #[test]
    fn the_start_of_history_is_remembered() {
        let store = store();
        let exchange = Exchange::new(100, 400);
        let now = 1_000 * MINUTE;
        let candles = page_in(
            &store,
            &series(),
            401 * MINUTE,
            1_000,
            now,
            exchange.fetch(),
        )
        .unwrap();
        assert_eq!(candles.len(), 301);
        let asked = exchange.asked.borrow().len();
        let older = page_in(
            &store,
            &series(),
            100 * MINUTE,
            1_000,
            now,
            exchange.fetch(),
        )
        .unwrap();
        assert!(older.is_empty());
        assert_eq!(
            exchange.asked.borrow().len(),
            asked,
            "before the first candle is known empty"
        );
    }

    #[test]
    fn a_download_fills_the_store_and_a_second_one_asks_nothing() {
        let store = store();
        let exchange = Exchange::new(0, 5_000);
        let now = 6_000 * MINUTE;
        let mut pages = 0;
        let done = download_in(
            &store,
            &series(),
            1_000 * MINUTE,
            5_001 * MINUTE,
            now,
            exchange.fetch(),
            &mut |_| {
                pages += 1;
                true
            },
        )
        .unwrap();
        assert_eq!(done.candles, 4_001);
        assert_eq!(done.oldest_ms, Some(1_000 * MINUTE));
        assert!(pages >= 4);
        let asked = exchange.asked.borrow().len();
        let again = download_in(
            &store,
            &series(),
            1_000 * MINUTE,
            5_001 * MINUTE,
            now,
            exchange.fetch(),
            &mut |_| true,
        )
        .unwrap();
        assert_eq!(again.candles, 4_001);
        assert_eq!(exchange.asked.borrow().len(), asked);
    }

    #[test]
    fn a_failed_request_with_nothing_kept_is_the_answer_and_nothing_is_covered() {
        let store = store();
        let failed = page_in(
            &store,
            &series(),
            100 * MINUTE,
            10,
            1_000 * MINUTE,
            |_, _| Err(ProviderError::other("down")),
        );
        assert_eq!(failed, Err(ProviderError::other("down")));
        let id = lock(&store).series_id(&series(), false).unwrap().unwrap();
        assert!(lock(&store).spans(id).unwrap().is_empty());
    }

    #[test]
    fn without_the_exchange_the_kept_candles_are_the_answer() {
        let store = store();
        // An import that ends at minute 2,000; the chart opens at minute 5,000 with no network.
        let exchange = Exchange::new(0, 2_000);
        page_in(
            &store,
            &series(),
            2_001 * MINUTE,
            1_000,
            2_001 * MINUTE,
            exchange.fetch(),
        )
        .unwrap();
        let now = 5_000 * MINUTE;
        let offline = |_: i64, _: usize| Err(ProviderError::other("no network"));
        let candles = page_in(&store, &series(), now + 1, 500, now, offline).unwrap();
        assert_eq!(candles.len(), 500);
        assert_eq!(candles.last().unwrap().open_time, 2_000 * MINUTE);
        let id = lock(&store).series_id(&series(), false).unwrap().unwrap();
        assert_eq!(
            lock(&store).spans(id).unwrap(),
            [Span::new(1_001 * MINUTE, 2_000 * MINUTE)],
            "nothing past the kept candles was taken as known"
        );
        // Older pages read the kept candles too.
        let older = page_in(&store, &series(), 1_501 * MINUTE, 1_000, now, offline).unwrap();
        assert_eq!(older.len(), 500);
    }
}
