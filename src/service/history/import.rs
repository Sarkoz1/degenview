//! Candles from files into the history store: freqtrade's data folders (`.feather`, `.json`,
//! `.json.gz`/`.jsongz`) and CSV.
//!
//! freqtrade names a futures file after its pair, its candle length and its candle type:
//! `BTC_USDT_USDT-1m-futures.feather` is the perpetual `BTC/USDT:USDT` (Bybit's `BTCUSDT`) in
//! one-minute candles. Only `futures` candles are prices; `mark`, `index`, `premiumIndex`,
//! `funding_rate` and `open_interest` files are other series and are left out, and so are spot
//! files (`BTC_USDT-1m.feather`): spot charts keep no history. A CSV is named
//! `<SYMBOL>-<length>.csv` (`BTCUSDT-1m.csv`, or freqtrade's own name) and holds a time column
//! (epoch seconds or milliseconds, or an ISO date) and open, high, low, close and volume.
//!
//! An imported series is covered where it has no hole longer than [`RUN_GAP_BUCKETS`]: a longer
//! one is asked of the exchange when a chart reaches it. The longer lengths Bybit serves are folded
//! from it ([`derived_lengths`]) where the store does not already have them, so one-minute files
//! open hourly and daily charts too.

use super::coverage::{self, Span};
use super::{SETTLE_MS, Series, Store, StoreError};
use crate::lock::lock;
use crate::model::market::bucket::{Grid, bucket_start_ms, next_bucket_start_ms};
use crate::model::{DataSource, InstrumentId, Kline, Timeframe};
use std::io::Read;
use std::path::{Path, PathBuf};
use std::sync::Mutex;

/// A hole of more buckets than this splits an imported series into two covered spans.
pub const RUN_GAP_BUCKETS: i64 = 60;

/// Candles written to the store at a time, so a chart reading it is not held up for long.
const BATCH: usize = 50_000;

/// How deep [`scan`] looks into a folder: `user_data/data/bybit/futures` is three below
/// `user_data`.
const SCAN_DEPTH: usize = 5;

/// How a file holds its candles.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Format {
    Feather,
    Json,
    JsonGz,
    Csv,
}

/// A file [`scan`] found and what it holds.
#[derive(Clone, Debug, PartialEq)]
pub struct Found {
    pub path: PathBuf,
    pub series: Series,
    pub format: Format,
}

/// What one file added.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct Imported {
    pub candles: usize,
    pub first_ms: Option<i64>,
    pub last_ms: Option<i64>,
    /// Longer lengths folded from it, and how many candles of each.
    pub derived: Vec<(Timeframe, usize)>,
}

#[derive(Debug, thiserror::Error)]
pub enum ImportError {
    #[error("{0}")]
    Io(#[from] std::io::Error),
    #[error("{0}")]
    Store(#[from] StoreError),
    #[error("not a candle file: {0}")]
    Format(String),
}

/// Why a file [`scan`] passed over is not imported.
#[derive(Clone, Debug, PartialEq)]
pub struct Skipped {
    pub path: PathBuf,
    pub reason: String,
}

/// The candle files under `paths` (files, or folders looked through [`SCAN_DEPTH`] deep), and the
/// candle-like files left out with why. Every series is of `source` (Bybit Futures for freqtrade's
/// futures files).
pub fn scan(paths: &[PathBuf], source: DataSource) -> (Vec<Found>, Vec<Skipped>) {
    let mut found = Vec::new();
    let mut skipped = Vec::new();
    for path in paths {
        walk(path, SCAN_DEPTH, source, &mut found, &mut skipped);
    }
    found.sort_by(|a, b| {
        (&a.series.symbol, a.series.timeframe, &a.path).cmp(&(
            &b.series.symbol,
            b.series.timeframe,
            &b.path,
        ))
    });
    (found, skipped)
}

fn walk(
    path: &Path,
    depth: usize,
    source: DataSource,
    found: &mut Vec<Found>,
    skipped: &mut Vec<Skipped>,
) {
    if path.is_dir() {
        if depth == 0 {
            return;
        }
        let Ok(entries) = std::fs::read_dir(path) else {
            return;
        };
        let mut children: Vec<PathBuf> = entries.flatten().map(|entry| entry.path()).collect();
        children.sort();
        for child in children {
            walk(&child, depth - 1, source, found, skipped);
        }
        return;
    }
    let Some(name) = path.file_name().and_then(|name| name.to_str()) else {
        return;
    };
    match recognize(name, source) {
        Recognized::Candles(series, format) => found.push(Found {
            path: path.to_owned(),
            series,
            format,
        }),
        Recognized::Skipped(reason) => skipped.push(Skipped {
            path: path.to_owned(),
            reason,
        }),
        Recognized::Other => {}
    }
}

enum Recognized {
    Candles(Series, Format),
    Skipped(String),
    /// Not a candle file at all (a README, a leverage-tier list).
    Other,
}

/// What a file name says it holds.
fn recognize(name: &str, source: DataSource) -> Recognized {
    let (stem, format) = if let Some(stem) = name.strip_suffix(".feather") {
        (stem, Format::Feather)
    } else if let Some(stem) = name
        .strip_suffix(".json.gz")
        .or_else(|| name.strip_suffix(".jsongz"))
    {
        (stem, Format::JsonGz)
    } else if let Some(stem) = name.strip_suffix(".json") {
        (stem, Format::Json)
    } else if let Some(stem) = name.strip_suffix(".csv") {
        (stem, Format::Csv)
    } else {
        return Recognized::Other;
    };
    // `<pair>-<length>-<candle type>` or, for spot and plain CSV, `<pair>-<length>`.
    let mut parts: Vec<&str> = stem.rsplitn(3, '-').collect();
    parts.reverse();
    let (pair, length, kind) = match parts.as_slice() {
        [pair, length, kind] if Timeframe::parse(length).is_ok() => (*pair, *length, Some(*kind)),
        [.., pair, length] if Timeframe::parse(length).is_ok() => (*pair, *length, None),
        _ => match stem.rsplit_once(['-', '_']) {
            Some((pair, length)) if format == Format::Csv && Timeframe::parse(length).is_ok() => {
                (pair, length, None)
            }
            _ => return Recognized::Other,
        },
    };
    // `BTC_USDT-1h-futures` splits as `BTC_USDT`, `1h`, `futures`; a dated `BTCUSDT-26DEC25-1m`
    // splits its expiry into the pair.
    let pair = if parts.len() == 3 && kind.is_none() {
        stem.rsplit_once('-').map_or(pair, |(head, _)| head)
    } else {
        pair
    };
    let Ok(timeframe) = Timeframe::parse(length) else {
        return Recognized::Other;
    };
    match kind {
        Some("futures") => {}
        Some(other) => {
            return Recognized::Skipped(format!("{other} candles are not prices"));
        }
        // A freqtrade pair without a settlement currency is a spot market.
        None if pair.matches('_').count() == 1 && format != Format::Csv => {
            return Recognized::Skipped("a spot market: spot charts keep no history".to_owned());
        }
        None => {}
    }
    if !source.natives().contains(&timeframe) {
        return Recognized::Skipped(format!(
            "{} has no {} candles of its own",
            source.display_name(),
            timeframe.label()
        ));
    }
    Recognized::Candles(
        Series::new(source, freqtrade_symbol(source, pair), timeframe),
        format,
    )
}

/// The exchange's id of a freqtrade pair as its file names it: `BTC_USDT_USDT` is
/// `BTC/USDT:USDT`, `BTCUSDT` on Bybit.
fn freqtrade_symbol(source: DataSource, pair: &str) -> String {
    let parts: Vec<&str> = pair.split('_').collect();
    let spelled = match parts.as_slice() {
        [base, quote, settle] => format!("{base}/{quote}:{settle}"),
        [base, quote] => format!("{base}/{quote}"),
        _ => pair.to_owned(),
    };
    InstrumentId::new(source, spelled).api_symbol()
}

/// Reads `found` and adds it to `store`. `now_ms` bounds what is taken as final.
pub fn import_file(
    store: &Mutex<Store>,
    found: &Found,
    now_ms: i64,
) -> Result<Imported, ImportError> {
    let base = found.series.timeframe;
    let candles = read(&found.path, found.format, base)?;
    import_candles(store, &found.series, candles, now_ms)
}

/// Adds `candles` of `series` to `store`, covering where they have no long hole, and folds the
/// longer lengths from them.
pub fn import_candles(
    store: &Mutex<Store>,
    series: &Series,
    candles: Vec<Kline>,
    now_ms: i64,
) -> Result<Imported, ImportError> {
    let base = series.timeframe;
    let settled = bucket_start_ms(base, now_ms - SETTLE_MS);
    let mut candles = crate::service::normalize(candles);
    // A candle not on its bucket's start was cut by another clock: it is no candle of this market.
    candles.retain(|candle| {
        bucket_start_ms(base, candle.open_time) == candle.open_time && candle.open_time < settled
    });
    let mut imported = Imported {
        candles: candles.len(),
        first_ms: candles.first().map(|candle| candle.open_time),
        last_ms: candles.last().map(|candle| candle.open_time),
        derived: Vec::new(),
    };
    if candles.is_empty() {
        return Ok(imported);
    }
    let id = lock(store)
        .series_id(series, true)?
        .ok_or_else(|| ImportError::Format("no series".to_owned()))?;
    for batch in candles.chunks(BATCH) {
        lock(store).upsert(id, base, batch)?;
    }
    let runs = runs(&candles, base);
    for run in &runs {
        lock(store).cover(id, *run)?;
    }
    for target in derived_lengths(series.source, base) {
        let count = derive(store, series, &candles, &runs, target)?;
        if count > 0 {
            imported.derived.push((target, count));
        }
    }
    Ok(imported)
}

/// The spans `candles` (ascending, of `base`) have no hole of more than [`RUN_GAP_BUCKETS`] in.
fn runs(candles: &[Kline], base: Timeframe) -> Vec<Span> {
    let mut out: Vec<Span> = Vec::new();
    let gap = base.nominal_ms() * RUN_GAP_BUCKETS;
    for candle in candles {
        let end = next_bucket_start_ms(base, candle.open_time);
        match out.last_mut() {
            Some(run) if candle.open_time - run.end <= gap => run.end = end,
            _ => out.push(Span::new(candle.open_time, end)),
        }
    }
    out
}

/// The lengths the source serves that fold exactly from `base` and are longer.
pub fn derived_lengths(source: DataSource, base: Timeframe) -> Vec<Timeframe> {
    source
        .natives()
        .iter()
        .copied()
        .filter(|target| *target > base && Grid::Utc.fold_base(*target, &[base]) == Some(base))
        .collect()
}

/// Folds `candles` of each run into `target` and stores the whole buckets the store has no
/// candles of yet; returns how many.
fn derive(
    store: &Mutex<Store>,
    series: &Series,
    candles: &[Kline],
    runs: &[Span],
    target: Timeframe,
) -> Result<usize, ImportError> {
    let target_series = Series::new(series.source, series.symbol.clone(), target);
    let id = lock(store)
        .series_id(&target_series, true)?
        .ok_or_else(|| ImportError::Format("no series".to_owned()))?;
    let held = lock(store).spans(id)?;
    let mut count = 0;
    for run in runs {
        let inside: Vec<Kline> = candles
            .iter()
            .filter(|candle| run.contains(candle.open_time))
            .cloned()
            .collect();
        // Only buckets the run holds from start to end.
        let whole: Vec<Kline> = Grid::Utc
            .fold(&inside, target, false)
            .into_iter()
            .filter(|bucket| {
                bucket.open_time >= run.start
                    && next_bucket_start_ms(target, bucket.open_time) <= run.end
            })
            .collect();
        let (Some(first), Some(last)) = (whole.first(), whole.last()) else {
            continue;
        };
        let span = Span::new(
            first.open_time,
            next_bucket_start_ms(target, last.open_time),
        );
        for gap in coverage::missing(&held, span) {
            let fill: Vec<Kline> = whole
                .iter()
                .filter(|bucket| {
                    bucket.open_time >= gap.start
                        && next_bucket_start_ms(target, bucket.open_time) <= gap.end
                })
                .cloned()
                .collect();
            let (Some(first), Some(last)) = (fill.first(), fill.last()) else {
                continue;
            };
            let covered = Span::new(
                first.open_time,
                next_bucket_start_ms(target, last.open_time),
            );
            let mut store = lock(store);
            store.upsert(id, target, &fill)?;
            store.cover(id, covered)?;
            count += fill.len();
        }
    }
    Ok(count)
}

/// The candles of a file, oldest first, with the close of their bucket.
pub fn read(path: &Path, format: Format, base: Timeframe) -> Result<Vec<Kline>, ImportError> {
    let rows = match format {
        Format::Feather => read_feather(path)?,
        Format::Json => parse_json(&std::fs::read_to_string(path)?)?,
        Format::JsonGz => {
            let mut text = String::new();
            flate2::read::GzDecoder::new(std::fs::File::open(path)?).read_to_string(&mut text)?;
            parse_json(&text)?
        }
        Format::Csv => parse_csv(&std::fs::read_to_string(path)?)?,
    };
    Ok(rows
        .into_iter()
        .map(|[time, open, high, low, close, volume]| {
            let open_time = time as i64;
            Kline {
                open_time,
                close_time: next_bucket_start_ms(base, open_time) - 1,
                open,
                high,
                low,
                close,
                volume,
            }
        })
        .collect())
}

/// One row: open time in milliseconds, open, high, low, close, volume.
type Row = [f64; 6];

/// freqtrade's feather files: an Arrow IPC file of `date` (a UTC timestamp) and `open`, `high`,
/// `low`, `close`, `volume` (floats), LZ4-compressed.
fn read_feather(path: &Path) -> Result<Vec<Row>, ImportError> {
    use arrow_array::Array;
    use arrow_array::cast::AsArray;
    use arrow_array::types::{
        Float32Type, Float64Type, Int64Type, TimestampMicrosecondType, TimestampMillisecondType,
        TimestampNanosecondType, TimestampSecondType,
    };
    use arrow_schema::{DataType, TimeUnit};

    let file = std::fs::File::open(path)?;
    let reader = arrow_ipc::reader::FileReader::try_new(std::io::BufReader::new(file), None)
        .map_err(|error| ImportError::Format(error.to_string()))?;
    let mut rows: Vec<Row> = Vec::new();
    for batch in reader {
        let batch = batch.map_err(|error| ImportError::Format(error.to_string()))?;
        let column = |name: &str| {
            batch
                .column_by_name(name)
                .cloned()
                .ok_or_else(|| ImportError::Format(format!("no {name} column")))
        };
        let times: Vec<Option<f64>> = {
            let date = column("date")?;
            let millis = |values: Vec<Option<i64>>, per_ms: f64| -> Vec<Option<f64>> {
                values
                    .into_iter()
                    .map(|value| value.map(|value| value as f64 / per_ms))
                    .collect()
            };
            match date.data_type() {
                DataType::Timestamp(TimeUnit::Millisecond, _) => millis(
                    date.as_primitive::<TimestampMillisecondType>()
                        .iter()
                        .collect(),
                    1.0,
                ),
                DataType::Timestamp(TimeUnit::Microsecond, _) => millis(
                    date.as_primitive::<TimestampMicrosecondType>()
                        .iter()
                        .collect(),
                    1_000.0,
                ),
                DataType::Timestamp(TimeUnit::Nanosecond, _) => millis(
                    date.as_primitive::<TimestampNanosecondType>()
                        .iter()
                        .collect(),
                    1_000_000.0,
                ),
                DataType::Timestamp(TimeUnit::Second, _) => millis(
                    date.as_primitive::<TimestampSecondType>().iter().collect(),
                    0.001,
                ),
                DataType::Int64 => millis(date.as_primitive::<Int64Type>().iter().collect(), 1.0),
                other => return Err(ImportError::Format(format!("a date column of {other}"))),
            }
        };
        let mut prices: Vec<Vec<Option<f64>>> = Vec::with_capacity(5);
        for name in ["open", "high", "low", "close", "volume"] {
            let values = column(name)?;
            prices.push(match values.data_type() {
                DataType::Float64 => values.as_primitive::<Float64Type>().iter().collect(),
                DataType::Float32 => values
                    .as_primitive::<Float32Type>()
                    .iter()
                    .map(|value| value.map(f64::from))
                    .collect(),
                DataType::Int64 => values
                    .as_primitive::<Int64Type>()
                    .iter()
                    .map(|value| value.map(|value| value as f64))
                    .collect(),
                other => return Err(ImportError::Format(format!("a {name} column of {other}"))),
            });
            debug_assert_eq!(values.len(), times.len());
        }
        for (index, time) in times.iter().enumerate() {
            let column = |at: usize| prices[at].get(index).copied().flatten();
            if let (Some(time), Some(open), Some(high), Some(low), Some(close)) =
                (*time, column(0), column(1), column(2), column(3))
            {
                rows.push([time, open, high, low, close, column(4).unwrap_or(0.0)]);
            }
        }
    }
    Ok(rows)
}

/// freqtrade's JSON: `[[ms, open, high, low, close, volume], …]`.
fn parse_json(text: &str) -> Result<Vec<Row>, ImportError> {
    let value: serde_json::Value =
        serde_json::from_str(text).map_err(|error| ImportError::Format(error.to_string()))?;
    let rows = value
        .as_array()
        .ok_or_else(|| ImportError::Format("expected a list of rows".to_owned()))?;
    Ok(rows
        .iter()
        .filter_map(|row| {
            let row = row.as_array()?;
            let number = |index: usize| -> Option<f64> {
                let field = row.get(index)?;
                field.as_f64().or_else(|| field.as_str()?.parse().ok())
            };
            Some([
                number(0)?,
                number(1)?,
                number(2)?,
                number(3)?,
                number(4)?,
                number(5).unwrap_or(0.0),
            ])
        })
        .collect())
}

/// A CSV of candles: a header naming a time column (`date`, `time`, `timestamp`, `open_time`,
/// `datetime`) and `open`, `high`, `low`, `close`, `volume`, or no header and the six in that
/// order. Commas, semicolons or tabs separate the fields.
fn parse_csv(text: &str) -> Result<Vec<Row>, ImportError> {
    let mut lines = text.lines().map(str::trim).filter(|line| !line.is_empty());
    let Some(first) = lines.next() else {
        return Ok(Vec::new());
    };
    let separator = [',', ';', '\t']
        .into_iter()
        .max_by_key(|separator| first.matches(*separator).count())
        .unwrap_or(',');
    let split = |line: &str| -> Vec<String> {
        line.split(separator)
            .map(|field| field.trim().trim_matches('"').to_owned())
            .collect()
    };
    let header = split(first);
    let names: Vec<String> = header.iter().map(|name| name.to_lowercase()).collect();
    let find = |wanted: &[&str]| {
        names
            .iter()
            .position(|name| wanted.contains(&name.as_str()))
    };
    let has_header = parse_time(&header[0]).is_none();
    let columns = if has_header {
        let time = find(&[
            "date",
            "time",
            "timestamp",
            "open_time",
            "datetime",
            "ts",
            "open time",
        ]);
        let open = find(&["open", "o"]);
        let high = find(&["high", "h"]);
        let low = find(&["low", "l"]);
        let close = find(&["close", "c"]);
        let volume = find(&["volume", "vol", "v"]);
        match (time, open, high, low, close) {
            (Some(time), Some(open), Some(high), Some(low), Some(close)) => {
                [time, open, high, low, close, volume.unwrap_or(usize::MAX)]
            }
            _ => {
                return Err(ImportError::Format(
                    "a CSV needs time, open, high, low and close columns".to_owned(),
                ));
            }
        }
    } else {
        [0, 1, 2, 3, 4, 5]
    };
    let body: Box<dyn Iterator<Item = &str>> = if has_header {
        Box::new(lines)
    } else {
        Box::new(std::iter::once(first).chain(lines))
    };
    Ok(body
        .filter_map(|line| {
            let fields = split(line);
            let field = |index: usize| fields.get(index).map(String::as_str);
            let number = |index: usize| field(index)?.parse::<f64>().ok();
            Some([
                parse_time(field(columns[0])?)? as f64,
                number(columns[1])?,
                number(columns[2])?,
                number(columns[3])?,
                number(columns[4])?,
                number(columns[5]).unwrap_or(0.0),
            ])
        })
        .collect())
}

/// Epoch milliseconds of a CSV time: epoch seconds, milliseconds, microseconds or nanoseconds (told
/// apart by size), or an ISO date (`2025-08-01`, `2025-08-01 00:00:00`, `2025-08-01T00:00:00Z`,
/// `…+00:00`), taken as UTC.
fn parse_time(text: &str) -> Option<i64> {
    let text = text.trim();
    if let Ok(number) = text.parse::<f64>() {
        let magnitude = number.abs();
        return Some(if magnitude < 1e11 {
            number * 1_000.0
        } else if magnitude < 1e14 {
            number
        } else if magnitude < 1e17 {
            number / 1_000.0
        } else {
            number / 1_000_000.0
        } as i64);
    }
    let bytes = text.as_bytes();
    if bytes.len() < 10 || bytes[4] != b'-' || bytes[7] != b'-' {
        return None;
    }
    let year: i64 = text.get(0..4)?.parse().ok()?;
    let month: i64 = text.get(5..7)?.parse().ok()?;
    let day: i64 = text.get(8..10)?.parse().ok()?;
    if !(1..=12).contains(&month) || !(1..=31).contains(&day) {
        return None;
    }
    let mut ms = crate::format::days_from_civil(year, month, day) * 86_400_000;
    if let Some(clock) = text.get(11..19) {
        let mut parts = clock.split(':');
        let hour: i64 = parts.next()?.parse().ok()?;
        let minute: i64 = parts.next()?.parse().ok()?;
        let second: i64 = parts.next()?.parse().ok()?;
        ms += ((hour * 60 + minute) * 60 + second) * 1_000;
        // An offset after the clock (`+03:00`): the time is moved to UTC.
        let rest = text.get(19..).unwrap_or("");
        let rest = rest.trim_start_matches(|c: char| c == '.' || c.is_ascii_digit());
        if let Some(sign) = rest
            .chars()
            .next()
            .filter(|sign| *sign == '+' || *sign == '-')
        {
            let offset = rest.get(1..).unwrap_or("").replace(':', "");
            let hours: i64 = offset.get(0..2)?.parse().ok()?;
            let minutes: i64 = offset.get(2..4).and_then(|m| m.parse().ok()).unwrap_or(0);
            let shift = (hours * 60 + minutes) * 60_000;
            ms += if sign == '+' { -shift } else { shift };
        }
    }
    Some(ms)
}

/// Imports every file of `found` into the app's store, telling `progress` after each (its index,
/// and the result) and stopping when it answers `false`.
pub fn import_all(
    found: &[Found],
    mut progress: impl FnMut(usize, &Found, &Result<Imported, ImportError>) -> bool,
) -> Result<(), StoreError> {
    let Some(store) = super::global() else {
        return Err(StoreError::Io(std::io::Error::other(
            "the history store could not be opened",
        )));
    };
    let now = crate::clock::now_ms();
    // Longer lengths first: a length with a file of its own is imported as it is, and the folds of
    // the shorter ones only fill what it leaves out.
    let mut order: Vec<&Found> = found.iter().collect();
    order.sort_by_key(|found| std::cmp::Reverse(found.series.timeframe));
    for (index, found) in order.into_iter().enumerate() {
        let result = import_file(store, found, now);
        if !progress(index, found, &result) {
            break;
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::service::history::store::tests::minutes;

    const MINUTE: i64 = 60_000;

    fn series(timeframe: Timeframe) -> Series {
        Series::new(DataSource::BybitFutures, "BTCUSDT", timeframe)
    }

    fn found(name: &str) -> Option<(String, Timeframe, Format)> {
        match recognize(name, DataSource::BybitFutures) {
            Recognized::Candles(series, format) => Some((series.symbol, series.timeframe, format)),
            _ => None,
        }
    }

    #[test]
    fn freqtrade_futures_files_are_bybit_contracts_and_the_rest_is_left_out() {
        assert_eq!(
            found("BTC_USDT_USDT-1m-futures.feather"),
            Some(("BTCUSDT".to_owned(), Timeframe::MINUTE_1, Format::Feather))
        );
        assert_eq!(
            found("1000BONK_USDT_USDT-4h-futures.json"),
            Some(("1000BONKUSDT".to_owned(), Timeframe::HOUR_4, Format::Json))
        );
        assert_eq!(
            found("ETH_USDC_USDC-1d-futures.jsongz"),
            Some(("ETHUSDC".to_owned(), Timeframe::DAY_1, Format::JsonGz))
        );
        assert_eq!(
            found("SOLUSDT-15m.csv"),
            Some((
                "SOLUSDT".to_owned(),
                Timeframe::parse("15m").unwrap(),
                Format::Csv
            ))
        );
        assert_eq!(
            found("SOLUSDT_1h.csv").map(|found| found.1),
            Some(Timeframe::HOUR_1)
        );
        for skipped in [
            "BTC_USDT_USDT-1h-mark.feather",
            "BTC_USDT_USDT-1h-funding_rate.feather",
            "BTC_USDT_USDT-15min-open_interest.feather",
            "BTC_USDT-1m.feather",
            "BTC_USDT_USDT-8h-futures.feather",
        ] {
            assert_eq!(found(skipped), None, "{skipped}");
        }
        for other in [
            "leverage_tiers_USDT.json",
            "README_history.txt",
            "manifest.json",
        ] {
            assert!(
                matches!(
                    recognize(other, DataSource::BybitFutures),
                    Recognized::Other
                ),
                "{other}"
            );
        }
    }

    #[test]
    fn json_and_csv_rows_are_read_in_every_spelling() {
        let json = parse_json(
            "[[1754006400000, 1.0, 2.0, 0.5, 1.5, 10.0], [1754006460000, \"1\", 2, 0.5, 1.5]]",
        )
        .unwrap();
        assert_eq!(
            json,
            [
                [1_754_006_400_000.0, 1.0, 2.0, 0.5, 1.5, 10.0],
                [1_754_006_460_000.0, 1.0, 2.0, 0.5, 1.5, 0.0]
            ]
        );
        let csv = "date,open,high,low,close,volume\n2025-08-01 00:00:00+00:00,1,2,0.5,1.5,10\n2025-08-01T00:01:00Z,1,2,0.5,1.5,11\n";
        let rows = parse_csv(csv).unwrap();
        assert_eq!(rows.len(), 2);
        assert_eq!(rows[0][0], 1_754_006_400_000.0);
        assert_eq!(rows[1][0], 1_754_006_460_000.0);
        let semicolons = "timestamp;volume;open;high;low;close\n1754006400;10;1;2;0.5;1.5\n";
        assert_eq!(
            parse_csv(semicolons).unwrap(),
            [[1_754_006_400_000.0, 1.0, 2.0, 0.5, 1.5, 10.0]]
        );
        let bare = "1754006400000,1,2,0.5,1.5,10\n";
        assert_eq!(parse_csv(bare).unwrap().len(), 1);
        assert_eq!(
            parse_time("2025-08-01 03:00:00+03:00"),
            Some(1_754_006_400_000)
        );
        assert!(parse_csv("a,b\n1,2\n").is_err());
    }

    #[test]
    fn an_import_covers_its_runs_and_folds_the_longer_lengths() {
        let store = Mutex::new(Store::in_memory().unwrap());
        // Two days of minutes, then a day-long hole, then a day.
        let day = 1_440 * MINUTE;
        let mut candles = minutes(day, 2 * 1_440);
        candles.extend(minutes(4 * day, 1_440));
        let now = 10 * day;
        let imported = import_candles(&store, &series(Timeframe::MINUTE_1), candles, now).unwrap();
        assert_eq!(imported.candles, 3 * 1_440);
        let store_ref = lock(&store);
        let id = store_ref
            .series_id(&series(Timeframe::MINUTE_1), false)
            .unwrap()
            .unwrap();
        assert_eq!(
            store_ref.spans(id).unwrap(),
            [Span::new(day, 3 * day), Span::new(4 * day, 5 * day)]
        );
        let hour = store_ref
            .series_id(&series(Timeframe::HOUR_1), false)
            .unwrap()
            .unwrap();
        let hours = store_ref
            .read_range(hour, Timeframe::HOUR_1, 0, i64::MAX)
            .unwrap();
        assert_eq!(hours.len(), 3 * 24);
        assert_eq!(hours[0].open_time, day);
        assert_eq!(hours[0].open, 100.0);
        assert_eq!(hours[0].close, 159.5);
        assert_eq!(hours[0].volume, 120.0);
        assert_eq!(hours[0].high, 160.0);
        let daily = store_ref
            .series_id(&series(Timeframe::DAY_1), false)
            .unwrap()
            .unwrap();
        assert_eq!(
            store_ref
                .read_range(daily, Timeframe::DAY_1, 0, i64::MAX)
                .unwrap()
                .len(),
            3
        );
        assert!(imported.derived.contains(&(Timeframe::DAY_1, 3)));
    }

    #[test]
    fn a_fold_does_not_replace_what_the_store_already_has() {
        let store = Mutex::new(Store::in_memory().unwrap());
        let hour_series = series(Timeframe::HOUR_1);
        let day = 1_440 * MINUTE;
        let mut held = minutes(0, 2);
        for candle in &mut held {
            candle.open_time = day + candle.open_time * 60;
            candle.open = 7.0;
        }
        {
            let mut store = lock(&store);
            let id = store.series_id(&hour_series, true).unwrap().unwrap();
            store.upsert(id, Timeframe::HOUR_1, &held).unwrap();
            store
                .cover(id, Span::new(day, day + 2 * 60 * MINUTE))
                .unwrap();
        }
        import_candles(
            &store,
            &series(Timeframe::MINUTE_1),
            minutes(day, 1_440),
            10 * day,
        )
        .unwrap();
        let store = lock(&store);
        let id = store.series_id(&hour_series, false).unwrap().unwrap();
        let hours = store
            .read_range(id, Timeframe::HOUR_1, 0, i64::MAX)
            .unwrap();
        assert_eq!(hours.len(), 24);
        assert_eq!(
            (hours[0].open, hours[1].open),
            (7.0, 7.0),
            "the held hours stay"
        );
        assert_eq!(hours[2].open, 220.0);
    }

    /// Reads a real freqtrade file: `DEGENVIEW_FEATHER=/path/BTC_USDT_USDT-1m-futures.feather
    /// cargo test --lib history::import::tests::a_freqtrade -- --ignored --nocapture`.
    #[test]
    #[ignore = "needs a freqtrade file"]
    fn a_freqtrade_feather_file_reads() {
        let path = PathBuf::from(std::env::var("DEGENVIEW_FEATHER").expect("DEGENVIEW_FEATHER"));
        let candles = read(&path, Format::Feather, Timeframe::MINUTE_1).unwrap();
        println!(
            "{} candles, first {:?}, last {:?}",
            candles.len(),
            candles.first(),
            candles.last()
        );
        assert!(!candles.is_empty());
        assert!(
            candles
                .windows(2)
                .all(|pair| pair[0].open_time < pair[1].open_time)
        );
    }
}
