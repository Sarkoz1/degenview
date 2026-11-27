//! `degenview-history`: the history store from a terminal, for imports and downloads too big to
//! wait for in a window. It works on the same file the app reads (or `--db`), and may run while
//! the app is open: SQLite serialises the writes.

use super::import::{self, Found};
use super::{Progress, Series};
use crate::model::{DataSource, InstrumentId, Timeframe};
use std::collections::HashSet;
use std::path::PathBuf;

const USAGE: &str = "\
degenview-history: candles kept on disk for Bybit Futures charts

USAGE:
    degenview-history [--db FILE] list
    degenview-history [--db FILE] import PATH... [--symbols BTCUSDT,ETHUSDT] [--timeframes 1m,1h] [--dry-run]
    degenview-history [--db FILE] download SYMBOL TIMEFRAME --from YYYY-MM-DD [--to YYYY-MM-DD]
    degenview-history [--db FILE] delete SYMBOL TIMEFRAME
    degenview-history [--db FILE] candles SYMBOL TIMEFRAME [COUNT]

import reads freqtrade data folders (`user_data/data/bybit/futures`: *-futures.feather, .json,
.jsongz) and CSV files named SYMBOL-TIMEFRAME.csv. One-minute files also fill the longer lengths
Bybit serves (3m … 1D), where the store has none of their own.
download asks Bybit for every candle of the span the store does not hold yet.
candles shows the newest candles a chart of the market gets (any length: 22m and 3D fold), from
the store and, where Bybit can be reached, from Bybit.
";

pub fn run(args: Vec<String>) -> Result<(), Box<dyn std::error::Error>> {
    let mut args: Vec<String> = args.into_iter().skip(1).collect();
    if let Some(at) = args.iter().position(|arg| arg == "--db") {
        let path = args.get(at + 1).ok_or("--db needs a file")?.clone();
        args.drain(at..=at + 1);
        // SAFETY: set before any thread starts and before the store is first opened.
        unsafe { std::env::set_var(super::PATH_ENV, path) };
    }
    let Some(command) = args.first().cloned() else {
        print!("{USAGE}");
        return Ok(());
    };
    let rest = &args[1..];
    match command.as_str() {
        "list" => list(),
        "import" => import(rest),
        "download" => download(rest),
        "delete" => delete(rest),
        "candles" => candles(rest),
        "help" | "--help" | "-h" => {
            print!("{USAGE}");
            Ok(())
        }
        other => Err(format!("unknown command {other}\n\n{USAGE}").into()),
    }
}

fn store_path() -> String {
    super::path().map_or_else(|| "(none)".to_owned(), |path| path.display().to_string())
}

fn list() -> Result<(), Box<dyn std::error::Error>> {
    let series = super::list()?;
    println!("{}", store_path());
    if series.is_empty() {
        println!("The store is empty.");
    }
    for info in series {
        println!(
            "{:<14} {:<22} {:>4}  {:>10} candles  {} … {}  {:>8}  {} span(s)",
            info.series.source.display_name(),
            info.series.symbol,
            info.series.timeframe.label(),
            info.rows,
            info.first_ms.map(date_time).unwrap_or_default(),
            info.last_ms.map(date_time).unwrap_or_default(),
            megabytes(info.bytes),
            info.spans.len()
        );
    }
    Ok(())
}

/// Values of `--name a,b` in `args`, upper- or lower-cased as `normal` does.
fn listed(args: &[String], name: &str) -> Option<Vec<String>> {
    let at = args.iter().position(|arg| arg == name)?;
    Some(
        args.get(at + 1)?
            .split(',')
            .map(|item| item.trim().to_owned())
            .filter(|item| !item.is_empty())
            .collect(),
    )
}

fn import(args: &[String]) -> Result<(), Box<dyn std::error::Error>> {
    let mut paths: Vec<PathBuf> = Vec::new();
    let mut skip_next = false;
    for arg in args {
        if skip_next {
            skip_next = false;
            continue;
        }
        match arg.as_str() {
            "--symbols" | "--timeframes" => skip_next = true,
            "--dry-run" => {}
            path => paths.push(PathBuf::from(path)),
        }
    }
    if paths.is_empty() {
        return Err("import needs a file or folder".into());
    }
    let symbols: Option<HashSet<String>> = listed(args, "--symbols").map(|symbols| {
        symbols
            .iter()
            .map(|symbol| InstrumentId::new(DataSource::BybitFutures, symbol).api_symbol())
            .collect()
    });
    let timeframes: Option<Vec<Timeframe>> = listed(args, "--timeframes")
        .map(|names| names.iter().map(|name| Timeframe::parse(name)).collect())
        .transpose()?;
    let (found, skipped) = import::scan(&paths, DataSource::BybitFutures);
    let found: Vec<Found> = found
        .into_iter()
        .filter(|found| {
            symbols
                .as_ref()
                .is_none_or(|symbols| symbols.contains(&found.series.symbol))
        })
        .filter(|found| {
            timeframes
                .as_ref()
                .is_none_or(|timeframes| timeframes.contains(&found.series.timeframe))
        })
        .collect();
    let bytes: u64 = found
        .iter()
        .filter_map(|found| std::fs::metadata(&found.path).ok())
        .map(|metadata| metadata.len())
        .sum();
    println!(
        "{} file(s) to import ({}), {} left out, into {}",
        found.len(),
        megabytes(bytes),
        skipped.len(),
        store_path()
    );
    if args.iter().any(|arg| arg == "--dry-run") {
        for found in &found {
            println!(
                "  {} {} <- {}",
                found.series.symbol,
                found.series.timeframe.label(),
                found.path.display()
            );
        }
        for skipped in &skipped {
            println!("  left out {}: {}", skipped.path.display(), skipped.reason);
        }
        return Ok(());
    }
    let total = found.len();
    let mut failed = 0;
    import::import_all(&found, |index, found, result| {
        match result {
            Ok(imported) => {
                let derived: Vec<String> = imported
                    .derived
                    .iter()
                    .map(|(timeframe, count)| format!("{} {count}", timeframe.label()))
                    .collect();
                println!(
                    "[{}/{total}] {} {}: {} candles {} … {}{}",
                    index + 1,
                    found.series.symbol,
                    found.series.timeframe.label(),
                    imported.candles,
                    imported.first_ms.map(date_time).unwrap_or_default(),
                    imported.last_ms.map(date_time).unwrap_or_default(),
                    if derived.is_empty() {
                        String::new()
                    } else {
                        format!(" (+ {})", derived.join(", "))
                    }
                );
            }
            Err(error) => {
                failed += 1;
                eprintln!("[{}/{total}] {}: {error}", index + 1, found.path.display());
            }
        }
        true
    })?;
    if failed > 0 {
        return Err(format!("{failed} file(s) failed").into());
    }
    Ok(())
}

/// `SYMBOL TIMEFRAME` of a command, as the store keys them.
fn series_of(args: &[String]) -> Result<Series, Box<dyn std::error::Error>> {
    let (Some(symbol), Some(timeframe)) = (args.first(), args.get(1)) else {
        return Err("expected SYMBOL TIMEFRAME".into());
    };
    let timeframe = Timeframe::parse(timeframe)?;
    let source = DataSource::BybitFutures;
    if !source.natives().contains(&timeframe) {
        return Err(format!(
            "Bybit has no {} candles of its own; keep one of {}",
            timeframe.label(),
            source
                .natives()
                .iter()
                .map(|native| native.label())
                .collect::<Vec<_>>()
                .join(", ")
        )
        .into());
    }
    Ok(Series::new(
        source,
        InstrumentId::new(source, symbol).api_symbol(),
        timeframe,
    ))
}

fn download(args: &[String]) -> Result<(), Box<dyn std::error::Error>> {
    let series = series_of(args)?;
    let option = |name: &str| -> Option<&String> {
        args.iter()
            .position(|arg| arg == name)
            .and_then(|at| args.get(at + 1))
    };
    let from = option("--from").ok_or("download needs --from YYYY-MM-DD")?;
    let from_ms = parse_date(from).ok_or("--from is not a date (YYYY-MM-DD)")?;
    let to_ms = match option("--to") {
        Some(to) => parse_date(to).ok_or("--to is not a date (YYYY-MM-DD)")?,
        None => crate::clock::now_ms() + 1,
    };
    println!(
        "{} {} from {} to {} into {}",
        series.symbol,
        series.timeframe.label(),
        date_time(from_ms),
        date_time(to_ms),
        store_path()
    );
    let mut last_print = std::time::Instant::now();
    let done = super::download(&series, from_ms, to_ms, |progress: Progress| {
        if last_print.elapsed().as_secs_f32() > 1.0 {
            last_print = std::time::Instant::now();
            println!(
                "  {} candles, back to {}",
                progress.candles,
                progress.oldest_ms.map(date_time).unwrap_or_default()
            );
        }
        true
    })?;
    println!(
        "done: {} candles, from {}",
        done.candles,
        done.oldest_ms.map(date_time).unwrap_or_default()
    );
    Ok(())
}

fn delete(args: &[String]) -> Result<(), Box<dyn std::error::Error>> {
    let series = series_of(args)?;
    if super::delete(&series)? {
        println!("deleted {} {}", series.symbol, series.timeframe.label());
    } else {
        println!(
            "the store holds no {} {}",
            series.symbol,
            series.timeframe.label()
        );
    }
    Ok(())
}

fn candles(args: &[String]) -> Result<(), Box<dyn std::error::Error>> {
    let (Some(symbol), Some(timeframe)) = (args.first(), args.get(1)) else {
        return Err("expected SYMBOL TIMEFRAME [COUNT]".into());
    };
    let timeframe = Timeframe::parse(timeframe)?;
    let count: u32 = args
        .get(2)
        .map(|count| count.parse())
        .transpose()?
        .unwrap_or(500);
    let candles = crate::service::fetch_klines(DataSource::BybitFutures, symbol, timeframe, count)?;
    println!(
        "{} candles of {} {}",
        candles.len(),
        symbol,
        timeframe.label()
    );
    for candle in candles
        .iter()
        .take(2)
        .chain(candles.iter().rev().take(2).rev())
    {
        println!(
            "  {}  O {} H {} L {} C {} V {}",
            date_time(candle.open_time),
            candle.open,
            candle.high,
            candle.low,
            candle.close,
            candle.volume
        );
    }
    Ok(())
}

/// `2025-08-01` as the epoch milliseconds of its UTC midnight.
pub fn parse_date(text: &str) -> Option<i64> {
    let mut parts = text.trim().split('-');
    let year: i64 = parts.next()?.parse().ok()?;
    let month: i64 = parts.next()?.parse().ok()?;
    let day: i64 = parts.next()?.parse().ok()?;
    if parts.next().is_some() || !(1..=12).contains(&month) || !(1..=31).contains(&day) {
        return None;
    }
    Some(crate::format::days_from_civil(year, month, day) * 86_400_000)
}

/// `2025-08-01 00:00` (UTC).
pub fn date_time(ms: i64) -> String {
    let (year, month, day) = crate::format::civil_from_days(ms.div_euclid(86_400_000));
    let minutes = ms.rem_euclid(86_400_000) / 60_000;
    format!(
        "{year:04}-{month:02}-{day:02} {:02}:{:02}",
        minutes / 60,
        minutes % 60
    )
}

fn megabytes(bytes: u64) -> String {
    format!("{:.1} MB", bytes as f64 / 1_048_576.0)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn dates_are_utc_midnights_and_read_back() {
        assert_eq!(parse_date("2025-08-01"), Some(1_754_006_400_000));
        assert_eq!(date_time(1_754_006_460_000), "2025-08-01 00:01");
        assert_eq!(parse_date("2025-13-01"), None);
        assert_eq!(parse_date("yesterday"), None);
    }
}
