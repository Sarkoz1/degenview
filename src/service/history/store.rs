//! The history store: one SQLite file of candles kept for good, apart from the app's database
//! (it is not synced, not backed up with it, and may grow to gigabytes).
//!
//! A series is one market's candles of one length (`series`). Its candles are kept in chunks of
//! [`CHUNK_ROWS`] buckets (`chunk`, a day of minutes, two months of hours), each a deflated run of
//! rows, so a year of one-minute candles is about 20 MB instead of the 60 MB plain rows would take.
//! `coverage` holds the spans the series is complete in ([`super::coverage`]).

use super::coverage::{self, Span};
use crate::model::market::bucket::next_bucket_start_ms;
use crate::model::{DataSource, Kline, Timeframe};
use flate2::Compression;
use flate2::read::DeflateDecoder;
use flate2::write::DeflateEncoder;
use rusqlite::{Connection, OptionalExtension, params};
use std::collections::BTreeMap;
use std::io::{Read, Write};
use std::path::Path;

/// Buckets of one chunk: a day of one-minute candles.
pub const CHUNK_ROWS: i64 = 1_440;

/// The layout of a chunk's rows; a chunk of another version is read as empty.
const CHUNK_VERSION: u8 = 1;

/// Bytes of one row before deflating: open time and five prices.
const ROW_BYTES: usize = 48;

/// One market's candles of one length, as the store keys them: the source, the exchange's own id
/// (`BTCUSDT`) and the candle length.
#[derive(Clone, Debug, Eq, Hash, PartialEq)]
pub struct Series {
    pub source: DataSource,
    pub symbol: String,
    pub timeframe: Timeframe,
}

impl Series {
    pub fn new(source: DataSource, symbol: impl Into<String>, timeframe: Timeframe) -> Self {
        Self {
            source,
            symbol: symbol.into(),
            timeframe,
        }
    }
}

/// What the store holds of a series, for the settings page and the command line.
#[derive(Clone, Debug, PartialEq)]
pub struct SeriesInfo {
    pub series: Series,
    pub rows: u64,
    /// Open times of the oldest and newest stored candle.
    pub first_ms: Option<i64>,
    pub last_ms: Option<i64>,
    /// Bytes the chunks take on disk, deflated.
    pub bytes: u64,
    pub spans: Vec<Span>,
}

pub struct Store {
    connection: Connection,
}

#[derive(Debug, thiserror::Error)]
pub enum StoreError {
    #[error("history store: {0}")]
    Sql(#[from] rusqlite::Error),
    #[error("history store: {0}")]
    Io(#[from] std::io::Error),
}

impl Store {
    pub fn open(path: &Path) -> Result<Self, StoreError> {
        if let Some(parent) = path.parent() {
            std::fs::create_dir_all(parent)?;
        }
        let connection = Connection::open(path)?;
        connection.pragma_update(None, "journal_mode", "WAL")?;
        connection.pragma_update(None, "synchronous", "NORMAL")?;
        connection.busy_timeout(std::time::Duration::from_secs(10))?;
        Self::with(connection)
    }

    #[cfg(test)]
    pub fn in_memory() -> Result<Self, StoreError> {
        Self::with(Connection::open_in_memory()?)
    }

    fn with(connection: Connection) -> Result<Self, StoreError> {
        connection.execute_batch(
            "CREATE TABLE IF NOT EXISTS series (
                id INTEGER PRIMARY KEY,
                source TEXT NOT NULL,
                symbol TEXT NOT NULL,
                timeframe TEXT NOT NULL,
                UNIQUE (source, symbol, timeframe)
            );
            CREATE TABLE IF NOT EXISTS chunk (
                series INTEGER NOT NULL,
                idx INTEGER NOT NULL,
                rows INTEGER NOT NULL,
                data BLOB NOT NULL,
                PRIMARY KEY (series, idx)
            ) WITHOUT ROWID;
            CREATE TABLE IF NOT EXISTS coverage (
                series INTEGER NOT NULL,
                start INTEGER NOT NULL,
                end INTEGER NOT NULL,
                PRIMARY KEY (series, start)
            ) WITHOUT ROWID;",
        )?;
        Ok(Self { connection })
    }

    /// The id of `series`, made when `create` is set and it has none yet.
    pub fn series_id(&self, series: &Series, create: bool) -> Result<Option<i64>, StoreError> {
        let source = series.source.watchlist_slug();
        let timeframe = series.timeframe.label();
        let find = || {
            self.connection
                .query_row(
                    "SELECT id FROM series WHERE source = ?1 AND symbol = ?2 AND timeframe = ?3",
                    params![source, series.symbol, timeframe],
                    |row| row.get::<_, i64>(0),
                )
                .optional()
        };
        if let Some(id) = find()? {
            return Ok(Some(id));
        }
        if !create {
            return Ok(None);
        }
        self.connection.execute(
            "INSERT INTO series (source, symbol, timeframe) VALUES (?1, ?2, ?3)",
            params![source, series.symbol, timeframe],
        )?;
        Ok(Some(self.connection.last_insert_rowid()))
    }

    pub fn spans(&self, id: i64) -> Result<Vec<Span>, StoreError> {
        let mut statement = self
            .connection
            .prepare_cached("SELECT start, end FROM coverage WHERE series = ?1 ORDER BY start")?;
        let spans = statement
            .query_map([id], |row| Ok(Span::new(row.get(0)?, row.get(1)?)))?
            .collect::<Result<Vec<_>, _>>()?;
        Ok(spans)
    }

    /// Marks `added` complete, joining it with the spans it touches.
    pub fn cover(&mut self, id: i64, added: Span) -> Result<(), StoreError> {
        if added.is_empty() {
            return Ok(());
        }
        let spans = coverage::union(&self.spans(id)?, added);
        let transaction = self.connection.transaction()?;
        transaction.execute("DELETE FROM coverage WHERE series = ?1", [id])?;
        for span in spans {
            transaction.execute(
                "INSERT INTO coverage (series, start, end) VALUES (?1, ?2, ?3)",
                params![id, span.start, span.end],
            )?;
        }
        transaction.commit()?;
        Ok(())
    }

    /// Stores `candles` (of the series' length), replacing a stored candle with the same open time.
    pub fn upsert(
        &mut self,
        id: i64,
        base: Timeframe,
        candles: &[Kline],
    ) -> Result<(), StoreError> {
        let mut by_chunk: BTreeMap<i64, Vec<&Kline>> = BTreeMap::new();
        for candle in candles {
            by_chunk
                .entry(chunk_index(base, candle.open_time))
                .or_default()
                .push(candle);
        }
        let transaction = self.connection.transaction()?;
        for (index, added) in by_chunk {
            let held: Option<Vec<u8>> = transaction
                .query_row(
                    "SELECT data FROM chunk WHERE series = ?1 AND idx = ?2",
                    params![id, index],
                    |row| row.get(0),
                )
                .optional()?;
            let mut rows: BTreeMap<i64, Kline> = held
                .map(|data| decode(&data, base))
                .unwrap_or_default()
                .into_iter()
                .map(|candle| (candle.open_time, candle))
                .collect();
            for candle in added {
                rows.insert(candle.open_time, candle.clone());
            }
            let rows: Vec<Kline> = rows.into_values().collect();
            transaction.execute(
                "INSERT OR REPLACE INTO chunk (series, idx, rows, data) VALUES (?1, ?2, ?3, ?4)",
                params![id, index, rows.len() as i64, encode(&rows)?],
            )?;
        }
        transaction.commit()?;
        Ok(())
    }

    /// The newest `need` stored candles that open in `[from, before)`, oldest first.
    pub fn read_back(
        &self,
        id: i64,
        base: Timeframe,
        before: i64,
        need: usize,
        from: i64,
    ) -> Result<Vec<Kline>, StoreError> {
        if need == 0 || before <= from {
            return Ok(Vec::new());
        }
        let mut statement = self.connection.prepare_cached(
            "SELECT data FROM chunk WHERE series = ?1 AND idx >= ?2 AND idx <= ?3 ORDER BY idx DESC",
        )?;
        let mut rows = statement.query(params![
            id,
            chunk_index(base, from),
            chunk_index(base, before - 1)
        ])?;
        let mut newest_first: Vec<Kline> = Vec::new();
        while let Some(row) = rows.next()? {
            let data: Vec<u8> = row.get(0)?;
            let chunk = decode(&data, base);
            newest_first.extend(
                chunk
                    .into_iter()
                    .rev()
                    .filter(|candle| candle.open_time >= from && candle.open_time < before),
            );
            if newest_first.len() >= need {
                break;
            }
        }
        newest_first.truncate(need);
        newest_first.reverse();
        Ok(newest_first)
    }

    /// Every stored candle that opens in `[from, before)`, oldest first.
    #[cfg(test)]
    pub fn read_range(
        &self,
        id: i64,
        base: Timeframe,
        from: i64,
        before: i64,
    ) -> Result<Vec<Kline>, StoreError> {
        self.read_back(id, base, before, usize::MAX, from)
    }

    /// The markets of `source` the store has a series of.
    pub fn symbols(&self, source: DataSource) -> Result<Vec<String>, StoreError> {
        let mut statement = self.connection.prepare_cached(
            "SELECT DISTINCT symbol FROM series WHERE source = ?1 ORDER BY symbol",
        )?;
        let symbols = statement
            .query_map([source.watchlist_slug()], |row| row.get(0))?
            .collect::<Result<Vec<String>, _>>()?;
        Ok(symbols)
    }

    /// Every series the store holds, with what it holds of each.
    pub fn list(&self) -> Result<Vec<SeriesInfo>, StoreError> {
        let mut statement = self.connection.prepare(
            "SELECT s.id, s.source, s.symbol, s.timeframe,
                    COALESCE(SUM(c.rows), 0), COALESCE(SUM(LENGTH(c.data)), 0)
             FROM series s LEFT JOIN chunk c ON c.series = s.id
             GROUP BY s.id ORDER BY s.source, s.symbol, s.timeframe",
        )?;
        let rows = statement
            .query_map([], |row| {
                Ok((
                    row.get::<_, i64>(0)?,
                    row.get::<_, String>(1)?,
                    row.get::<_, String>(2)?,
                    row.get::<_, String>(3)?,
                    row.get::<_, i64>(4)?,
                    row.get::<_, i64>(5)?,
                ))
            })?
            .collect::<Result<Vec<_>, _>>()?;
        let mut out = Vec::new();
        for (id, source, symbol, timeframe, count, bytes) in rows {
            let (Some(source), Ok(timeframe)) = (
                DataSource::from_watchlist_slug(&source),
                Timeframe::parse(&timeframe),
            ) else {
                continue;
            };
            if count == 0 {
                continue;
            }
            let edge = |order: &str| -> Result<Option<i64>, StoreError> {
                let data: Option<Vec<u8>> = self
                    .connection
                    .query_row(
                        &format!(
                            "SELECT data FROM chunk WHERE series = ?1 ORDER BY idx {order} LIMIT 1"
                        ),
                        [id],
                        |row| row.get(0),
                    )
                    .optional()?;
                let chunk = data
                    .map(|data| decode(&data, timeframe))
                    .unwrap_or_default();
                Ok(if order == "ASC" {
                    chunk.first().map(|candle| candle.open_time)
                } else {
                    chunk.last().map(|candle| candle.open_time)
                })
            };
            out.push(SeriesInfo {
                series: Series::new(source, symbol, timeframe),
                rows: count as u64,
                first_ms: edge("ASC")?,
                last_ms: edge("DESC")?,
                bytes: bytes as u64,
                spans: self.spans(id)?,
            });
        }
        Ok(out)
    }

    /// Forgets a series: its candles and what was known about them.
    pub fn delete(&mut self, series: &Series) -> Result<bool, StoreError> {
        let Some(id) = self.series_id(series, false)? else {
            return Ok(false);
        };
        let transaction = self.connection.transaction()?;
        transaction.execute("DELETE FROM chunk WHERE series = ?1", [id])?;
        transaction.execute("DELETE FROM coverage WHERE series = ?1", [id])?;
        transaction.execute("DELETE FROM series WHERE id = ?1", [id])?;
        transaction.commit()?;
        Ok(true)
    }
}

/// The chunk a candle of `base` that opens at `open_time` is kept in.
fn chunk_index(base: Timeframe, open_time: i64) -> i64 {
    open_time.div_euclid(base.nominal_ms().max(1) * CHUNK_ROWS)
}

fn encode(rows: &[Kline]) -> Result<Vec<u8>, std::io::Error> {
    let mut raw = Vec::with_capacity(1 + rows.len() * ROW_BYTES);
    raw.push(CHUNK_VERSION);
    for candle in rows {
        raw.extend_from_slice(&candle.open_time.to_le_bytes());
        for price in [
            candle.open,
            candle.high,
            candle.low,
            candle.close,
            candle.volume,
        ] {
            raw.extend_from_slice(&price.to_le_bytes());
        }
    }
    let mut encoder = DeflateEncoder::new(Vec::new(), Compression::fast());
    encoder.write_all(&raw)?;
    encoder.finish()
}

/// The rows of a chunk, oldest first; a chunk that does not read is empty (it is fetched again).
fn decode(data: &[u8], base: Timeframe) -> Vec<Kline> {
    let mut raw = Vec::new();
    if DeflateDecoder::new(data).read_to_end(&mut raw).is_err()
        || raw.first() != Some(&CHUNK_VERSION)
    {
        return Vec::new();
    }
    raw[1..]
        .chunks_exact(ROW_BYTES)
        .map(|row| {
            let word = |index: usize| -> [u8; 8] {
                row[index * 8..index * 8 + 8]
                    .try_into()
                    .expect("eight bytes")
            };
            let open_time = i64::from_le_bytes(word(0));
            Kline {
                open_time,
                close_time: next_bucket_start_ms(base, open_time) - 1,
                open: f64::from_le_bytes(word(1)),
                high: f64::from_le_bytes(word(2)),
                low: f64::from_le_bytes(word(3)),
                close: f64::from_le_bytes(word(4)),
                volume: f64::from_le_bytes(word(5)),
            }
        })
        .collect()
}

#[cfg(test)]
pub(super) mod tests {
    use super::*;

    pub(in crate::service::history) fn minute(open_time: i64, price: f64) -> Kline {
        Kline {
            open_time,
            close_time: open_time + 59_999,
            open: price,
            high: price + 1.0,
            low: price - 1.0,
            close: price + 0.5,
            volume: 2.0,
        }
    }

    pub(in crate::service::history) fn minutes(from: i64, count: i64) -> Vec<Kline> {
        (0..count)
            .map(|index| minute(from + index * 60_000, 100.0 + index as f64))
            .collect()
    }

    fn series() -> Series {
        Series::new(DataSource::BybitFutures, "BTCUSDT", Timeframe::MINUTE_1)
    }

    #[test]
    fn candles_come_back_as_they_went_in_across_chunks() {
        let mut store = Store::in_memory().unwrap();
        let id = store.series_id(&series(), true).unwrap().unwrap();
        assert_eq!(store.series_id(&series(), true).unwrap(), Some(id));
        // Three days of minutes: three chunks.
        let candles = minutes(0, 3 * 1_440);
        store.upsert(id, Timeframe::MINUTE_1, &candles).unwrap();
        let all = store
            .read_range(id, Timeframe::MINUTE_1, 0, i64::MAX)
            .unwrap();
        assert_eq!(all, candles);
        let back = store
            .read_back(id, Timeframe::MINUTE_1, 1_500 * 60_000, 100, 0)
            .unwrap();
        assert_eq!(back.len(), 100);
        assert_eq!(back[0].open_time, 1_400 * 60_000);
        assert_eq!(back[99].open_time, 1_499 * 60_000);
        let floored = store
            .read_back(id, Timeframe::MINUTE_1, 1_500 * 60_000, 100, 1_450 * 60_000)
            .unwrap();
        assert_eq!(floored.len(), 50);
    }

    #[test]
    fn a_stored_candle_is_replaced_by_a_newer_copy() {
        let mut store = Store::in_memory().unwrap();
        let id = store.series_id(&series(), true).unwrap().unwrap();
        store
            .upsert(id, Timeframe::MINUTE_1, &minutes(0, 10))
            .unwrap();
        store
            .upsert(id, Timeframe::MINUTE_1, &[minute(5 * 60_000, 7.0)])
            .unwrap();
        let all = store
            .read_range(id, Timeframe::MINUTE_1, 0, i64::MAX)
            .unwrap();
        assert_eq!(all.len(), 10);
        assert_eq!(all[5].open, 7.0);
    }

    #[test]
    fn coverage_joins_and_a_series_is_listed_and_deleted() {
        let mut store = Store::in_memory().unwrap();
        let id = store.series_id(&series(), true).unwrap().unwrap();
        store.cover(id, Span::new(0, 10)).unwrap();
        store.cover(id, Span::new(10, 20)).unwrap();
        store.cover(id, Span::new(30, 40)).unwrap();
        assert_eq!(
            store.spans(id).unwrap(),
            [Span::new(0, 20), Span::new(30, 40)]
        );
        store
            .upsert(id, Timeframe::MINUTE_1, &minutes(0, 2_000))
            .unwrap();
        let listed = store.list().unwrap();
        assert_eq!(listed.len(), 1);
        assert_eq!(listed[0].rows, 2_000);
        assert_eq!(listed[0].first_ms, Some(0));
        assert_eq!(listed[0].last_ms, Some(1_999 * 60_000));
        assert!(listed[0].bytes > 0 && listed[0].bytes < 2_000 * ROW_BYTES as u64);
        assert!(store.delete(&series()).unwrap());
        assert!(store.list().unwrap().is_empty());
        assert_eq!(store.series_id(&series(), false).unwrap(), None);
    }
}
