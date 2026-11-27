//! The history store's long work for Settings ▸ History: listing what it holds, choosing and
//! scanning a folder, importing it and downloading a span, each on a thread of its own. The page
//! reads [`Jobs::snapshot`] every frame; one import or download runs at a time and stops between
//! files or pages when asked.

use super::import::{self, Found};
use super::{Progress, Series, SeriesInfo};
use crate::lock::lock;
use crate::model::DataSource;
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};

/// A folder looked through for candle files.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct Scan {
    pub root: PathBuf,
    pub found: Vec<Found>,
    /// Candle-like files left out (mark prices, funding rates, spot pairs, lengths Bybit lacks).
    pub skipped: usize,
    /// Bytes of the files found.
    pub bytes: u64,
}

impl Scan {
    /// How many markets the files are of.
    pub fn markets(&self) -> usize {
        let mut symbols: Vec<&str> = self
            .found
            .iter()
            .map(|found| found.series.symbol.as_str())
            .collect();
        symbols.sort_unstable();
        symbols.dedup();
        symbols.len()
    }
}

/// What is running now.
#[derive(Clone, Debug, PartialEq)]
pub enum Running {
    Scanning,
    Import {
        done: usize,
        total: usize,
        current: Option<Series>,
    },
    Download {
        series: Series,
        progress: Progress,
    },
}

/// How the last job ended.
#[derive(Clone, Debug, PartialEq)]
pub enum Finished {
    Imported {
        files: usize,
        failed: usize,
        candles: u64,
        stopped: bool,
    },
    Downloaded {
        series: Series,
        progress: Progress,
        stopped: bool,
    },
    Failed(String),
}

#[derive(Clone, Debug, Default, PartialEq)]
pub struct Snapshot {
    /// What the store holds; `None` until the first listing ends.
    pub listing: Option<Vec<SeriesInfo>>,
    pub scan: Option<Scan>,
    pub running: Option<Running>,
    pub finished: Option<Finished>,
}

#[derive(Clone, Default)]
pub struct Jobs {
    state: Arc<Mutex<Snapshot>>,
    stop: Arc<AtomicBool>,
}

impl Jobs {
    pub fn snapshot(&self) -> Snapshot {
        lock(&self.state).clone()
    }

    /// Puts the page in a given state, for tests that draw it.
    #[cfg(test)]
    pub fn show(&self, snapshot: Snapshot) {
        *lock(&self.state) = snapshot;
    }

    pub fn is_busy(&self) -> bool {
        lock(&self.state).running.is_some()
    }

    /// Reads what the store holds again.
    pub fn refresh(&self, repaint: impl Fn() + Send + 'static) {
        let state = Arc::clone(&self.state);
        std::thread::spawn(move || {
            let listing = super::list().unwrap_or_default();
            lock(&state).listing = Some(listing);
            repaint();
        });
    }

    /// Asks for a folder (the panel blocks, so on a thread) and scans it.
    pub fn choose_and_scan(&self, prompt: String, repaint: impl Fn() + Send + 'static) {
        if self.is_busy() {
            return;
        }
        lock(&self.state).running = Some(Running::Scanning);
        let state = Arc::clone(&self.state);
        std::thread::spawn(move || {
            let chosen = crate::service::system::file_dialog::choose_folder(&prompt);
            let scan = match chosen {
                Ok(Some(root)) => Some(scan(root)),
                Ok(None) => None,
                Err(error) => {
                    let mut state = lock(&state);
                    state.running = None;
                    state.finished = Some(Finished::Failed(error));
                    drop(state);
                    repaint();
                    return;
                }
            };
            let mut state = lock(&state);
            state.running = None;
            if scan.is_some() {
                state.scan = scan;
                state.finished = None;
            }
            drop(state);
            repaint();
        });
    }

    /// Forgets the scanned folder.
    pub fn clear_scan(&self) {
        lock(&self.state).scan = None;
    }

    /// Imports the files of the scan whose market is in `symbols` (all when it is empty).
    pub fn import(&self, symbols: Vec<String>, repaint: impl Fn() + Send + Sync + 'static) {
        let Some(scan) = lock(&self.state).scan.clone() else {
            return;
        };
        if self.is_busy() {
            return;
        }
        let found: Vec<Found> = scan
            .found
            .into_iter()
            .filter(|found| symbols.is_empty() || symbols.contains(&found.series.symbol))
            .collect();
        let total = found.len();
        self.stop.store(false, Ordering::Release);
        {
            let mut state = lock(&self.state);
            state.running = Some(Running::Import {
                done: 0,
                total,
                current: None,
            });
            state.finished = None;
        }
        let state = Arc::clone(&self.state);
        let stop = Arc::clone(&self.stop);
        std::thread::spawn(move || {
            let mut failed = 0;
            let mut candles = 0u64;
            let mut done = 0;
            let result = import::import_all(&found, |index, found, result| {
                match result {
                    Ok(imported) => candles += imported.candles as u64,
                    Err(_) => failed += 1,
                }
                done = index + 1;
                lock(&state).running = Some(Running::Import {
                    done,
                    total,
                    current: Some(found.series.clone()),
                });
                repaint();
                !stop.load(Ordering::Acquire)
            });
            let listing = super::list().ok();
            let mut state = lock(&state);
            state.running = None;
            state.finished = Some(match result {
                Ok(()) => Finished::Imported {
                    files: done,
                    failed,
                    candles,
                    stopped: done < total,
                },
                Err(error) => Finished::Failed(error.to_string()),
            });
            if listing.is_some() {
                state.listing = listing;
            }
            drop(state);
            repaint();
        });
    }

    /// Downloads every candle of `series` from `from_ms` to now that the store lacks.
    pub fn download(&self, series: Series, from_ms: i64, repaint: impl Fn() + Send + 'static) {
        if self.is_busy() {
            return;
        }
        self.stop.store(false, Ordering::Release);
        {
            let mut state = lock(&self.state);
            state.running = Some(Running::Download {
                series: series.clone(),
                progress: Progress::default(),
            });
            state.finished = None;
        }
        let state = Arc::clone(&self.state);
        let stop = Arc::clone(&self.stop);
        std::thread::spawn(move || {
            let mut stopped = false;
            let to_ms = crate::clock::now_ms() + 1;
            let result = super::download(&series, from_ms, to_ms, |progress| {
                lock(&state).running = Some(Running::Download {
                    series: series.clone(),
                    progress,
                });
                repaint();
                stopped = stop.load(Ordering::Acquire);
                !stopped
            });
            let listing = super::list().ok();
            let mut state = lock(&state);
            state.running = None;
            state.finished = Some(match result {
                Ok(progress) => Finished::Downloaded {
                    series,
                    progress,
                    stopped,
                },
                Err(error) => Finished::Failed(error.to_string()),
            });
            if listing.is_some() {
                state.listing = listing;
            }
            drop(state);
            repaint();
        });
    }

    /// Stops the import or download after the file or page in hand.
    pub fn stop(&self) {
        self.stop.store(true, Ordering::Release);
    }

    /// Deletes every length the store keeps of `symbol` on `source`, then lists again.
    pub fn delete_market(
        &self,
        source: DataSource,
        symbol: String,
        repaint: impl Fn() + Send + 'static,
    ) {
        let state = Arc::clone(&self.state);
        std::thread::spawn(move || {
            let listing = super::list().unwrap_or_default();
            for info in listing
                .iter()
                .filter(|info| info.series.source == source && info.series.symbol == symbol)
            {
                let _ = super::delete(&info.series);
            }
            lock(&state).listing = super::list().ok();
            repaint();
        });
    }
}

fn scan(root: PathBuf) -> Scan {
    let (found, skipped) = import::scan(std::slice::from_ref(&root), DataSource::BybitFutures);
    let bytes = found
        .iter()
        .filter_map(|found| std::fs::metadata(&found.path).ok())
        .map(|metadata| metadata.len())
        .sum();
    Scan {
        root,
        found,
        skipped: skipped.len(),
        bytes,
    }
}
