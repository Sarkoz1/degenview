# Candle history store

Candles kept on disk for good, so a chart opens from them and asks the exchange only for what is
missing. Kept sources: **Bybit Futures** (`service::history::keeps`). Code: `src/service/history/`.

## Where and what

- One SQLite file, `history.sqlite` in the **data** directory (`paths::data_dir`), never the cache
  directory: an import is the user's data and Clear Cache leaves it. `DEGENVIEW_HISTORY_PATH`
  overrides the file (dev runs, the command line's `--db`). Not synced, not backed up with the
  app's database. Under `cfg!(test)` the global store is off; tests use `Store::in_memory`.
- `series` — one row per `(source slug, exchange id, timeframe label)`: `BYBIT_FUTURES`,
  `BTCUSDT`, `1m`. Only the lengths the source serves itself (its natives) are kept; folds are
  made from them as for any other source.
- `chunk` — the candles, [`CHUNK_ROWS`](../src/service/history/store.rs) = 1,440 buckets a chunk
  (a day of minutes), each a deflated run of 48-byte rows (open time, OHLCV). About 21 bytes a
  one-minute candle (measured: 584k BTCUSDT minutes = 12 MB). A newer copy of a candle replaces the
  stored one. A chunk that does not decode is read as empty, so it is fetched again.
- `summary` — per series: candles, bytes, first and last open time, updated in the same
  transaction as its chunks, so Settings ▸ History and `degenview-history list` read one row a
  series (0.2 s for 5,800 series) instead of every chunk (25 s for 5.8 GB). A store written before
  the table existed gets its summaries made from the chunks once, on the first listing.
- `coverage` — half-open spans of open times the series is **complete** in
  (`history::coverage`): inside a span every candle the exchange has is stored. Outside, the
  store knows nothing and asks.

## Reading a page (`history::page`)

The Bybit provider's page function (`bybit::Bybit::page`, linear category only) goes through
`page_in(store, series, after, wanted, now, fetch)`, which answers what `fetch` would: up to
`wanted` candles older than `after`, oldest first, a short answer being the start of history.

1. If `after - 1` is inside a span, read back from the store down to the span's start.
2. Otherwise ask the exchange, but only back to where the store's knowledge resumes (the end of the
   newest older span): a chart reopened after a day asks for a day of candles, not a page.
3. Store what came, and cover `[oldest returned, min(after, settled))`. `settled` is the start of
   the bucket that held `now - 10 s`: the forming candle and the one that just closed are stored
   but never covered, so they are always asked for again.
4. A short exchange answer covers back to where the store resumes, or to 0 (the market's first
   candle): the empty time before a listing is known and never asked again.

A store that fails (cannot open, a SQL error) is passed over: the exchange answers and nothing is
kept. When the exchange cannot be reached (no network, a country Bybit refuses), the page is what
the store holds before the cursor, holes and all, and nothing is covered, so the next request asks
again; only with nothing kept is the failed request the answer. The same goes for search: when
Bybit's contract list cannot be downloaded, `BybitFutures.search_tickers` answers from the markets
the store keeps (`history::kept_symbols`). Imported candles can be charted with no network at all.

The paging, folding, in-memory cache (`cache::policy`) and live socket work as for spot: the store
sits under them, at the base candle.

## Downloads (`history::download`)

Pages back from `to` to `from` with `page_in`, 1,000 at a time, so what is held is read and only
gaps are asked for; a second download of the same span makes no request. Progress after every page;
answering `false` stops it.

## Imports (`history::import`)

- `scan(paths)` walks files and folders five levels deep. freqtrade names a futures file
  `<BASE>_<QUOTE>_<SETTLE>-<length>-futures.<ext>` (`BTC_USDT_USDT-1m-futures.feather` is
  `BTC/USDT:USDT`, Bybit's `BTCUSDT`). Only `futures` candles are imported; `mark`, `index`,
  `premiumIndex`, `funding_rate` and `open_interest` files, spot files (`BTC_USDT-1m.feather`) and
  lengths Bybit does not serve (`8h`, `3d`) are reported as left out. A CSV is
  `<SYMBOL>-<length>.csv` or `<SYMBOL>_<length>.csv`.
- Formats: `.feather` (Arrow IPC, LZ4; `arrow-ipc` with only the `lz4` feature: a zstd file is an
  error), `.json` and `.jsongz`/`.json.gz` (`[[ms, o, h, l, c, v], …]`), CSV (a header naming a
  time column and open/high/low/close/volume, or none and those six; `,` `;` or tab; epoch
  seconds/ms/µs/ns told apart by size, or an ISO date with an optional offset).
- A candle that is not on its bucket's start, or not yet settled, is left out.
- Coverage: an imported series is split into spans where it has a hole of more than
  `RUN_GAP_BUCKETS` (60) buckets; shorter holes stay holes (a minute nobody traded).
- Longer lengths are folded from each run (`derived_lengths`: the natives whose fold base from the
  file's length is that length, `Grid::fold_base`), keeping only whole buckets, and only where the
  store does not cover that length yet. `import_all` imports longer lengths first, so a length
  with a file of its own keeps it and the folds fill around it.

## Settings ▸ History and the command line

- `ui::settings::history`: what is kept per market (lengths, since, size, Delete), Choose Folder
  (a freqtrade folder: scan, an optional market list, Import N Files, Stop) and Download from
  Bybit (contract, length, from date). The work runs on `history::jobs::Jobs`, owned by the page's
  state and driven by `HistoryAction`s through `host::settings`.
- `degenview-history` (`src/bin`, `history::cli`): `list`, `import PATH… [--symbols] [--timeframes]
  [--dry-run]`, `download SYMBOL TF --from YYYY-MM-DD [--to]`, `delete SYMBOL TF`, `candles SYMBOL TF [COUNT]`
  (what a chart of the market gets, through `service::fetch_klines`), `--db FILE`.
  It may run while the app is open (WAL, a 10 s busy timeout).

- Pine Studio's preview opens on Bybit Futures `BTCUSDT` (`PreviewMarket::default_market`), so
  a script has bars from kept candles where no exchange can be reached.

## Not done

- Only Bybit Futures keeps history. Another source joins `keeps` and routes its page function
  through `history::page`.
- The 4 GB of a whole freqtrade folder is about the same on disk again; nothing warns before a big
  import beyond the size the scan shows.
- Imported candles are trusted: nothing compares them with the exchange's.
