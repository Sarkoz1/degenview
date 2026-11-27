//! Which markets have an order book to show.

use crate::model::exchange::{Exchange, Market, Venue};
use crate::model::{DataSource, InstrumentId};

/// A market on an exchange whose book can be followed: the key of one feed.
#[derive(Clone, Debug, Eq, Hash, PartialEq)]
pub struct DepthMarket {
    pub venue: Venue,
    /// The exchange's own name for it: `BTCUSDT`.
    pub symbol: String,
}

/// The book of the market a chart shows, when its exchange is one that sends books: a spot book
/// for a spot chart, the perpetual's for a Bybit Futures one.
pub fn market_of(source: DataSource, symbol: &str) -> Option<DepthMarket> {
    let (exchange, market) = match source {
        DataSource::Binance => (Exchange::Binance, Market::Spot),
        DataSource::Bybit => (Exchange::Bybit, Market::Spot),
        DataSource::BybitFutures => (Exchange::Bybit, Market::Perpetual),
        _ => return None,
    };
    Some(DepthMarket {
        venue: Venue { exchange, market },
        symbol: InstrumentId::new(source, symbol).api_symbol(),
    })
}
