#[derive(Debug, Clone, Copy)]
pub struct OrderBookSnapshot {
    pub best_bid: f64,
    pub best_ask: f64,
    pub bid_size: f64,
    pub ask_size: f64,
}

#[derive(Debug, Clone, Copy)]
pub struct MarketStructureSignal {
    pub mid_price: f64,
    pub spread: f64,
    pub imbalance: f64,
}

pub fn compute_market_structure(book: OrderBookSnapshot) -> Option<MarketStructureSignal> {
    if book.best_bid <= 0.0
        || book.best_ask <= 0.0
        || book.best_bid >= book.best_ask
        || book.bid_size < 0.0
        || book.ask_size < 0.0
    {
        return None;
    }

    let mid = (book.best_bid + book.best_ask) / 2.0;
    let spread = book.best_ask - book.best_bid;
    let denom = book.bid_size + book.ask_size;
    let imbalance = if denom > 0.0 {
        (book.bid_size - book.ask_size) / denom
    } else {
        0.0
    };

    Some(MarketStructureSignal {
        mid_price: mid,
        spread,
        imbalance,
    })
}
