use chrono::Utc;
use std::collections::VecDeque;
use tokio::sync::broadcast;

use crate::config::Config;
use crate::signals::{BookAsymmetrySignal, BookSnapshot, PriceTick, TrendDirection};

pub struct BookAsymmetryScanner {
    config: Config,
    book_rx: broadcast::Receiver<BookSnapshot>,
    asymmetry_tx: broadcast::Sender<BookAsymmetrySignal>,
    price_tick_tx: broadcast::Sender<PriceTick>,
    recent_readings: VecDeque<(chrono::DateTime<Utc>, f64, Option<TrendDirection>)>,
}

impl BookAsymmetryScanner {
    pub fn new(
        config: Config,
        book_rx: broadcast::Receiver<BookSnapshot>,
        asymmetry_tx: broadcast::Sender<BookAsymmetrySignal>,
        price_tick_tx: broadcast::Sender<PriceTick>,
    ) -> Self {
        Self {
            config,
            book_rx,
            asymmetry_tx,
            price_tick_tx,
            recent_readings: VecDeque::new(),
        }
    }

    pub async fn run(&mut self) {
        log::info!("BookAsymmetryScanner started");
        while let Ok(snapshot) = self.book_rx.recv().await {
            if let Some(signal) = self.compute_asymmetry(&snapshot) {
                log::debug!("Book asymmetry: ratio={:.2}, dir={:?}", signal.ratio, signal.direction);
                // Emit a price tick for every book update so the trailing stop reacts in real time
                if let Some(mid) = signal.mid_price {
                    let _ = self.price_tick_tx.send(PriceTick {
                        timestamp: signal.timestamp,
                        price: mid,
                    });
                }
                let _ = self.asymmetry_tx.send(signal);
            }
        }
    }

    fn compute_asymmetry(&self, snapshot: &BookSnapshot) -> Option<BookAsymmetrySignal> {
        let level_count = 10;

        let mid_price = if let (Some(bid), Some(ask)) = (snapshot.bids.first(), snapshot.asks.first()) {
            (bid.price + ask.price) / 2.0
        } else {
            return None;
        };

        let bid_depth: f64 = snapshot
            .bids
            .iter()
            .take(level_count)
            .map(|level| level.size)
            .sum::<f64>();

        let ask_depth: f64 = snapshot
            .asks
            .iter()
            .take(level_count)
            .map(|level| level.size)
            .sum::<f64>();

        let ratio = if bid_depth > 0.0 && ask_depth > 0.0 { 
            ask_depth / bid_depth 
        } else if bid_depth > 0.0 {
            0.0
        } else if ask_depth > 0.0 {
            100.0
        } else {
            1.0
        };

        let direction = if ratio < (1.0 / self.config.asymmetry_threshold) {
            Some(TrendDirection::Long)
        } else if ratio > self.config.asymmetry_threshold {
            Some(TrendDirection::Short)
        } else {
            None
        };

        Some(BookAsymmetrySignal {
            timestamp: snapshot.timestamp,
            bid_depth,
            ask_depth,
            ratio,
            direction,
            mid_price: Some(mid_price),
        })
    }
}