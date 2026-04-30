use chrono::{DateTime, Duration, Utc};
use std::collections::VecDeque;
use tokio::sync::broadcast;

use crate::config::Config;
use crate::signals::{LiquidationEvent, LiquidationSkewSignal, Side, TrendDirection};

pub struct LiquidationProcessor {
    config: Config,
    liquidation_rx: broadcast::Receiver<LiquidationEvent>,
    skew_tx: broadcast::Sender<LiquidationSkewSignal>,
    liquidations: VecDeque<(DateTime<Utc>, Side, f64)>,
}

impl LiquidationProcessor {
    pub fn new(
        config: Config,
        liquidation_rx: broadcast::Receiver<LiquidationEvent>,
        skew_tx: broadcast::Sender<LiquidationSkewSignal>,
    ) -> Self {
        Self {
            config,
            liquidation_rx,
            skew_tx,
            liquidations: VecDeque::new(),
        }
    }

    pub async fn run(&mut self) {
        log::info!("LiquidationProcessor started");
        while let Ok(event) = self.liquidation_rx.recv().await {
            self.liquidations.push_back((event.timestamp, event.side, event.size));
            self.evict_old_liquidations();

            if let Some(signal) = self.compute_skew_signal() {
                let _ = self.skew_tx.send(signal);
            }
        }
    }

    fn evict_old_liquidations(&mut self) {
        let cutoff = Utc::now() - Duration::seconds(self.config.liquidation_window_secs as i64);
        while self.liquidations.front().map(|(t, _, _)| *t < cutoff).unwrap_or(false) {
            self.liquidations.pop_front();
        }
    }

    fn compute_skew_signal(&self) -> Option<LiquidationSkewSignal> {
        if self.liquidations.is_empty() {
            return None;
        }

        let mut long_vol = 0.0;
        let mut short_vol = 0.0;

        for (_, side, size) in &self.liquidations {
            match side {
                Side::Buy => long_vol += size,
                Side::Sell => short_vol += size,
            }
        }

        let ratio = if short_vol > 0.0 {
            long_vol / short_vol
        } else if long_vol > 0.0 {
            10.0
        } else {
            1.0
        };

        // Many long liquidations (side=Buy) → longs getting wiped → price falling → bearish
        // Many short liquidations (side=Sell) → shorts getting wiped → price rising → bullish
        let direction = if ratio > self.config.liquidation_ratio_threshold {
            Some(TrendDirection::Short)  // high ratio = many longs liquidated = bearish
        } else if ratio < (1.0 / self.config.liquidation_ratio_threshold) {
            Some(TrendDirection::Long)   // low ratio = many shorts liquidated = bullish
        } else {
            None
        };

        Some(LiquidationSkewSignal {
            timestamp: Utc::now(),
            long_liquidation_volume: long_vol,
            short_liquidation_volume: short_vol,
            ratio,
            direction,
        })
    }
}