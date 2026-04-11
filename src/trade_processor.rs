use chrono::{DateTime, Duration, Utc};
use std::collections::VecDeque;
use tokio::sync::broadcast;

use crate::config::Config;
use crate::signals::{CumulativeDeltaSignal, Side, TradeEvent, TrendDirection};

pub struct TradeStreamProcessor {
    config: Config,
    trade_rx: broadcast::Receiver<TradeEvent>,
    cd_tx: broadcast::Sender<CumulativeDeltaSignal>,
    trade_history: VecDeque<(DateTime<Utc>, f64)>,
    total_delta: f64,
}

impl TradeStreamProcessor {
    pub fn new(
        config: Config,
        trade_rx: broadcast::Receiver<TradeEvent>,
        cd_tx: broadcast::Sender<CumulativeDeltaSignal>,
    ) -> Self {
        Self {
            config,
            trade_rx,
            cd_tx,
            trade_history: VecDeque::new(),
            total_delta: 0.0,
        }
    }

    pub async fn run(&mut self) {
        log::info!("TradeStreamProcessor starting...");
        log::info!("TradeStreamProcessor started");
        
        loop {
            tokio::select! {
                result = self.trade_rx.recv() => {
                    match result {
                        Ok(trade) => {
                            let delta = match trade.side {
                                Side::Buy => trade.size,
                                Side::Sell => -trade.size,
                            };
                            self.total_delta += delta;
                            self.trade_history.push_back((trade.timestamp, delta));

                            self.evict_old_trades();

                            if let Some(signal) = self.compute_cd_signal() {
                                let _ = self.cd_tx.send(signal);
                            }
                        }
                        Err(tokio::sync::broadcast::error::RecvError::Lagged(n)) => {
                            log::warn!("Trade processor lagged {} messages", n);
                        }
                        Err(tokio::sync::broadcast::error::RecvError::Closed) => {
                            log::error!("Trade channel closed, exiting");
                            break;
                        }
                    }
                }
            }
        }
    }

    fn evict_old_trades(&mut self) {
        let cutoff = Utc::now() - Duration::seconds(self.config.cd_window_secs as i64);
        while self.trade_history.front().map(|(t, _)| *t < cutoff).unwrap_or(false) {
            if let Some((_, delta)) = self.trade_history.pop_front() {
                self.total_delta -= delta;
            }
        }
    }

    fn compute_cd_signal(&self) -> Option<CumulativeDeltaSignal> {
        if self.trade_history.is_empty() {
            return None;
        }

        let window_duration = self.config.cd_window_secs as f64;
        let time_elapsed = self
            .trade_history
            .back()
            .and_then(|(t, _)| self.trade_history.front().map(|(f, _)| (*t - *f).num_milliseconds() as f64))
            .unwrap_or(window_duration * 1000.0)
            .max(1.0);

        let slope = (self.total_delta / time_elapsed) * 1000.0;

        let direction = if slope > self.config.cd_slope_threshold {
            Some(TrendDirection::Long)
        } else if slope < -self.config.cd_slope_threshold {
            Some(TrendDirection::Short)
        } else {
            None
        };

        Some(CumulativeDeltaSignal {
            timestamp: Utc::now(),
            delta: self.total_delta,
            slope,
            direction,
        })
    }
}