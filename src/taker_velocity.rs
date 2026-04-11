use chrono::{DateTime, Duration, Utc};
use std::collections::VecDeque;
use tokio::sync::broadcast;

use crate::config::Config;
use crate::signals::{Side, TakerVelocitySignal, TradeEvent, TrendDirection};

pub struct TakerVelocityCluster {
    config: Config,
    trade_rx: broadcast::Receiver<TradeEvent>,
    velocity_tx: broadcast::Sender<TakerVelocitySignal>,
    recent_bursts: VecDeque<(DateTime<Utc>, TrendDirection)>,
    last_trade_time: Option<DateTime<Utc>>,
    last_trade_side: Option<Side>,
    burst_window_counter: i64,
}

impl TakerVelocityCluster {
    pub fn new(
        config: Config,
        trade_rx: broadcast::Receiver<TradeEvent>,
        velocity_tx: broadcast::Sender<TakerVelocitySignal>,
    ) -> Self {
        Self {
            config,
            trade_rx,
            velocity_tx,
            recent_bursts: VecDeque::new(),
            last_trade_time: None,
            last_trade_side: None,
            burst_window_counter: 0,
        }
    }

    pub async fn run(&mut self) {
        log::info!("TakerVelocityCluster started");
        loop {
            match self.trade_rx.recv().await {
                Ok(trade) => {
                    self.process_trade(trade).await;
                }
                Err(tokio::sync::broadcast::error::RecvError::Lagged(n)) => {
                    log::warn!("Velocity lagged {} messages", n);
                }
                Err(tokio::sync::broadcast::error::RecvError::Closed) => {
                    log::error!("Velocity channel closed");
                    break;
                }
            }
        }
    }

    async fn process_trade(&mut self, trade: TradeEvent) {
        let now = Utc::now();

        if let Some(last_time) = self.last_trade_time {
            let time_diff = (now - last_time).num_milliseconds() as f64;

            if time_diff < 500.0 && self.last_trade_side == Some(trade.side) {
                self.burst_window_counter += 1;
            } else {
                self.burst_window_counter = 0;
            }
        }

        if self.burst_window_counter > self.config.velocity_burst_threshold as i64 {
            let direction = match trade.side {
                Side::Buy => TrendDirection::Long,
                Side::Sell => TrendDirection::Short,
            };
            self.recent_bursts.push_back((now, direction));
        }

        self.last_trade_time = Some(now);
        self.last_trade_side = Some(trade.side);

        self.evict_old_bursts();

        let (burst_count, burst_dir) = self.count_bursts();

        let velocity = burst_count as f64;
        let direction = if burst_count >= self.config.velocity_cluster_count {
            Some(burst_dir)
        } else {
            None
        };

        let signal = TakerVelocitySignal {
            timestamp: now,
            velocity,
            burst_count,
            direction,
        };

        let _ = self.velocity_tx.send(signal);
    }

    fn evict_old_bursts(&mut self) {
        let cutoff = Utc::now() - Duration::seconds(self.config.velocity_window_secs as i64);
        while self.recent_bursts.front().map(|(t, _)| *t < cutoff).unwrap_or(false) {
            self.recent_bursts.pop_front();
        }
    }

    fn count_bursts(&self) -> (usize, TrendDirection) {
        let mut long_count = 0;
        let mut short_count = 0;

        for (_, dir) in &self.recent_bursts {
            match dir {
                TrendDirection::Long => long_count += 1,
                TrendDirection::Short => short_count += 1,
            }
        }

        if long_count > short_count {
            (long_count, TrendDirection::Long)
        } else {
            (short_count, TrendDirection::Short)
        }
    }
}