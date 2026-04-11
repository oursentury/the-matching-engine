use std::sync::Arc;
use tokio::sync::broadcast;

use crate::config::Config;
use crate::signals::{EntrySignal, ExitSignal, TrendDirection};

pub struct PaperExecution {
    config: Config,
    entry_rx: broadcast::Receiver<EntrySignal>,
    exit_tx: broadcast::Sender<ExitSignal>,
    balance: f64,
    position: Option<Position>,
    logger: Arc<tokio::sync::Mutex<Vec<String>>>,
}

struct Position {
    entry_price: f64,
    direction: TrendDirection,
    size: f64,
    entry_time: chrono::DateTime<chrono::Utc>,
}

impl PaperExecution {
    pub fn new(
        config: Config,
        entry_rx: broadcast::Receiver<EntrySignal>,
        exit_tx: broadcast::Sender<ExitSignal>,
    ) -> Self {
        let initial_balance = config.initial_balance;
        Self {
            config,
            entry_rx,
            exit_tx,
            balance: initial_balance,
            position: None,
            logger: Arc::new(tokio::sync::Mutex::new(Vec::new())),
        }
    }

    pub async fn run(&mut self) {
        while let Ok(entry_signal) = self.entry_rx.recv().await {
            if self.position.is_some() {
                continue;
            }

            let risk_amount = self.balance * self.config.risk_percentage;
            let stop_distance = self.config.hard_stop_ticks as f64 * self.config.tick_value_usd;
            let size = risk_amount / stop_distance;

            let entry_price = entry_signal.entry_price;
            let direction = entry_signal.direction;

            self.position = Some(Position {
                entry_price,
                direction,
                size,
                entry_time: chrono::Utc::now(),
            });

            let log_entry = serde_json::json!({
                "kind": "ENTRY",
                "timestamp": chrono::Utc::now().to_rfc3339(),
                "direction": direction,
                "entry_price": entry_price,
                "size": size,
                "balance": self.balance,
                "confidence": entry_signal.confidence,
            });

            self.log(log_entry).await;
            log::info!("ENTRY: {:?} @ {} size: {}", direction, entry_price, size);
        }
    }

    pub fn get_balance(&self) -> f64 {
        self.balance
    }

    pub fn get_position(&self) -> Option<&Position> {
        self.position.as_ref()
    }

    pub fn close_position(&mut self, exit_price: f64) -> f64 {
        if let Some(pos) = self.position.take() {
            let pnl = match pos.direction {
                TrendDirection::Long => (exit_price - pos.entry_price) * pos.size,
                TrendDirection::Short => (pos.entry_price - exit_price) * pos.size,
            };
            self.balance += pnl;
            return pnl;
        }
        0.0
    }

    async fn log(&self, entry: serde_json::Value) {
        if let Ok(mut logger) = self.logger.try_lock() {
            logger.push(entry.to_string());
        }
    }

    pub async fn dump_logs(&self) {
        if let Ok(logger) = self.logger.try_lock() {
            for entry in logger.iter() {
                println!("{}", entry);
            }
        }
    }
}