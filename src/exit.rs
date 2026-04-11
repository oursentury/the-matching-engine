use chrono::{DateTime, Utc};
use tokio::sync::broadcast;

use crate::signals::{ExitReason, ExitSignal, StateTransition, TrendDirection, TrendState};

pub struct ExitManager {
    transition_rx: broadcast::Receiver<StateTransition>,
    exit_tx: broadcast::Sender<ExitSignal>,
    position_entry_price: Option<f64>,
    position_entry_time: Option<DateTime<Utc>>,
    position_direction: Option<crate::signals::TrendDirection>,
}

impl ExitManager {
    pub fn new(
        transition_rx: broadcast::Receiver<StateTransition>,
        exit_tx: broadcast::Sender<ExitSignal>,
    ) -> Self {
        Self {
            transition_rx,
            exit_tx,
            position_entry_price: None,
            position_entry_time: None,
            position_direction: None,
        }
    }

    pub fn set_position(
        &mut self,
        entry_price: f64,
        entry_time: DateTime<Utc>,
        direction: crate::signals::TrendDirection,
    ) {
        self.position_entry_price = Some(entry_price);
        self.position_entry_time = Some(entry_time);
        self.position_direction = Some(direction);
    }

    pub fn clear_position(&mut self) {
        self.position_entry_price = None;
        self.position_entry_time = None;
        self.position_direction = None;
    }

    pub async fn run(&mut self) {
        while let Ok(transition) = self.transition_rx.recv().await {
            let should_exit = match (&self.position_direction, &transition.to_state) {
                (Some(TrendDirection::Long), TrendState::Neutral) => true,
                (Some(TrendDirection::Short), TrendState::Neutral) => true,
                (Some(TrendDirection::Long), TrendState::TrendingShort) => true,
                (Some(TrendDirection::Short), TrendState::TrendingLong) => true,
                _ => false,
            };

            if should_exit {
                if let (Some(entry_price), Some(entry_time), Some(_direction)) = (
                    self.position_entry_price,
                    self.position_entry_time,
                    self.position_direction,
                ) {
                    let exit_price = entry_price;
                    let pnl = 0.0;

                    let reason = if transition.to_state == TrendState::Neutral {
                        ExitReason::StateFlipToNeutral
                    } else {
                        ExitReason::TrendReversal
                    };

                    let signal = ExitSignal {
                        timestamp: chrono::Utc::now(),
                        exit_price,
                        pnl,
                        reason,
                        duration_secs: (chrono::Utc::now() - entry_time).num_seconds(),
                    };

                    let _ = self.exit_tx.send(signal);
                    self.clear_position();
                }
            }
        }
    }

    pub fn has_position(&self) -> bool {
        self.position_entry_price.is_some()
    }
}