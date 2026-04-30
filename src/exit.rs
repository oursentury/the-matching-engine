use chrono::{DateTime, Utc};
use tokio::sync::broadcast;

use crate::signals::{EntrySignal, ExitReason, ExitSignal, StateTransition, TrendDirection, TrendState};

pub struct ExitManager {
    transition_rx: broadcast::Receiver<StateTransition>,
    entry_rx: broadcast::Receiver<EntrySignal>,
    exit_tx: broadcast::Sender<ExitSignal>,
    position_entry_price: Option<f64>,
    position_entry_time: Option<DateTime<Utc>>,
    position_direction: Option<crate::signals::TrendDirection>,
}

impl ExitManager {
    pub fn new(
        transition_rx: broadcast::Receiver<StateTransition>,
        entry_rx: broadcast::Receiver<EntrySignal>,
        exit_tx: broadcast::Sender<ExitSignal>,
    ) -> Self {
        Self {
            transition_rx,
            entry_rx,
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
        loop {
            tokio::select! {
                // Track position state from entry signals
                Ok(entry) = self.entry_rx.recv() => {
                    log::debug!("ExitManager: tracking position {:?} @ {:.6}", entry.direction, entry.entry_price);
                    self.set_position(entry.entry_price, entry.timestamp, entry.direction);
                }

                // Check for exit conditions on state transitions
                Ok(transition) = self.transition_rx.recv() => {
                    // Only exit on actual trend reversal, not on neutral
                    let should_exit = match (&self.position_direction, &transition.to_state) {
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

                            let signal = ExitSignal {
                                timestamp: chrono::Utc::now(),
                                exit_price,
                                pnl,
                                reason: ExitReason::TrendReversal,
                                duration_secs: (chrono::Utc::now() - entry_time).num_seconds(),
                            };

                            log::info!("ExitManager: emitting exit signal on trend REVERSAL {:?} -> {:?}", 
                                transition.from_state, transition.to_state);
                            let _ = self.exit_tx.send(signal);
                            self.clear_position();
                        }
                    }
                }
            }
        }
    }

    pub fn has_position(&self) -> bool {
        self.position_entry_price.is_some()
    }
}