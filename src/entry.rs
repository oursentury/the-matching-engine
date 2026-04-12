use chrono::Utc;
use std::collections::VecDeque;
use tokio::sync::broadcast;

use crate::config::Config;
use crate::signals::{
    BookSnapshot, CompositeSignal, EntrySignal, Side, StateTransition, TradeEvent, TrendDirection, TrendState,
};

pub struct EntryDetector {
    config: Config,
    state: TrendState,
    book_rx: broadcast::Receiver<BookSnapshot>,
    trade_rx: broadcast::Receiver<TradeEvent>,
    state_rx: broadcast::Receiver<StateTransition>,
    position_rx: broadcast::Receiver<Option<TrendDirection>>,
    current_price: f64,
    entry_tx: broadcast::Sender<EntrySignal>,
    entry_sent_for_state: Option<TrendState>,
    current_position: Option<TrendDirection>,
    pullback_tracker: PullbackTracker,
}

struct PullbackTracker {
    trend_direction: Option<TrendDirection>,
    recent_trades: VecDeque<(chrono::DateTime<Utc>, Side, f64)>,
    pending_entry: Option<TrendDirection>,
    state_since: Option<chrono::DateTime<Utc>>,
    pullback_detected: bool,
    min_wait_secs: i64,
    exhaustion_window_secs: i64,
}

impl PullbackTracker {
    fn new() -> Self {
        Self {
            trend_direction: None,
            recent_trades: VecDeque::new(),
            pending_entry: None,
            state_since: None,
            pullback_detected: false,
            min_wait_secs: 10,
            exhaustion_window_secs: 5,
        }
    }

    fn start_trend(&mut self, direction: TrendDirection) {
        self.trend_direction = Some(direction);
        self.state_since = Some(Utc::now());
        self.pending_entry = None;
        self.pullback_detected = false;
        self.recent_trades.clear();
    }

    fn clear(&mut self) {
        self.trend_direction = None;
        self.pending_entry = None;
        self.state_since = None;
        self.pullback_detected = false;
        self.recent_trades.clear();
    }

    fn process_trade(&mut self, timestamp: chrono::DateTime<Utc>, side: Side, size: f64) {
        if self.trend_direction.is_none() {
            return;
        }

        self.recent_trades.push_back((timestamp, side, size));

        while let Some((t, _, _)) = self.recent_trades.front() {
            if (*t - Utc::now()).num_seconds().abs() > 30 {
                self.recent_trades.pop_front();
            } else {
                break;
            }
        }

        self.check_exhaustion(timestamp);
    }

    fn check_exhaustion(&mut self, now: chrono::DateTime<Utc>) {
        let Some(trend_dir) = self.trend_direction else { return };
        let Some(start_time) = self.state_since else { return };

        if (now - start_time).num_seconds() < self.min_wait_secs {
            return;
        }

        let counter_side = match trend_dir {
            TrendDirection::Long => Side::Sell,
            TrendDirection::Short => Side::Buy,
        };

        let recent_5s: Vec<_> = self.recent_trades.iter()
            .filter(|(t, _, _)| (now - *t).num_seconds() <= 5)
            .collect();

        let recent_5s_to_10s: Vec<_> = self.recent_trades.iter()
            .filter(|(t, _, _)| {
                let diff = (now - *t).num_seconds();
                diff > 5 && diff <= 10
            })
            .collect();

        let counter_now: f64 = recent_5s.iter()
            .filter(|(_, side, _)| *side == counter_side)
            .map(|(_, _, size)| size)
            .sum();

        let counter_before: f64 = recent_5s_to_10s.iter()
            .filter(|(_, side, _)| *side == counter_side)
            .map(|(_, _, size)| size)
            .sum();

        let trend_side = match trend_dir {
            TrendDirection::Long => Side::Buy,
            TrendDirection::Short => Side::Sell,
        };

        let trend_now: f64 = recent_5s.iter()
            .filter(|(_, side, _)| *side == trend_side)
            .map(|(_, _, size)| size)
            .sum();

        if !self.pullback_detected && counter_now > counter_before * 1.5 && counter_now > 1000.0 {
            self.pullback_detected = true;
            log::info!("PullbackTracker: pullback detected - counter volume increased");
        }

        if self.pullback_detected && counter_now < counter_before * 0.5 && trend_now > 500.0 {
            self.pending_entry = Some(trend_dir);
            log::info!("PullbackTracker: exhaustion confirmed - counter dried up, trend resumed");
        }
    }
}

impl EntryDetector {
    pub fn new(
        config: Config,
        state: TrendState,
        book_rx: broadcast::Receiver<BookSnapshot>,
        trade_rx: broadcast::Receiver<TradeEvent>,
        state_rx: broadcast::Receiver<StateTransition>,
        position_rx: broadcast::Receiver<Option<TrendDirection>>,
        entry_tx: broadcast::Sender<EntrySignal>,
    ) -> Self {
        Self {
            config,
            state,
            book_rx,
            trade_rx,
            state_rx,
            position_rx,
            current_price: 0.0,
            entry_tx,
            entry_sent_for_state: None,
            current_position: None,
            pullback_tracker: PullbackTracker::new(),
        }
    }

    pub async fn run(&mut self) {
        loop {
            tokio::select! {
                Ok(snapshot) = self.book_rx.recv() => {
                    if let Some(best_bid) = snapshot.bids.first() {
                        self.current_price = best_bid.price;
                    }
                }
                Ok(trade) = self.trade_rx.recv() => {
                    self.pullback_tracker.process_trade(trade.timestamp, trade.side, trade.size);

                    if let Some(direction) = self.pullback_tracker.pending_entry.take() {
                        if self.current_position == Some(direction) {
                            log::info!("EntryDetector: position already {:?}, skipping", direction);
                            continue;
                        }
                        if self.entry_sent_for_state == Some(self.state) {
                            log::info!("EntryDetector: already sent entry for {:?}, skipping", self.state);
                            continue;
                        }

                        log::info!("EntryDetector: SENDING ENTRY SIGNAL - {:?}", direction);
                        let signal = EntrySignal {
                            timestamp: Utc::now(),
                            direction,
                            confidence: 0.9,
                            entry_price: self.current_price,
                            signals: CompositeSignal {
                                timestamp: Utc::now(),
                                cd: None,
                                book_asymmetry: None,
                                taker_velocity: None,
                                liquidation_skew: None,
                            },
                        };
                        self.entry_sent_for_state = Some(self.state);
                        let _ = self.entry_tx.send(signal);
                    }
                }
                Ok(transition) = self.state_rx.recv() => {
                    let old_state = self.state;
                    self.state = transition.to_state;

                    log::info!("EntryDetector: state changed from {:?} to {:?}", old_state, self.state);

                    match self.state {
                        TrendState::TrendingLong => {
                            if self.current_position == Some(TrendDirection::Long) {
                                log::info!("EntryDetector: Long position already open, skipping");
                            } else if self.entry_sent_for_state != Some(TrendState::TrendingLong) {
                                if self.config.use_pullback_exhaustion {
                                    log::info!("EntryDetector: TRENDING LONG - starting pullback tracking...");
                                    self.pullback_tracker.start_trend(TrendDirection::Long);
                                } else {
                                    log::info!("EntryDetector: TRENDING LONG - sending immediate entry (pullback disabled)");
                                    let signal = EntrySignal {
                                        timestamp: Utc::now(),
                                        direction: TrendDirection::Long,
                                        confidence: 0.8,
                                        entry_price: self.current_price,
                                        signals: CompositeSignal {
                                            timestamp: Utc::now(),
                                            cd: None,
                                            book_asymmetry: None,
                                            taker_velocity: None,
                                            liquidation_skew: None,
                                        },
                                    };
                                    self.entry_sent_for_state = Some(TrendState::TrendingLong);
                                    let _ = self.entry_tx.send(signal);
                                }
                            }
                        }
                        TrendState::TrendingShort => {
                            if self.current_position == Some(TrendDirection::Short) {
                                log::info!("EntryDetector: Short position already open, skipping");
                            } else if self.entry_sent_for_state != Some(TrendState::TrendingShort) {
                                if self.config.use_pullback_exhaustion {
                                    log::info!("EntryDetector: TRENDING SHORT - starting pullback tracking...");
                                    self.pullback_tracker.start_trend(TrendDirection::Short);
                                } else {
                                    log::info!("EntryDetector: TRENDING SHORT - sending immediate entry (pullback disabled)");
                                    let signal = EntrySignal {
                                        timestamp: Utc::now(),
                                        direction: TrendDirection::Short,
                                        confidence: 0.8,
                                        entry_price: self.current_price,
                                        signals: CompositeSignal {
                                            timestamp: Utc::now(),
                                            cd: None,
                                            book_asymmetry: None,
                                            taker_velocity: None,
                                            liquidation_skew: None,
                                        },
                                    };
                                    self.entry_sent_for_state = Some(TrendState::TrendingShort);
                                    let _ = self.entry_tx.send(signal);
                                }
                            }
                        }
                        TrendState::Neutral => {
                            log::info!("EntryDetector: NEUTRAL, clearing pullback tracker");
                            self.pullback_tracker.clear();
                            self.entry_sent_for_state = None;
                        }
                    }
                }
                Ok(position) = self.position_rx.recv() => {
                    if self.current_position != position {
                        log::info!("EntryDetector: position updated: {:?} -> {:?}", self.current_position, position);
                        self.current_position = position;
                    }
                }
            }
        }
    }
}
