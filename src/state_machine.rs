use chrono::{DateTime, Timelike, Utc};
use std::collections::VecDeque;
use tokio::sync::broadcast;

use crate::config::Config;
use crate::signals::{
    BookAsymmetrySignal, CompositeSignal, CumulativeDeltaSignal, LiquidationSkewSignal,
    StateTransition, TakerVelocitySignal, TrendDirection, TrendState,
};

pub struct TrendStateMachine {
    config: Config,
    cd_rx: broadcast::Receiver<CumulativeDeltaSignal>,
    asymmetry_rx: broadcast::Receiver<BookAsymmetrySignal>,
    velocity_rx: broadcast::Receiver<TakerVelocitySignal>,
    skew_rx: broadcast::Receiver<LiquidationSkewSignal>,
    state_tx: broadcast::Sender<StateTransition>,
    signal_summary_tx: broadcast::Sender<String>,
    current_state: TrendState,
    last_cd: Option<CumulativeDeltaSignal>,
    last_asymmetry: Option<BookAsymmetrySignal>,
    last_velocity: Option<TakerVelocitySignal>,
    last_skew: Option<LiquidationSkewSignal>,
    last_price: Option<f64>,
    price_history: VecDeque<(DateTime<Utc>, f64)>,
    warmup_start_time: Option<DateTime<Utc>>,
    warmup_duration_secs: i64,
}

impl TrendStateMachine {
    pub fn new(
        config: Config,
        cd_rx: broadcast::Receiver<CumulativeDeltaSignal>,
        asymmetry_rx: broadcast::Receiver<BookAsymmetrySignal>,
        velocity_rx: broadcast::Receiver<TakerVelocitySignal>,
        skew_rx: broadcast::Receiver<LiquidationSkewSignal>,
        state_tx: broadcast::Sender<StateTransition>,
        signal_summary_tx: broadcast::Sender<String>,
    ) -> Self {
        Self {
            config,
            cd_rx,
            asymmetry_rx,
            velocity_rx,
            skew_rx,
            state_tx,
            signal_summary_tx,
            current_state: TrendState::Neutral,
            last_cd: None,
            last_asymmetry: None,
            last_velocity: None,
            last_skew: None,
            last_price: None,
            price_history: VecDeque::new(),
            warmup_start_time: Some(chrono::Utc::now()),
            warmup_duration_secs: 120,
        }
    }

    pub async fn run(&mut self) {
        loop {
            tokio::select! {
                Ok(cd) = self.cd_rx.recv() => {
                    self.last_cd = Some(cd);
                }
                Ok(asymm) = self.asymmetry_rx.recv() => {
                    self.last_asymmetry = Some(asymm.clone());
                    if let Some(price) = asymm.mid_price {
                        self.last_price = Some(price);
                        self.price_history.push_back((asymm.timestamp, price));
                    }
                    self.purge_old_prices();
                }
                Ok(vel) = self.velocity_rx.recv() => {
                    self.last_velocity = Some(vel);
                }
                Ok(skew) = self.skew_rx.recv() => {
                    self.last_skew = Some(skew);
                }
            }

            if let Some(new_state) = self.compute_state() {
                if new_state != self.current_state {
                    let transition = StateTransition {
                        timestamp: chrono::Utc::now(),
                        from_state: self.current_state,
                        to_state: new_state,
                        signals: self.get_composite_signal(),
                        current_price: self.last_price,
                    };
                    let _ = self.state_tx.send(transition);
                    self.current_state = new_state;
                }
            }

            let summary = self.get_signal_summary();
            let _ = self.signal_summary_tx.send(summary);
        }
    }

    fn is_warmed_up(&self) -> bool {
        if let Some(start_time) = self.warmup_start_time {
            let elapsed = (chrono::Utc::now() - start_time).num_seconds();
            return elapsed >= self.warmup_duration_secs;
        }
        false
    }

    fn purge_old_prices(&mut self) {
        let cutoff = chrono::Utc::now() - chrono::Duration::seconds(self.config.price_trend_window_secs as i64);
        while self.price_history.front().map(|(t, _)| *t < cutoff).unwrap_or(false) {
            self.price_history.pop_front();
        }
    }

    fn compute_state(&self) -> Option<TrendState> {
        let cd_dir = self.last_cd.as_ref().and_then(|cd| cd.direction);
        let asymm_dir = self.last_asymmetry.as_ref().and_then(|a| a.direction);
        let vel_dir = self.last_velocity.as_ref().and_then(|v| v.direction);
        let skew_dir = self.last_skew.as_ref().and_then(|s| s.direction);

        let has_long_cd = cd_dir == Some(TrendDirection::Long);
        let has_long_book = asymm_dir == Some(TrendDirection::Long);
        let has_long_vel = vel_dir == Some(TrendDirection::Long);
        let has_long_liq = skew_dir == Some(TrendDirection::Long);

        let has_short_cd = cd_dir == Some(TrendDirection::Short);
        let has_short_book = asymm_dir == Some(TrendDirection::Short);
        let has_short_vel = vel_dir == Some(TrendDirection::Short);
        let has_short_liq = skew_dir == Some(TrendDirection::Short);

        let has_long_confirm = has_long_vel || has_long_liq;
        let has_short_confirm = has_short_vel || has_short_liq;

        let has_cd = cd_dir.is_some();
        let cd_flat = cd_dir.is_none();
        let book_balanced = asymm_dir.is_none();

        let mut price_trend_ok_long = false;
        let mut price_trend_ok_short = false;
        let mut diff_bps = 0.0;

        if let (Some(&(_, oldest_price)), Some(&(_, current_price))) = (self.price_history.front(), self.price_history.back()) {
            diff_bps = ((current_price - oldest_price) / oldest_price) * 10000.0;
            if diff_bps >= self.config.min_price_trend_bps {
                price_trend_ok_long = true;
            } else if diff_bps <= -self.config.min_price_trend_bps {
                price_trend_ok_short = true;
            }
        }

        if !self.is_warmed_up() {
            let remaining = self.warmup_duration_secs
                - (chrono::Utc::now() - self.warmup_start_time.unwrap_or(chrono::Utc::now()))
                    .num_seconds();
            log::debug!("Warming up... {}s remaining", remaining.max(0));
            if cd_flat && book_balanced {
                return Some(TrendState::Neutral);
            }
            return None;
        }

        if has_long_cd && has_long_book && has_long_confirm && price_trend_ok_long {
            log::debug!(
                "State: TrendingLong - cd={:?} book={:?} vel={:?} liq={:?} price_trend_bps={:.2}",
                cd_dir,
                asymm_dir,
                vel_dir,
                skew_dir,
                diff_bps
            );
            return Some(TrendState::TrendingLong);
        }
        if has_short_cd && has_short_book && has_short_confirm && price_trend_ok_short {
            log::debug!(
                "State: TrendingShort - cd={:?} book={:?} vel={:?} liq={:?} price_trend_bps={:.2}",
                cd_dir,
                asymm_dir,
                vel_dir,
                skew_dir,
                diff_bps
            );
            return Some(TrendState::TrendingShort);
        }

        if !has_cd && asymm_dir.is_some() && (has_long_confirm || has_short_confirm) {
            if has_long_book && has_long_confirm && price_trend_ok_long {
                log::debug!(
                    "State: TrendingLong (CD fallback) - book={:?} vel={:?} price_trend_bps={:.2}",
                    asymm_dir,
                    vel_dir,
                    diff_bps
                );
                return Some(TrendState::TrendingLong);
            }
            if has_short_book && has_short_confirm && price_trend_ok_short {
                log::debug!(
                    "State: TrendingShort (CD fallback) - book={:?} vel={:?} price_trend_bps={:.2}",
                    asymm_dir,
                    vel_dir,
                    diff_bps
                );
                return Some(TrendState::TrendingShort);
            }
        }

        if cd_flat && book_balanced {
            return Some(TrendState::Neutral);
        }

        None
    }

    fn get_composite_signal(&self) -> CompositeSignal {
        CompositeSignal {
            timestamp: chrono::Utc::now(),
            cd: self.last_cd.clone(),
            book_asymmetry: self.last_asymmetry.clone(),
            taker_velocity: self.last_velocity.clone(),
            liquidation_skew: self.last_skew.clone(),
        }
    }

    pub fn get_state(&self) -> TrendState {
        self.current_state
    }

    pub fn get_signal_summary(&self) -> String {
        let cd = self
            .last_cd
            .as_ref()
            .map(|c| format!("CD(slope={:.3}, dir={:?})", c.slope, c.direction))
            .unwrap_or_else(|| "CD(none)".to_string());
        let book = self
            .last_asymmetry
            .as_ref()
            .map(|b| format!("Book(ratio={:.2}, dir={:?})", b.ratio, b.direction))
            .unwrap_or_else(|| "Book(none)".to_string());
        let vel = self
            .last_velocity
            .as_ref()
            .map(|v| format!("Vel(count={}, dir={:?})", v.burst_count, v.direction))
            .unwrap_or_else(|| "Vel(none)".to_string());
        let liq = self
            .last_skew
            .as_ref()
            .map(|l| format!("Liq(ratio={:.2}, dir={:?})", l.ratio, l.direction))
            .unwrap_or_else(|| "Liq(none)".to_string());
        format!("{} | {} | {} | {}", cd, book, vel, liq)
    }
}
