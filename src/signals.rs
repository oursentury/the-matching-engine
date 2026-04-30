use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum Side {
    Buy,
    Sell,
}

impl Side {
    pub fn from_str(s: &str) -> Option<Self> {
        match s {
            "Buy" => Some(Side::Buy),
            "Sell" => Some(Side::Sell),
            _ => None,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum TrendState {
    TrendingLong,
    TrendingShort,
    Neutral,
}

impl Default for TrendState {
    fn default() -> Self {
        TrendState::Neutral
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TradeEvent {
    pub timestamp: DateTime<Utc>,
    pub side: Side,
    pub size: f64,
    pub price: f64,
    pub trade_id: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct BookLevel {
    pub price: f64,
    pub size: f64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct BookSnapshot {
    pub timestamp: DateTime<Utc>,
    pub bids: Vec<BookLevel>,
    pub asks: Vec<BookLevel>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct LiquidationEvent {
    pub timestamp: DateTime<Utc>,
    pub side: Side,
    pub size: f64,
    pub price: f64,
    pub symbol: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CumulativeDeltaSignal {
    pub timestamp: DateTime<Utc>,
    pub delta: f64,
    pub slope: f64,
    pub direction: Option<TrendDirection>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum TrendDirection {
    Long,
    Short,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct BookAsymmetrySignal {
    pub timestamp: DateTime<Utc>,
    pub bid_depth: f64,
    pub ask_depth: f64,
    pub ratio: f64,
    pub direction: Option<TrendDirection>,
    pub mid_price: Option<f64>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TakerVelocitySignal {
    pub timestamp: DateTime<Utc>,
    pub velocity: f64,
    pub burst_count: usize,
    pub direction: Option<TrendDirection>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct LiquidationSkewSignal {
    pub timestamp: DateTime<Utc>,
    pub long_liquidation_volume: f64,
    pub short_liquidation_volume: f64,
    pub ratio: f64,
    pub direction: Option<TrendDirection>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CompositeSignal {
    pub timestamp: DateTime<Utc>,
    pub cd: Option<CumulativeDeltaSignal>,
    pub book_asymmetry: Option<BookAsymmetrySignal>,
    pub taker_velocity: Option<TakerVelocitySignal>,
    pub liquidation_skew: Option<LiquidationSkewSignal>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct StateTransition {
    pub timestamp: DateTime<Utc>,
    pub from_state: TrendState,
    pub to_state: TrendState,
    pub signals: CompositeSignal,
    pub current_price: Option<f64>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct EntrySignal {
    pub timestamp: DateTime<Utc>,
    pub direction: TrendDirection,
    pub confidence: f64,
    pub entry_price: f64,
    pub signals: CompositeSignal,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ExitSignal {
    pub timestamp: DateTime<Utc>,
    pub exit_price: f64,
    pub pnl: f64,
    pub reason: ExitReason,
    pub duration_secs: i64,
}

/// Lightweight price tick broadcast from the book processor so the trailing stop
/// can react to every mid-price update without waiting for a state transition.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PriceTick {
    pub timestamp: DateTime<Utc>,
    pub price: f64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum ExitReason {
    TrendReversal,  // Exit on opposite trend signal
    HardStop,       // Exchange-level stop loss hit
    TakeProfit,     // Fixed take-profit target hit
}
