use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Config {
    pub symbol: String,
    pub ws_endpoint: String,
    pub cd_window_secs: u64,
    pub velocity_window_secs: u64,
    pub liquidation_window_secs: u64,
    pub cd_slope_threshold: f64,
    pub asymmetry_threshold: f64,
    pub velocity_burst_threshold: f64,
    pub velocity_cluster_count: usize,
    pub liquidation_ratio_threshold: f64,
    pub tick_size: f64,
    pub tick_value_usd: f64,
    pub risk_percentage: f64,
    pub hard_stop_ticks: i64,
    pub stop_loss_pct: f64,
    pub initial_balance: f64,
    pub demo_api_key: Option<String>,
    pub demo_secret_key: Option<String>,
    pub maker_fee: f64,
    pub taker_fee: f64,
    pub min_order_qty: f64,
    pub qty_step: f64,
    pub use_pullback_exhaustion: bool,
    pub price_trend_window_secs: u64,
    pub min_price_trend_bps: f64,
    pub take_profit_pct: f64,
    /// Minimum seconds a trend state must hold before entry is allowed
    pub min_state_stability_secs: i64,
    /// Minimum seconds between any two entries (global cooldown)
    pub min_entry_cooldown_secs: i64,
    /// Minimum seconds before re-entering the same direction after exit
    pub min_reentry_cooldown_secs: i64,
}

impl Default for Config {
    fn default() -> Self {
        Self {
            symbol: "TACUSDT".to_string(),
            ws_endpoint: "wss://stream.bybit.com/v5/public/linear".to_string(),
            cd_window_secs: 900,
            velocity_window_secs: 900,
            liquidation_window_secs: 80,
            cd_slope_threshold: 500.0,
            asymmetry_threshold: 2.0,
            velocity_burst_threshold: 5.0,
            velocity_cluster_count: 3,
            liquidation_ratio_threshold: 5.0,
            tick_size: 0.000001,
            tick_value_usd: 0.000001,
            risk_percentage: 0.03,
            hard_stop_ticks: 50,
            stop_loss_pct: 0.005,
            initial_balance: 10000.0,
            demo_api_key: Some("xT114docPHM09sqwCT".to_string()),
            demo_secret_key: Some("SYqjmtPVXMiIvliNmnd7WJmhfkGBFLz93rGE".to_string()),
            maker_fee: 0.0001,
            taker_fee: 0.0006,
            min_order_qty: 1.0,
            qty_step: 1.0,
            use_pullback_exhaustion: false,
            price_trend_window_secs: 300,
            min_price_trend_bps: 5.0,
            // take_profit_pct = stop_loss_pct * 2.5  →  1:2.5 R:R
            take_profit_pct: 0.005 * 2.5,
            // Entry restrictions to prevent overtrading
            min_state_stability_secs: 15,      // State must hold 15s before entry
            min_entry_cooldown_secs: 30,       // 30s minimum between any entries
            min_reentry_cooldown_secs: 60,     // 60s before re-entering same direction
        }
    }
}
