use std::io::Write;
use tokio::sync::broadcast;
use tokio::signal;

mod config;
mod signals;
mod websocket;
mod trade_processor;
mod book_processor;
mod liquidation;
mod taker_velocity;
mod state_machine;
mod entry;
mod exit;
mod demo_trading;

use config::Config;
use signals::{TrendState, TradeEvent, BookSnapshot, ExitSignal, TrendDirection, PriceTick};
use websocket::WebSocketManager;

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    env_logger::Builder::from_env(env_logger::Env::default().default_filter_or("info")).init();
    log::info!("Starting Tide & Wave trading bot for TACUSDT");
    log::info!("Press Ctrl+C to exit gracefully");

    let config = Config::default();

    let (trade_tx, trade_rx) = broadcast::channel::<TradeEvent>(10000);
    let trade_tx_ws = trade_tx.clone();
    let trade_rx_cd = trade_rx;
    let trade_rx_vel = trade_tx.subscribe();
    let trade_rx_entry = trade_rx_cd.resubscribe();
    
    let (book_tx, book_rx) = broadcast::channel::<BookSnapshot>(1000);
    let book_tx_ws = book_tx.clone();
    let book_rx_scanner = book_rx.resubscribe();
    let book_rx_entry = book_rx;
    
    let (liquidation_tx, liquidation_rx) = broadcast::channel(1000);

    let (cd_tx, cd_rx) = broadcast::channel(1000);
    let cd_rx_sm = cd_rx.resubscribe();
    
    let (asymmetry_tx, asymmetry_rx) = broadcast::channel(1000);
    let asymmetry_rx_sm = asymmetry_rx.resubscribe();
    
    let (price_tick_tx, price_tick_rx) = broadcast::channel::<PriceTick>(2000);
    
    let (velocity_tx, velocity_rx) = broadcast::channel(1000);
    let velocity_rx_sm = velocity_rx.resubscribe();
    
    let (skew_tx, skew_rx) = broadcast::channel(1000);
    let skew_rx_sm = skew_rx.resubscribe();

    let (state_tx, state_rx) = broadcast::channel(1000);
    let state_rx_main = state_rx.resubscribe();
    let state_rx_exit = state_rx.resubscribe();
    let state_rx_entry = state_rx.resubscribe();
    let (signal_summary_tx, mut signal_summary_rx) = broadcast::channel::<String>(1000);
    
    let (entry_tx, entry_rx) = broadcast::channel(100);
    let entry_rx_entry = entry_rx.resubscribe();
    let entry_rx_em = entry_rx.resubscribe();
    
    let (exit_tx, exit_rx) = broadcast::channel::<ExitSignal>(100);
    let exit_rx_main = exit_rx.resubscribe();

    let (position_tx, position_rx) = broadcast::channel::<Option<TrendDirection>>(10);
    let position_rx_entry = position_rx.resubscribe();

    let config_ws = config.clone();
    tokio::spawn(async move {
        let ws = WebSocketManager::new(config_ws, trade_tx_ws, book_tx_ws, liquidation_tx);
        if let Err(e) = ws.run().await {
            log::error!("WebSocket error: {}", e);
        }
    });

    let config_tp = config.clone();
    tokio::spawn(async move {
        let mut trade_processor = trade_processor::TradeStreamProcessor::new(
            config_tp,
            trade_rx_cd,
            cd_tx,
        );
        trade_processor.run().await;
    });

    let config_bs = config.clone();
    tokio::spawn(async move {
        let mut book_scanner = book_processor::BookAsymmetryScanner::new(
            config_bs,
            book_rx_scanner,
            asymmetry_tx,
            price_tick_tx,
        );
        book_scanner.run().await;
    });

    let config_lp = config.clone();
    tokio::spawn(async move {
        let mut liq_processor = liquidation::LiquidationProcessor::new(
            config_lp,
            liquidation_rx,
            skew_tx,
        );
        liq_processor.run().await;
    });

    let config_vc = config.clone();
    tokio::spawn(async move {
        let mut velocity_cluster = taker_velocity::TakerVelocityCluster::new(
            config_vc,
            trade_rx_vel,
            velocity_tx,
        );
        velocity_cluster.run().await;
    });

    let config_sm = config.clone();
    let signal_summary_tx_sm = signal_summary_tx.clone();
    tokio::spawn(async move {
        let mut state_machine = state_machine::TrendStateMachine::new(
            config_sm,
            cd_rx_sm,
            asymmetry_rx_sm,
            velocity_rx_sm,
            skew_rx_sm,
            state_tx,
            signal_summary_tx_sm,
        );
        state_machine.run().await;
    });

    let mut current_state = TrendState::Neutral;
    let config_ed = config.clone();
    let entry_tx_for_detector = entry_tx.clone();
    tokio::spawn(async move {
        let mut entry_detector = entry::EntryDetector::new(
            config_ed,
            current_state,
            book_rx_entry,
            trade_rx_entry,
            state_rx_entry,
            position_rx_entry,
            entry_tx_for_detector,
        );
        entry_detector.run().await;
    });

    let exit_tx_em = exit_tx.clone();
    tokio::spawn(async move {
        let mut exit_manager = exit::ExitManager::new(state_rx_exit, entry_rx_em, exit_tx_em);
        exit_manager.run().await;
    });

    if let (Some(api_key), Some(secret_key)) = (config.demo_api_key.clone(), config.demo_secret_key.clone()) {
        let config_dt = config.clone();
        let entry_rx_dt = entry_tx.subscribe();
        let exit_tx_dt = exit_tx.clone();
        let state_rx_dt = state_rx_main.resubscribe();
        let price_tick_rx_dt = price_tick_rx;
        tokio::spawn(async move {
            let client = demo_trading::create_demo_client(&api_key, &secret_key, config_dt.stop_loss_pct);
            demo_trading::DemoTradingExecutor::new(config_dt, client, entry_rx_dt, exit_tx_dt, state_rx_dt, position_tx, price_tick_rx_dt).run().await;
        });
    } else {
        log::warn!("Demo API keys not configured - running in paper-only mode");
    }

    let mut current_state = TrendState::Neutral;
    let mut state_rx = state_rx_main;
    let mut exit_rx = exit_rx_main;
    let mut shutdown_flag = false;
    let mut last_summary = "waiting for signals...".to_string();
    let mut session_pnl: f64 = 0.0;
    let mut session_trades: i32 = 0;
    let mut session_wins: i32 = 0;
    let start_time = std::time::SystemTime::now();

    loop {
        tokio::select! {
            _ = signal::ctrl_c() => {
                if !shutdown_flag {
                    shutdown_flag = true;
                    log::info!("Shutdown signal received, closing gracefully...");
                }
                break;
            }
            Ok(transition) = state_rx.recv() => {
                log::info!("State transition: {:?} -> {:?}", transition.from_state, transition.to_state);
                current_state = transition.to_state;
            }
            Ok(exit_signal) = exit_rx.recv() => {
                session_pnl += exit_signal.pnl;
                session_trades += 1;
                if exit_signal.pnl > 0.0 {
                    session_wins += 1;
                }
                log::info!("EXIT: pnl: {:.2}, reason: {:?}", exit_signal.pnl, exit_signal.reason);
            }
            Ok(summary) = signal_summary_rx.recv() => {
                last_summary = summary;
                log::info!("Heartbeat - state: {:?} | {}", current_state, last_summary);
            }
        }
    }

    let duration = std::time::SystemTime::now().duration_since(start_time).unwrap_or_default();
    let hours = duration.as_secs() / 3600;
    let minutes = (duration.as_secs() % 3600) / 60;
    let total_minutes = duration.as_secs() / 60;

    let win_rate = if session_trades > 0 { (session_wins as f64 / session_trades as f64) * 100.0 } else { 0.0 };

    log::info!("============================================================");
    log::info!("              SESSION REPORT");
    log::info!("============================================================");
    log::info!("Duration: {}h {}m", hours, minutes);
    log::info!("Total Trades: {}", session_trades);
    log::info!("Win Rate: {:.1}%", win_rate);
    log::info!("Total PnL: ${:.2}", session_pnl);
    log::info!("============================================================");

    let timestamp = chrono::Utc::now().format("%Y-%m-%d %H:%M:%S").to_string();
    let report_line = format!("{},{},{},{},{},{:.1}%,{:.2}\n",
        timestamp, total_minutes, session_trades, session_wins, session_trades - session_wins, win_rate, session_pnl);

    let report_path = std::path::Path::new("session_reports.csv");
    let write_header = !report_path.exists();
    if let Ok(mut file) = std::fs::OpenOptions::new()
        .create(true)
        .append(true)
        .open(report_path)
    {
        if write_header {
            let _ = file.write_all(b"timestamp,minutes,trades,wins,losses,win_rate,pnl\n");
        }
        let _ = file.write_all(report_line.as_bytes());
        log::info!("Session report saved to session_reports.csv");
    }

    log::info!("Shutdown complete");
    Ok(())
}