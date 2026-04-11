use futures_util::{SinkExt, StreamExt};
use serde::Deserialize;
use tokio::sync::broadcast;
use tokio::time::{interval, Duration};
use tokio_tungstenite::{connect_async, tungstenite::Message};

use crate::config::Config;
use crate::signals::{BookSnapshot, LiquidationEvent, TradeEvent};

pub struct WebSocketManager {
    config: Config,
    trade_tx: broadcast::Sender<TradeEvent>,
    book_tx: broadcast::Sender<BookSnapshot>,
    liquidation_tx: broadcast::Sender<LiquidationEvent>,
}

#[derive(Debug, Deserialize)]
struct BybitTradeMessage {
    topic: String,
    #[serde(rename = "type")]
    msg_type: String,
    #[serde(rename = "ts")]
    timestamp: i64,
    #[serde(rename = "data")]
    trades: Vec<BybitTrade>,
}

#[derive(Debug, Deserialize)]
struct BybitTrade {
    #[serde(rename = "T")]
    timestamp: i64,
    #[serde(rename = "s")]
    symbol: String,
    #[serde(rename = "S")]
    side: String,
    #[serde(rename = "v")]
    size: String,
    #[serde(rename = "p")]
    price: String,
    #[serde(rename = "i", default)]
    trade_id: String,
}

#[derive(Debug, Deserialize)]
struct BybitBookMessage {
    topic: String,
    #[serde(rename = "type")]
    msg_type: String,
    #[serde(rename = "ts")]
    timestamp: i64,
    #[serde(rename = "data")]
    data: BybitBookData,
}

#[derive(Debug, Deserialize)]
struct BybitBookData {
    #[serde(rename = "s")]
    symbol: String,
    #[serde(rename = "b")]
    bids: Vec<[String; 2]>,
    #[serde(rename = "a")]
    asks: Vec<[String; 2]>,
    #[serde(rename = "u")]
    update_id: i64,
    #[serde(rename = "seq")]
    seq: i64,
}

#[derive(Debug, Deserialize)]
struct BybitLiquidationMessage {
    topic: String,
    #[serde(rename = "type")]
    msg_type: String,
    #[serde(rename = "ts")]
    timestamp: i64,
    #[serde(rename = "data")]
    liquidations: Vec<BybitLiquidation>,
}

#[derive(Debug, Deserialize)]
struct BybitLiquidation {
    #[serde(rename = "T")]
    timestamp: i64,
    #[serde(rename = "s")]
    symbol: String,
    #[serde(rename = "S")]
    side: String,
    #[serde(rename = "v")]
    size: String,
    #[serde(rename = "p")]
    price: String,
}

impl WebSocketManager {
    pub fn new(
        config: Config,
        trade_tx: broadcast::Sender<TradeEvent>,
        book_tx: broadcast::Sender<BookSnapshot>,
        liquidation_tx: broadcast::Sender<LiquidationEvent>,
    ) -> Self {
        Self {
            config,
            trade_tx,
            book_tx,
            liquidation_tx,
        }
    }

    pub async fn run(&self) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        let mut retry_delay = 1u64;

        loop {
            let url = format!(
                "{}?category=linear&symbol={}",
                self.config.ws_endpoint,
                self.config.symbol
            );

            match connect_async(&url).await {
                Ok((ws_stream, _)) => {
                    log::info!("Connected to Bybit WebSocket: {}", url);
                    retry_delay = 1;

                    let (mut write, mut read) = ws_stream.split();
                    
                    let subscribe_msg = serde_json::json!({
                        "op": "subscribe",
                        "args": [
                            format!("publicTrade.{}", self.config.symbol),
                            format!("orderbook.50.{}", self.config.symbol),
                            format!("allLiquidation.{}", self.config.symbol)
                        ]
                    });
                    log::info!("Subscribing to: {:?}", subscribe_msg);
                    write.send(Message::Text(subscribe_msg.to_string())).await?;
                    
                    let mut ping_interval = interval(Duration::from_secs(20));
                    
                    loop {
                        tokio::select! {
                            _ = ping_interval.tick() => {
                                if let Err(e) = write.send(Message::Ping(vec![])).await {
                                    log::error!("Ping failed: {}, reconnecting...", e);
                                    break;
                                }
                            }
                            msg = read.next() => {
                                match msg {
                                    None => {
                                        log::warn!("Stream ended");
                                        break;
                                    }
                                    Some(Err(e)) => {
                                        log::error!("WebSocket error: {}", e);
                                        break;
                                    }
                                    Some(Ok(Message::Text(text))) => {
                                        if let Err(e) = self.handle_message(&text).await {
                                            log::error!("Error handling message: {}", e);
                                        }
                                    }
                                    Some(Ok(Message::Pong(_))) => {}
                                    Some(Ok(Message::Ping(_))) => {}
                                    Some(Ok(Message::Close(frame))) => {
                                        log::warn!("Server closed connection");
                                        break;
                                    }
                                    _ => {}
                                }
                            }
                        }
                    }
                }
                Err(e) => {
                    log::error!("Connection failed: {}, retrying in {}s", e, retry_delay);
                }
            }

            tokio::time::sleep(tokio::time::Duration::from_secs(retry_delay)).await;
            retry_delay = (retry_delay * 2).min(60);
        }
    }

    async fn handle_message(&self, text: &str) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        if text.contains("\"topic\":\"publicTrade") {
            match serde_json::from_str::<BybitTradeMessage>(text) {
                Ok(msg) => {
                    for trade in msg.trades {
                        let event = TradeEvent {
                            timestamp: chrono::DateTime::from_timestamp_millis(trade.timestamp)
                                .unwrap_or_else(|| chrono::Utc::now()),
                            side: crate::signals::Side::from_str(&trade.side).unwrap_or(crate::signals::Side::Buy),
                            size: trade.size.parse().unwrap_or(0.0),
                            price: trade.price.parse().unwrap_or(0.0),
                            trade_id: trade.trade_id.to_string(),
                        };
                        let _ = self.trade_tx.send(event);
                    }
                }
                Err(e) => {
                    log::error!("Failed to parse publicTrade: {}", e);
                }
            }
        } else if text.contains("orderbook") {
            let msg: BybitBookMessage = serde_json::from_str(text)?;
            let snapshot = BookSnapshot {
                timestamp: chrono::DateTime::from_timestamp_millis(msg.timestamp)
                    .unwrap_or_else(|| chrono::Utc::now()),
                bids: msg.data.bids.iter().map(|b| crate::signals::BookLevel {
                    price: b[0].parse().unwrap_or(0.0),
                    size: b[1].parse().unwrap_or(0.0),
                }).collect(),
                asks: msg.data.asks.iter().map(|a| crate::signals::BookLevel {
                    price: a[0].parse().unwrap_or(0.0),
                    size: a[1].parse().unwrap_or(0.0),
                }).collect(),
            };
            let _ = self.book_tx.send(snapshot);
        } else if text.contains("allLiquidation") {
            let msg: BybitLiquidationMessage = serde_json::from_str(text)?;
            for liq in msg.liquidations {
                let event = LiquidationEvent {
                    timestamp: chrono::DateTime::from_timestamp_millis(liq.timestamp)
                        .unwrap_or_else(|| chrono::Utc::now()),
                    side: crate::signals::Side::from_str(&liq.side).unwrap_or(crate::signals::Side::Sell),
                    size: liq.size.parse().unwrap_or(0.0),
                    price: liq.price.parse().unwrap_or(0.0),
                    symbol: liq.symbol,
                };
                let _ = self.liquidation_tx.send(event);
            }
        }
        Ok(())
    }
}