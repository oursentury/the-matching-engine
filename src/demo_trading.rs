use chrono::Utc;
use serde::{Deserialize, Serialize};
use std::fs::OpenOptions;
use std::io::Write;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::{broadcast, Mutex};

use crate::signals::{TrendDirection, EntrySignal, PriceTick};

#[derive(Debug, Deserialize)]
struct WalletBalanceResponse {
    #[serde(rename = "retCode")]
    ret_code: i32,
    #[serde(rename = "retMsg")]
    ret_msg: String,
    result: Option<WalletBalanceResult>,
}

#[derive(Debug, Deserialize)]
struct WalletBalanceResult {
    list: Vec<WalletAccountInfo>,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct WalletAccountInfo {
    account_type: String,
    total_equity: String,
    total_wallet_balance: String,
    total_available_balance: String,
    total_margin_balance: String,
    total_initial_margin: String,
    total_maintenance_margin: String,
    coin: Option<Vec<CoinBalance>>,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct CoinBalance {
    coin: String,
    equity: String,
    wallet_balance: String,
    available_to_withdraw: String,
    locked: String,
    usd_value: String,
}

#[derive(Debug, Clone)]
pub struct Balance {
    pub total_equity: f64,
    pub total_wallet_balance: f64,
    pub total_available_balance: f64,
    pub usdt_balance: f64,
}

#[derive(Debug, Deserialize)]
struct FeeRateResponse {
    #[serde(rename = "retCode")]
    ret_code: i32,
    #[serde(rename = "retMsg")]
    ret_msg: String,
    result: Option<FeeRateResult>,
}

#[derive(Debug, Deserialize)]
struct FeeRateResult {
    list: Vec<FeeRateInfo>,
}

#[derive(Debug, Deserialize)]
struct FeeRateInfo {
    symbol: String,
    #[serde(rename = "takerFeeRate")]
    taker_fee_rate: String,
    #[serde(rename = "makerFeeRate")]
    maker_fee_rate: String,
}

#[derive(Debug, Clone)]
pub struct FeeRates {
    pub taker_fee: f64,
    pub maker_fee: f64,
}

#[derive(Debug, Clone)]
pub struct LivePosition {
    pub order_id: String,
    pub side: String,
    pub size: f64,
    pub entry_price: f64,
    pub current_price: f64,
    pub unrealized_pnl: f64,
    pub open_time: i64,
}

pub struct DemoTradingClient {
    pub api_key: String,
    pub secret_key: String,
    pub base_url: String,
    pub http_client: reqwest::Client,
    fee_rates: Arc<Mutex<FeeRates>>,
    live_position: Arc<Mutex<Option<LivePosition>>>,
    sl_pct: f64,
}

#[derive(Debug, Serialize)]
struct BybitRequest {
    category: String,
    symbol: String,
    side: String,
    #[serde(rename = "orderType")]
    order_type: String,
    qty: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    price: Option<String>,
    #[serde(rename = "timeInForce", skip_serializing_if = "Option::is_none")]
    time_in_force: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    #[serde(rename = "orderLinkId")]
    order_link_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    #[serde(rename = "stopLoss")]
    stop_loss: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    #[serde(rename = "triggerDirection")]
    trigger_direction: Option<i32>,
}

#[derive(Debug, Deserialize)]
struct BybitResponse<T> {
    #[serde(rename = "retCode")]
    ret_code: i32,
    #[serde(rename = "retMsg")]
    ret_msg: String,
    result: Option<T>,
}

#[derive(Debug, Deserialize)]
struct OrderResult {
    #[serde(rename = "orderId")]
    order_id: String,
}

#[derive(Debug, Clone, Serialize)]
pub struct OrderRequest {
    pub symbol: String,
    pub side: String,
    pub order_type: String,
    pub quantity: f64,
    pub price: Option<f64>,
}

#[derive(Debug, Clone, Serialize)]
pub struct OrderResponse {
    pub order_id: String,
    pub status: String,
    pub symbol: String,
    pub side: String,
    pub price: f64,
    pub quantity: f64,
    pub timestamp: i64,
}

impl DemoTradingClient {
    pub fn new(api_key: String, secret_key: String, sl_pct: f64) -> Self {
        Self {
            api_key,
            secret_key,
            base_url: "https://api-demo.bybit.com".to_string(),
            http_client: reqwest::Client::builder()
                .timeout(std::time::Duration::from_secs(30))
                .build()
                .unwrap_or_default(),
            fee_rates: Arc::new(Mutex::new(FeeRates {
                taker_fee: 0.0006,
                maker_fee: 0.0001,
            })),
            live_position: Arc::new(Mutex::new(None)),
            sl_pct,
        }
    }

    pub fn generate_signature(&self, timestamp: &str, _method: &str, path: &str, query: &str, body: &str) -> String {
        use hmac::{Hmac, Mac};
        type HmacSha256 = Hmac<sha2::Sha256>;

        let recv_window = "5000";
        let message = if body.is_empty() {
            format!("{}{}{}{}", timestamp, self.api_key, recv_window, query)
        } else {
            format!("{}{}{}{}", timestamp, self.api_key, recv_window, body)
        };
        
        let mut mac = HmacSha256::new_from_slice(self.secret_key.as_bytes())
            .expect("HMAC can take key of any size");
        mac.update(message.as_bytes());
        
        let result = mac.finalize();
        hex::encode(result.into_bytes())
    }

    pub async fn fetch_fee_rates(&self, symbol: &str) -> Result<FeeRates, String> {
        let timestamp = Utc::now().timestamp_millis().to_string();
        let method = "GET";
        let path = "/v5/account/fee-rate";
        let query_string = format!("category=linear&symbol={}", symbol);
        
        let signature = self.generate_signature(&timestamp, method, path, &query_string, "");
        
        let response = self.http_client
            .get(format!("{}{}?{}", self.base_url, path, query_string))
            .header("X-BAPI-API-KEY", &self.api_key)
            .header("X-BAPI-SIGN", &signature)
            .header("X-BAPI-SIGN-TYPE", "2")
            .header("X-BAPI-TIMESTAMP", &timestamp)
            .header("Content-Type", "application/json")
            .send()
            .await
            .map_err(|e| format!("Request failed: {}", e))?;
        
        let body = response.text().await.map_err(|e| format!("Failed to read response: {}", e))?;
        
        log::debug!("Fee rate response: {}", body);
        
        match serde_json::from_str::<serde_json::Value>(&body) {
            Ok(json) => {
                if let Some(ret_code) = json.get("retCode").and_then(|v| v.as_i64()) {
                    if ret_code == 0 {
                        if let Some(result) = json.get("result") {
                            if let Some(list) = result.get("list").and_then(|v| v.as_array()) {
                                if let Some(fee_info) = list.first() {
                                    let taker_fee = fee_info.get("takerFeeRate")
                                        .and_then(|v| v.as_str())
                                        .and_then(|s| s.parse().ok())
                                        .unwrap_or(0.0006);
                                    let maker_fee = fee_info.get("makerFeeRate")
                                        .and_then(|v| v.as_str())
                                        .and_then(|s| s.parse().ok())
                                        .unwrap_or(0.0001);
                                    let fees = FeeRates { taker_fee, maker_fee };
                                    let mut stored = self.fee_rates.lock().await;
                                    *stored = fees.clone();
                                    return Ok(fees);
                                }
                            }
                        }
                    }
                }
            }
            Err(e) => {
                log::warn!("Failed to parse fee rate JSON: {}", e);
            }
        }
        
        log::warn!("Using default fee rates (demo account may have different API response format)");
        Ok(FeeRates { taker_fee: 0.0006, maker_fee: 0.0001 })
    }

    pub async fn set_live_position(&self, position: Option<LivePosition>) {
        let mut pos = self.live_position.lock().await;
        *pos = position;
    }

    pub async fn get_live_position(&self) -> Option<LivePosition> {
        let pos = self.live_position.lock().await;
        pos.clone()
    }
    
    pub fn get_live_position_sync(&self) -> Option<LivePosition> {
        self.live_position.try_lock().ok().and_then(|pos| pos.clone())
    }

    pub async fn place_order(&self, order: OrderRequest, sl_entry_price: Option<f64>) -> Result<OrderResponse, String> {
        let timestamp = Utc::now().timestamp_millis().to_string();
        let method = "POST";
        let path = "/v5/order/create";
        
        let (stop_loss_price, trigger_dir) = if let Some(entry_price) = sl_entry_price {
            let sl_price = if order.side == "Buy" {
                entry_price * (1.0 - self.sl_pct)
            } else {
                entry_price * (1.0 + self.sl_pct)
            };
            let trigger_dir = if order.side == "Buy" { 2 } else { 1 };
            (Some(sl_price), Some(trigger_dir))
        } else {
            (None, None)
        };
        
        log::info!("Placing order with SL: entry={:?}, stop_loss={:?}", sl_entry_price, stop_loss_price);
        
        let request_body = BybitRequest {
            category: "linear".to_string(),
            symbol: order.symbol.clone(),
            side: order.side.clone(),
            order_type: order.order_type.clone(),
            qty: order.quantity.to_string(),
            price: order.price.map(|p| p.to_string()),
            time_in_force: if order.order_type == "Market" { None } else { Some("GTC".to_string()) },
            order_link_id: Some(format!("tide-{}-{}", Utc::now().timestamp_millis(), order.side.to_lowercase())),
            stop_loss: stop_loss_price.map(|p| p.to_string()),
            trigger_direction: trigger_dir,
        };
        
        let body_json = serde_json::to_string(&request_body)
            .map_err(|e| format!("Failed to serialize order: {}", e))?;
        
        let signature = self.generate_signature(&timestamp, method, path, "", &body_json);
        
        let response = self.http_client
            .post(format!("{}{}", self.base_url, path))
            .header("X-BAPI-API-KEY", &self.api_key)
            .header("X-BAPI-SIGN", &signature)
            .header("X-BAPI-SIGN-TYPE", "2")
            .header("X-BAPI-TIMESTAMP", &timestamp)
            .header("X-BAPI-RECV-WINDOW", "5000")
            .header("Content-Type", "application/json")
            .body(body_json.clone())
            .send()
            .await
            .map_err(|e| format!("Request failed: {}", e))?;
            
            let body = response.text().await.map_err(|e| format!("Failed to read response: {}", e))?;
            
            log::info!("Place order response: {}", body);
            
            let api_response: BybitResponse<OrderResult> = serde_json::from_str(&body)
            .map_err(|e| format!("Failed to parse response: {}", e))?;
        
        if api_response.ret_code != 0 {
            return Err(format!("API error {}: {}", api_response.ret_code, api_response.ret_msg));
        }
        
        let order_result = api_response.result
            .ok_or_else(|| "No order result in response".to_string())?;
        
        let entry_price = order.price.unwrap_or(0.0);
        let fees = self.fee_rates.lock().await;
        let fee_cost = order.quantity * entry_price * fees.taker_fee;
        
        self.set_live_position(Some(LivePosition {
            order_id: order_result.order_id.clone(),
            side: order.side.clone(),
            size: order.quantity,
            entry_price,
            current_price: entry_price,
            unrealized_pnl: -fee_cost,
            open_time: Utc::now().timestamp_millis(),
        })).await;
        
        Ok(OrderResponse {
            order_id: order_result.order_id,
            status: "Created".to_string(),
            symbol: order.symbol,
            side: order.side,
            price: entry_price,
            quantity: order.quantity,
            timestamp: Utc::now().timestamp_millis(),
        })
    }

    pub async fn close_position_market(&self, symbol: &str) -> Result<(f64, f64), String> {
        let position = self.get_live_position().await;
        
        if let Some(pos) = position {
            let side = if pos.side == "Buy" { "Sell" } else { "Buy" };
            
            let order = OrderRequest {
                symbol: symbol.to_string(),
                side: side.to_string(),
                order_type: "Market".to_string(),
                quantity: pos.size,
                price: None,
            };
            
            let timestamp = Utc::now().timestamp_millis().to_string();
            let method = "POST";
            let path = "/v5/order/create";
            
            let request_body = BybitRequest {
                category: "linear".to_string(),
                symbol: order.symbol.clone(),
                side: order.side.clone(),
                order_type: order.order_type.clone(),
                qty: order.quantity.to_string(),
                price: order.price.map(|p| p.to_string()),
                time_in_force: if order.order_type == "Market" { None } else { Some("GTC".to_string()) },
                order_link_id: Some(format!("tide-close-{}-{}", Utc::now().timestamp_millis(), order.side.to_lowercase())),
                stop_loss: None,
                trigger_direction: None,
            };
            
            let body_json = serde_json::to_string(&request_body)
                .map_err(|e| format!("Failed to serialize order: {}", e))?;
            
        let signature = self.generate_signature(&timestamp, method, path, "", &body_json);
            
        let response = self.http_client
            .post(format!("{}{}", self.base_url, path))
            .header("X-BAPI-API-KEY", &self.api_key)
            .header("X-BAPI-SIGN", &signature)
            .header("X-BAPI-SIGN-TYPE", "2")
            .header("X-BAPI-TIMESTAMP", &timestamp)
            .header("X-BAPI-RECV-WINDOW", "5000")
            .header("Content-Type", "application/json")
            .body(body_json)
            .send()
                .await
                .map_err(|e| format!("Request failed: {}", e))?;
            
            let body = response.text().await.map_err(|e| format!("Failed to read response: {}", e))?;
            
            log::info!("Close order response: {}", body);
            
            let api_response: BybitResponse<OrderResult> = serde_json::from_str(&body)
                .map_err(|e| format!("Failed to parse response: {}", e))?;
            
            if api_response.ret_code != 0 {
                return Err(format!("API error {}: {}", api_response.ret_code, api_response.ret_msg));
            }
            
            let exit_price = self.fetch_ticker_price(symbol).await.unwrap_or(pos.entry_price);
            
            let fees = self.fee_rates.lock().await;
            let exit_fee = pos.size * exit_price * fees.taker_fee;
            
            let pnl = if pos.side == "Buy" {
                (exit_price - pos.entry_price) * pos.size
            } else {
                (pos.entry_price - exit_price) * pos.size
            } - exit_fee;
            
            self.set_live_position(None).await;
            
            log::info!("CLOSED position: {} PnL: {:.2} (exit fee: {:.4})", pos.side, pnl, exit_fee);
            
            return Ok((pnl, exit_fee));
        }
        
        Err("No open position".to_string())
    }
    
    async fn fetch_ticker_price(&self, symbol: &str) -> Result<f64, String> {
        let path = "/v5/market/ticker";
        let query_string = format!("category=linear&symbol={}", symbol);
        let url = format!("{}{}?{}", self.base_url, path, query_string);
        
        log::info!("Fetching ticker from: {}", url);
        
        let response = self.http_client
            .get(&url)
            .header("Content-Type", "application/json")
            .timeout(std::time::Duration::from_secs(10))
            .send()
            .await
            .map_err(|e| format!("Request failed: {}", e))?;
        
        let status = response.status();
        let body = response.text().await.map_err(|e| format!("Failed to read response: {}", e))?;
        
        log::info!("Ticker response status: {}, body len: {}", status, body.len());
        
        if body.is_empty() {
            return Err("Empty response from ticker API".to_string());
        }
        
        log::debug!("Ticker response body: {}", body);
        
        match serde_json::from_str::<serde_json::Value>(&body) {
            Ok(json) => {
                if let Some(ret_code) = json.get("retCode").and_then(|v| v.as_i64()) {
                    if ret_code == 0 {
                        if let Some(result) = json.get("result") {
                            if let Some(list) = result.get("list").and_then(|v| v.as_array()) {
                                if let Some(ticker) = list.first() {
                                    let price = ticker.get("lastPrice")
                                        .and_then(|v| v.as_str())
                                        .and_then(|s| s.parse().ok())
                                        .unwrap_or(0.0);
                                    return Ok(price);
                                }
                            }
                        }
                    } else {
                        let msg = json.get("retMsg").and_then(|v| v.as_str()).unwrap_or("Unknown");
                        return Err(format!("Ticker API error {}: {}", ret_code, msg));
                    }
                }
            }
            Err(e) => log::warn!("Failed to parse ticker: {}", e),
        }
        
        Err("Failed to fetch ticker".to_string())
    }

    pub async fn cancel_order(&self, symbol: &str, order_id: &str) -> Result<(), String> {
        let timestamp = Utc::now().timestamp_millis().to_string();
        let method = "POST";
        let path = "/v5/order/cancel";
        
        #[derive(Serialize)]
        struct CancelRequest {
            category: String,
            symbol: String,
            #[serde(rename = "orderId")]
            order_id: String,
        }
        
        let request_body = CancelRequest {
            category: "linear".to_string(),
            symbol: symbol.to_string(),
            order_id: order_id.to_string(),
        };
        
        let body_json = serde_json::to_string(&request_body)
            .map_err(|e| format!("Failed to serialize cancel: {}", e))?;
        
        let signature = self.generate_signature(&timestamp, method, path, "", &body_json);
        
        let response = self.http_client
            .post(format!("{}{}", self.base_url, path))
            .header("X-BAPI-API-KEY", &self.api_key)
            .header("X-BAPI-SIGN", &signature)
            .header("X-BAPI-SIGN-TYPE", "2")
            .header("X-BAPI-TIMESTAMP", &timestamp)
            .header("X-BAPI-RECV-WINDOW", "5000")
            .header("Content-Type", "application/json")
            .body(body_json)
            .send()
            .await
            .map_err(|e| format!("Request failed: {}", e))?;
        
        let body = response.text().await.map_err(|e| format!("Failed to read response: {}", e))?;
        
        let api_response: BybitResponse<serde_json::Value> = serde_json::from_str(&body)
            .map_err(|e| format!("Failed to parse response: {}", e))?;
        
        if api_response.ret_code != 0 {
            return Err(format!("API error {}: {}", api_response.ret_code, api_response.ret_msg));
        }
        
        Ok(())
    }

    pub async fn get_balance(&self) -> Result<Balance, String> {
        let timestamp = Utc::now().timestamp_millis().to_string();
        let method = "GET";
        let path = "/v5/account/wallet-balance";
        let query_string = "accountType=UNIFIED";
        
        let signature = self.generate_signature(&timestamp, method, path, query_string, "");
        
        let response = self.http_client
            .get(format!("{}{}?{}", self.base_url, path, query_string))
            .header("X-BAPI-API-KEY", &self.api_key)
            .header("X-BAPI-SIGN", &signature)
            .header("X-BAPI-SIGN-TYPE", "2")
            .header("X-BAPI-TIMESTAMP", &timestamp)
            .header("X-BAPI-RECV-WINDOW", "5000")
            .header("Content-Type", "application/json")
            .send()
            .await
            .map_err(|e| format!("Request failed: {}", e))?;
        
        let status = response.status();
        let body = response.text().await.map_err(|e| format!("Failed to read response: {}", e))?;
        
        log::debug!("Balance response: {}", body);
        
        if !status.is_success() {
            return Err(format!("HTTP error {}: {}", status, body));
        }
        
        match serde_json::from_str::<serde_json::Value>(&body) {
            Ok(json) => {
                if let Some(ret_code) = json.get("retCode").and_then(|v| v.as_i64()) {
                    if ret_code == 0 {
                        if let Some(result) = json.get("result") {
                            if let Some(list) = result.get("list").and_then(|v| v.as_array()) {
                                if let Some(account) = list.first() {
                                    let total_equity = account.get("totalEquity")
                                        .and_then(|v| v.as_str())
                                        .and_then(|s| s.parse().ok())
                                        .unwrap_or(0.0);
                                    let total_wallet_balance = account.get("totalWalletBalance")
                                        .and_then(|v| v.as_str())
                                        .and_then(|s| s.parse().ok())
                                        .unwrap_or(0.0);
                                    let total_available_balance = account.get("totalAvailableBalance")
                                        .and_then(|v| v.as_str())
                                        .and_then(|s| s.parse().ok())
                                        .unwrap_or(0.0);
                                    let usdt_balance = account.get("coin")
                                        .and_then(|v| v.as_array())
                                        .and_then(|coins| coins.iter().find(|c| c.get("coin").and_then(|v| v.as_str()) == Some("USDT")))
                                        .and_then(|c| c.get("walletBalance"))
                                        .and_then(|v| v.as_str())
                                        .and_then(|s| s.parse().ok())
                                        .unwrap_or(0.0);
                                    
                                    return Ok(Balance {
                                        total_equity,
                                        total_wallet_balance,
                                        total_available_balance,
                                        usdt_balance,
                                    });
                                }
                            }
                        }
                    } else if ret_code == 110001 {
                        return self.get_balance_contract().await;
                    } else {
                        let msg = json.get("retMsg").and_then(|v| v.as_str()).unwrap_or("Unknown error");
                        return Err(format!("API error {}: {}", ret_code, msg));
                    }
                }
            }
            Err(e) => {
                return Err(format!("Failed to parse response: {}", e));
            }
        }
        
        self.get_balance_contract().await
    }

    async fn get_balance_contract(&self) -> Result<Balance, String> {
        let timestamp = Utc::now().timestamp_millis().to_string();
        let method = "GET";
        let path = "/v5/account/wallet-balance";
        let query_string = "accountType=CONTRACT";
        
        let signature = self.generate_signature(&timestamp, method, path, query_string, "");
        
        let response = self.http_client
            .get(format!("{}{}?{}", self.base_url, path, query_string))
            .header("X-BAPI-API-KEY", &self.api_key)
            .header("X-BAPI-SIGN", &signature)
            .header("X-BAPI-SIGN-TYPE", "2")
            .header("X-BAPI-TIMESTAMP", &timestamp)
            .header("X-BAPI-RECV-WINDOW", "5000")
            .header("Content-Type", "application/json")
            .send()
            .await
            .map_err(|e| format!("Request failed: {}", e))?;
        
        let body = response.text().await.map_err(|e| format!("Failed to read response: {}", e))?;
        
        log::debug!("Contract balance response: {}", body);
        
        match serde_json::from_str::<serde_json::Value>(&body) {
            Ok(json) => {
                if let Some(ret_code) = json.get("retCode").and_then(|v| v.as_i64()) {
                    if ret_code == 0 {
                        if let Some(result) = json.get("result") {
                            if let Some(list) = result.get("list").and_then(|v| v.as_array()) {
                                if let Some(account) = list.first() {
                                    let total_equity = account.get("totalEquity")
                                        .and_then(|v| v.as_str())
                                        .and_then(|s| s.parse().ok())
                                        .unwrap_or(0.0);
                                    let total_wallet_balance = account.get("totalWalletBalance")
                                        .and_then(|v| v.as_str())
                                        .and_then(|s| s.parse().ok())
                                        .unwrap_or(0.0);
                                    let total_available_balance = account.get("totalAvailableBalance")
                                        .and_then(|v| v.as_str())
                                        .and_then(|s| s.parse().ok())
                                        .unwrap_or(0.0);
                                    let usdt_balance = account.get("coin")
                                        .and_then(|v| v.as_array())
                                        .and_then(|coins| coins.iter().find(|c| c.get("coin").and_then(|v| v.as_str()) == Some("USDT")))
                                        .and_then(|c| c.get("walletBalance"))
                                        .and_then(|v| v.as_str())
                                        .and_then(|s| s.parse().ok())
                                        .unwrap_or(0.0);
                                    
                                    return Ok(Balance {
                                        total_equity,
                                        total_wallet_balance,
                                        total_available_balance,
                                        usdt_balance,
                                    });
                                }
                            }
                        }
                    } else {
                        log::warn!("Contract balance also failed: {} - {}", ret_code, 
                            json.get("retMsg").and_then(|v| v.as_str()).unwrap_or("Unknown"));
                    }
                }
            }
            Err(e) => {
                log::warn!("Failed to parse contract balance: {}", e);
            }
        }
        
        log::warn!("Using zero balance (demo account not accessible)");
        Ok(Balance {
            total_equity: 0.0,
            total_wallet_balance: 0.0,
            total_available_balance: 0.0,
            usdt_balance: 0.0,
        })
    }
}

pub fn create_demo_client(api_key: &str, secret_key: &str, sl_pct: f64) -> DemoTradingClient {
    DemoTradingClient::new(api_key.to_string(), secret_key.to_string(), sl_pct)
}

pub struct DemoTradingExecutor {
    config: crate::config::Config,
    client: DemoTradingClient,
    entry_rx: broadcast::Receiver<EntrySignal>,
    exit_tx: broadcast::Sender<crate::signals::ExitSignal>,
    state_rx: broadcast::Receiver<crate::signals::StateTransition>,
    position_tx: broadcast::Sender<Option<crate::signals::TrendDirection>>,
    price_tick_rx: broadcast::Receiver<PriceTick>,
    trades_file: std::sync::Mutex<std::fs::File>,
    /// Fixed take-profit price set at entry (entry ± stop_loss_pct * 2.5).
    take_profit_price: Option<f64>,
    /// Entry time stored locally so we can compute duration even when the API position is stale.
    position_open_time_ms: Option<i64>,
    /// Entry direction stored locally for the same reason.
    position_direction: Option<TrendDirection>,
    /// Actual filled entry price fetched from the exchange after order placement.
    position_entry_price: Option<f64>,
    /// Actual filled size fetched from the exchange after order placement.
    position_size: Option<f64>,
}

impl DemoTradingExecutor {
    pub fn new(
        config: crate::config::Config, 
        client: DemoTradingClient, 
        entry_rx: broadcast::Receiver<EntrySignal>,
        exit_tx: broadcast::Sender<crate::signals::ExitSignal>,
        state_rx: broadcast::Receiver<crate::signals::StateTransition>,
        position_tx: broadcast::Sender<Option<crate::signals::TrendDirection>>,
        price_tick_rx: broadcast::Receiver<PriceTick>,
    ) -> Self {
        let trades_file = OpenOptions::new()
            .create(true)
            .append(true)
            .open("trades.log")
            .expect("Failed to open trades.log");
        
        let header = "timestamp,event,direction,price,size,notional,pnl,fee,duration_secs,reason\n";
        if let Ok(metadata) = trades_file.metadata() {
            if metadata.len() == 0 {
                let mut f = std::fs::File::create("trades.log").unwrap();
                f.write_all(header.as_bytes()).unwrap();
            }
        }
        
        let trades_file = OpenOptions::new()
            .create(true)
            .append(true)
            .open("trades.log")
            .expect("Failed to open trades.log");
        
        Self {
            config,
            client,
            entry_rx,
            exit_tx,
            state_rx,
            position_tx,
            price_tick_rx,
            trades_file: std::sync::Mutex::new(trades_file),
            take_profit_price: None,
            position_open_time_ms: None,
            position_direction: None,
            position_entry_price: None,
            position_size: None,
        }
    }
    
    fn log_trade(&self, event: &str, direction: &TrendDirection, price: f64, size: f64, 
                  notional: f64, pnl: f64, fee: f64, duration_secs: i64, reason: &str) {
        let timestamp = Utc::now().format("%Y-%m-%d %H:%M:%S").to_string();
        let dir = match direction {
            TrendDirection::Long => "Long",
            TrendDirection::Short => "Short",
        };
        
        let line = format!("{},{},{},{:.6},{},{:.2},{:.2},{:.4},{},{}\n",
            timestamp, event, dir, price, size, notional, pnl, fee, duration_secs, reason);
        
        if let Ok(mut file) = self.trades_file.lock() {
            let _ = file.write_all(line.as_bytes());
            let _ = file.flush();
        }
        
        log::info!("TRADE LOG: {} {} @ {:.6}, size={}, notional=${:.2}, pnl=${:.2}", 
            event, dir, price, size, notional, pnl);
    }

    /// Check whether the current price has hit the fixed take-profit level.
    /// Returns `true` if TP is hit.
    fn check_take_profit(&self, current_price: f64) -> bool {
        let tp = match self.take_profit_price {
            Some(p) => p,
            None => return false,
        };
        let direction = match self.position_direction {
            Some(d) => d,
            None => return false,
        };
        let hit = match direction {
            TrendDirection::Long  => current_price >= tp,
            TrendDirection::Short => current_price <= tp,
        };
        if hit {
            log::info!("TAKE PROFIT HIT: dir={:?} price={:.6} tp={:.6}", direction, current_price, tp);
        }
        hit
    }

    /// Clear all local position tracking state.
    fn clear_local_position(&mut self) {
        self.take_profit_price = None;
        self.position_open_time_ms = None;
        self.position_direction = None;
        self.position_entry_price = None;
        self.position_size = None;
    }

    async fn check_external_position_close(&mut self) {
        let api_position = self.fetch_api_position().await;
        
        let local_has_position = self.client.get_live_position_sync().is_some();
        
        match api_position {
            Ok(Some(ref pos)) => {
                if !local_has_position {
                    log::info!("Position detected on exchange but not tracked locally - syncing state");
                    let pos_clone = pos.clone();
                    let _ = self.client.set_live_position(Some(pos_clone.clone())).await;
                    let direction = if pos_clone.side == "Buy" { 
                        crate::signals::TrendDirection::Long 
                    } else { 
                        crate::signals::TrendDirection::Short 
                    };
                    // Sync local tracking fields too
                    if self.position_direction.is_none() {
                        self.position_direction = Some(direction);
                        self.position_entry_price = Some(pos_clone.entry_price);
                        self.position_size = Some(pos_clone.size);
                        self.position_open_time_ms = Some(pos_clone.open_time);
                    }
                    let _ = self.position_tx.send(Some(direction));
                }
            }
            Ok(None) => {
                if local_has_position {
                    log::info!("Position closed externally (likely by SL or manual) - clearing local tracking");
                    // Fetch the actual exit price from the ticker for a proper log entry
                    let exit_price = self.client.fetch_ticker_price(&self.config.symbol).await.unwrap_or(0.0);
                    let open_time_ms = self.position_open_time_ms.unwrap_or_else(|| Utc::now().timestamp_millis());
                    let duration_secs = (Utc::now().timestamp_millis() - open_time_ms) / 1000;

                    if let (Some(dir), Some(entry_price), Some(size)) = (
                        self.position_direction,
                        self.position_entry_price,
                        self.position_size,
                    ) {
                        let fees = self.client.fee_rates.lock().await;
                        let exit_fee = size * exit_price * fees.taker_fee;
                        drop(fees);
                        let pnl = if dir == TrendDirection::Long {
                            (exit_price - entry_price) * size - exit_fee
                        } else {
                            (entry_price - exit_price) * size - exit_fee
                        };
                        let notional = size * exit_price;
                        self.log_trade("CLOSE", &dir, exit_price, size, notional, pnl, exit_fee, duration_secs, "stop_loss");
                        let _ = self.exit_tx.send(crate::signals::ExitSignal {
                            timestamp: chrono::Utc::now(),
                            exit_price,
                            pnl,
                            reason: crate::signals::ExitReason::HardStop,
                            duration_secs,
                        });
                    } else {
                        let _ = self.exit_tx.send(crate::signals::ExitSignal {
                            timestamp: chrono::Utc::now(),
                            exit_price,
                            pnl: 0.0,
                            reason: crate::signals::ExitReason::HardStop,
                            duration_secs,
                        });
                    }

                    let _ = self.client.set_live_position(None).await;
                    let _ = self.position_tx.send(None);
                    self.clear_local_position();
                }
            }
            Err(e) => {
                log::debug!("Position check failed (normal if no position): {}", e);
            }
        }
    }
    
    async fn fetch_api_position(&self) -> Result<Option<LivePosition>, String> {
        let timestamp = Utc::now().timestamp_millis().to_string();
        let method = "GET";
        let path = "/v5/position/list";
        let query_string = format!("category=linear&symbol={}", self.config.symbol);
        
        let signature = self.client.generate_signature(&timestamp, method, path, &query_string, "");
        
        let response = self.client.http_client
            .get(format!("{}{}?{}", self.client.base_url, path, query_string))
            .header("X-BAPI-API-KEY", &self.client.api_key)
            .header("X-BAPI-SIGN", &signature)
            .header("X-BAPI-SIGN-TYPE", "2")
            .header("X-BAPI-TIMESTAMP", &timestamp)
            .header("X-BAPI-RECV-WINDOW", "5000")
            .header("Content-Type", "application/json")
            .send()
            .await
            .map_err(|e| format!("Request failed: {}", e))?;
        
        let body = response.text().await.map_err(|e| format!("Failed to read response: {}", e))?;
        
        log::debug!("Position check response: {}", body);
        
        match serde_json::from_str::<serde_json::Value>(&body) {
            Ok(json) => {
                if let Some(ret_code) = json.get("retCode").and_then(|v| v.as_i64()) {
                    if ret_code == 0 {
                        if let Some(result) = json.get("result") {
                            if let Some(list) = result.get("list").and_then(|v| v.as_array()) {
                                if let Some(pos) = list.first() {
                                    let size_str = pos.get("size").and_then(|v| v.as_str()).unwrap_or("0");
                                    let size: f64 = size_str.parse().unwrap_or(0.0);
                                    
                                    if size > 0.0 {
                                        let side = pos.get("side").and_then(|v| v.as_str()).unwrap_or("").to_string();
                                        let entry_price: f64 = pos.get("avgPrice").and_then(|v| v.as_str()).and_then(|s| s.parse().ok()).unwrap_or(0.0);
                                        let unrealized_pnl: f64 = pos.get("unrealisedPnl").and_then(|v| v.as_str()).and_then(|s| s.parse().ok()).unwrap_or(0.0);
                                        let current_price: f64 = pos.get("markPrice").and_then(|v| v.as_str()).and_then(|s| s.parse().ok()).unwrap_or(entry_price);
                                        
                                        return Ok(Some(LivePosition {
                                            order_id: pos.get("orderId").and_then(|v| v.as_str()).unwrap_or("unknown").to_string(),
                                            side,
                                            size,
                                            entry_price,
                                            current_price,
                                            unrealized_pnl,
                                            open_time: Utc::now().timestamp_millis(),
                                        }));
                                    }
                                }
                            }
                        }
                        return Ok(None);
                    }
                }
            }
            Err(e) => {
                log::warn!("Failed to parse position JSON: {}", e);
            }
        }
        
        Err("Failed to fetch position".to_string())
    }

    pub async fn run(&mut self) {
        log::info!("DemoTradingExecutor started - placing real demo orders with live position tracking");
        
        match self.client.get_balance().await {
            Ok(balance) => {
                log::info!("Demo account - Equity: ${:.2}, Wallet: ${:.2}, Available: ${:.2}, USDT: ${:.2}", 
                    balance.total_equity, balance.total_wallet_balance, balance.total_available_balance, balance.usdt_balance);
            }
            Err(e) => {
                log::error!("Failed to fetch demo account balance: {}", e);
            }
        }
        
        match self.client.fetch_fee_rates(&self.config.symbol).await {
            Ok(fees) => {
                log::info!("Fee rates for {} - Maker: {:.4}%, Taker: {:.4}%", 
                    self.config.symbol, fees.maker_fee * 100.0, fees.taker_fee * 100.0);
            }
            Err(e) => {
                log::warn!("Failed to fetch fee rates, using defaults: {}", e);
            }
        }
        
        let position_check_interval = Duration::from_secs(30);
        
        loop {
            tokio::select! {
                _ = tokio::time::sleep(position_check_interval) => {
                    self.check_external_position_close().await;
                }

                // ── Price tick: check fixed take-profit on every book update ─────
                Ok(tick) = self.price_tick_rx.recv() => {
                    if self.position_direction.is_none() {
                        continue;
                    }
                    if self.check_take_profit(tick.price) {
                        if let Some(pos) = self.client.get_live_position().await {
                            let pos_dir = match pos.side.as_str() {
                                "Buy" => crate::signals::TrendDirection::Long,
                                "Sell" => crate::signals::TrendDirection::Short,
                                _ => crate::signals::TrendDirection::Long,
                            };
                            log::info!("Closing position for take profit: {} {} @ entry {:.6}, current {:.6}",
                                pos.side, pos.size, pos.entry_price, tick.price);
                            match self.client.close_position_market(&self.config.symbol).await {
                                Ok((pnl, fee)) => {
                                    let open_time_ms = self.position_open_time_ms.unwrap_or(pos.open_time);
                                    let duration_secs = (Utc::now().timestamp_millis() - open_time_ms) / 1000;
                                    let exit_price = self.client.fetch_ticker_price(&self.config.symbol).await.unwrap_or(tick.price);
                                    let notional = pos.size * exit_price;
                                    self.log_trade("CLOSE", &pos_dir, exit_price, pos.size, notional, pnl, fee, duration_secs, "take_profit");
                                    let _ = self.exit_tx.send(crate::signals::ExitSignal {
                                        pnl,
                                        reason: crate::signals::ExitReason::TakeProfit,
                                        timestamp: chrono::Utc::now(),
                                        exit_price,
                                        duration_secs,
                                    });
                                    let _ = self.position_tx.send(None);
                                    self.clear_local_position();
                                }
                                Err(e) => {
                                    log::error!("Failed to close position on take profit: {}", e);
                                }
                            }
                        }
                    }
                }

                Ok(entry_signal) = self.entry_rx.recv() => {
                    let existing_pos = self.client.get_live_position().await;
                    
                    if let Some(ref pos) = existing_pos {
                        let pos_dir = match pos.side.as_str() {
                            "Buy" => TrendDirection::Long,
                            "Sell" => TrendDirection::Short,
                            _ => {
                                log::warn!("Unknown position side");
                                continue;
                            }
                        };
                        
                        if pos_dir == entry_signal.direction {
                            log::info!("Position already open in same direction ({:?}), skipping entry", pos_dir);
                            continue;
                        }
                        
                        log::info!("Opposing position ({}), closing first", format!("{:?}", pos_dir));
                        match self.client.close_position_market(&self.config.symbol).await {
                            Ok((pnl, fee)) => {
                                let open_time_ms = self.position_open_time_ms.unwrap_or(pos.open_time);
                                let duration_secs = (Utc::now().timestamp_millis() - open_time_ms) / 1000;
                                let exit_price = self.client.fetch_ticker_price(&self.config.symbol).await.unwrap_or(pos.current_price);
                                let notional = pos.size * exit_price;
                                self.log_trade("CLOSE", &pos_dir, exit_price, pos.size, notional, pnl, fee, duration_secs, "reversal");
                                log::info!("Closed opposing position - PnL: {:.2}", pnl);
                            }
                            Err(e) => {
                                log::warn!("Failed to close opposing position: {}, proceeding anyway", e);
                            }
                        }
                        let _ = self.position_tx.send(None);
                        self.clear_local_position();
                    }
                    
                    log::info!("ENTRY SIGNAL: {:?} @ price {}", entry_signal.direction, entry_signal.entry_price);
                    
                    let side = match entry_signal.direction {
                        TrendDirection::Long => "Buy".to_string(),
                        TrendDirection::Short => "Sell".to_string(),
                    };
                    
                    let max_notional = 50.0;
                    let max_qty = 15000.0;
                    
                    let qty = max_notional / entry_signal.entry_price;
                    let qty = qty.min(max_qty);
                    let qty = (qty / self.config.qty_step).round() * self.config.qty_step;
                    let qty = qty.max(self.config.min_order_qty);
                    
                    let order = OrderRequest {
                        symbol: self.config.symbol.clone(),
                        side: side.clone(),
                        order_type: "Market".to_string(),
                        quantity: qty,
                        price: None,
                    };
                    
                    match self.client.place_order(order, Some(entry_signal.entry_price)).await {
                        Ok(response) => {
                            log::info!("DEMO ORDER OPENED: {} {} {} @ market", 
                                side, response.quantity, self.config.symbol);

                            // Wait for fill to settle, then fetch actual position from exchange
                            tokio::time::sleep(tokio::time::Duration::from_millis(800)).await;
                            let open_time_ms = Utc::now().timestamp_millis();

                            let (actual_entry_price, actual_size) = if let Some(pos) = self.client.get_live_position().await {
                                log::info!("Position confirmed: {} {} @ entry {:.6}, unrealized PnL: {:.4}",
                                    pos.side, pos.size, pos.entry_price, pos.unrealized_pnl);
                                (pos.entry_price, pos.size)
                            } else {
                                log::warn!("Position not yet visible in API, using signal price as entry");
                                (entry_signal.entry_price, qty)
                            };

                            let actual_notional = actual_size * actual_entry_price;
                            let fees = self.client.fee_rates.lock().await;
                            let entry_fee = actual_size * actual_entry_price * fees.taker_fee;
                            drop(fees);

                            log::info!("Position size: {} contracts, notional: ${:.2}", actual_size, actual_notional);
                            self.log_trade("OPEN", &entry_signal.direction, actual_entry_price,
                                actual_size, actual_notional, 0.0, entry_fee, 0, "demo");

                            self.position_direction = Some(entry_signal.direction);
                            self.position_entry_price = Some(actual_entry_price);
                            self.position_size = Some(actual_size);
                            self.position_open_time_ms = Some(open_time_ms);

                            // Fixed take-profit: entry ± (stop_loss_pct * 2.5)  →  1:2.5 R:R
                            let tp = match entry_signal.direction {
                                TrendDirection::Long  => actual_entry_price * (1.0 + self.config.take_profit_pct),
                                TrendDirection::Short => actual_entry_price * (1.0 - self.config.take_profit_pct),
                            };
                            self.take_profit_price = Some(tp);
                            log::info!("Take-profit set at {:.6} ({:.2}% from entry {:.6})",
                                tp, self.config.take_profit_pct * 100.0, actual_entry_price);

                            let _ = self.position_tx.send(Some(entry_signal.direction.clone()));
                        }
                        Err(e) => {
                            log::error!("Failed to place order: {}", e);
                        }
                    }
                }
                Ok(transition) = self.state_rx.recv() => {
                    let current_price = transition.current_price.unwrap_or(0.0);
                    
                    let should_exit = match self.client.get_live_position().await {
                        Some(ref pos) => {
                            let pos_dir = match pos.side.as_str() {
                                "Buy" => crate::signals::TrendDirection::Long,
                                "Sell" => crate::signals::TrendDirection::Short,
                                _ => continue,
                            };
                            let new_state = transition.to_state;
                            // Only exit on actual trend reversal, not on neutral
                            match (pos_dir, new_state) {
                                (crate::signals::TrendDirection::Long, crate::signals::TrendState::TrendingShort) => true,
                                (crate::signals::TrendDirection::Short, crate::signals::TrendState::TrendingLong) => true,
                                _ => false,
                            }
                        }
                        None => false,
                    };

                    if should_exit {
                        if let Some(pos) = self.client.get_live_position().await {
                            let pos_dir = match pos.side.as_str() {
                                "Buy" => crate::signals::TrendDirection::Long,
                                "Sell" => crate::signals::TrendDirection::Short,
                                _ => crate::signals::TrendDirection::Long,
                            };
                            log::info!("Exiting position ({}) on trend REVERSAL {:?} -> {:?}",
                                pos.side, transition.from_state, transition.to_state);
                            match self.client.close_position_market(&self.config.symbol).await {
                                Ok((pnl, fee)) => {
                                    let open_time_ms = self.position_open_time_ms.unwrap_or(pos.open_time);
                                    let duration_secs = (Utc::now().timestamp_millis() - open_time_ms) / 1000;
                                    let exit_price = self.client.fetch_ticker_price(&self.config.symbol).await.unwrap_or(current_price);
                                    let notional = pos.size * exit_price;
                                    self.log_trade("CLOSE", &pos_dir, exit_price, pos.size, notional, pnl, fee, duration_secs, "reversal");
                                    let _ = self.exit_tx.send(crate::signals::ExitSignal {
                                        pnl,
                                        reason: crate::signals::ExitReason::TrendReversal,
                                        timestamp: chrono::Utc::now(),
                                        exit_price,
                                        duration_secs,
                                    });
                                    log::info!("POSITION CLOSED (reversal) - PnL: {:.2}, Fee: {:.4}", pnl, fee);
                                    let _ = self.position_tx.send(None);
                                    self.clear_local_position();
                                }
                                Err(e) => {
                                    log::error!("Failed to close position: {}", e);
                                }
                            }
                        }
                    }
                }
                else => {
                    log::info!("DemoTradingExecutor channel closed, exiting");
                    break;
                }
            }
        }
    }
}