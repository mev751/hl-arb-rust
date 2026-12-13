use crate::executor::ExecutionError;
use futures_util::{SinkExt, StreamExt};
use hmac::{Hmac, Mac};
use parking_lot::{Mutex, RwLock};
use serde_json::Value;
use sha2::Sha256;
use std::collections::{BTreeMap, HashMap};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::sync::{mpsc, oneshot};
use tokio_tungstenite::{connect_async_tls_with_config, tungstenite::Message};
use tracing::{debug, info, warn};

type HmacSha256 = Hmac<Sha256>;

const HEARTBEAT_INTERVAL: Duration = Duration::from_secs(20);
const PONG_WATCHDOG_INTERVAL: Duration = Duration::from_secs(2);
const PONG_TIMEOUT: Duration = Duration::from_secs(6);
/// Binance closes WebSocket connections after 24h; proactively rotate at 23h
/// when no requests are in flight so resting quotes remain live with zero downtime.
const PLANNED_ROTATION_INTERVAL: Duration = Duration::from_secs(23 * 3600);
const ROTATION_CHECK_INTERVAL: Duration = Duration::from_secs(60);
const ROTATION_DRAIN_LIMIT: Duration = Duration::from_secs(5);

type PendingMap = Arc<Mutex<HashMap<String, oneshot::Sender<Result<Value, ExecutionError>>>>>;

fn ws_param_str(value: &Value) -> String {
    match value {
        Value::String(s) => s.clone(),
        Value::Bool(b) => b.to_string(),
        Value::Number(n) => n.to_string(),
        other => other.to_string(),
    }
}

/// Insert `apiKey`, `timestamp`, and HMAC-SHA256 `signature` into `params` for a
/// Binance Futures WebSocket API request (`BTreeMap` enforces alphabetical ordering).
pub fn sign_bn_ws_params(
    api_key: &str,
    api_secret: &str,
    params: &mut BTreeMap<String, Value>,
    timestamp_ms: u64,
) -> Result<(), ExecutionError> {
    params.insert("apiKey".to_string(), Value::String(api_key.to_string()));
    params.insert("timestamp".to_string(), Value::from(timestamp_ms));
    params.remove("signature");

    let payload = params
        .iter()
        .map(|(k, v)| format!("{}={}", k, ws_param_str(v)))
        .collect::<Vec<_>>()
        .join("&");

    let mut mac = HmacSha256::new_from_slice(api_secret.as_bytes())
        .map_err(|e| ExecutionError::Other(format!("HMAC key init error: {}", e)))?;
    mac.update(payload.as_bytes());
    let signature = hex::encode(mac.finalize().into_bytes());
    params.insert("signature".to_string(), Value::String(signature));
    Ok(())
}

/// Build the Binance WebSocket API request envelope.
pub fn build_bn_ws_request_envelope(
    id: &str,
    method: &str,
    params: BTreeMap<String, Value>,
) -> Value {
    serde_json::json!({
        "id": id,
        "method": method,
        "params": params,
    })
}

/// Parse one raw text frame from the Binance Futures WebSocket API.
pub fn parse_bn_ws_response(
    txt: &str,
) -> Result<Option<(String, Result<Value, ExecutionError>)>, serde_json::Error> {
    let val: Value = serde_json::from_str(txt)?;
    let Some(id) = val.get("id").and_then(|v| v.as_str()).map(str::to_string) else {
        return Ok(None);
    };
    let status = val.get("status").and_then(|v| v.as_u64()).unwrap_or(0);
    if status == 0 {
        return Ok(None);
    }

    if status == 200 {
        let result = val.get("result").cloned().unwrap_or(Value::Null);
        return Ok(Some((id, Ok(result))));
    }

    let err_obj = val.get("error");
    let code = err_obj
        .and_then(|e| e.get("code"))
        .and_then(|c| c.as_i64())
        .unwrap_or(status as i64);
    let msg = err_obj
        .and_then(|e| e.get("msg"))
        .and_then(|m| m.as_str())
        .unwrap_or("Unknown Binance WS API error")
        .to_string();

    let exec_err = match code {
        -5022 => ExecutionError::PostOnlyRejected(format!("code {}: {}", code, msg)),
        -2011 | -2013 => ExecutionError::OrderNotFound(format!("code {}: {}", code, msg)),
        _ => ExecutionError::ApiError { code, msg },
    };
    Ok(Some((id, Err(exec_err))))
}

/// Persistent Binance Futures WebSocket API (`wss://ws-fapi.binance.com/ws-fapi/v1`)
/// client with `TCP_NODELAY`, ping/pong watchdog, and 23h proactive seamless rotation.
#[derive(Clone)]
pub struct BnWsTradeClient {
    ws_api_url: String,
    healthy: Arc<AtomicBool>,
    next_id: Arc<AtomicU64>,
    out_tx: Arc<RwLock<Option<mpsc::UnboundedSender<String>>>>,
    pending: PendingMap,
}

impl BnWsTradeClient {
    /// Spawn the background WebSocket supervisor task and return a shareable handle.
    pub fn spawn(ws_api_url: String) -> Self {
        let client = Self {
            ws_api_url,
            healthy: Arc::new(AtomicBool::new(false)),
            next_id: Arc::new(AtomicU64::new(1)),
            out_tx: Arc::new(RwLock::new(None)),
            pending: Arc::new(Mutex::new(HashMap::new())),
        };
        let bg = client.clone();
        tokio::spawn(async move {
            bg.run_supervisor().await;
        });
        client
    }

    pub fn is_healthy(&self) -> bool {
        self.healthy.load(Ordering::Acquire) && self.out_tx.read().is_some()
    }

    /// Submit a Binance WS API request (`order.place`, `order.modify`, `order.cancel`)
    /// and await its matched response.
    ///
    /// Returns `ExecutionError::Network` if disconnected prior to send (safe for REST fallback),
    /// and `ExecutionError::Timeout` if sent and timed out/disconnected in flight (do NOT blindly replay).
    pub async fn request(
        &self,
        method: &str,
        params: BTreeMap<String, Value>,
        timeout_ms: u64,
    ) -> Result<Value, ExecutionError> {
        if !self.is_healthy() {
            return Err(ExecutionError::Network(
                "Binance WS API is not connected".to_string(),
            ));
        }
        let tx = self.out_tx.read().clone().ok_or_else(|| {
            ExecutionError::Network("Binance WS API sender unavailable".to_string())
        })?;

        let seq = self.next_id.fetch_add(1, Ordering::Relaxed);
        let id = format!("bn_ws_{}", seq);
        let envelope = build_bn_ws_request_envelope(&id, method, params);
        let frame = serde_json::to_string(&envelope)
            .map_err(|e| ExecutionError::Other(format!("Serialize BN WS API frame failed: {}", e)))?;

        let (resp_tx, resp_rx) = oneshot::channel();
        self.pending.lock().insert(id.clone(), resp_tx);

        if tx.send(frame).is_err() {
            self.pending.lock().remove(&id);
            return Err(ExecutionError::Network(
                "Binance WS API outbound channel closed".to_string(),
            ));
        }

        match tokio::time::timeout(Duration::from_millis(timeout_ms), resp_rx).await {
            Ok(Ok(res)) => res,
            Ok(Err(_)) => Err(ExecutionError::Timeout(
                "Binance WS API response channel dropped while request in flight".to_string(),
            )),
            Err(_) => {
                self.pending.lock().remove(&id);
                Err(ExecutionError::Timeout(format!(
                    "Binance WS API {} id={} timed out after {}ms",
                    method, id, timeout_ms
                )))
            }
        }
    }

    fn dispatch_inbound(&self, txt: &str) {
        match parse_bn_ws_response(txt) {
            Ok(Some((id, res))) => {
                if let Some(waiter) = self.pending.lock().remove(&id) {
                    let _ = waiter.send(res);
                }
            }
            Ok(None) => {}
            Err(e) => {
                debug!(error = %e, "Ignoring unparseable Binance WS API frame");
            }
        }
    }

    async fn run_supervisor(&self) {
        let backoffs_ms = [200u64, 500, 1000, 2000, 5000];
        let mut attempt = 0usize;

        loop {
            info!(url = %self.ws_api_url, "Connecting Binance Futures WS API...");
            match connect_async_tls_with_config(self.ws_api_url.as_str(), None, true, None).await {
                Ok((ws_stream, _)) => {
                    let mut connected_at = Instant::now();
                    info!(
                        url = %self.ws_api_url,
                        "Binance Futures WS API connected (TCP_NODELAY=true)"
                    );
                    let (mut ws_sink, mut ws_rx) = ws_stream.split();
                    let (out_tx, mut out_rx) = mpsc::unbounded_channel::<String>();

                    *self.out_tx.write() = Some(out_tx);
                    self.healthy.store(true, Ordering::Release);

                    let mut ping_interval = tokio::time::interval(HEARTBEAT_INTERVAL);
                    ping_interval.tick().await;
                    let mut watchdog_interval = tokio::time::interval(PONG_WATCHDOG_INTERVAL);
                    watchdog_interval.tick().await;
                    let mut rotation_interval = tokio::time::interval(ROTATION_CHECK_INTERVAL);
                    rotation_interval.tick().await;

                    let mut awaiting_pong = false;
                    let mut last_ping = Instant::now();
                    let mut pong_count: u64 = 0;

                    loop {
                        tokio::select! {
                            maybe_out = out_rx.recv() => {
                                match maybe_out {
                                    Some(txt) => {
                                        if let Err(e) = ws_sink.send(Message::Text(txt)).await {
                                            warn!(error = %e, "Binance WS API send error");
                                            break;
                                        }
                                    }
                                    None => break,
                                }
                            }
                            maybe_in = ws_rx.next() => {
                                match maybe_in {
                                    Some(Ok(Message::Text(txt))) => {
                                        self.dispatch_inbound(&txt);
                                    }
                                    Some(Ok(Message::Ping(p))) => {
                                        if let Err(e) = ws_sink.send(Message::Pong(p)).await {
                                            warn!(error = %e, "Binance WS API pong reply failed");
                                            break;
                                        }
                                    }
                                    Some(Ok(Message::Pong(_))) => {
                                        awaiting_pong = false;
                                        pong_count = pong_count.wrapping_add(1);
                                        if pong_count % 3 == 0 {
                                            debug!(pongs = pong_count, "Binance WS API keepalive pong OK");
                                        }
                                    }
                                    Some(Ok(Message::Close(frame))) => {
                                        warn!(close = ?frame, "Binance WS API closed by server");
                                        break;
                                    }
                                    Some(Err(e)) => {
                                        warn!(error = %e, "Binance WS API stream error");
                                        break;
                                    }
                                    None => {
                                        warn!("Binance WS API stream ended");
                                        break;
                                    }
                                    _ => {}
                                }
                            }
                            _ = ping_interval.tick() => {
                                if awaiting_pong && last_ping.elapsed() > PONG_TIMEOUT {
                                    warn!("Binance WS API pong missing on ping tick; reconnecting");
                                    break;
                                }
                                if let Err(e) = ws_sink.send(Message::Ping(Vec::new())).await {
                                    warn!(error = %e, "Binance WS API ping send error");
                                    break;
                                }
                                awaiting_pong = true;
                                last_ping = Instant::now();
                            }
                            _ = watchdog_interval.tick() => {
                                if awaiting_pong && last_ping.elapsed() > PONG_TIMEOUT {
                                    warn!("Binance WS API pong timeout (>6s); forcing reconnect");
                                    break;
                                }
                            }
                            _ = rotation_interval.tick() => {
                                if connected_at.elapsed() >= PLANNED_ROTATION_INTERVAL
                                    && self.pending.lock().is_empty()
                                {
                                    info!("Performing proactive 23h Binance WS API socket rotation");
                                    match connect_async_tls_with_config(self.ws_api_url.as_str(), None, true, None).await {
                                        Ok((new_stream, _)) => {
                                            let (new_sink, new_rx) = new_stream.split();
                                            let old_rx = std::mem::replace(&mut ws_rx, new_rx);
                                            let mut old_sink = std::mem::replace(&mut ws_sink, new_sink);
                                            let drain_client = self.clone();
                                            tokio::spawn(async move {
                                                let _ = old_sink.close().await;
                                                let mut old_rx = old_rx;
                                                let deadline = tokio::time::Instant::now() + ROTATION_DRAIN_LIMIT;
                                                while let Ok(Some(msg)) = tokio::time::timeout_at(deadline, old_rx.next()).await {
                                                    if let Ok(Message::Text(txt)) = msg {
                                                        drain_client.dispatch_inbound(&txt);
                                                    }
                                                }
                                            });
                                            connected_at = Instant::now();
                                            awaiting_pong = false;
                                            info!("Binance WS API 23h proactive rotation completed cleanly");
                                        }
                                        Err(e) => {
                                            warn!(error = %e, "Binance WS API proactive rotation connect failed; keeping existing socket");
                                        }
                                    }
                                }
                            }
                        }
                    }

                    if connected_at.elapsed() >= Duration::from_secs(10) {
                        attempt = 0;
                    }
                }
                Err(e) => {
                    warn!(url = %self.ws_api_url, error = %e, "Failed to connect Binance WS API");
                }
            }

            self.healthy.store(false, Ordering::Release);
            *self.out_tx.write() = None;
            {
                let mut map = self.pending.lock();
                for (_, waiter) in map.drain() {
                    let _ = waiter.send(Err(ExecutionError::Timeout(
                        "Binance WS API disconnected while request in flight".to_string(),
                    )));
                }
            }

            let delay_ms = backoffs_ms[attempt.min(backoffs_ms.len() - 1)];
            attempt = attempt.saturating_add(1);
            tokio::time::sleep(Duration::from_millis(delay_ms)).await;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_sign_bn_ws_params_deterministic_alphabetical() {
        let mut params = BTreeMap::new();
        params.insert("symbol".to_string(), Value::String("NVDAUSDT".to_string()));
        params.insert("side".to_string(), Value::String("SELL".to_string()));
        params.insert("quantity".to_string(), Value::String("0.15".to_string()));
        params.insert("price".to_string(), Value::String("124.50".to_string()));
        params.insert("recvWindow".to_string(), Value::from(5000u64));

        sign_bn_ws_params("myApiKey", "mySecretKey", &mut params, 1_700_000_000_000).unwrap();

        assert_eq!(params["apiKey"], "myApiKey");
        assert_eq!(params["timestamp"], 1_700_000_000_000u64);
        let keys: Vec<&str> = params.keys().map(String::as_str).collect();
        assert_eq!(
            keys,
            vec![
                "apiKey",
                "price",
                "quantity",
                "recvWindow",
                "side",
                "signature",
                "symbol",
                "timestamp"
            ]
        );

        let expected_payload = "apiKey=myApiKey&price=124.50&quantity=0.15&recvWindow=5000&side=SELL&symbol=NVDAUSDT&timestamp=1700000000000";
        let mut mac = HmacSha256::new_from_slice(b"mySecretKey").unwrap();
        mac.update(expected_payload.as_bytes());
        let expected_sig = hex::encode(mac.finalize().into_bytes());
        assert_eq!(params["signature"], expected_sig);
    }

    #[test]
    fn test_parse_bn_ws_response_variants() {
        let ok_frame = r#"{"id":"bn_ws_1","status":200,"result":{"orderId":12345,"clientOrderId":"cl_1","status":"NEW","price":"124.50","origQty":"0.15","executedQty":"0.00"}}"#;
        let (id, res) = parse_bn_ws_response(ok_frame).unwrap().unwrap();
        assert_eq!(id, "bn_ws_1");
        let val = res.unwrap();
        assert_eq!(val["orderId"], 12345);
        assert_eq!(val["status"], "NEW");

        let gtx_reject = r#"{"id":"bn_ws_2","status":400,"error":{"code":-5022,"msg":"Due to the order could not be executed as maker, the Post Only order will be rejected."}}"#;
        let (id2, res2) = parse_bn_ws_response(gtx_reject).unwrap().unwrap();
        assert_eq!(id2, "bn_ws_2");
        assert!(matches!(res2, Err(ExecutionError::PostOnlyRejected(_))));

        let not_found = r#"{"id":"bn_ws_3","status":400,"error":{"code":-2011,"msg":"Unknown order sent."}}"#;
        let (_, res3) = parse_bn_ws_response(not_found).unwrap().unwrap();
        assert!(matches!(res3, Err(ExecutionError::OrderNotFound(_))));

        let noop_modify = r#"{"id":"bn_ws_4","status":400,"error":{"code":-5027,"msg":"No need to modify the order."}}"#;
        let (_, res4) = parse_bn_ws_response(noop_modify).unwrap().unwrap();
        assert!(matches!(res4, Err(ExecutionError::ApiError { code: -5027, .. })));

        assert!(parse_bn_ws_response(r#"{"result":null}"#).unwrap().is_none());
    }
}
