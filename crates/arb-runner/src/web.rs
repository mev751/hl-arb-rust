use arb_engine::TelemetryHub;
use std::collections::HashMap;
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::net::{TcpListener, TcpStream};
use tracing::{error, info, warn};

const INDEX_HTML: &str = include_str!("web_ui.html");
const MAX_HEADER_LINES: usize = 64;
const SSE_TICK_MS: u64 = 200;
const SSE_KEEPALIVE_SECS: u64 = 15;

#[derive(Debug)]
struct HttpRequest {
    method: String,
    path: String,
    headers: HashMap<String, String>,
}

/// Spawn the strictly read-only live viewer HTTP + SSE server on `bind`.
pub fn spawn_read_only_web_server(bind: String, hub: Arc<TelemetryHub>) {
    tokio::spawn(async move {
        match TcpListener::bind(&bind).await {
            Ok(listener) => {
                let local_addr = listener
                    .local_addr()
                    .map(|a| a.to_string())
                    .unwrap_or_else(|_| bind.clone());
                info!(bind = %local_addr, "Read-only live_viewer HTTP/SSE server listening");
                run_web_server_on_listener(listener, local_addr, hub).await;
            }
            Err(e) => {
                error!(bind = %bind, error = %e, "Failed to bind read-only live_viewer web server; continuing without web UI");
            }
        }
    });
}

async fn run_web_server_on_listener(
    listener: TcpListener,
    bind_addr: String,
    hub: Arc<TelemetryHub>,
) {
    loop {
        match listener.accept().await {
            Ok((stream, _peer)) => {
                let hub_c = hub.clone();
                let bind_c = bind_addr.clone();
                tokio::spawn(async move {
                    if let Err(e) = handle_connection(stream, &bind_c, hub_c).await {
                        warn!(error = %e, "live_viewer HTTP connection closed with error");
                    }
                });
            }
            Err(e) => {
                warn!(error = %e, "live_viewer accept failed");
                tokio::time::sleep(Duration::from_millis(100)).await;
            }
        }
    }
}

fn extract_hostname(host_or_authority: &str) -> &str {
    let trimmed = host_or_authority.trim();
    if let Some(rest) = trimmed.strip_prefix('[') {
        if let Some(end) = rest.find(']') {
            return &rest[..end];
        }
    }
    trimmed
        .rsplit_once(':')
        .map(|(h, _)| h)
        .unwrap_or(trimmed)
}

fn is_loopback_hostname(host: &str) -> bool {
    let lower = host.trim().to_ascii_lowercase();
    matches!(lower.as_str(), "127.0.0.1" | "localhost" | "::1")
}

/// Validates Host header against DNS rebinding attacks.
pub fn is_allowed_host(host_header: Option<&str>, bind_addr: &str) -> bool {
    let Some(raw) = host_header else {
        return false;
    };
    let req_host = extract_hostname(raw);
    if is_loopback_hostname(req_host) {
        return true;
    }
    let bind_host = extract_hostname(bind_addr);
    !bind_host.is_empty() && bind_host != "0.0.0.0" && req_host.eq_ignore_ascii_case(bind_host)
}

/// Validates Origin header when sent by a browser.
pub fn is_allowed_origin(origin_header: Option<&str>, bind_addr: &str) -> bool {
    let Some(raw) = origin_header else {
        return true;
    };
    let trimmed = raw.trim();
    let without_scheme = trimmed
        .strip_prefix("http://")
        .or_else(|| trimmed.strip_prefix("https://"));
    let Some(rest) = without_scheme else {
        return false;
    };
    let authority = rest.split('/').next().unwrap_or("");
    let origin_host = extract_hostname(authority);
    if is_loopback_hostname(origin_host) {
        return true;
    }
    let bind_host = extract_hostname(bind_addr);
    !bind_host.is_empty() && bind_host != "0.0.0.0" && origin_host.eq_ignore_ascii_case(bind_host)
}

async fn read_http_request(reader: &mut BufReader<&mut TcpStream>) -> std::io::Result<Option<HttpRequest>> {
    let mut request_line = String::new();
    let n = reader.read_line(&mut request_line).await?;
    if n == 0 {
        return Ok(None);
    }
    let mut parts = request_line.trim_end_matches(&['\r', '\n'][..]).split_whitespace();
    let method = parts.next().unwrap_or("").to_ascii_uppercase();
    let path = parts.next().unwrap_or("/").to_string();

    let mut headers = HashMap::new();
    for _ in 0..MAX_HEADER_LINES {
        let mut line = String::new();
        let read = reader.read_line(&mut line).await?;
        if read == 0 {
            break;
        }
        let trimmed = line.trim_end_matches(&['\r', '\n'][..]);
        if trimmed.is_empty() {
            break;
        }
        if let Some((k, v)) = trimmed.split_once(':') {
            headers.insert(k.trim().to_ascii_lowercase(), v.trim().to_string());
        }
    }

    Ok(Some(HttpRequest {
        method,
        path,
        headers,
    }))
}

async fn write_simple_response(
    stream: &mut TcpStream,
    status: &str,
    content_type: &str,
    extra_headers: &str,
    body: &[u8],
    head_only: bool,
) -> std::io::Result<()> {
    let header = format!(
        "HTTP/1.1 {status}\r\n\
         Content-Type: {content_type}\r\n\
         Content-Length: {}\r\n\
         Cache-Control: no-store\r\n\
         Connection: close\r\n\
         X-Content-Type-Options: nosniff\r\n\
         {extra_headers}\r\n",
        body.len()
    );
    stream.write_all(header.as_bytes()).await?;
    if !head_only && !body.is_empty() {
        stream.write_all(body).await?;
    }
    stream.flush().await
}

fn parse_query_since(path_with_query: &str) -> (&str, Option<u64>) {
    let Some((path, query)) = path_with_query.split_once('?') else {
        return (path_with_query, None);
    };
    let since = query.split('&').find_map(|kv| {
        let (k, v) = kv.split_once('=')?;
        if k == "since" {
            v.parse::<u64>().ok()
        } else {
            None
        }
    });
    (path, since)
}

async fn handle_connection(
    mut stream: TcpStream,
    bind_addr: &str,
    hub: Arc<TelemetryHub>,
) -> std::io::Result<()> {
    let req_opt = {
        let mut reader = BufReader::new(&mut stream);
        tokio::time::timeout(Duration::from_secs(5), read_http_request(&mut reader)).await
    };
    let Ok(Ok(Some(req))) = req_opt else {
        return Ok(());
    };

    // Strict read-only method guard
    if req.method != "GET" && req.method != "HEAD" {
        return write_simple_response(
            &mut stream,
            "405 Method Not Allowed",
            "application/json",
            "Allow: GET, HEAD\r\n",
            br#"{"error":"read_only_server"}"#,
            false,
        )
        .await;
    }

    // DNS rebinding guard
    if !is_allowed_host(req.headers.get("host").map(|s| s.as_str()), bind_addr) {
        return write_simple_response(
            &mut stream,
            "421 Misdirected Request",
            "application/json",
            "",
            br#"{"error":"invalid_host"}"#,
            req.method == "HEAD",
        )
        .await;
    }

    // CORS / Origin guard
    if !is_allowed_origin(req.headers.get("origin").map(|s| s.as_str()), bind_addr) {
        return write_simple_response(
            &mut stream,
            "403 Forbidden",
            "application/json",
            "",
            br#"{"error":"invalid_origin"}"#,
            req.method == "HEAD",
        )
        .await;
    }

    let head_only = req.method == "HEAD";
    let (path, since_opt) = parse_query_since(&req.path);

    match path {
        "/" | "/index.html" => {
            write_simple_response(
                &mut stream,
                "200 OK",
                "text/html; charset=utf-8",
                "",
                INDEX_HTML.as_bytes(),
                head_only,
            )
            .await
        }
        "/healthz" => {
            let body = format!(
                r#"{{"status":"ok","readonly":true,"version":"{}"}}"#,
                env!("CARGO_PKG_VERSION")
            );
            write_simple_response(
                &mut stream,
                "200 OK",
                "application/json",
                "",
                body.as_bytes(),
                head_only,
            )
            .await
        }
        "/state.json" => {
            let json = hub.snapshot_json();
            write_simple_response(
                &mut stream,
                "200 OK",
                "application/json",
                "",
                json.as_bytes(),
                head_only,
            )
            .await
        }
        "/history.json" => {
            let payload = hub.history_payload();
            let body = serde_json::to_vec(&payload).unwrap_or_else(|_| b"{}".to_vec());
            write_simple_response(
                &mut stream,
                "200 OK",
                "application/json",
                "",
                &body,
                head_only,
            )
            .await
        }
        "/logs.json" => {
            let body = if let Some(since) = since_opt {
                let (latest_seq, events) = hub.events_since(since);
                serde_json::to_vec(&serde_json::json!({
                    "latest_seq": latest_seq,
                    "events": events,
                }))
            } else {
                let events = hub.all_events();
                let latest_seq = events.last().map(|e| e.seq).unwrap_or(0);
                serde_json::to_vec(&serde_json::json!({
                    "latest_seq": latest_seq,
                    "events": events,
                }))
            }
            .unwrap_or_else(|_| b"{}".to_vec());
            write_simple_response(
                &mut stream,
                "200 OK",
                "application/json",
                "",
                &body,
                head_only,
            )
            .await
        }
        "/events" => {
            let _ = stream.set_nodelay(true);
            let headers = "HTTP/1.1 200 OK\r\n\
                Content-Type: text/event-stream\r\n\
                Cache-Control: no-store\r\n\
                Connection: keep-alive\r\n\
                X-Accel-Buffering: no\r\n\r\n";
            stream.write_all(headers.as_bytes()).await?;
            stream.flush().await?;
            if head_only {
                return Ok(());
            }

            let (mut last_ver, init_json) = hub.snapshot_json_since(0).unwrap_or_else(|| (0, hub.snapshot_json()));
            let init_frame = format!("event: state\ndata: {}\n\n", init_json);
            if stream.write_all(init_frame.as_bytes()).await.is_err() {
                return Ok(());
            }

            let (mut last_seq, init_logs) = hub.events_since(0);
            if !init_logs.is_empty() {
                if let Ok(json) = serde_json::to_string(&init_logs) {
                    let frame = format!("event: logs\ndata: {}\n\n", json);
                    if stream.write_all(frame.as_bytes()).await.is_err() {
                        return Ok(());
                    }
                }
            }
            let _ = stream.flush().await;

            let mut ticker = tokio::time::interval(Duration::from_millis(SSE_TICK_MS));
            let mut last_keepalive = Instant::now();
            loop {
                ticker.tick().await;
                let mut wrote = false;
                if let Some((ver, json)) = hub.snapshot_json_since(last_ver) {
                    last_ver = ver;
                    let frame = format!("event: state\ndata: {}\n\n", json);
                    if stream.write_all(frame.as_bytes()).await.is_err() {
                        break;
                    }
                    wrote = true;
                }
                let (new_seq, batch) = hub.events_since(last_seq);
                if !batch.is_empty() {
                    last_seq = new_seq;
                    if let Ok(json) = serde_json::to_string(&batch) {
                        let frame = format!("event: logs\ndata: {}\n\n", json);
                        if stream.write_all(frame.as_bytes()).await.is_err() {
                            break;
                        }
                        wrote = true;
                    }
                }
                if !wrote && last_keepalive.elapsed() >= Duration::from_secs(SSE_KEEPALIVE_SECS) {
                    if stream.write_all(b": keepalive\n\n").await.is_err() {
                        break;
                    }
                    wrote = true;
                }
                if wrote {
                    last_keepalive = Instant::now();
                    if stream.flush().await.is_err() {
                        break;
                    }
                }
            }
            Ok(())
        }
        _ => {
            write_simple_response(
                &mut stream,
                "404 Not Found",
                "application/json",
                "",
                br#"{"error":"not_found"}"#,
                head_only,
            )
            .await
        }
    }
}

pub fn parse_bind_addr(bind: &str) -> Option<SocketAddr> {
    bind.parse::<SocketAddr>().ok()
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::io::AsyncReadExt;

    async fn send_raw(addr: SocketAddr, req: &str) -> String {
        let mut s = TcpStream::connect(addr).await.unwrap();
        s.write_all(req.as_bytes()).await.unwrap();
        s.flush().await.unwrap();
        let mut buf = Vec::new();
        let _ = tokio::time::timeout(Duration::from_secs(2), s.read_to_end(&mut buf)).await;
        String::from_utf8_lossy(&buf).into_owned()
    }

    #[test]
    fn host_and_origin_validation_blocks_rebinding() {
        assert!(is_allowed_host(Some("127.0.0.1:8787"), "127.0.0.1:8787"));
        assert!(is_allowed_host(Some("localhost:8787"), "127.0.0.1:8787"));
        assert!(is_allowed_host(Some("[::1]:8787"), "127.0.0.1:8787"));
        assert!(!is_allowed_host(Some("evil.com"), "127.0.0.1:8787"));
        assert!(!is_allowed_host(Some("192.168.1.5:8787"), "127.0.0.1:8787"));
        assert!(!is_allowed_host(None, "127.0.0.1:8787"));

        assert!(is_allowed_origin(None, "127.0.0.1:8787"));
        assert!(is_allowed_origin(Some("http://127.0.0.1:8787"), "127.0.0.1:8787"));
        assert!(is_allowed_origin(Some("http://localhost:3000"), "127.0.0.1:8787"));
        assert!(!is_allowed_origin(Some("https://evil.com"), "127.0.0.1:8787"));
    }

    #[tokio::test]
    async fn read_only_endpoints_and_guards_work() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let hub = Arc::new(TelemetryHub::new("maker_taker", "HYPE", "HYPEUSDT", true));
        hub.push_event("INFO", "TEST", "ENGINE", "boot ok");
        let bind_str = addr.to_string();
        let hub_c = hub.clone();
        tokio::spawn(async move {
            run_web_server_on_listener(listener, bind_str, hub_c).await;
        });

        let resp_post = send_raw(
            addr,
            &format!("POST /state.json HTTP/1.1\r\nHost: {addr}\r\nConnection: close\r\n\r\n"),
        )
        .await;
        assert!(resp_post.starts_with("HTTP/1.1 405 Method Not Allowed"));

        let resp_evil_host = send_raw(
            addr,
            "GET /state.json HTTP/1.1\r\nHost: evil.com\r\nConnection: close\r\n\r\n",
        )
        .await;
        assert!(resp_evil_host.starts_with("HTTP/1.1 421 Misdirected Request"));

        let resp_evil_origin = send_raw(
            addr,
            &format!("GET /state.json HTTP/1.1\r\nHost: {addr}\r\nOrigin: https://evil.com\r\nConnection: close\r\n\r\n"),
        )
        .await;
        assert!(resp_evil_origin.starts_with("HTTP/1.1 403 Forbidden"));

        let resp_health = send_raw(
            addr,
            &format!("GET /healthz HTTP/1.1\r\nHost: {addr}\r\nConnection: close\r\n\r\n"),
        )
        .await;
        assert!(resp_health.starts_with("HTTP/1.1 200 OK"));
        assert!(resp_health.contains("\"readonly\":true"));

        let resp_state = send_raw(
            addr,
            &format!("GET /state.json HTTP/1.1\r\nHost: {addr}\r\nConnection: close\r\n\r\n"),
        )
        .await;
        assert!(resp_state.starts_with("HTTP/1.1 200 OK"));
        assert!(resp_state.contains("\"symbol_hl\":\"HYPE\""));

        let resp_hist = send_raw(
            addr,
            &format!("GET /history.json HTTP/1.1\r\nHost: {addr}\r\nConnection: close\r\n\r\n"),
        )
        .await;
        assert!(resp_hist.starts_with("HTTP/1.1 200 OK"));
        assert!(resp_hist.contains("\"sample_interval_ms\":1000"));

        let resp_logs = send_raw(
            addr,
            &format!("GET /logs.json HTTP/1.1\r\nHost: {addr}\r\nConnection: close\r\n\r\n"),
        )
        .await;
        assert!(resp_logs.starts_with("HTTP/1.1 200 OK"));
        assert!(resp_logs.contains("\"boot ok\""));

        let resp_root = send_raw(
            addr,
            &format!("GET / HTTP/1.1\r\nHost: {addr}\r\nConnection: close\r\n\r\n"),
        )
        .await;
        assert!(resp_root.starts_with("HTTP/1.1 200 OK"));
        assert!(resp_root.contains("READ-ONLY"));
    }
}
