#![cfg(unix)]

use serde_json::{Value, json};
use std::net::SocketAddr;
use std::os::unix::fs::PermissionsExt;
use std::path::Path;
use std::process::Stdio;
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};

async fn allocate_loopback_addr() -> SocketAddr {
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind ephemeral loopback");
    listener.local_addr().expect("local addr")
}

async fn wait_for_tcp_ready(
    addr: SocketAddr,
    child: &mut tokio::process::Child,
    timeout: Duration,
) {
    let deadline = tokio::time::Instant::now() + timeout;
    loop {
        if TcpStream::connect(addr).await.is_ok() {
            return;
        }
        if let Some(status) = child.try_wait().expect("poll daemon child") {
            let mut err_buf = String::new();
            if let Some(mut stderr) = child.stderr.take() {
                let _ = stderr.read_to_string(&mut err_buf).await;
            }
            panic!(
                "daemon exited prematurely with {status} before HTTP listener at {addr} became ready; stderr:\n{err_buf}"
            );
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "direct HTTP listener at {addr} did not become ready within {timeout:?}"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

async fn send_raw_http(addr: SocketAddr, raw_request: &str) -> (u16, String, String) {
    let mut stream = TcpStream::connect(addr).await.expect("connect loopback HTTP");
    stream.write_all(raw_request.as_bytes()).await.expect("write HTTP request");
    stream.flush().await.expect("flush HTTP request");
    let mut raw = Vec::new();
    stream.read_to_end(&mut raw).await.expect("read HTTP response");
    let text = String::from_utf8(raw).expect("UTF-8 HTTP response");
    let (head, body) = text.split_once("\r\n\r\n").expect("HTTP header/body separator");
    let status_line = head.lines().next().expect("HTTP status line");
    let code: u16 = status_line
        .split_whitespace()
        .nth(1)
        .expect("HTTP status code")
        .parse()
        .expect("numeric HTTP status code");
    (code, head.to_string(), body.to_string())
}

async fn post_mcp(
    addr: SocketAddr,
    token: Option<&str>,
    payload: &Value,
) -> (u16, String, String) {
    let body = serde_json::to_string(payload).expect("serialize JSON-RPC");
    let auth_header = match token {
        Some(t) => format!("Authorization: Bearer {t}\r\n"),
        None => String::new(),
    };
    let req = format!(
        "POST /mcp HTTP/1.1\r\nHost: {addr}\r\nContent-Type: application/json\r\n{auth_header}Content-Length: {}\r\nConnection: close\r\n\r\n{body}",
        body.len()
    );
    send_raw_http(addr, &req).await
}

fn write_token_file(dir: &Path, name: &str, token: &str, mode: u32) -> std::path::PathBuf {
    let path = dir.join(name);
    std::fs::write(&path, format!("{token}\n")).expect("write token file");
    std::fs::set_permissions(&path, std::fs::Permissions::from_mode(mode))
        .expect("chmod token file");
    path
}

#[tokio::test]
async fn direct_http_daemon_handles_auth_discover_stateless_rpc_and_zero_discover_spam() {
    let binary = env!("CARGO_BIN_EXE_telegram-personal-mcp");
    let temp = tempfile::tempdir().expect("tempdir");
    let daemon_dir = temp.path().join("daemon");
    let state_db = temp.path().join("state.sqlite");
    let cache_db = temp.path().join("message-cache.sqlite");
    let token = "direct-http-test-token-0123456789abcdef";
    let token_path = write_token_file(temp.path(), "http-auth.token", token, 0o600);
    let addr = allocate_loopback_addr().await;

    let mut child = tokio::process::Command::new(binary)
        .arg("--demo")
        .arg("--state-db-path")
        .arg(&state_db)
        .arg("--message-cache-db-path")
        .arg(&cache_db)
        .arg("--read-only-socket")
        .arg("off")
        .arg("--http-listen")
        .arg(addr.to_string())
        .arg("--http-auth-token-file")
        .arg(&token_path)
        .arg("daemon")
        .env("TELEGRAM_MCP_DAEMON_DIR", &daemon_dir)
        .env_remove("TELEGRAM_API_ID")
        .env_remove("TELEGRAM_API_HASH")
        .env_remove("TELEGRAM_MCP_SESSION_PATH")
        .env_remove("TELEGRAM_MCP_SESSION_CACHE_DIR")
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::piped())
        .kill_on_drop(true)
        .spawn()
        .expect("spawn daemon with direct HTTP listener");

    wait_for_tcp_ready(addr, &mut child, Duration::from_secs(30)).await;

    // 1. Missing or invalid Bearer token -> 401 Unauthorized with WWW-Authenticate.
    let discover_req = json!({"jsonrpc": "2.0", "id": 1, "method": "server/discover", "params": {}});
    let (status, head, _) = post_mcp(addr, None, &discover_req).await;
    assert_eq!(status, 401);
    assert!(head.to_ascii_lowercase().contains("www-authenticate: bearer"));

    let (status, _, _) = post_mcp(addr, Some("wrong-token-0000000000000000"), &discover_req).await;
    assert_eq!(status, 401);

    // 2. DNS rebinding / external Host or Origin -> 403 Forbidden.
    let evil_host_req = format!(
        "POST /mcp HTTP/1.1\r\nHost: evil.example.com:{}\r\nAuthorization: Bearer {token}\r\nContent-Type: application/json\r\nContent-Length: 2\r\nConnection: close\r\n\r\n{{}}",
        addr.port()
    );
    let (status, _, _) = send_raw_http(addr, &evil_host_req).await;
    assert_eq!(status, 403);

    let evil_origin_req = format!(
        "POST /mcp HTTP/1.1\r\nHost: {addr}\r\nOrigin: https://evil.example.com\r\nAuthorization: Bearer {token}\r\nContent-Type: application/json\r\nContent-Length: 2\r\nConnection: close\r\n\r\n{{}}"
    );
    let (status, _, _) = send_raw_http(addr, &evil_origin_req).await;
    assert_eq!(status, 403);

    // 3. `server/discover` succeeds cleanly with 200 OK and MCP 2026-07-28 payload.
    let (status, _, body) = post_mcp(addr, Some(token), &discover_req).await;
    assert_eq!(status, 200);
    let discover: Value = serde_json::from_str(&body).expect("parse discover JSON");
    assert_eq!(discover["id"], json!(1));
    assert_eq!(discover["result"]["resultType"], json!("complete"));
    assert!(
        discover["result"]["supportedVersions"]
            .as_array()
            .expect("supportedVersions array")
            .iter()
            .any(|v| v.as_str() == Some("2026-07-28"))
    );
    assert!(discover["result"]["capabilities"]["tools"].is_object());

    // 4. Stateless `tools/list` and `tools/call` work immediately without prior `initialize`.
    let list_req = json!({"jsonrpc": "2.0", "id": 2, "method": "tools/list", "params": {}});
    let (status, _, body) = post_mcp(addr, Some(token), &list_req).await;
    assert_eq!(status, 200);
    let list_resp: Value = serde_json::from_str(&body).expect("parse tools/list JSON");
    let tools = list_resp["result"]["tools"].as_array().expect("tools array");
    assert!(!tools.is_empty(), "tools/list should return compact tool catalog");

    let call_req = json!({
        "jsonrpc": "2.0",
        "id": 3,
        "method": "tools/call",
        "params": { "name": "health", "arguments": {} }
    });
    let (status, _, body) = post_mcp(addr, Some(token), &call_req).await;
    assert_eq!(status, 200);
    let call_resp: Value = serde_json::from_str(&body).expect("parse tools/call JSON");
    assert_eq!(call_resp["id"], json!(3));
    assert_eq!(call_resp["result"]["isError"], json!(false));

    // 5. Protocol methods: `initialize`, `notifications/initialized`, `ping`, `GET`, `DELETE`, `404`.
    let init_req = json!({
        "jsonrpc": "2.0",
        "id": 4,
        "method": "initialize",
        "params": {
            "protocolVersion": "2025-06-18",
            "capabilities": {},
            "clientInfo": { "name": "e2e", "version": "1" }
        }
    });
    let (status, _, body) = post_mcp(addr, Some(token), &init_req).await;
    assert_eq!(status, 200);
    let init_resp: Value = serde_json::from_str(&body).expect("parse initialize JSON");
    assert_eq!(init_resp["result"]["protocolVersion"], json!("2025-06-18"));

    let notif = json!({"jsonrpc": "2.0", "method": "notifications/initialized"});
    let (status, _, _) = post_mcp(addr, Some(token), &notif).await;
    assert_eq!(status, 202);

    let (status, _, _) = send_raw_http(
        addr,
        &format!("GET /mcp HTTP/1.1\r\nHost: {addr}\r\nAuthorization: Bearer {token}\r\nConnection: close\r\n\r\n"),
    )
    .await;
    assert_eq!(status, 405);

    let (status, _, _) = send_raw_http(
        addr,
        &format!("DELETE /mcp HTTP/1.1\r\nHost: {addr}\r\nAuthorization: Bearer {token}\r\nConnection: close\r\n\r\n"),
    )
    .await;
    assert_eq!(status, 204);

    let (status, _, _) = send_raw_http(
        addr,
        &format!("POST /unknown HTTP/1.1\r\nHost: {addr}\r\nAuthorization: Bearer {token}\r\nContent-Type: application/json\r\nContent-Length: 2\r\nConnection: close\r\n\r\n{{}}"),
    )
    .await;
    assert_eq!(status, 404);

    // 6. Concurrent requests succeed cleanly (8 parallel calls).
    let mut handles = Vec::new();
    for idx in 10..18 {
        let tok = token.to_string();
        handles.push(tokio::spawn(async move {
            let req = json!({"jsonrpc": "2.0", "id": idx, "method": "tools/list", "params": {}});
            let (code, _, raw) = post_mcp(addr, Some(&tok), &req).await;
            assert_eq!(code, 200);
            let parsed: Value = serde_json::from_str(&raw).expect("concurrent JSON");
            assert_eq!(parsed["id"], json!(idx));
            assert!(parsed["result"]["tools"].is_array());
        }));
    }
    for handle in handles {
        handle.await.expect("concurrent task");
    }

    // 7. Verify daemon.log has ZERO `-32601` / `server/discover` WARN spam.
    let log_path = daemon_dir.join("daemon.log");
    let log_text = std::fs::read_to_string(&log_path).unwrap_or_default();
    assert!(
        !log_text.contains("-32601") && !log_text.contains("server/discover"),
        "daemon.log must not contain -32601 server/discover spam, got:\n{log_text}"
    );

    let _ = child.kill().await;
    let _ = child.wait().await;
}

#[tokio::test]
async fn direct_http_daemon_fails_closed_on_non_loopback_or_insecure_token() {
    let binary = env!("CARGO_BIN_EXE_telegram-personal-mcp");
    let temp = tempfile::tempdir().expect("tempdir");

    // Non-loopback bind address must exit non-zero before starting daemon.
    let out = tokio::process::Command::new(binary)
        .arg("--demo")
        .arg("--http-listen")
        .arg("0.0.0.0:19723")
        .arg("daemon")
        .env("TELEGRAM_MCP_DAEMON_DIR", temp.path().join("d1"))
        .output()
        .await
        .expect("run non-loopback check");
    assert!(!out.status.success(), "0.0.0.0 bind must fail closed");

    // World-readable 0644 token file must exit non-zero.
    let bad_token = write_token_file(temp.path(), "bad.token", "super-secret-token-123456", 0o644);
    let out = tokio::process::Command::new(binary)
        .arg("--demo")
        .arg("--http-listen")
        .arg("127.0.0.1:19724")
        .arg("--http-auth-token-file")
        .arg(&bad_token)
        .arg("daemon")
        .env("TELEGRAM_MCP_DAEMON_DIR", temp.path().join("d2"))
        .output()
        .await
        .expect("run bad-perms check");
    assert!(!out.status.success(), "0644 token file must fail closed");
}
