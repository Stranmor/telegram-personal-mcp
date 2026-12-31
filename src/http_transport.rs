#![cfg_attr(
    test,
    allow(
        clippy::arithmetic_side_effects,
        clippy::cast_possible_truncation,
        clippy::cast_possible_wrap,
        clippy::expect_used,
        clippy::indexing_slicing,
        clippy::panic,
        clippy::unwrap_used,
    )
)]

//! Built-in direct loopback HTTP/JSON-RPC 2.0 transport for `telegram-personal-mcp`.
//!
//! Replaces the multi-hop `mcp-stdio-supervisor` + stdio-client shim chain with a
//! single in-process listener on `127.0.0.1` / `[::1]` sharing the daemon's `McpServer`
//! and `TelegramBackend` directly (1 hop instead of 4, 0 supervisor processes).

use crate::daemon::{ConnectionLimiter, DEFAULT_MAX_CONCURRENT_CONNECTIONS};
use crate::mcp::McpServer;
use rmcp::ServiceExt;
use serde_json::{Value, json};
use std::fs;
use std::io;
use std::net::SocketAddr;
use std::os::unix::fs::MetadataExt;
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;
use tokio::io::{AsyncBufReadExt, AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt, BufReader, BufWriter};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{OwnedSemaphorePermit, watch};
use tokio::task::JoinSet;
use zeroize::Zeroizing;

pub const MAX_HTTP_HEADER_BYTES: usize = 16 * 1024;
pub const MAX_HTTP_BODY_BYTES: usize = 4 * 1024 * 1024;
pub const DEFAULT_HTTP_IO_TIMEOUT: Duration = Duration::from_secs(15);
pub const DEFAULT_HTTP_REQUEST_TIMEOUT: Duration = Duration::from_secs(120);
const HTTP_SHUTDOWN_GRACE_PERIOD: Duration = Duration::from_secs(15);
const DUPLEX_BUFFER_BYTES: usize = 64 * 1024;
const SUPPORTED_HTTP_PROTOCOL_VERSIONS: &[&str] = &["2026-07-28", "2025-11-25", "2025-06-18"];

unsafe extern "C" {
    fn geteuid() -> u32;
}

fn effective_uid() -> u32 {
    // SAFETY: `geteuid` has no preconditions and always returns the process effective UID.
    unsafe { geteuid() }
}

/// Configuration for the built-in loopback HTTP/JSON-RPC listener.
#[derive(Clone, Debug)]
pub struct HttpListenConfig {
    pub bind_addr: SocketAddr,
    pub auth_token: Option<Arc<Zeroizing<String>>>,
    pub max_connections: usize,
    pub io_timeout: Duration,
    pub request_timeout: Duration,
}

impl HttpListenConfig {
    /// Construct a validated loopback-only HTTP listener configuration.
    pub fn new(
        bind_addr: SocketAddr,
        auth_token: Option<Arc<Zeroizing<String>>>,
    ) -> io::Result<Self> {
        if !bind_addr.ip().is_loopback() {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                format!(
                    "HTTP listener address {bind_addr} must be a loopback address (127.0.0.1 or ::1)"
                ),
            ));
        }
        Ok(Self {
            bind_addr,
            auth_token,
            max_connections: DEFAULT_MAX_CONCURRENT_CONNECTIONS,
            io_timeout: DEFAULT_HTTP_IO_TIMEOUT,
            request_timeout: DEFAULT_HTTP_REQUEST_TIMEOUT,
        })
    }

    #[must_use]
    pub fn with_max_connections(mut self, max_connections: usize) -> Self {
        self.max_connections = max_connections.max(1);
        self
    }

    #[must_use]
    pub fn with_timeouts(mut self, io_timeout: Duration, request_timeout: Duration) -> Self {
        self.io_timeout = if io_timeout.is_zero() {
            Duration::from_millis(1)
        } else {
            io_timeout
        };
        self.request_timeout = if request_timeout.is_zero() {
            Duration::from_millis(1)
        } else {
            request_timeout
        };
        self
    }
}

/// Load and validate an owner-only (`0600`) HTTP Bearer token file fail-closed.
pub fn load_http_auth_token(path: &Path) -> io::Result<Zeroizing<String>> {
    if !path.is_absolute() {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "HTTP auth token file path must be absolute",
        ));
    }
    let metadata = fs::symlink_metadata(path)?;
    if metadata.file_type().is_symlink() {
        return Err(io::Error::new(
            io::ErrorKind::PermissionDenied,
            "HTTP auth token file must not be a symlink",
        ));
    }
    if !metadata.file_type().is_file() {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "HTTP auth token file must be a regular file",
        ));
    }
    if metadata.uid() != effective_uid() {
        return Err(io::Error::new(
            io::ErrorKind::PermissionDenied,
            "HTTP auth token file is not owned by the current user",
        ));
    }
    if metadata.mode() & 0o077 != 0 {
        return Err(io::Error::new(
            io::ErrorKind::PermissionDenied,
            "HTTP auth token file must be owner-only (0600)",
        ));
    }
    let raw = Zeroizing::new(fs::read_to_string(path)?);
    let token = raw.trim_end_matches(['\r', '\n']);
    if token.len() < 16 {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "HTTP auth token must be at least 16 characters",
        ));
    }
    if !token.bytes().all(|byte| (0x21..=0x7E).contains(&byte)) {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "HTTP auth token must contain only visible ASCII characters without whitespace",
        ));
    }
    Ok(Zeroizing::new(token.to_owned()))
}

/// Bind the loopback TCP listener after enforcing the loopback-only invariant.
pub async fn bind_loopback_http_listener(config: &HttpListenConfig) -> io::Result<TcpListener> {
    if !config.bind_addr.ip().is_loopback() {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "HTTP listener address must be loopback",
        ));
    }
    TcpListener::bind(config.bind_addr).await
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum HttpMethod {
    Post,
    Get,
    Delete,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum HttpStatus {
    Ok,
    Accepted,
    NoContent,
    BadRequest,
    Unauthorized,
    Forbidden,
    NotFound,
    MethodNotAllowed,
    RequestTimeout,
    LengthRequired,
    PayloadTooLarge,
    ServiceUnavailable,
    HttpVersionNotSupported,
}

impl HttpStatus {
    #[must_use]
    pub const fn code(self) -> u16 {
        match self {
            Self::Ok => 200,
            Self::Accepted => 202,
            Self::NoContent => 204,
            Self::BadRequest => 400,
            Self::Unauthorized => 401,
            Self::Forbidden => 403,
            Self::NotFound => 404,
            Self::MethodNotAllowed => 405,
            Self::RequestTimeout => 408,
            Self::LengthRequired => 411,
            Self::PayloadTooLarge => 413,
            Self::ServiceUnavailable => 503,
            Self::HttpVersionNotSupported => 505,
        }
    }

    #[must_use]
    pub const fn reason(self) -> &'static str {
        match self {
            Self::Ok => "OK",
            Self::Accepted => "Accepted",
            Self::NoContent => "No Content",
            Self::BadRequest => "Bad Request",
            Self::Unauthorized => "Unauthorized",
            Self::Forbidden => "Forbidden",
            Self::NotFound => "Not Found",
            Self::MethodNotAllowed => "Method Not Allowed",
            Self::RequestTimeout => "Request Timeout",
            Self::LengthRequired => "Length Required",
            Self::PayloadTooLarge => "Payload Too Large",
            Self::ServiceUnavailable => "Service Unavailable",
            Self::HttpVersionNotSupported => "HTTP Version Not Supported",
        }
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct HttpRequestHead {
    pub method: HttpMethod,
    pub target: String,
    pub host: Option<String>,
    pub origin: Option<String>,
    pub authorization: Option<String>,
    pub content_length: Option<usize>,
    pub chunked: bool,
    pub content_type: Option<String>,
}

fn is_http_token_byte(byte: u8) -> bool {
    matches!(
        byte,
        b'!' | b'#'
            | b'$'
            | b'%'
            | b'&'
            | b'\''
            | b'*'
            | b'+'
            | b'-'
            | b'.'
            | b'^'
            | b'_'
            | b'`'
            | b'|'
            | b'~'
            | b'0'..=b'9'
            | b'A'..=b'Z'
            | b'a'..=b'z'
    )
}

/// Constant-time byte-slice equality to prevent timing leaks on Bearer tokens.
#[must_use]
pub fn constant_time_eq(a: &[u8], b: &[u8]) -> bool {
    let max_len = a.len().max(b.len());
    let mut diff = a.len() ^ b.len();
    for idx in 0..max_len {
        let ab = a.get(idx).copied().unwrap_or(0);
        let bb = b.get(idx).copied().unwrap_or(0);
        diff |= usize::from(ab ^ bb);
    }
    diff == 0
}

fn is_loopback_hostname(host: &str) -> bool {
    host == "127.0.0.1" || host.eq_ignore_ascii_case("localhost") || host == "::1"
}

fn split_host_port(authority: &str) -> Option<(&str, Option<u16>)> {
    if authority.is_empty() || authority.bytes().any(|b| b.is_ascii_whitespace() || b == b'@') {
        return None;
    }
    if let Some(rest) = authority.strip_prefix('[') {
        let (ipv6, tail) = rest.split_once(']')?;
        if tail.is_empty() {
            return Some((ipv6, None));
        }
        let port_str = tail.strip_prefix(':')?;
        if port_str.is_empty() || !port_str.bytes().all(|b| b.is_ascii_digit()) {
            return None;
        }
        let port = port_str.parse::<u16>().ok()?;
        return Some((ipv6, Some(port)));
    }
    if let Some((host, port_str)) = authority.rsplit_once(':') {
        if host.contains(':') {
            return None;
        }
        if port_str.is_empty() || !port_str.bytes().all(|b| b.is_ascii_digit()) {
            return None;
        }
        let port = port_str.parse::<u16>().ok()?;
        return Some((host, Some(port)));
    }
    Some((authority, None))
}

/// Validate `Host` header against loopback DNS-rebinding attacks.
pub fn validate_http_host(host: Option<&str>, bound_port: u16) -> Result<(), HttpStatus> {
    let raw = host.map(str::trim).filter(|s| !s.is_empty()).ok_or(HttpStatus::BadRequest)?;
    let (hostname, port) = split_host_port(raw).ok_or(HttpStatus::Forbidden)?;
    if !is_loopback_hostname(hostname) {
        return Err(HttpStatus::Forbidden);
    }
    match port {
        Some(p) if p == bound_port => Ok(()),
        None if bound_port == 80 => Ok(()),
        _ => Err(HttpStatus::Forbidden),
    }
}

/// Validate optional `Origin` header: if present, must be a loopback origin.
pub fn validate_http_origin(origin: Option<&str>) -> Result<(), HttpStatus> {
    let Some(raw) = origin else {
        return Ok(());
    };
    let trimmed = raw.trim();
    let authority = trimmed
        .strip_prefix("http://")
        .or_else(|| trimmed.strip_prefix("https://"))
        .ok_or(HttpStatus::Forbidden)?;
    if authority.contains('/') || authority.contains('?') || authority.contains('#') {
        return Err(HttpStatus::Forbidden);
    }
    let (hostname, _port) = split_host_port(authority).ok_or(HttpStatus::Forbidden)?;
    if !is_loopback_hostname(hostname) {
        return Err(HttpStatus::Forbidden);
    }
    Ok(())
}

/// Validate `Authorization: Bearer <token>` in constant time.
pub fn validate_bearer_authorization(
    authorization: Option<&str>,
    expected_token: &str,
) -> Result<(), HttpStatus> {
    let raw = authorization.ok_or(HttpStatus::Unauthorized)?;
    let (scheme, token) = raw.split_once(' ').ok_or(HttpStatus::Unauthorized)?;
    if !scheme.eq_ignore_ascii_case("bearer") || token.is_empty() {
        return Err(HttpStatus::Unauthorized);
    }
    if !constant_time_eq(token.as_bytes(), expected_token.as_bytes()) {
        return Err(HttpStatus::Unauthorized);
    }
    Ok(())
}

/// Parse an HTTP/1.1 request head (without body) fail-closed.
pub fn parse_http_request_head(head: &str) -> Result<HttpRequestHead, HttpStatus> {
    let mut lines = head.split("\r\n");
    let request_line = lines.next().ok_or(HttpStatus::BadRequest)?;
    let mut parts = request_line.split(' ');
    let method_raw = parts.next().ok_or(HttpStatus::BadRequest)?;
    let target = parts.next().ok_or(HttpStatus::BadRequest)?.to_owned();
    let version = parts.next().ok_or(HttpStatus::BadRequest)?;
    if parts.next().is_some()
        || method_raw.is_empty()
        || target.is_empty()
        || version.is_empty()
        || !target.starts_with('/')
    {
        return Err(HttpStatus::BadRequest);
    }
    let method = match method_raw {
        "POST" => HttpMethod::Post,
        "GET" => HttpMethod::Get,
        "DELETE" => HttpMethod::Delete,
        _ => return Err(HttpStatus::MethodNotAllowed),
    };
    if version != "HTTP/1.1" {
        return Err(HttpStatus::HttpVersionNotSupported);
    }

    let mut host = None;
    let mut origin = None;
    let mut authorization = None;
    let mut content_length = None;
    let mut chunked = false;
    let mut content_type = None;

    for line in lines {
        if line.is_empty() {
            continue;
        }
        let (name, value) = line.split_once(':').ok_or(HttpStatus::BadRequest)?;
        let name = name.trim();
        if name.is_empty() || !name.bytes().all(is_http_token_byte) {
            return Err(HttpStatus::BadRequest);
        }
        let value = value.trim().to_owned();
        match name.to_ascii_lowercase().as_str() {
            "host" => {
                if host.is_some() {
                    return Err(HttpStatus::BadRequest);
                }
                host = Some(value);
            },
            "origin" => {
                if origin.is_some() {
                    return Err(HttpStatus::Forbidden);
                }
                origin = Some(value);
            },
            "authorization" => {
                if authorization.is_some() {
                    return Err(HttpStatus::Unauthorized);
                }
                authorization = Some(value);
            },
            "content-length" => {
                if content_length.is_some() {
                    return Err(HttpStatus::BadRequest);
                }
                if value.is_empty() || !value.bytes().all(|byte| byte.is_ascii_digit()) {
                    return Err(HttpStatus::BadRequest);
                }
                match value.parse::<usize>() {
                    Ok(length) => content_length = Some(length),
                    Err(_) => return Err(HttpStatus::PayloadTooLarge),
                }
            },
            "transfer-encoding" => {
                if value.split(',').any(|token| token.trim().eq_ignore_ascii_case("chunked")) {
                    chunked = true;
                } else {
                    return Err(HttpStatus::BadRequest);
                }
            },
            "content-type" => {
                content_type = Some(value);
            },
            _ => {},
        }
    }

    Ok(HttpRequestHead {
        method,
        target,
        host,
        origin,
        authorization,
        content_length,
        chunked,
        content_type,
    })
}

async fn read_http_request_head<R>(reader: &mut BufReader<R>) -> Result<HttpRequestHead, HttpStatus>
where
    R: AsyncRead + Unpin,
{
    let mut raw = Vec::with_capacity(512);
    loop {
        let mut byte = [0_u8; 1];
        reader.read_exact(&mut byte).await.map_err(|_| HttpStatus::BadRequest)?;
        raw.push(byte[0]);
        if raw.len() > MAX_HTTP_HEADER_BYTES {
            return Err(HttpStatus::BadRequest);
        }
        if raw.len() >= 4
            && raw.get(raw.len().saturating_sub(4)..).is_some_and(|tail| tail == b"\r\n\r\n")
        {
            break;
        }
    }
    let head = String::from_utf8(raw).map_err(|_| HttpStatus::BadRequest)?;
    parse_http_request_head(&head)
}

async fn write_http_response<W>(
    writer: &mut BufWriter<W>,
    status: HttpStatus,
    body: Option<&[u8]>,
) -> io::Result<()>
where
    W: AsyncWrite + Unpin,
{
    let length = body.map_or(0, <[u8]>::len);
    let mut head = format!(
        "HTTP/1.1 {} {}\r\ncontent-type: application/json\r\ncontent-length: {length}\r\nconnection: close\r\n",
        status.code(),
        status.reason()
    );
    if status == HttpStatus::MethodNotAllowed {
        head.push_str("allow: POST, GET, DELETE\r\n");
    }
    if status == HttpStatus::Unauthorized {
        head.push_str("www-authenticate: Bearer realm=\"telegram-personal-mcp\"\r\n");
    }
    head.push_str("\r\n");
    writer.write_all(head.as_bytes()).await?;
    if let Some(body) = body {
        writer.write_all(body).await?;
    }
    writer.flush().await?;
    Ok(())
}

fn json_rpc_error(id: &Value, code: i64, message: impl Into<String>) -> Value {
    json!({
        "jsonrpc": "2.0",
        "id": id,
        "error": {
            "code": code,
            "message": message.into(),
        }
    })
}

fn negotiate_initialize_response(server: &McpServer, id: &Value, request: &Value) -> Value {
    let requested_version = request
        .get("params")
        .and_then(|params| params.get("protocolVersion"))
        .and_then(Value::as_str);
    let protocol_version = requested_version
        .filter(|version| SUPPORTED_HTTP_PROTOCOL_VERSIONS.contains(version))
        .unwrap_or("2025-11-25");
    let info = rmcp::ServerHandler::get_info(server);
    let server_info = json!({
        "name": info.server_info.name,
        "version": info.server_info.version,
    });
    let mut result = json!({
        "protocolVersion": protocol_version,
        "capabilities": { "tools": {} },
        "serverInfo": server_info,
    });
    if let Some(instructions) = info.instructions
        && let Some(obj) = result.as_object_mut()
    {
        obj.insert("instructions".to_string(), Value::String(instructions));
    }
    json!({
        "jsonrpc": "2.0",
        "id": id,
        "result": result,
    })
}

/// Dispatch a single JSON-RPC 2.0 request directly against an in-process `McpServer`.
///
/// Protocol discovery (`server/discover`), `ping`, and `initialize` complete directly in
/// microseconds. Tool and protocol RPCs (`tools/list`, `tools/call`, etc.) run over an
/// in-memory `tokio::io::duplex` stream with automatic stateless bootstrap — 1 hop,
/// 0 external processes, full `rmcp` protocol fidelity.
pub async fn dispatch_json_rpc_direct(
    server: &McpServer,
    request: Value,
    request_timeout: Duration,
) -> Value {
    let id = request.get("id").cloned().unwrap_or(Value::Null);
    let Some(method) = request.get("method").and_then(Value::as_str) else {
        return json_rpc_error(&id, -32_600, "Invalid JSON-RPC request: missing method");
    };

    match method {
        "server/discover" => json!({
            "jsonrpc": "2.0",
            "id": id,
            "result": server.server_discover_payload(),
        }),
        "ping" => json!({
            "jsonrpc": "2.0",
            "id": id,
            "result": {},
        }),
        "initialize" => negotiate_initialize_response(server, &id, &request),
        _ => dispatch_via_in_memory_rmcp(server.clone(), request, &id, request_timeout).await,
    }
}

async fn dispatch_via_in_memory_rmcp(
    server: McpServer,
    request: Value,
    expected_id: &Value,
    request_timeout: Duration,
) -> Value {
    let (client_half, server_half) = tokio::io::duplex(DUPLEX_BUFFER_BYTES);
    let server_task = tokio::spawn(async move {
        if let Ok(running) = server.serve(server_half).await {
            let _ = running.waiting().await;
        }
    });

    let result = tokio::time::timeout(request_timeout, async move {
        let (read_half, mut write_half) = tokio::io::split(client_half);
        let mut reader = BufReader::new(read_half);

        // Synthetic stateless bootstrap so direct `tools/list` and `tools/call`
        // succeed on the very first HTTP call without a prior client handshake.
        let init_req = b"{\"jsonrpc\":\"2.0\",\"id\":\"__http_init__\",\"method\":\"initialize\",\"params\":{\"protocolVersion\":\"2025-11-25\",\"capabilities\":{},\"clientInfo\":{\"name\":\"telegram-personal-mcp-http\",\"version\":\"1\"}}}\n";
        write_half.write_all(init_req).await.map_err(|e| e.to_string())?;
        write_half.flush().await.map_err(|e| e.to_string())?;

        let mut line = String::new();
        loop {
            line.clear();
            let n = reader.read_line(&mut line).await.map_err(|e| e.to_string())?;
            if n == 0 {
                return Err("in-process MCP server closed during initialize".to_string());
            }
            if let Ok(val) = serde_json::from_str::<Value>(line.trim())
                && val.get("id").and_then(Value::as_str) == Some("__http_init__")
            {
                break;
            }
        }

        let initialized_notif = b"{\"jsonrpc\":\"2.0\",\"method\":\"notifications/initialized\"}\n";
        write_half.write_all(initialized_notif).await.map_err(|e| e.to_string())?;

        let mut encoded = serde_json::to_vec(&request).map_err(|e| e.to_string())?;
        encoded.push(b'\n');
        write_half.write_all(&encoded).await.map_err(|e| e.to_string())?;
        write_half.flush().await.map_err(|e| e.to_string())?;

        loop {
            line.clear();
            let n = reader.read_line(&mut line).await.map_err(|e| e.to_string())?;
            if n == 0 {
                return Err("in-process MCP server closed before returning response".to_string());
            }
            let trimmed = line.trim();
            if trimmed.is_empty() {
                continue;
            }
            let parsed: Value = serde_json::from_str(trimmed).map_err(|e| e.to_string())?;
            if parsed.get("id") == Some(expected_id) {
                return Ok(parsed);
            }
        }
    })
    .await;

    server_task.abort();
    let _ = server_task.await;

    match result {
        Ok(Ok(response)) => response,
        Ok(Err(message)) => json_rpc_error(expected_id, -32_603, message),
        Err(_) => json_rpc_error(
            expected_id,
            -32_603,
            format!("HTTP MCP request timed out after {}ms", request_timeout.as_millis()),
        ),
    }
}

async fn handle_http_connection(
    stream: TcpStream,
    peer: SocketAddr,
    bound_port: u16,
    server: McpServer,
    config: HttpListenConfig,
    _permit: OwnedSemaphorePermit,
) {
    if !peer.ip().is_loopback() {
        tracing::warn!(%peer, "rejecting non-loopback HTTP MCP connection");
        return;
    }
    let (read_half, write_half) = stream.into_split();
    let mut reader = BufReader::new(read_half);
    let mut writer = BufWriter::new(write_half);

    let head = match tokio::time::timeout(config.io_timeout, read_http_request_head(&mut reader))
        .await
    {
        Ok(Ok(head)) => head,
        Ok(Err(status)) => {
            let _ = write_http_response(&mut writer, status, None).await;
            return;
        },
        Err(_) => {
            let _ = write_http_response(&mut writer, HttpStatus::RequestTimeout, None).await;
            return;
        },
    };

    if let Err(status) = validate_http_host(head.host.as_deref(), bound_port) {
        let _ = write_http_response(&mut writer, status, None).await;
        return;
    }
    if let Err(status) = validate_http_origin(head.origin.as_deref()) {
        let _ = write_http_response(&mut writer, status, None).await;
        return;
    }
    if let Some(expected_token) = &config.auth_token
        && let Err(status) =
            validate_bearer_authorization(head.authorization.as_deref(), expected_token.as_str())
    {
        let _ = write_http_response(&mut writer, status, None).await;
        return;
    }

    if head.target != "/mcp" {
        let _ = write_http_response(&mut writer, HttpStatus::NotFound, None).await;
        return;
    }

    match head.method {
        HttpMethod::Get => {
            let _ = write_http_response(&mut writer, HttpStatus::MethodNotAllowed, None).await;
            return;
        },
        HttpMethod::Delete => {
            let _ = write_http_response(&mut writer, HttpStatus::NoContent, None).await;
            return;
        },
        HttpMethod::Post => {},
    }

    if head.chunked {
        let _ = write_http_response(&mut writer, HttpStatus::BadRequest, None).await;
        return;
    }
    let Some(content_length) = head.content_length else {
        let _ = write_http_response(&mut writer, HttpStatus::LengthRequired, None).await;
        return;
    };
    if content_length > MAX_HTTP_BODY_BYTES {
        let _ = write_http_response(&mut writer, HttpStatus::PayloadTooLarge, None).await;
        return;
    }
    let media_type = head
        .content_type
        .as_deref()
        .unwrap_or_default()
        .split(';')
        .next()
        .unwrap_or_default()
        .trim();
    if !media_type.eq_ignore_ascii_case("application/json") {
        let _ = write_http_response(&mut writer, HttpStatus::BadRequest, None).await;
        return;
    }

    let mut body = vec![0_u8; content_length];
    match tokio::time::timeout(config.io_timeout, reader.read_exact(&mut body)).await {
        Ok(Ok(_)) => {},
        Ok(Err(_)) => {
            let _ = write_http_response(&mut writer, HttpStatus::BadRequest, None).await;
            return;
        },
        Err(_) => {
            let _ = write_http_response(&mut writer, HttpStatus::RequestTimeout, None).await;
            return;
        },
    }

    let request: Value = match serde_json::from_slice::<Value>(&body) {
        Ok(value) if value.is_object() => value,
        _ => {
            let _ = write_http_response(&mut writer, HttpStatus::BadRequest, None).await;
            return;
        },
    };
    if request.get("jsonrpc").and_then(Value::as_str) != Some("2.0") {
        let _ = write_http_response(&mut writer, HttpStatus::BadRequest, None).await;
        return;
    }
    let Some(method) = request.get("method").and_then(Value::as_str) else {
        let _ = write_http_response(&mut writer, HttpStatus::BadRequest, None).await;
        return;
    };
    if method.is_empty() {
        let _ = write_http_response(&mut writer, HttpStatus::BadRequest, None).await;
        return;
    }

    // Notifications (no `id` or `notifications/*`) return 202 Accepted immediately.
    if request.get("id").is_none() || method.starts_with("notifications/") {
        let _ = write_http_response(&mut writer, HttpStatus::Accepted, None).await;
        return;
    }

    let response = dispatch_json_rpc_direct(&server, request, config.request_timeout).await;
    match serde_json::to_vec(&response) {
        Ok(encoded) => {
            let _ = write_http_response(&mut writer, HttpStatus::Ok, Some(&encoded)).await;
        },
        Err(_) => {
            let fallback = json_rpc_error(
                &Value::Null,
                -32_603,
                "failed to serialize HTTP JSON-RPC response",
            );
            let encoded = serde_json::to_vec(&fallback).unwrap_or_default();
            let _ = write_http_response(&mut writer, HttpStatus::Ok, Some(&encoded)).await;
        },
    }
}

/// Accept loop for the direct loopback HTTP/JSON-RPC listener with bounded concurrency
/// and graceful shutdown draining.
pub async fn run_http_accept_loop(
    server: McpServer,
    listener: TcpListener,
    mut shutdown_rx: watch::Receiver<bool>,
    config: HttpListenConfig,
) -> Option<io::Error> {
    let bound_port = match listener.local_addr() {
        Ok(addr) => addr.port(),
        Err(error) => return Some(error),
    };
    let limiter = ConnectionLimiter::new(config.max_connections);
    let mut connections = JoinSet::new();

    let accept_error = loop {
        if *shutdown_rx.borrow() {
            break None;
        }
        tokio::select! {
            changed = shutdown_rx.changed() => {
                if changed.is_err() || *shutdown_rx.borrow() {
                    break None;
                }
            }
            completed = connections.join_next(), if !connections.is_empty() => {
                if completed.is_some_and(|result| result.is_err()) {
                    tracing::warn!("HTTP MCP connection task ended unexpectedly");
                }
            }
            accepted = listener.accept() => {
                match accepted {
                    Ok((stream, peer)) => {
                        match limiter.try_acquire() {
                            Some(permit) => {
                                connections.spawn(handle_http_connection(
                                    stream,
                                    peer,
                                    bound_port,
                                    server.clone(),
                                    config.clone(),
                                    permit,
                                ));
                            },
                            None => {
                                tracing::warn!(
                                    max_connections = limiter.max_connections(),
                                    "HTTP MCP connection limit reached; returning 503"
                                );
                                tokio::spawn(async move {
                                    let (_, write_half) = stream.into_split();
                                    let mut writer = BufWriter::new(write_half);
                                    let _ = write_http_response(
                                        &mut writer,
                                        HttpStatus::ServiceUnavailable,
                                        None,
                                    )
                                    .await;
                                });
                            },
                        }
                    },
                    Err(error) => {
                        if matches!(
                            error.kind(),
                            io::ErrorKind::Interrupted
                                | io::ErrorKind::WouldBlock
                                | io::ErrorKind::ConnectionAborted
                                | io::ErrorKind::ConnectionReset
                        ) {
                            continue;
                        }
                        break Some(error);
                    },
                }
            }
        }
    };

    let drained = tokio::time::timeout(HTTP_SHUTDOWN_GRACE_PERIOD, async {
        while connections.join_next().await.is_some() {}
    })
    .await;
    if drained.is_err() {
        connections.abort_all();
        while connections.join_next().await.is_some() {}
    }

    accept_error
}

#[cfg(test)]
mod tests {
    use super::*;
    use proptest::prelude::*;
    use std::os::unix::fs::{PermissionsExt, symlink};

    #[test]
    fn http_listen_config_rejects_non_loopback_bind_addr() {
        let addr: SocketAddr = "0.0.0.0:9723".parse().unwrap();
        let err = HttpListenConfig::new(addr, None).unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::InvalidInput);

        let lan: SocketAddr = "192.168.1.50:9723".parse().unwrap();
        assert!(HttpListenConfig::new(lan, None).is_err());

        let v4_lo: SocketAddr = "127.0.0.1:9723".parse().unwrap();
        assert!(HttpListenConfig::new(v4_lo, None).is_ok());

        let v6_lo: SocketAddr = "[::1]:9723".parse().unwrap();
        assert!(HttpListenConfig::new(v6_lo, None).is_ok());
    }

    #[test]
    fn load_http_auth_token_enforces_owner_only_regular_file_and_length() {
        let dir = tempfile::tempdir().unwrap();
        let token_path = dir.path().join("http-auth.token");
        fs::write(&token_path, "super-secret-token-123456\n").unwrap();

        // World-readable file must fail closed.
        fs::set_permissions(&token_path, fs::Permissions::from_mode(0o644)).unwrap();
        let err = load_http_auth_token(&token_path).unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::PermissionDenied);

        // Symlink must fail closed even if target is 0600.
        fs::set_permissions(&token_path, fs::Permissions::from_mode(0o600)).unwrap();
        let link_path = dir.path().join("link.token");
        symlink(&token_path, &link_path).unwrap();
        let err = load_http_auth_token(&link_path).unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::PermissionDenied);

        // Valid 0600 token succeeds and strips trailing newline.
        let loaded = load_http_auth_token(&token_path).unwrap();
        assert_eq!(loaded.as_str(), "super-secret-token-123456");

        // Short token fails closed.
        let short_path = dir.path().join("short.token");
        fs::write(&short_path, "short\n").unwrap();
        fs::set_permissions(&short_path, fs::Permissions::from_mode(0o600)).unwrap();
        assert_eq!(load_http_auth_token(&short_path).unwrap_err().kind(), io::ErrorKind::InvalidData);
    }

    proptest! {
        #[test]
        fn pbt_validate_http_host_accepts_only_loopback_with_exact_port(
            port in 1024u16..65000u16,
            other_port in 1024u16..65000u16,
            ext_host in "[a-z]{3,12}\\.(com|net|org|evil)",
        ) {
            prop_assert_eq!(validate_http_host(Some(&format!("127.0.0.1:{port}")), port), Ok(()));
            prop_assert_eq!(validate_http_host(Some(&format!("localhost:{port}")), port), Ok(()));
            prop_assert_eq!(validate_http_host(Some(&format!("[::1]:{port}")), port), Ok(()));
            prop_assert_eq!(
                validate_http_host(Some(&format!("{ext_host}:{port}")), port),
                Err(HttpStatus::Forbidden)
            );
            if other_port != port {
                prop_assert_eq!(
                    validate_http_host(Some(&format!("127.0.0.1:{other_port}")), port),
                    Err(HttpStatus::Forbidden)
                );
            }
        }

        #[test]
        fn pbt_validate_http_origin_rejects_external_origins(
            ext_host in "[a-z]{3,12}\\.(com|net|org|evil)",
            port in 1024u16..65000u16,
        ) {
            prop_assert_eq!(validate_http_origin(None), Ok(()));
            prop_assert_eq!(validate_http_origin(Some(&format!("http://127.0.0.1:{port}"))), Ok(()));
            prop_assert_eq!(validate_http_origin(Some(&format!("http://localhost:{port}"))), Ok(()));
            prop_assert_eq!(validate_http_origin(Some(&format!("http://[::1]:{port}"))), Ok(()));
            prop_assert_eq!(
                validate_http_origin(Some(&format!("https://{ext_host}"))),
                Err(HttpStatus::Forbidden)
            );
            prop_assert_eq!(
                validate_http_origin(Some(&format!("http://{ext_host}:{port}"))),
                Err(HttpStatus::Forbidden)
            );
        }

        #[test]
        fn pbt_bearer_auth_accepts_exact_token_and_rejects_mutations(
            token in "[A-Za-z0-9._~+-]{16,48}",
            other in "[A-Za-z0-9._~+-]{16,48}",
        ) {
            let valid_header = format!("Bearer {token}");
            prop_assert_eq!(validate_bearer_authorization(Some(&valid_header), &token), Ok(()));
            prop_assert_eq!(validate_bearer_authorization(None, &token), Err(HttpStatus::Unauthorized));
            prop_assert_eq!(
                validate_bearer_authorization(Some(&format!("Basic {token}")), &token),
                Err(HttpStatus::Unauthorized)
            );
            if other != token {
                prop_assert_eq!(
                    validate_bearer_authorization(Some(&format!("Bearer {other}")), &token),
                    Err(HttpStatus::Unauthorized)
                );
            }
        }

        #[test]
        fn pbt_constant_time_eq_matches_slice_equality(a in proptest::collection::vec(any::<u8>(), 0..64), b in proptest::collection::vec(any::<u8>(), 0..64)) {
            prop_assert_eq!(constant_time_eq(&a, &b), a == b);
        }

        #[test]
        fn pbt_parse_http_head_rejects_duplicate_critical_headers(
            port in 1024u16..65000u16,
            len in 1usize..1024usize,
        ) {
            let dup_host = format!(
                "POST /mcp HTTP/1.1\r\nHost: 127.0.0.1:{port}\r\nHost: evil.com:{port}\r\nContent-Length: {len}\r\n\r\n"
            );
            prop_assert_eq!(parse_http_request_head(&dup_host), Err(HttpStatus::BadRequest));

            let dup_len = format!(
                "POST /mcp HTTP/1.1\r\nHost: 127.0.0.1:{port}\r\nContent-Length: {len}\r\nContent-Length: {len}\r\n\r\n"
            );
            prop_assert_eq!(parse_http_request_head(&dup_len), Err(HttpStatus::BadRequest));

            let dup_auth = format!(
                "POST /mcp HTTP/1.1\r\nHost: 127.0.0.1:{port}\r\nAuthorization: Bearer aaaaaaaaaaaaaaaa\r\nAuthorization: Bearer bbbbbbbbbbbbbbbb\r\n\r\n"
            );
            prop_assert_eq!(parse_http_request_head(&dup_auth), Err(HttpStatus::Unauthorized));
        }
    }
}
