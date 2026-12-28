//! Local speech recognition for the transcription tools.
//!
//! `messages.transcribeAudio` is no longer the transcription authority of this
//! server: it spends the account's Premium quota or trial limit, is missing on
//! some accounts, and answers an empty string instead of an error when it
//! cannot recognise anything. A voice or video note is downloaded to a private
//! temporary file and recognised primarily through the warm host HTTP gateway
//! (`voice-asr-gateway.service`, `POST /v1/transcribe?format=json&punctuation=true&itn=true`),
//! falling back to the Hermes CLI (`hermes nexus transcribe --backend auto`)
//! when the HTTP gateway is unavailable (connection failure, timeout, or 5xx).
//!
//! Both paths share the same deterministic `local:<sha256[:16]>` identity and
//! non-empty text validation, so a broken or silent recogniser is always a
//! typed failure instead of an empty transcription that looks like success.

use std::ffi::OsString;
use std::path::{Path, PathBuf};
use std::process::{ExitStatus, Stdio};
use std::time::Duration;

use serde::Deserialize;
use sha2::{Digest, Sha256};
use tokio::io::AsyncReadExt;
use tokio::process::Command;
use tokio::time::timeout;
use uuid::Uuid;

use crate::domain::AudioTranscriptionSummary;
use crate::fs_security::restrict_private_directory;
use crate::telegram::TelegramError;

/// Backend name printed by the CLI log line
/// `Local Russian ASR engine ready model="gigaam-v3-rnnt"`.
pub const ENGINE: &str = "gigaam-v3-rnnt";

/// Provider label carried by every transcription receipt produced here.
pub const PROVIDER: &str = "local:gigaam-v3-rnnt";

/// Primary warm HTTP ASR gateway endpoint override (set to `off`/`none`/`0` to disable).
pub const GATEWAY_URL_ENV: &str = "VOICE_ASR_GATEWAY_URL";

/// Default warm HTTP ASR gateway endpoint shared with `work-tg-gateway`.
pub const DEFAULT_GATEWAY_URL: &str =
    "http://127.0.0.1:9877/v1/transcribe?format=json&punctuation=true&itn=true";

/// Warm HTTP ASR gateway request timeout override in whole seconds.
pub const GATEWAY_TIMEOUT_ENV: &str = "VOICE_ASR_GATEWAY_TIMEOUT_SECONDS";

pub const DEFAULT_GATEWAY_TIMEOUT_SECONDS: u64 = 30;

pub const MAX_GATEWAY_TIMEOUT_SECONDS: u64 = 300;

/// Explicit CLI override; the first lookup step of the fallback call contract.
pub const BIN_ENV: &str = "HERMES_ASR_BIN";

/// Per-clip wall-clock budget for CLI fallback; override with whole seconds.
pub const TIMEOUT_ENV: &str = "HERMES_ASR_TIMEOUT_SECONDS";

pub const DEFAULT_TIMEOUT_SECONDS: u64 = 180;

pub const MAX_TIMEOUT_SECONDS: u64 = 3_600;

/// A voice or video note is small; this bound refuses an accidental document
/// before its bytes are pulled from Telegram.
pub const MAX_MEDIA_BYTES: u64 = 64 * 1024 * 1024;

/// Prefix of the deterministic transcription identity.
pub const LOCAL_ID_PREFIX: &str = "local:";

/// Hex characters of the media SHA-256 kept in [`LOCAL_ID_PREFIX`] identities.
pub const LOCAL_ID_HEX_LEN: usize = 16;

/// Binary name looked up in `PATH` and `~/.local/bin`.
const BINARY_NAME: &str = "hermes";

const STDERR_TAIL_CHARS: usize = 300;

const GATEWAY_TRANSCRIBE_PATH: &str = "/v1/transcribe?format=json&punctuation=true&itn=true";

/// Resolved local recogniser: warm HTTP gateway (primary) plus CLI fallback.
#[derive(Debug, Clone)]
pub struct LocalAsr {
    gateway_url: Option<String>,
    gateway_timeout: Duration,
    http_client: Option<reqwest::Client>,
    binary: Option<PathBuf>,
    timeout: Duration,
}

/// One recognised clip.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LocalTranscript {
    pub text: String,
    pub word_count: usize,
    /// `local:<16 hex digits of the media SHA-256>`; stable across calls.
    pub transcription_id: String,
}

/// Private per-call directory holding the downloaded media and CLI output.
pub struct MediaWorkspace {
    dir: PathBuf,
}

impl MediaWorkspace {
    pub fn create() -> Result<Self, TelegramError> {
        let dir =
            std::env::temp_dir().join(format!("telegram-personal-mcp-asr-{}", Uuid::new_v4()));
        std::fs::create_dir_all(&dir)?;
        restrict_private_directory(&dir)?;
        Ok(Self { dir })
    }

    /// Path of the downloaded media inside the workspace.
    pub fn media_path(&self) -> PathBuf {
        self.dir.join("media")
    }
}

impl Drop for MediaWorkspace {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.dir);
    }
}

impl LocalAsr {
    /// Construct a CLI-only recogniser (used directly by CLI contract tests).
    pub fn new(binary: PathBuf, timeout: Duration) -> Self {
        Self {
            gateway_url: None,
            gateway_timeout: Duration::from_secs(DEFAULT_GATEWAY_TIMEOUT_SECONDS),
            http_client: None,
            binary: Some(binary),
            timeout,
        }
    }

    /// Configure the primary warm HTTP ASR gateway on top of an existing [`LocalAsr`].
    pub fn with_gateway(mut self, gateway_url: Option<String>, gateway_timeout: Duration) -> Self {
        self.gateway_url = gateway_url.map(|url| normalize_gateway_url(&url));
        self.gateway_timeout = gateway_timeout;
        self.http_client = self.gateway_url.as_ref().and_then(|_| build_gateway_client(gateway_timeout));
        self
    }

    /// Construct a gateway-only recogniser without a CLI fallback binary.
    pub fn gateway_only(gateway_url: String, gateway_timeout: Duration) -> Self {
        let normalized = normalize_gateway_url(&gateway_url);
        let http_client = build_gateway_client(gateway_timeout);
        Self {
            gateway_url: Some(normalized),
            gateway_timeout,
            http_client,
            binary: None,
            timeout: Duration::from_secs(DEFAULT_TIMEOUT_SECONDS),
        }
    }

    /// Resolve the warm HTTP gateway and optional CLI fallback from the real environment.
    pub fn discover() -> Result<Self, TelegramError> {
        Self::discover_from_env(|name| std::env::var_os(name))
    }

    /// Resolve the warm HTTP gateway and CLI fallback from an injectable environment.
    pub fn discover_from_env<E>(mut env: E) -> Result<Self, TelegramError>
    where
        E: FnMut(&str) -> Option<OsString>,
    {
        let gateway_url = gateway_url_from_env(&mut env);
        let gateway_timeout = gateway_timeout_from_env(&mut env);
        let cli_timeout = timeout_from_env(&mut env);
        let explicit_bin_set = env(BIN_ENV).is_some_and(|value| !value.is_empty());

        let binary = match resolve_binary(&mut env) {
            Ok(path) => Some(path),
            Err(err) if explicit_bin_set || gateway_url.is_none() => return Err(err),
            Err(_) => None,
        };

        let http_client = gateway_url.as_ref().and_then(|_| build_gateway_client(gateway_timeout));
        Ok(Self { gateway_url, gateway_timeout, http_client, binary, timeout: cli_timeout })
    }

    pub fn gateway_url(&self) -> Option<&str> {
        self.gateway_url.as_deref()
    }

    pub fn gateway_timeout(&self) -> Duration {
        self.gateway_timeout
    }

    pub fn binary(&self) -> Option<&Path> {
        self.binary.as_deref()
    }

    pub fn timeout(&self) -> Duration {
        self.timeout
    }

    /// Recognise one media file via the warm HTTP gateway (primary), falling
    /// back to the local CLI if the gateway is unavailable.
    pub async fn transcribe(&self, media: &Path) -> Result<LocalTranscript, TelegramError> {
        let transcription_id = format!("{LOCAL_ID_PREFIX}{}", media_fingerprint(media).await?);

        if let Some(gateway_url) = self.gateway_url.as_deref() {
            match self.transcribe_via_gateway(gateway_url, media, &transcription_id).await {
                Ok(transcript) => return Ok(transcript),
                Err(GatewayOutcome::Fatal(err)) => return Err(err),
                Err(GatewayOutcome::Fallback(err)) => {
                    if self.binary.is_some() {
                        tracing::warn!(
                            gateway_url,
                            error = %err,
                            "warm voice-asr-gateway unavailable; falling back to local CLI"
                        );
                    } else {
                        return Err(err);
                    }
                },
            }
        }

        self.transcribe_via_cli(media, transcription_id).await
    }

    async fn transcribe_via_gateway(
        &self,
        gateway_url: &str,
        media: &Path,
        transcription_id: &str,
    ) -> Result<LocalTranscript, GatewayOutcome> {
        let audio_bytes = tokio::fs::read(media)
            .await
            .map_err(|error| GatewayOutcome::Fatal(TelegramError::Io(error)))?;

        let client = match self.http_client.clone().or_else(|| build_gateway_client(self.gateway_timeout)) {
            Some(client) => client,
            None => {
                return Err(GatewayOutcome::Fallback(TelegramError::AsrFailed(
                    "could not initialize HTTP client for voice-asr-gateway".to_string(),
                )));
            },
        };

        let response = client
            .post(gateway_url)
            .header(reqwest::header::CONTENT_TYPE, "application/octet-stream")
            .body(audio_bytes)
            .send()
            .await
            .map_err(|error| {
                if error.is_timeout() {
                    GatewayOutcome::Fallback(TelegramError::AsrTimeout {
                        seconds: self.gateway_timeout.as_secs(),
                    })
                } else {
                    GatewayOutcome::Fallback(TelegramError::AsrFailed(format!(
                        "voice-asr-gateway request to {gateway_url} failed: {error}"
                    )))
                }
            })?;

        let status = response.status();
        let raw_body = response.bytes().await.map_err(|error| {
            if error.is_timeout() {
                GatewayOutcome::Fallback(TelegramError::AsrTimeout {
                    seconds: self.gateway_timeout.as_secs(),
                })
            } else {
                GatewayOutcome::Fallback(TelegramError::AsrFailed(format!(
                    "failed reading voice-asr-gateway response body: {error}"
                )))
            }
        })?;

        if !status.is_success() {
            let detail = format!(
                "voice-asr-gateway returned HTTP {}; body tail: {}",
                status.as_u16(),
                stderr_tail(&raw_body)
            );
            let err = TelegramError::AsrFailed(detail);
            return if status.is_server_error() {
                Err(GatewayOutcome::Fallback(err))
            } else {
                Err(GatewayOutcome::Fatal(err))
            };
        }

        parse_gateway_transcript_json(&raw_body, gateway_url, transcription_id)
    }

    async fn transcribe_via_cli(
        &self,
        media: &Path,
        transcription_id: String,
    ) -> Result<LocalTranscript, TelegramError> {
        let binary = self.binary.as_deref().ok_or_else(|| {
            TelegramError::AsrBinaryMissing(format!(
                "{BIN_ENV} is not set and `{BINARY_NAME}` is not available for fallback"
            ))
        })?;
        let workspace = MediaWorkspace::create()?;
        let output_path = workspace.dir.join("transcript.json");
        self.run_cli(binary, media, &output_path).await?;
        let raw = tokio::fs::read(&output_path).await.map_err(|error| {
            TelegramError::AsrFailed(format!(
                "the local ASR wrote no transcript to {}: {error}",
                output_path.display()
            ))
        })?;
        let parsed: CliTranscript = serde_json::from_slice(&raw).map_err(|error| {
            TelegramError::AsrFailed(format!("the local ASR wrote unreadable JSON: {error}"))
        })?;
        let text = parsed.text.trim().to_string();
        if text.is_empty() {
            return Err(TelegramError::EmptyTranscript(format!(
                "{} produced no text for non-empty audio",
                binary.display()
            )));
        }
        Ok(LocalTranscript { text, word_count: parsed.words.len(), transcription_id })
    }

    async fn run_cli(&self, binary: &Path, media: &Path, output: &Path) -> Result<(), TelegramError> {
        let mut command = Command::new(binary);
        command
            .args(["nexus", "transcribe"])
            .arg("--input")
            .arg(media)
            .arg("--output")
            .arg(output)
            .args(["--format", "json", "--backend", "auto"])
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .kill_on_drop(true);
        let child = command.spawn().map_err(|error| {
            if error.kind() == std::io::ErrorKind::NotFound {
                TelegramError::AsrBinaryMissing(format!(
                    "{} is not an executable file anymore",
                    binary.display()
                ))
            } else {
                TelegramError::AsrFailed(format!(
                    "could not start {}: {error}",
                    binary.display()
                ))
            }
        })?;
        let finished = match timeout(self.timeout, child.wait_with_output()).await {
            Ok(Ok(finished)) => finished,
            Ok(Err(error)) => {
                return Err(TelegramError::AsrFailed(format!(
                    "could not collect the exit status of {}: {error}",
                    binary.display()
                )));
            },
            Err(_) => {
                return Err(TelegramError::AsrTimeout { seconds: self.timeout.as_secs() });
            },
        };
        if !finished.status.success() {
            return Err(TelegramError::AsrFailed(format!(
                "{} {} ; stderr tail: {}",
                binary.display(),
                status_text(&finished.status),
                stderr_tail(&finished.stderr)
            )));
        }
        Ok(())
    }
}

enum GatewayOutcome {
    /// Gateway is unreachable, timed out, returned 5xx, or emitted unreadable JSON -> try CLI fallback.
    Fallback(TelegramError),
    /// Deterministic failure (empty transcript, 4xx client error, local IO) -> return immediately.
    Fatal(TelegramError),
}

fn build_gateway_client(timeout: Duration) -> Option<reqwest::Client> {
    reqwest::Client::builder().no_proxy().timeout(timeout).build().ok()
}

#[derive(Deserialize)]
struct CliTranscript {
    text: String,
    #[serde(default)]
    words: Vec<serde_json::Value>,
}

#[derive(Deserialize)]
struct GatewayTranscript {
    #[serde(default)]
    text: Option<String>,
    #[serde(default)]
    transcript: Option<String>,
    #[serde(default)]
    words: Vec<serde_json::Value>,
}

fn parse_gateway_transcript_json(
    raw: &[u8],
    gateway_url: &str,
    transcription_id: &str,
) -> Result<LocalTranscript, GatewayOutcome> {
    let parsed: GatewayTranscript = serde_json::from_slice(raw).map_err(|error| {
        GatewayOutcome::Fallback(TelegramError::AsrFailed(format!(
            "voice-asr-gateway at {gateway_url} returned unreadable JSON: {error}"
        )))
    })?;
    let text = parsed
        .text
        .or(parsed.transcript)
        .unwrap_or_default()
        .trim()
        .to_string();
    if text.is_empty() {
        return Err(GatewayOutcome::Fatal(TelegramError::EmptyTranscript(format!(
            "voice-asr-gateway at {gateway_url} produced no text for non-empty audio"
        ))));
    }
    let word_count = if !parsed.words.is_empty() {
        parsed.words.len()
    } else {
        text.split_whitespace().count()
    };
    Ok(LocalTranscript {
        text,
        word_count,
        transcription_id: transcription_id.to_string(),
    })
}

/// Normalize a gateway URL: base URLs like `http://127.0.0.1:9877` automatically
/// receive `/v1/transcribe?format=json&punctuation=true&itn=true`, while URLs
/// that already target `/v1/transcribe` are preserved verbatim.
pub fn normalize_gateway_url(raw: &str) -> String {
    let trimmed = raw.trim();
    if trimmed.contains("/v1/transcribe") {
        trimmed.to_string()
    } else {
        format!("{}{GATEWAY_TRANSCRIBE_PATH}", trimmed.trim_end_matches('/'))
    }
}

/// Resolve the warm HTTP ASR gateway URL from the environment.
///
/// Unset -> [`DEFAULT_GATEWAY_URL`]. Empty or `off`/`none`/`disabled`/`0`/`false` -> `None`.
pub fn gateway_url_from_env<E>(mut env: E) -> Option<String>
where
    E: FnMut(&str) -> Option<OsString>,
{
    let Some(raw) = env(GATEWAY_URL_ENV) else {
        return Some(DEFAULT_GATEWAY_URL.to_string());
    };
    let text = raw.to_string_lossy();
    let trimmed = text.trim();
    if trimmed.is_empty()
        || matches!(
            trimmed.to_ascii_lowercase().as_str(),
            "off" | "none" | "disabled" | "0" | "false"
        )
    {
        return None;
    }
    Some(normalize_gateway_url(trimmed))
}

/// Read the warm HTTP ASR gateway timeout from the environment, bounded to a usable range.
pub fn gateway_timeout_from_env<E>(mut env: E) -> Duration
where
    E: FnMut(&str) -> Option<OsString>,
{
    let seconds = env(GATEWAY_TIMEOUT_ENV)
        .and_then(|value| value.to_str().and_then(|value| value.trim().parse::<u64>().ok()))
        .unwrap_or(DEFAULT_GATEWAY_TIMEOUT_SECONDS)
        .clamp(1, MAX_GATEWAY_TIMEOUT_SECONDS);
    Duration::from_secs(seconds)
}

/// Resolve the CLI as the shared call contract requires: `HERMES_ASR_BIN`,
/// then `hermes` in `PATH`, then `~/.local/bin/hermes`.
///
/// A set but unusable override fails closed instead of silently falling
/// through to another binary.
pub fn resolve_binary<E>(mut env: E) -> Result<PathBuf, TelegramError>
where
    E: FnMut(&str) -> Option<OsString>,
{
    if let Some(explicit) = env(BIN_ENV).filter(|value| !value.is_empty()) {
        let path = PathBuf::from(explicit);
        if path.is_file() {
            return Ok(path);
        }
        return Err(TelegramError::AsrBinaryMissing(format!(
            "{BIN_ENV} points at {}, which is not a file",
            path.display()
        )));
    }
    let mut path_entries = 0_usize;
    if let Some(path_value) = env("PATH") {
        for directory in std::env::split_paths(&path_value) {
            if directory.as_os_str().is_empty() {
                continue;
            }
            path_entries += 1;
            let candidate = directory.join(BINARY_NAME);
            if candidate.is_file() {
                return Ok(candidate);
            }
        }
    }
    if let Some(home) = env("HOME").map(PathBuf::from) {
        let candidate = home.join(".local/bin").join(BINARY_NAME);
        if candidate.is_file() {
            return Ok(candidate);
        }
    }
    Err(TelegramError::AsrBinaryMissing(format!(
        "{BIN_ENV} is not set and `{BINARY_NAME}` is not in PATH ({path_entries} directories) or ~/.local/bin"
    )))
}

/// Read the per-clip timeout from the environment, bounded to a usable range.
pub fn timeout_from_env<E>(mut env: E) -> Duration
where
    E: FnMut(&str) -> Option<OsString>,
{
    let seconds = env(TIMEOUT_ENV)
        .and_then(|value| value.to_str().and_then(|value| value.trim().parse::<u64>().ok()))
        .unwrap_or(DEFAULT_TIMEOUT_SECONDS)
        .clamp(1, MAX_TIMEOUT_SECONDS);
    Duration::from_secs(seconds)
}

/// Build the tool receipt from a media file that is already on disk.
///
/// Kept apart from the MTProto download so the local path is exercisable
/// without a network or a Telegram session.
pub async fn transcribe_downloaded_media(
    chat_id: &str,
    message_id: i32,
    media: &Path,
    asr: &LocalAsr,
) -> Result<AudioTranscriptionSummary, TelegramError> {
    let transcript = asr.transcribe(media).await?;
    tracing::debug!(
        chat_id,
        message_id,
        provider = PROVIDER,
        words = transcript.word_count,
        "recognised audio on this host"
    );
    Ok(AudioTranscriptionSummary {
        chat_id: chat_id.to_string(),
        message_id,
        transcription_id: transcript.transcription_id,
        text: transcript.text,
        pending: false,
        trial_remains_num: None,
        trial_remains_until_unix: None,
        provider: PROVIDER.to_string(),
    })
}

/// First [`LOCAL_ID_HEX_LEN`] hex digits of the media SHA-256.
async fn media_fingerprint(media: &Path) -> Result<String, TelegramError> {
    let mut file = tokio::fs::File::open(media).await?;
    let mut hasher = Sha256::new();
    let mut buffer = vec![0_u8; 64 * 1024];
    loop {
        let read = file.read(&mut buffer).await?;
        if read == 0 {
            break;
        }
        hasher.update(buffer.get(..read).unwrap_or_default());
    }
    let digest = hasher.finalize();
    let mut fingerprint = String::with_capacity(LOCAL_ID_HEX_LEN);
    for byte in digest.iter().take(LOCAL_ID_HEX_LEN / 2) {
        fingerprint.push_str(&format!("{byte:02x}"));
    }
    Ok(fingerprint)
}

fn status_text(status: &ExitStatus) -> String {
    match status.code() {
        Some(code) => format!("exited with code {code}"),
        None => "was terminated by a signal".to_string(),
    }
}

/// Last [`STDERR_TAIL_CHARS`] characters of the CLI diagnostics, collapsed to
/// one line so a failure message stays readable.
fn stderr_tail(stderr: &[u8]) -> String {
    let text = String::from_utf8_lossy(stderr);
    let collapsed = text.split_whitespace().collect::<Vec<_>>().join(" ");
    if collapsed.is_empty() {
        return "(no stderr output)".to_string();
    }
    let characters: Vec<char> = collapsed.chars().collect();
    let start = characters.len().saturating_sub(STDERR_TAIL_CHARS);
    characters.into_iter().skip(start).collect()
}

/// Validate a transcription identity: a canonical positive decimal Telegram id
/// or a local `local:<16 lowercase hex>` fingerprint.
pub fn is_local_transcription_id(value: &str) -> bool {
    let Some(fingerprint) = value.strip_prefix(LOCAL_ID_PREFIX) else {
        return false;
    };
    fingerprint.len() == LOCAL_ID_HEX_LEN
        && fingerprint.bytes().all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::os::unix::fs::PermissionsExt;

    struct Script {
        dir: tempfile::TempDir,
    }

    impl Script {
        fn new(body: &str) -> Self {
            let dir = tempfile::tempdir().expect("tempdir");
            // The documented binary name, so a PATH lookup finds it too.
            let path = dir.path().join("hermes");
            std::fs::write(&path, body).expect("write fake CLI");
            std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o700))
                .expect("chmod fake CLI");
            Self { dir }
        }

        fn path(&self) -> PathBuf {
            self.dir.path().join("hermes")
        }

        /// The fake CLI is resolved through `HERMES_ASR_BIN`, exactly as a real
        /// deployment can override the binary.
        fn env(&self, name: &str) -> Option<OsString> {
            match name {
                BIN_ENV => Some(self.path().into_os_string()),
                _ => None,
            }
        }

        fn asr(&self) -> LocalAsr {
            let binary = resolve_binary(|name| self.env(name)).expect("resolve fake CLI");
            LocalAsr::new(binary, Duration::from_secs(20))
        }

        fn media(&self) -> PathBuf {
            let path = self.dir.path().join("media.bin");
            std::fs::write(&path, b"fake-voice-note-bytes").expect("write media");
            path
        }
    }

    #[test]
    fn resolves_the_explicit_override_first() {
        let script = Script::new("#!/bin/sh\nexit 0\n");
        let resolved = resolve_binary(|name| match name {
            BIN_ENV => Some(script.path().into_os_string()),
            "PATH" => Some(OsString::from("/nonexistent-path-entry")),
            _ => None,
        })
        .expect("explicit override wins");
        assert_eq!(resolved, script.path());
    }

    #[test]
    fn falls_back_to_the_first_path_entry() {
        let script = Script::new("#!/bin/sh\nexit 0\n");
        let resolved = resolve_binary(|name| match name {
            "PATH" => Some(script.dir.path().as_os_str().to_os_string()),
            "HOME" => Some(OsString::from("/nonexistent-home")),
            _ => None,
        })
        .expect("PATH lookup");
        assert_eq!(resolved, script.path());
    }

    #[test]
    fn falls_back_to_the_local_bin_directory() {
        let home = tempfile::tempdir().expect("tempdir");
        let bin = home.path().join(".local/bin");
        std::fs::create_dir_all(&bin).expect("create .local/bin");
        let binary = bin.join("hermes");
        std::fs::write(&binary, "#!/bin/sh\nexit 0\n").expect("write CLI");
        let resolved = resolve_binary(|name| match name {
            "PATH" => Some(OsString::from("")),
            "HOME" => Some(home.path().as_os_str().to_os_string()),
            _ => None,
        })
        .expect("home lookup");
        assert_eq!(resolved, binary);
    }

    #[test]
    fn missing_binary_is_typed() {
        let error = resolve_binary(|name| match name {
            "PATH" => Some(OsString::from("/nonexistent-path-entry")),
            "HOME" => Some(OsString::from("/nonexistent-home")),
            _ => None,
        })
        .expect_err("no binary");
        assert!(matches!(error, TelegramError::AsrBinaryMissing(_)), "{error}");
        assert!(error.to_string().contains(BIN_ENV), "{error}");
    }

    #[test]
    fn unusable_override_fails_closed() {
        let error = resolve_binary(|name| match name {
            BIN_ENV => Some(OsString::from("/nonexistent/hermes")),
            "PATH" => Some(OsString::from("/usr/bin")),
            _ => None,
        })
        .expect_err("broken override");
        assert!(matches!(error, TelegramError::AsrBinaryMissing(_)), "{error}");
        assert!(error.to_string().contains("/nonexistent/hermes"), "{error}");
    }

    #[test]
    fn timeout_is_bounded() {
        assert_eq!(timeout_from_env(|_| None), Duration::from_secs(DEFAULT_TIMEOUT_SECONDS));
        assert_eq!(
            timeout_from_env(|name| (name == TIMEOUT_ENV).then(|| OsString::from("42"))),
            Duration::from_secs(42)
        );
        assert_eq!(
            timeout_from_env(|name| (name == TIMEOUT_ENV).then(|| OsString::from("999999"))),
            Duration::from_secs(MAX_TIMEOUT_SECONDS)
        );
        assert_eq!(
            timeout_from_env(|name| (name == TIMEOUT_ENV).then(|| OsString::from("nonsense"))),
            Duration::from_secs(DEFAULT_TIMEOUT_SECONDS)
        );
    }

    #[tokio::test]
    async fn invokes_the_shared_cli_contract() {
        let script = Script::new("#!/bin/sh\nprintf '%s ' \"$@\" >&2\nexit 7\n");
        let media = script.media();
        let error = script.asr().transcribe(&media).await.expect_err("exit 7");
        let TelegramError::AsrFailed(detail) = &error else {
            panic!("expected asr_failed, got {error}");
        };
        assert!(detail.contains("exited with code 7"), "{detail}");
        assert!(
            detail.contains(&format!("nexus transcribe --input {} --output", media.display())),
            "{detail}"
        );
        assert!(
            detail.contains("--format json --backend auto"),
            "the contract flags are missing: {detail}"
        );
    }

    #[tokio::test]
    async fn reads_text_and_derives_the_local_identity() {
        let script = Script::new(
            "#!/bin/sh\nprintf '%s' '{\"text\":\"  Привет, мир  \",\"words\":[{\"word\":\"Привет\"},{\"word\":\"мир\"}]}' > \"$6\"\n",
        );
        let media = script.media();
        let asr = script.asr();
        let summary = transcribe_downloaded_media("user:101", 12, &media, &asr)
            .await
            .expect("local transcription");
        assert_eq!(summary.chat_id, "user:101");
        assert_eq!(summary.message_id, 12);
        assert_eq!(summary.text, "Привет, мир");
        assert_eq!(summary.provider, PROVIDER);
        assert_eq!(summary.provider, "local:gigaam-v3-rnnt");
        assert!(!summary.pending);
        assert_eq!(summary.trial_remains_num, None);
        assert_eq!(summary.trial_remains_until_unix, None);
        let expected =
            format!("{LOCAL_ID_PREFIX}{}", media_fingerprint(&media).await.expect("hash"));
        assert_eq!(summary.transcription_id, expected);
        assert!(is_local_transcription_id(&summary.transcription_id));
        assert_eq!(summary.transcription_id.len(), LOCAL_ID_PREFIX.len() + LOCAL_ID_HEX_LEN);
        // Deterministic: the same media file always yields the same identity.
        let repeated =
            transcribe_downloaded_media("user:101", 12, &media, &asr).await.expect("repeat");
        assert_eq!(repeated.transcription_id, summary.transcription_id);

        let transcript = asr.transcribe(&media).await.expect("transcript");
        assert_eq!(transcript.word_count, 2);
    }

    #[tokio::test]
    async fn reports_the_stderr_tail_when_the_cli_fails() {
        let script = Script::new(
            "#!/bin/sh\nprintf '%s' 'model load failed: gigaam weights are missing' >&2\nexit 1\n",
        );
        let error = script.asr().transcribe(&script.media()).await.expect_err("exit 1");
        let TelegramError::AsrFailed(detail) = &error else {
            panic!("expected asr_failed, got {error}");
        };
        assert!(detail.contains("exited with code 1"), "{detail}");
        assert!(detail.contains("model load failed: gigaam weights are missing"), "{detail}");
    }

    #[test]
    fn the_stderr_tail_is_bounded() {
        let noise = "x".repeat(5_000);
        let tail = stderr_tail(format!("line one\n{noise}\nfinal line\n").as_bytes());
        assert_eq!(tail.chars().count(), STDERR_TAIL_CHARS);
        assert!(tail.ends_with("final line"), "{tail}");
    }

    #[tokio::test]
    async fn rejects_an_empty_transcript() {
        let script =
            Script::new("#!/bin/sh\nprintf '%s' '{\"text\":\"   \",\"words\":[]}' > \"$6\"\n");
        let summary =
            transcribe_downloaded_media("user:101", 12, &script.media(), &script.asr()).await;
        assert!(matches!(summary, Err(TelegramError::EmptyTranscript(_))), "{summary:?}");
    }

    #[tokio::test]
    async fn rejects_a_missing_output_file() {
        let script = Script::new("#!/bin/sh\nexit 0\n");
        let error = script.asr().transcribe(&script.media()).await.expect_err("no output");
        assert!(matches!(error, TelegramError::AsrFailed(_)), "{error}");
        assert!(error.to_string().contains("wrote no transcript"), "{error}");
    }

    #[tokio::test]
    async fn times_out_a_stuck_cli() {
        let script = Script::new("#!/bin/sh\nsleep 30\n");
        let asr = LocalAsr::new(script.path(), Duration::from_secs(1));
        let error = asr.transcribe(&script.media()).await.expect_err("timeout");
        assert!(matches!(error, TelegramError::AsrTimeout { seconds: 1 }), "{error}");
    }

    #[tokio::test]
    async fn a_disappeared_binary_is_typed() {
        let script = Script::new("#!/bin/sh\nexit 0\n");
        let asr = LocalAsr::new(script.path(), Duration::from_secs(5));
        std::fs::remove_file(script.path()).expect("remove fake CLI");
        let error = asr.transcribe(&script.media()).await.expect_err("missing CLI");
        assert!(matches!(error, TelegramError::AsrBinaryMissing(_)), "{error}");
    }

    #[test]
    fn recognises_only_local_identities() {
        assert!(is_local_transcription_id("local:0123456789abcdef"));
        assert!(!is_local_transcription_id("local:0123456789ABCDEF"));
        assert!(!is_local_transcription_id("local:0123456789abcde"));
        assert!(!is_local_transcription_id("local:0123456789abcdef0"));
        assert!(!is_local_transcription_id("local:g123456789abcdef"));
        assert!(!is_local_transcription_id("123456789"));
    }

    #[test]
    fn workspace_is_private_and_removed() {
        let workspace = MediaWorkspace::create().expect("workspace");
        let dir = workspace.dir.clone();
        assert!(dir.is_dir());
        let mode = std::fs::metadata(&dir).expect("metadata").permissions().mode() & 0o777;
        assert_eq!(mode, 0o700, "{mode:o}");
        drop(workspace);
        assert!(!dir.exists());
    }

    async fn spawn_mock_gateway(
        status_line: &'static str,
        body: &'static str,
    ) -> (String, tokio::task::JoinHandle<(String, Vec<u8>)>) {
        use tokio::io::AsyncWriteExt;
        use tokio::net::TcpListener;

        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind mock gateway");
        let addr = listener.local_addr().expect("local addr");
        let url = format!("http://{addr}");
        let handle = tokio::spawn(async move {
            let (mut socket, _) = listener.accept().await.expect("accept");
            let mut buf = Vec::new();
            let mut chunk = [0_u8; 4096];
            let mut header_end = None;
            let mut content_length = 0_usize;
            loop {
                let n = socket.read(&mut chunk).await.expect("read request");
                if n == 0 {
                    break;
                }
                buf.extend_from_slice(&chunk[..n]);
                if header_end.is_none()
                    && let Some(pos) = buf.windows(4).position(|w| w == b"\r\n\r\n")
                {
                    header_end = Some(pos + 4);
                    let headers_str = String::from_utf8_lossy(&buf[..pos]);
                    for line in headers_str.lines() {
                        if let Some((k, v)) = line.split_once(':')
                            && k.trim().eq_ignore_ascii_case("content-length")
                        {
                            content_length = v.trim().parse().unwrap_or(0);
                        }
                    }
                }
                if let Some(end) = header_end
                    && buf.len() >= end + content_length
                {
                    break;
                }
            }
            let end = header_end.unwrap_or(buf.len());
            let head = String::from_utf8_lossy(&buf[..end]).to_string();
            let req_body = buf[end..].to_vec();
            let response = format!(
                "HTTP/1.1 {status_line}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                body.len()
            );
            socket.write_all(response.as_bytes()).await.expect("write response");
            let _ = socket.shutdown().await;
            (head, req_body)
        });
        (url, handle)
    }

    #[tokio::test]
    async fn gateway_primary_succeeds_without_invoking_cli() {
        let (base_url, server) = spawn_mock_gateway(
            "200 OK",
            r#"{"text":"  Привет из тёплого шлюза  ","source":"gigastt-home","words":[{"word":"Привет"},{"word":"из"},{"word":"тёплого"},{"word":"шлюза"}]}"#,
        )
        .await;
        // CLI script intentionally fails if ever called.
        let script = Script::new("#!/bin/sh\necho 'CLI must not be called' >&2\nexit 99\n");
        let media = script.media();
        let asr = script.asr().with_gateway(Some(base_url), Duration::from_secs(5));

        let summary = transcribe_downloaded_media("user:101", 42, &media, &asr)
            .await
            .expect("gateway transcription");
        let (req_head, req_body) = server.await.expect("server join");

        assert!(
            req_head.starts_with("POST /v1/transcribe?format=json&punctuation=true&itn=true HTTP/1.1"),
            "unexpected request line: {req_head}"
        );
        assert!(
            req_head.to_ascii_lowercase().contains("content-type: application/octet-stream"),
            "missing octet-stream header: {req_head}"
        );
        assert_eq!(req_body, b"fake-voice-note-bytes");
        assert_eq!(summary.text, "Привет из тёплого шлюза");
        assert_eq!(summary.provider, PROVIDER);
        let expected_id =
            format!("{LOCAL_ID_PREFIX}{}", media_fingerprint(&media).await.expect("hash"));
        assert_eq!(summary.transcription_id, expected_id);
        assert!(is_local_transcription_id(&summary.transcription_id));
    }

    #[tokio::test]
    async fn gateway_empty_transcript_returns_empty_error_without_cli_fallback() {
        let (base_url, server) =
            spawn_mock_gateway("200 OK", r#"{"text":"   ","source":"gigastt-home","words":[]}"#)
                .await;
        let script = Script::new(
            "#!/bin/sh\nprintf '%s' '{\"text\":\"cli fallback should not run\"}' > \"$6\"\n",
        );
        let media = script.media();
        let asr = script.asr().with_gateway(Some(base_url), Duration::from_secs(5));

        let err = asr.transcribe(&media).await.expect_err("empty transcript must error");
        let _ = server.await;
        assert!(matches!(err, TelegramError::EmptyTranscript(_)), "{err}");
    }

    #[tokio::test]
    async fn gateway_connection_refused_falls_back_to_cli_with_same_id() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.expect("bind");
        let closed_addr = listener.local_addr().expect("addr");
        drop(listener);

        let script = Script::new(
            "#!/bin/sh\nprintf '%s' '{\"text\":\"Распознано через CLI\",\"words\":[{\"word\":\"Распознано\"},{\"word\":\"через\"},{\"word\":\"CLI\"}]}' > \"$6\"\n",
        );
        let media = script.media();
        let asr = script
            .asr()
            .with_gateway(Some(format!("http://{closed_addr}")), Duration::from_secs(5));

        let transcript = asr.transcribe(&media).await.expect("CLI fallback on connection refused");
        assert_eq!(transcript.text, "Распознано через CLI");
        assert_eq!(transcript.word_count, 3);
        let expected_id =
            format!("{LOCAL_ID_PREFIX}{}", media_fingerprint(&media).await.expect("hash"));
        assert_eq!(transcript.transcription_id, expected_id);
    }

    #[tokio::test]
    async fn gateway_5xx_falls_back_to_cli_with_same_id() {
        let (base_url, server) =
            spawn_mock_gateway("503 Service Unavailable", r#"{"error":"upstream overloaded"}"#)
                .await;
        let script = Script::new(
            "#!/bin/sh\nprintf '%s' '{\"text\":\"Фолбэк после 503\",\"words\":[{\"word\":\"Фолбэк\"}]}' > \"$6\"\n",
        );
        let media = script.media();
        let asr = script.asr().with_gateway(Some(base_url), Duration::from_secs(5));

        let transcript = asr.transcribe(&media).await.expect("CLI fallback on 503");
        let _ = server.await;
        assert_eq!(transcript.text, "Фолбэк после 503");
        let expected_id =
            format!("{LOCAL_ID_PREFIX}{}", media_fingerprint(&media).await.expect("hash"));
        assert_eq!(transcript.transcription_id, expected_id);
    }

    #[tokio::test]
    async fn gateway_4xx_returns_typed_error_without_cli_fallback() {
        let (base_url, server) =
            spawn_mock_gateway("400 Bad Request", r#"{"error":"unsupported codec"}"#).await;
        let script = Script::new("#!/bin/sh\necho 'CLI must not run on 400' >&2\nexit 99\n");
        let media = script.media();
        let asr = script.asr().with_gateway(Some(base_url), Duration::from_secs(5));

        let err = asr.transcribe(&media).await.expect_err("400 should fail fast");
        let _ = server.await;
        let TelegramError::AsrFailed(detail) = err else {
            panic!("expected AsrFailed, got {err}");
        };
        assert!(detail.contains("HTTP 400"), "{detail}");
    }

    #[tokio::test]
    async fn discover_allows_gateway_without_cli_binary_and_errors_typed_when_down() {
        let (base_url, server) =
            spawn_mock_gateway("200 OK", r#"{"text":"Без CLI работает"}"#).await;
        let asr = LocalAsr::discover_from_env(|name| match name {
            GATEWAY_URL_ENV => Some(OsString::from(&base_url)),
            "PATH" => Some(OsString::from("/nonexistent-path-entry")),
            "HOME" => Some(OsString::from("/nonexistent-home")),
            _ => None,
        })
        .expect("gateway-only discovery");
        assert!(asr.binary().is_none());
        let dir = tempfile::tempdir().expect("tempdir");
        let media = dir.path().join("voice.ogg");
        std::fs::write(&media, b"ogg-bytes").expect("write media");

        let transcript = asr.transcribe(&media).await.expect("gateway-only transcribe");
        let _ = server.await;
        assert_eq!(transcript.text, "Без CLI работает");
        assert_eq!(transcript.word_count, 3);

        let (down_url, down_server) =
            spawn_mock_gateway("502 Bad Gateway", r#"{"error":"bad gateway"}"#).await;
        let down_asr = LocalAsr::gateway_only(down_url, Duration::from_secs(5));
        let err = down_asr.transcribe(&media).await.expect_err("502 without CLI must fail");
        let _ = down_server.await;
        assert!(matches!(err, TelegramError::AsrFailed(_)), "{err}");
    }

    #[test]
    fn gateway_env_disable_tokens_and_default_work() {
        assert_eq!(gateway_url_from_env(|_| None).as_deref(), Some(DEFAULT_GATEWAY_URL));
        for disabled in ["", "   ", "off", "OFF", "none", "disabled", "0", "false"] {
            assert_eq!(
                gateway_url_from_env(|name| (name == GATEWAY_URL_ENV).then(|| OsString::from(disabled))),
                None,
                "expected None for {disabled:?}"
            );
        }
    }

    mod pbt {
        use super::*;
        use proptest::prelude::*;

        proptest! {
            #[test]
            fn gateway_url_normalization_is_idempotent_and_well_formed(
                port in 1024_u16..65535_u16,
                trailing_slashes in 0_usize..4_usize,
                explicit_endpoint in any::<bool>(),
            ) {
                let slashes = "/".repeat(trailing_slashes);
                let raw = if explicit_endpoint {
                    format!("http://127.0.0.1:{port}/v1/transcribe?format=json&punctuation=true")
                } else {
                    format!("http://127.0.0.1:{port}{slashes}")
                };
                let normalized = normalize_gateway_url(&raw);
                prop_assert!(normalized.contains("/v1/transcribe"));
                prop_assert!(!normalized.contains("//v1/transcribe"));
                prop_assert_eq!(normalize_gateway_url(&normalized), normalized);
            }

            #[test]
            fn gateway_timeout_env_is_always_clamped(raw_seconds in 0_u64..10_000_000_u64) {
                let raw = raw_seconds.to_string();
                let d = gateway_timeout_from_env(|name| {
                    (name == GATEWAY_TIMEOUT_ENV).then(|| OsString::from(&raw))
                });
                prop_assert!(d.as_secs() >= 1);
                prop_assert!(d.as_secs() <= MAX_GATEWAY_TIMEOUT_SECONDS);
            }

            #[test]
            fn transcription_id_is_deterministic_and_valid_across_arbitrary_media(
                payload in prop::collection::vec(any::<u8>(), 1..4096)
            ) {
                let rt = tokio::runtime::Builder::new_current_thread()
                    .enable_all()
                    .build()
                    .expect("rt");
                let dir = tempfile::tempdir().expect("tempdir");
                let media = dir.path().join("clip.ogg");
                std::fs::write(&media, &payload).expect("write");

                let id1 = rt.block_on(async {
                    format!("{LOCAL_ID_PREFIX}{}", media_fingerprint(&media).await.expect("h1"))
                });
                let id2 = rt.block_on(async {
                    format!("{LOCAL_ID_PREFIX}{}", media_fingerprint(&media).await.expect("h2"))
                });
                prop_assert_eq!(&id1, &id2);
                prop_assert!(is_local_transcription_id(&id1));
                prop_assert_eq!(id1.len(), LOCAL_ID_PREFIX.len() + LOCAL_ID_HEX_LEN);
            }

            #[test]
            fn parse_gateway_json_trims_valid_text_and_rejects_blank(
                pad_left in "[ \t\n]{0,4}",
                word1 in "[A-Za-z0-9]{1,12}",
                word2 in "[A-Za-z0-9]{1,12}",
                pad_right in "[ \t\n]{0,4}",
            ) {
                let text = format!("{pad_left}{word1} {word2}{pad_right}");
                let json = serde_json::json!({ "text": text }).to_string();
                let parsed = parse_gateway_transcript_json(
                    json.as_bytes(),
                    DEFAULT_GATEWAY_URL,
                    "local:0123456789abcdef",
                )
                .ok()
                .expect("valid text");
                prop_assert_eq!(parsed.text, format!("{word1} {word2}"));
                prop_assert_eq!(parsed.word_count, 2);
                prop_assert_eq!(parsed.transcription_id, "local:0123456789abcdef");

                let blank_json = serde_json::json!({ "text": format!("{pad_left}{pad_right}") }).to_string();
                let blank_err = parse_gateway_transcript_json(
                    blank_json.as_bytes(),
                    DEFAULT_GATEWAY_URL,
                    "local:0123456789abcdef",
                );
                prop_assert!(matches!(blank_err, Err(GatewayOutcome::Fatal(TelegramError::EmptyTranscript(_)))));
            }
        }
    }
}
