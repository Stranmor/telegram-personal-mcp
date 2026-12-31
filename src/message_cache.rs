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

use crate::state_db::{
    PoolProfile, PooledConnection, SynchronousMode, open_private_wal,
    restrict_private_sqlite_files, shared_pool,
};
use crate::telegram::MessageSummary;
use chrono::{DateTime, Utc};
use regex::RegexBuilder;
use rusqlite::{Connection, ErrorCode, OptionalExtension, TransactionBehavior, params};
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::fs;
#[cfg(unix)]
use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use thiserror::Error;
use uuid::Uuid;

pub const MESSAGE_CACHE_SCHEMA_VERSION: i64 = 8;
pub const MAX_MESSAGE_QUERY_ROWS: usize = 1_000;
pub const MAX_REGEX_PATTERN_BYTES: usize = 512;
pub const MAX_REGEX_SCAN_ROWS: usize = 10_000;
pub const MAX_SOURCE_ROWS: usize = 50_000;
pub const MAX_INCOMING_EVENT_ROWS_PER_ACCOUNT: usize = 100_000;
pub const MAX_MESSAGE_CACHE_AGE_DAYS: u32 = 36_500;
/// Default per-chat message retention cap for channels and supergroups (0 disables).
/// Personal direct-message dialogs (`user` chats) are exempt from per-chat capping.
pub const DEFAULT_MESSAGE_CACHE_MAX_PER_CHAT: u32 = 2_000;
/// Hard upper bound for `--message-cache-max-per-chat`.
pub const MAX_MESSAGE_CACHE_MAX_PER_CHAT: u32 = 1_000_000;
/// Minimum interval between full-table retention sweeps triggered inside write
/// transactions for a given account. Incoming rows older than the configured
/// retention cutoff are still rejected in O(batch) on every write.
pub const DEFAULT_WRITE_RETENTION_INTERVAL_SECS: i64 = 60 * 60;
/// SQLite `PRAGMA auto_vacuum` numeric value for `INCREMENTAL` mode.
pub const AUTO_VACUUM_INCREMENTAL: i64 = 2;
/// Target SQLite page size (32 KiB) for `message-cache.sqlite`.
/// `cache_messages` is a `WITHOUT ROWID` B-tree where `maxLocal ~= page_size / 4`:
/// at 4 KiB pages every row > ~1 KiB spills its tail onto a dedicated 4 KiB overflow page
/// (~2.3x disk bloat even at `freelist = 0`); 32 KiB pages raise `maxLocal` to ~8 KiB and
/// cut live DB size from ~343 MiB to ~195 MiB without changing the table schema.
pub const DEFAULT_CACHE_PAGE_SIZE: u64 = 32_768;
/// Default upper bound on freelist pages reclaimed per post-prune incremental vacuum step.
pub const DEFAULT_INCREMENTAL_VACUUM_PAGES: u32 = 4096;
const ACCOUNT_BIND_REFRESH_INTERVAL_SECS: i64 = 300;
const MAX_EVENT_CHECKPOINT_ROWS_PER_ACCOUNT: usize = 100_000;
const MAX_EVENT_CURSOR_TOMBSTONES_PER_ACCOUNT: usize = 100_000;
const SECONDS_PER_DAY: i64 = 24 * 60 * 60;

/// Decide whether a throttled per-account full-table retention sweep is due.
///
/// Returns `true` when no sweep has succeeded yet, when `interval_secs <= 0`,
/// when the wall clock moved backwards (`now_unix < last`), or once at least
/// `interval_secs` have elapsed since the previous sweep.
#[must_use]
pub fn should_run_throttled_retention_sweep(
    last_sweep_unix: Option<i64>,
    now_unix: i64,
    interval_secs: i64,
) -> bool {
    if interval_secs <= 0 {
        return true;
    }
    match last_sweep_unix {
        None => true,
        Some(last) if now_unix < last => true,
        Some(last) => now_unix.saturating_sub(last) >= interval_secs,
    }
}

const MESSAGE_CACHE_APPLICATION_ID: i64 = 0x544d_4348; // "TMCH"
const MESSAGE_CACHE_KIND: &str = "telegram_message_cache";
const CSV_HEADER: &str = "account_user_id,chat_id,message_id,sender_ref,text,date_unix,edit_date,observed_at_unix,source,message_json\r\n";
const MAX_CORRUPT_QUARANTINE_BACKUPS: usize = 1;

/// Global deletions are keyed by `(account_user_id, message_id)` alone, so the
/// statement must seek `cache_messages` via `cache_messages_account_message`
/// instead of scanning the entire per-account table.
const DELETE_GLOBAL_MESSAGES_SQL: &str = "DELETE FROM cache_messages
     INDEXED BY cache_messages_account_message
     WHERE account_user_id = ?1 AND message_id = ?2
       AND chat_id NOT IN (
           SELECT chat_id FROM cache_dialogs
           WHERE account_user_id = ?1
             AND chat_kind IN ('channel', 'supergroup', 'gigagroup')
       )";

/// Classify whether a `rusqlite::Error` indicates on-disk SQLite corruption or
/// a non-database file (safe trigger for quarantine + cache rebuild), rather
/// than a transient lock/busy or constraint error.
#[must_use]
pub fn is_sqlite_corruption_error(error: &rusqlite::Error) -> bool {
    match error {
        rusqlite::Error::SqliteFailure(ffi_err, msg) => {
            if matches!(ffi_err.code, ErrorCode::DatabaseCorrupt | ErrorCode::NotADatabase) {
                return true;
            }
            if let Some(detail) = msg {
                let lower = detail.to_ascii_lowercase();
                if lower.contains("database disk image is malformed")
                    || lower.contains("file is not a database")
                    || lower.contains("malformed")
                {
                    return true;
                }
            }
            false
        },
        _ => {
            let lower = error.to_string().to_ascii_lowercase();
            lower.contains("database disk image is malformed")
                || lower.contains("file is not a database")
        },
    }
}

/// Classify whether a [`MessageCacheError`] indicates unrecoverable cache file
/// corruption that warrants quarantining and rebuilding the derived cache.
#[must_use]
pub fn is_cache_corruption_error(error: &MessageCacheError) -> bool {
    match error {
        MessageCacheError::Sqlite(sqlite_err) => is_sqlite_corruption_error(sqlite_err),
        MessageCacheError::CorruptData(_) => true,
        _ => false,
    }
}

#[derive(Debug, Error)]
pub enum MessageCacheError {
    #[error("SQLite message-cache failure: {0}")]
    Sqlite(#[from] rusqlite::Error),
    #[error("message-cache serialization failure: {0}")]
    Serialization(#[from] serde_json::Error),
    #[error("invalid case-insensitive regex: {0}")]
    InvalidRegex(#[source] regex::Error),
    #[error("regex pattern is {actual} bytes; maximum is {maximum}")]
    RegexPatternTooLong { actual: usize, maximum: usize },
    #[error("unsupported message-cache schema version {found}; maximum supported is {supported}")]
    UnsupportedSchema { found: i64, supported: i64 },
    #[error("the SQLite file is not a standalone Telegram message cache: {0}")]
    IncompatibleDatabase(String),
    #[error("corrupt message-cache state: {0}")]
    CorruptData(String),
    #[error("account {account_user_id} has not been bound to this message cache")]
    AccountNotBound { account_user_id: i64 },
    #[error("requested row limit {requested} is outside 1..={maximum}")]
    InvalidLimit { requested: usize, maximum: usize },
    #[error("inclusive lower timestamp {after_unix} is later than upper timestamp {before_unix}")]
    InvalidTimeRange { after_unix: i64, before_unix: i64 },
    #[error("message-cache retention {requested} days is outside 1..={maximum}")]
    InvalidRetentionDays { requested: u32, maximum: u32 },
    #[error("message-cache per-chat cap {requested} is outside 0..={maximum}")]
    InvalidMaxPerChat { requested: u32, maximum: u32 },
    #[error("cache generation changed: expected {expected}, current {current}")]
    StaleGeneration { expected: u64, current: u64 },
    #[error("global update cursor changed while a Telegram difference was in flight")]
    StaleUpdateCursor,
    #[error("dialog cache cursor changed while history for chat {chat_id:?} was in flight")]
    StaleDialogCursor { chat_id: String },
    #[error("dialog batch is bound to chat {expected:?}, but contains chat {actual:?}")]
    DialogBatchChatMismatch { expected: String, actual: String },
    #[error("unknown persisted message source {0:?}")]
    UnknownSource(String),
    #[error("unknown persisted cache sync phase {0:?}")]
    UnknownSyncPhase(String),
    #[error("incoming-message cursor {0:?} is invalid or belongs to another account")]
    InvalidEventCursor(String),
    #[error(
        "incoming-message cursor {cursor:?} is no longer continuous with the retained event stream; start a new wait without a cursor"
    )]
    StaleEventCursor { cursor: String },
    #[error(
        "incoming-message waits are temporarily unavailable while the Telegram update stream is being rebased"
    )]
    EventStreamResyncRequired,
}

pub type MessageCacheResult<T> = Result<T, MessageCacheError>;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
#[non_exhaustive]
pub enum MessageSource {
    DialogHistory,
    Search,
    LiveUpdate,
    ExactLookup,
    Import,
    Reconciliation,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum CacheSyncPhase {
    Uninitialized,
    CatchingUp,
    Current,
    ResyncRequired,
    Degraded,
}

impl CacheSyncPhase {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Uninitialized => "uninitialized",
            Self::CatchingUp => "catching_up",
            Self::Current => "current",
            Self::ResyncRequired => "resync_required",
            Self::Degraded => "degraded",
        }
    }

    fn parse(value: String) -> MessageCacheResult<Self> {
        match value.as_str() {
            "uninitialized" => Ok(Self::Uninitialized),
            "catching_up" => Ok(Self::CatchingUp),
            "current" => Ok(Self::Current),
            "resync_required" => Ok(Self::ResyncRequired),
            "degraded" => Ok(Self::Degraded),
            _ => Err(MessageCacheError::UnknownSyncPhase(value)),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct GlobalUpdateCursor {
    pub pts: i32,
    pub qts: i32,
    pub date: i32,
    pub seq: i32,
    pub unread_count: Option<i32>,
    pub phase: CacheSyncPhase,
    pub observed_at_unix: i64,
    pub last_error_code: Option<String>,
}

#[derive(Debug, Clone)]
pub struct CacheUpdateBatch {
    pub dialogs: Vec<DialogMetadata>,
    pub messages: Vec<CachedMessageInput>,
    pub incoming_events: Vec<IncomingMessageEventInput>,
    pub channel_tombstones: Vec<MessageTombstone>,
    pub global_deleted_message_ids: Vec<i32>,
    pub cursor: GlobalUpdateCursor,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct IncomingMessageEventInput {
    pub chat_id: String,
    pub sender_user_id: i64,
    pub sender_name: String,
    pub sender_username: Option<String>,
    pub message_id: i32,
    pub message_date_unix: i64,
    pub observed_at_unix_ms: i64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct IncomingMessageEvent {
    pub event_id: i64,
    pub chat_id: String,
    pub sender_user_id: i64,
    pub sender_name: String,
    pub sender_username: Option<String>,
    pub message_id: i32,
    pub message_date_unix: i64,
    pub observed_at_unix_ms: i64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct IncomingEventCursor {
    pub token: String,
    baseline_event_id: i64,
    consumed_through_by_chat: BTreeMap<String, i64>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct IncomingEventWindow {
    pub cursor: IncomingEventCursor,
    pub events: Vec<IncomingMessageEvent>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct UpdateBatchApplyResult {
    pub inserted_incoming_events: usize,
}

impl MessageSource {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::DialogHistory => "dialog_history",
            Self::Search => "search",
            Self::LiveUpdate => "live_update",
            Self::ExactLookup => "exact_lookup",
            Self::Import => "import",
            Self::Reconciliation => "reconciliation",
        }
    }

    fn parse(value: String) -> MessageCacheResult<Self> {
        match value.as_str() {
            "dialog_history" => Ok(Self::DialogHistory),
            "search" => Ok(Self::Search),
            "live_update" => Ok(Self::LiveUpdate),
            "exact_lookup" => Ok(Self::ExactLookup),
            "import" => Ok(Self::Import),
            "reconciliation" => Ok(Self::Reconciliation),
            _ => Err(MessageCacheError::UnknownSource(value)),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AccountMetadata {
    pub account_user_id: i64,
    pub display_name: Option<String>,
    pub username: Option<String>,
    pub observed_at_unix: i64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DialogMetadata {
    pub chat_id: String,
    pub chat_ref: Option<String>,
    pub chat_kind: Option<String>,
    pub title: Option<String>,
    pub username: Option<String>,
    pub observed_at_unix: i64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DialogCheckpoint {
    pub chat_id: String,
    pub frontier_message_id: Option<i32>,
    pub oldest_message_id: Option<i32>,
    pub history_complete: bool,
    pub observed_at_unix: i64,
}

#[derive(Debug, Clone)]
pub struct CachedMessageInput {
    pub chat_id: String,
    pub message: MessageSummary,
    pub observed_at_unix: i64,
    pub source: MessageSource,
}

#[derive(Debug, Clone)]
pub struct CachedMessage {
    pub account_user_id: i64,
    pub chat_id: String,
    pub message: MessageSummary,
    pub observed_at_unix: i64,
    pub source: MessageSource,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct MessageTombstone {
    pub chat_id: String,
    pub message_id: i32,
    pub deleted_at_unix: i64,
    pub source: MessageSource,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct MessageWindow {
    pub chat_id: Option<String>,
    pub after_unix: Option<i64>,
    pub before_unix: Option<i64>,
}

#[derive(Debug, Clone)]
pub struct MessagePage {
    pub generation: u64,
    pub messages: Vec<CachedMessage>,
}

#[derive(Debug, Clone)]
pub struct RegexSearchRequest {
    pub pattern: String,
    pub window: MessageWindow,
    pub max_results: usize,
    pub max_scan_rows: usize,
}

#[derive(Debug, Clone)]
pub struct RegexSearchPage {
    pub generation: u64,
    pub messages: Vec<CachedMessage>,
    pub scanned_rows: usize,
    pub truncated: bool,
}

#[derive(Debug, Clone)]
pub struct FtsSearchRequest {
    pub query: String,
    pub window: MessageWindow,
    pub max_results: usize,
}

#[derive(Debug, Clone)]
pub struct FtsSearchPage {
    pub generation: u64,
    pub messages: Vec<CachedMessage>,
    pub has_more: bool,
}

/// Sanitize an arbitrary user search query into a safe FTS5 MATCH expression.
/// Uses `unicode61`-compatible alphanumeric tokens (including Cyrillic) with prefix matching
/// (`"token"*`) joined by implicit AND so punctuation or FTS5 keywords never cause syntax errors.
pub fn build_fts5_query(raw_query: &str) -> Option<String> {
    let tokens: Vec<String> = raw_query
        .split(|ch: char| !ch.is_alphanumeric())
        .filter(|token| !token.is_empty())
        .map(|token| format!("\"{token}\"*"))
        .collect();
    if tokens.is_empty() {
        None
    } else {
        Some(tokens.join(" "))
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SenderCount {
    pub sender_ref: String,
    pub message_count: u64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum TimelineGranularity {
    Hour,
    Day,
}

impl TimelineGranularity {
    const fn seconds(self) -> i64 {
        match self {
            Self::Hour => 60 * 60,
            Self::Day => 24 * 60 * 60,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TimelinePoint {
    pub start_unix: i64,
    pub message_count: u64,
}

#[derive(Debug, Clone, Serialize)]
pub struct MessageSourceRow {
    pub account_user_id: i64,
    pub chat_id: String,
    pub message_id: i32,
    pub sender_ref: Option<String>,
    pub text: Option<String>,
    pub date_unix: i64,
    pub edit_date: Option<i64>,
    pub observed_at_unix: i64,
    pub source: MessageSource,
    pub message: MessageSummary,
}

#[derive(Debug, Clone)]
pub struct SourceRowsPage {
    pub generation: u64,
    pub rows: Vec<MessageSourceRow>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SourceExport {
    pub generation: u64,
    pub row_count: usize,
    pub body: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ChatCacheStats {
    pub chat_id: String,
    pub message_count: u64,
    pub tombstone_count: u64,
    pub min_message_id: Option<i32>,
    pub max_message_id: Option<i32>,
    pub oldest_date_unix: Option<i64>,
    pub newest_date_unix: Option<i64>,
    pub frontier_message_id: Option<i32>,
    pub history_complete: bool,
    pub checkpoint_observed_at_unix: Option<i64>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AccountCacheStats {
    pub account_user_id: i64,
    pub generation: u64,
    pub dialog_count: u64,
    pub message_count: u64,
    pub sync_state_count: u64,
    pub complete_dialog_count: u64,
    pub tombstone_count: u64,
    pub global_tombstone_count: u64,
    pub incoming_event_count: u64,
    pub event_checkpoint_count: u64,
    pub oldest_date_unix: Option<i64>,
    pub newest_date_unix: Option<i64>,
    pub last_checkpoint_unix: Option<i64>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ClearAccountResult {
    pub account_user_id: i64,
    pub previous_generation: u64,
    pub generation: u64,
    pub deleted_dialogs: u64,
    pub deleted_messages: u64,
    pub deleted_sync_states: u64,
    pub deleted_tombstones: u64,
    pub deleted_global_tombstones: u64,
    pub deleted_update_states: u64,
    pub deleted_incoming_events: u64,
    pub deleted_event_checkpoints: u64,
    pub deleted_event_stream_states: u64,
    pub deleted_chat_revisions: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct MessageRetentionResult {
    pub account_user_id: i64,
    pub cutoff_unix: i64,
    pub removed_messages: u64,
    pub affected_chats: Vec<String>,
}

/// Minimum `message-cache.sqlite` main DB size (64 MiB) before internal B-tree fragmentation
/// triggers a full `VACUUM` compaction.
pub const DEFAULT_VACUUM_FRAGMENTATION_MIN_BYTES: u64 = 64 * 1024 * 1024;
/// Maximum tolerated `file_bytes / payload_bytes` ratio before internal B-tree fragmentation
/// triggers a full `VACUUM` compaction.
pub const DEFAULT_VACUUM_FRAGMENTATION_RATIO: f64 = 2.2;

/// Returns `true` when `file_bytes` exceeds `min_bytes` and the fragmentation ratio
/// (`file_bytes / payload_bytes`) exceeds `max_ratio` (including when `payload_bytes == 0`).
#[must_use]
pub fn should_full_vacuum_for_fragmentation(
    file_bytes: u64,
    payload_bytes: u64,
    min_bytes: u64,
    max_ratio: f64,
) -> bool {
    if file_bytes <= min_bytes || !max_ratio.is_finite() || max_ratio <= 0.0 {
        return false;
    }
    if payload_bytes == 0 {
        return true;
    }
    (file_bytes as f64) / (payload_bytes as f64) > max_ratio
}

/// Telemetry emitted by one-shot or incremental SQLite compaction of `message-cache.sqlite`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct MessageCacheVacuumReport {
    pub path: String,
    pub dry_run: bool,
    pub skipped_missing: bool,
    pub auto_vacuum_before: i64,
    pub auto_vacuum_after: i64,
    pub page_size: u64,
    pub page_count_before: u64,
    pub page_count_after: u64,
    pub freelist_count_before: u64,
    pub freelist_count_after: u64,
    pub payload_bytes: u64,
    pub fragmentation_ratio_x100: u64,
    pub bytes_before: u64,
    pub bytes_after: u64,
    pub bytes_reclaimed: u64,
    pub wal_checkpoint_busy: bool,
    pub wal_log_frames: u64,
    pub wal_checkpointed_frames: u64,
    pub mode: String,
}

/// Runtime health and self-healing telemetry for the derived SQLite message cache.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct MessageCacheHealth {
    /// `"healthy"`, `"degraded"`, or `"rebuilt"`.
    pub status: String,
    pub integrity_ok: bool,
    pub degraded: bool,
    #[schemars(schema_with = "crate::non_negative_integer_schema")]
    pub consecutive_write_errors: u64,
    #[schemars(schema_with = "crate::non_negative_integer_schema")]
    pub total_write_errors: u64,
    #[schemars(schema_with = "crate::non_negative_integer_schema")]
    pub rebuild_count: u64,
    pub last_error_code: Option<String>,
    pub last_error_message: Option<String>,
    pub last_error_at_unix: Option<i64>,
    pub last_rebuild_at_unix: Option<i64>,
    pub last_integrity_check_at_unix: Option<i64>,
    #[schemars(schema_with = "crate::non_negative_integer_schema")]
    pub db_size_bytes: u64,
}

/// Outcome of an automatic or explicit safe cache rebuild.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CacheRebuildReport {
    pub reason: String,
    pub quarantined_path: Option<PathBuf>,
    pub rebuilt_at_unix: i64,
    pub rebuild_count: u64,
}

#[derive(Debug, Default)]
struct MessageCacheHealthState {
    integrity_ok: bool,
    degraded: bool,
    consecutive_write_errors: u64,
    total_write_errors: u64,
    rebuild_count: u64,
    last_error_code: Option<String>,
    last_error_message: Option<String>,
    last_error_at_unix: Option<i64>,
    last_rebuild_at_unix: Option<i64>,
    last_integrity_check_at_unix: Option<i64>,
}

impl MessageCacheHealthState {
    fn new_healthy() -> Self {
        Self { integrity_ok: true, ..Self::default() }
    }
}

/// A private, account-scoped SQLite read-model. Connections are pooled per
/// database path, while the cloneable handle shares retention-sweep throttle
/// state and live cache health/self-healing telemetry.
#[derive(Debug, Clone)]
pub struct MessageCache {
    path: PathBuf,
    max_age_days: Option<u32>,
    max_per_chat: Option<u32>,
    write_retention_interval_secs: i64,
    last_write_retention_sweep: Arc<Mutex<HashMap<i64, i64>>>,
    health_state: Arc<Mutex<MessageCacheHealthState>>,
}

impl MessageCache {
    pub fn new(path: PathBuf) -> Self {
        Self {
            path,
            max_age_days: None,
            max_per_chat: None,
            write_retention_interval_secs: DEFAULT_WRITE_RETENTION_INTERVAL_SECS,
            last_write_retention_sweep: Arc::new(Mutex::new(HashMap::new())),
            health_state: Arc::new(Mutex::new(MessageCacheHealthState::new_healthy())),
        }
    }

    pub fn open(path: impl Into<PathBuf>) -> MessageCacheResult<Self> {
        let cache = Self::new(path.into());
        cache.initialize()?;
        Ok(cache)
    }

    pub fn path(&self) -> &Path {
        &self.path
    }

    pub fn max_age_days(&self) -> Option<u32> {
        self.max_age_days
    }

    pub fn max_per_chat(&self) -> Option<u32> {
        self.max_per_chat
    }

    pub fn with_path(mut self, path: PathBuf) -> Self {
        self.path = path;
        self.last_write_retention_sweep = Arc::new(Mutex::new(HashMap::new()));
        self.health_state = Arc::new(Mutex::new(MessageCacheHealthState::new_healthy()));
        self
    }

    /// Return a live snapshot of message-cache integrity, degradation, and rebuild telemetry.
    #[must_use]
    pub fn health_snapshot(&self) -> MessageCacheHealth {
        let guard = self.health_state.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        let db_size_bytes = fs::symlink_metadata(&self.path).map(|m| m.len()).unwrap_or(0);
        let status = if guard.degraded || !guard.integrity_ok {
            "degraded"
        } else if guard.rebuild_count > 0 && guard.total_write_errors == 0 {
            "rebuilt"
        } else {
            "healthy"
        };
        MessageCacheHealth {
            status: status.to_string(),
            integrity_ok: guard.integrity_ok,
            degraded: guard.degraded,
            consecutive_write_errors: guard.consecutive_write_errors,
            total_write_errors: guard.total_write_errors,
            rebuild_count: guard.rebuild_count,
            last_error_code: guard.last_error_code.clone(),
            last_error_message: guard.last_error_message.clone(),
            last_error_at_unix: guard.last_error_at_unix,
            last_rebuild_at_unix: guard.last_rebuild_at_unix,
            last_integrity_check_at_unix: guard.last_integrity_check_at_unix,
            db_size_bytes,
        }
    }

    /// Record a successful cache write/ingestion cycle, clearing degraded status.
    pub fn record_write_success(&self) {
        let mut guard = self.health_state.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        guard.consecutive_write_errors = 0;
        guard.degraded = false;
        guard.integrity_ok = true;
    }

    /// Record a cache storage/write error with code and diagnostic message.
    ///
    /// Returns the new consecutive write error count.
    pub fn record_external_error(&self, code: &str, message: &str) -> u64 {
        let now = Utc::now().timestamp();
        let mut guard = self.health_state.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        guard.consecutive_write_errors = guard.consecutive_write_errors.saturating_add(1);
        guard.total_write_errors = guard.total_write_errors.saturating_add(1);
        guard.degraded = true;
        guard.last_error_code = Some(code.to_string());
        guard.last_error_message = Some(message.to_string());
        guard.last_error_at_unix = Some(now);
        guard.consecutive_write_errors
    }

    /// Record a [`MessageCacheError`] from a write path and automatically
    /// quarantine+rebuild the derived cache if the error proves SQLite corruption.
    pub fn record_write_failure(&self, error: &MessageCacheError) -> Option<CacheRebuildReport> {
        let code = match error {
            MessageCacheError::Sqlite(_) => "CACHE_STORAGE_ERROR",
            MessageCacheError::CorruptData(_)
            | MessageCacheError::IncompatibleDatabase(_)
            | MessageCacheError::UnsupportedSchema { .. } => "CACHE_INCOMPATIBLE",
            _ => "CACHE_WRITE_ERROR",
        };
        let _ = self.record_external_error(code, &error.to_string());
        if is_cache_corruption_error(error) {
            {
                let mut guard =
                    self.health_state.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
                guard.integrity_ok = false;
            }
            return self.rebuild_safely("sqlite_corruption_on_write").ok();
        }
        None
    }

    /// Run a bounded `PRAGMA quick_check(1)` on the message-cache SQLite file.
    ///
    /// Returns `Ok(true)` when healthy (or not yet created), `Ok(false)` when
    /// SQLite reports corruption or the file is not a valid database.
    pub fn check_integrity(&self) -> MessageCacheResult<bool> {
        let now = Utc::now().timestamp();
        if !self.path.exists() {
            let mut guard =
                self.health_state.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
            guard.integrity_ok = true;
            guard.last_integrity_check_at_unix = Some(now);
            return Ok(true);
        }
        let open_result = Connection::open_with_flags(
            &self.path,
            rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY | rusqlite::OpenFlags::SQLITE_OPEN_NO_MUTEX,
        );
        let healthy = match open_result {
            Ok(conn) => {
                let _ = conn.busy_timeout(std::time::Duration::from_secs(5));
                match conn.query_row("PRAGMA quick_check(1)", [], |row| row.get::<_, String>(0)) {
                    Ok(result) => result.eq_ignore_ascii_case("ok"),
                    Err(err) if is_sqlite_corruption_error(&err) => false,
                    Err(err) => return Err(MessageCacheError::Sqlite(err)),
                }
            },
            Err(err) if is_sqlite_corruption_error(&err) => false,
            Err(err) => return Err(MessageCacheError::Sqlite(err)),
        };
        let mut guard = self.health_state.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        guard.integrity_ok = healthy;
        guard.last_integrity_check_at_unix = Some(now);
        if !healthy {
            guard.degraded = true;
            guard.last_error_code = Some("CACHE_INTEGRITY_FAILED".to_string());
            guard.last_error_message =
                Some("PRAGMA quick_check(1) reported message-cache corruption".to_string());
            guard.last_error_at_unix = Some(now);
        }
        Ok(healthy)
    }

    /// Safely quarantine a corrupted derived message cache and rebuild a fresh
    /// schema-initialized SQLite database without touching `state.sqlite` or
    /// Telegram session files.
    pub fn rebuild_safely(&self, reason: &str) -> MessageCacheResult<CacheRebuildReport> {
        let now = Utc::now().timestamp();
        let pool = shared_pool(&self.path, PoolProfile::PrivateWal(SynchronousMode::Normal));
        pool.invalidate_and_close();

        let quarantined_path = if self.path.exists() {
            let mut quarantine_name = self.path.as_os_str().to_os_string();
            quarantine_name.push(format!(".corrupt-{now}"));
            let target = PathBuf::from(quarantine_name);
            fs::rename(&self.path, &target).map_err(|err| {
                MessageCacheError::CorruptData(format!(
                    "failed to quarantine corrupt message cache {}: {err}",
                    self.path.display()
                ))
            })?;
            #[cfg(unix)]
            {
                let _ = fs::set_permissions(&target, fs::Permissions::from_mode(0o600));
            }
            // Remove WAL/SHM sidecars belonging to the quarantined file so the
            // rebuilt database starts with a clean journal.
            for suffix in ["-wal", "-shm"] {
                let mut sidecar = self.path.as_os_str().to_os_string();
                sidecar.push(suffix);
                let _ = fs::remove_file(PathBuf::from(sidecar));
            }
            prune_old_quarantine_backups(&self.path, MAX_CORRUPT_QUARANTINE_BACKUPS);
            Some(target)
        } else {
            None
        };

        pool.invalidate_and_close();
        self.initialize()?;
        self.last_write_retention_sweep
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clear();

        let rebuild_count = {
            let mut guard =
                self.health_state.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
            guard.rebuild_count = guard.rebuild_count.saturating_add(1);
            guard.last_rebuild_at_unix = Some(now);
            guard.integrity_ok = true;
            guard.degraded = false;
            guard.consecutive_write_errors = 0;
            guard.rebuild_count
        };

        Ok(CacheRebuildReport {
            reason: reason.to_string(),
            quarantined_path,
            rebuilt_at_unix: now,
            rebuild_count,
        })
    }

    /// Run an integrity + schema validation check and automatically rebuild the
    /// derived cache if corruption is detected.
    pub fn ensure_healthy_or_rebuild(&self) -> MessageCacheResult<Option<CacheRebuildReport>> {
        match self.check_integrity() {
            Ok(true) => {},
            Ok(false) => {
                let report = self.rebuild_safely("integrity_check_failed")?;
                return Ok(Some(report));
            },
            Err(err) if is_cache_corruption_error(&err) => {
                let report = self.rebuild_safely("integrity_check_corrupt_error")?;
                return Ok(Some(report));
            },
            Err(err) => return Err(err),
        }

        match self.initialize() {
            Ok(()) => Ok(None),
            Err(err) if is_cache_corruption_error(&err) => {
                let report = self.rebuild_safely("schema_init_corrupt_error")?;
                Ok(Some(report))
            },
            Err(err) => Err(err),
        }
    }

    pub fn with_max_age_days(mut self, max_age_days: u32) -> MessageCacheResult<Self> {
        validate_retention_days(max_age_days)?;
        self.max_age_days = Some(max_age_days);
        self.last_write_retention_sweep = Arc::new(Mutex::new(HashMap::new()));
        Ok(self)
    }

    /// Cap retained messages per channel/supergroup (0 disables per-chat capping).
    /// Personal direct-message dialogs (`user` chats) are never capped.
    pub fn with_max_per_chat(mut self, max_per_chat: u32) -> MessageCacheResult<Self> {
        if max_per_chat > MAX_MESSAGE_CACHE_MAX_PER_CHAT {
            return Err(MessageCacheError::InvalidMaxPerChat {
                requested: max_per_chat,
                maximum: MAX_MESSAGE_CACHE_MAX_PER_CHAT,
            });
        }
        self.max_per_chat = if max_per_chat == 0 { None } else { Some(max_per_chat) };
        self.last_write_retention_sweep = Arc::new(Mutex::new(HashMap::new()));
        Ok(self)
    }

    /// Override the minimum interval between full-table retention sweeps
    /// triggered inside write transactions.
    #[must_use]
    pub fn with_write_retention_interval_secs(mut self, interval_secs: i64) -> Self {
        self.write_retention_interval_secs = interval_secs;
        self
    }

    pub fn initialize(&self) -> MessageCacheResult<()> {
        let mut connection = self.connection()?;
        initialize_or_validate_schema(&mut connection)
    }

    pub fn bind_account(&self, metadata: &AccountMetadata) -> MessageCacheResult<u64> {
        let connection = self.connection()?;
        let existing: Option<(Option<String>, Option<String>, i64, i64)> = connection
            .query_row(
                "SELECT display_name, username, observed_at_unix, generation
                 FROM cache_accounts
                 WHERE account_user_id = ?1",
                [metadata.account_user_id],
                |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?)),
            )
            .optional()?;
        if let Some((display_name, username, observed_at_unix, generation)) = existing
            && display_name == metadata.display_name
            && username == metadata.username
            && metadata.observed_at_unix >= observed_at_unix
            && metadata.observed_at_unix.saturating_sub(observed_at_unix)
                < ACCOUNT_BIND_REFRESH_INTERVAL_SECS
        {
            return generation_to_u64(generation);
        }
        connection.execute(
            "INSERT INTO cache_accounts (
                 account_user_id, display_name, username, observed_at_unix, generation
             ) VALUES (?1, ?2, ?3, ?4, 0)
             ON CONFLICT(account_user_id) DO UPDATE SET
                 display_name = excluded.display_name,
                 username = excluded.username,
                 observed_at_unix = excluded.observed_at_unix",
            params![
                metadata.account_user_id,
                metadata.display_name,
                metadata.username,
                metadata.observed_at_unix,
            ],
        )?;
        required_generation(&connection, metadata.account_user_id)
    }

    pub fn account_generation(&self, account_user_id: i64) -> MessageCacheResult<Option<u64>> {
        let connection = self.reader_connection()?;
        optional_generation(&connection, account_user_id)
    }

    /// Return every account currently bound to this cache together with the
    /// generation that scopes account-local maintenance transactions.
    pub fn bound_account_generations(&self) -> MessageCacheResult<Vec<(i64, u64)>> {
        let connection = self.reader_connection()?;
        let mut statement = connection.prepare_cached(
            "SELECT account_user_id, generation
             FROM cache_accounts
             ORDER BY account_user_id ASC",
        )?;
        statement
            .query_map([], |row| Ok((row.get::<_, i64>(0)?, row.get::<_, i64>(1)?)))?
            .map(|row| {
                let (account_user_id, generation) = row?;
                Ok((account_user_id, generation_to_u64(generation)?))
            })
            .collect()
    }

    pub fn global_update_state(
        &self,
        account_user_id: i64,
    ) -> MessageCacheResult<(u64, Option<GlobalUpdateCursor>)> {
        let connection = self.reader_connection()?;
        let generation = required_generation(&connection, account_user_id)?;
        let cursor = load_global_update_cursor(&connection, account_user_id)?;
        Ok((generation, cursor))
    }

    pub fn dialog_sync_state(
        &self,
        account_user_id: i64,
        chat_id: &str,
    ) -> MessageCacheResult<(u64, u64, Option<i32>, Option<DialogCheckpoint>)> {
        let connection = self.reader_connection()?;
        let generation = required_generation(&connection, account_user_id)?;
        let revision = chat_revision_in_connection(&connection, account_user_id, chat_id)?;
        let frontier_message_id =
            max_message_id_in_connection(&connection, account_user_id, chat_id)?;
        let checkpoint = dialog_checkpoint_in_connection(&connection, account_user_id, chat_id)?;
        Ok((generation, revision, frontier_message_id, checkpoint))
    }

    pub fn chat_revision(&self, account_user_id: i64, chat_id: &str) -> MessageCacheResult<u64> {
        let connection = self.reader_connection()?;
        require_account(&connection, account_user_id)?;
        chat_revision_in_connection(&connection, account_user_id, chat_id)
    }

    pub fn require_generation(
        &self,
        account_user_id: i64,
        expected: u64,
    ) -> MessageCacheResult<()> {
        let connection = self.reader_connection()?;
        let current = required_generation(&connection, account_user_id)?;
        if current == expected {
            Ok(())
        } else {
            Err(MessageCacheError::StaleGeneration { expected, current })
        }
    }

    /// Delete message-history rows older than the configured UTC age while
    /// preserving dialogs, delete tombstones, incoming events, and the live
    /// Telegram update cursor. Any affected dialog checkpoint becomes partial
    /// because the cache no longer contains its complete historical prefix.
    pub fn prune_configured_messages_if_generation(
        &self,
        account_user_id: i64,
        expected_generation: u64,
        now_unix: i64,
    ) -> MessageCacheResult<Option<MessageRetentionResult>> {
        let cutoff_unix = self.retention_cutoff(now_unix)?;
        if cutoff_unix.is_none() && self.max_per_chat.is_none() {
            return Ok(None);
        }
        let mut connection = self.connection()?;
        let transaction = connection.transaction_with_behavior(TransactionBehavior::Immediate)?;
        require_expected_generation(&transaction, account_user_id, expected_generation)?;
        let result = prune_messages_before_in_transaction(
            &transaction,
            account_user_id,
            cutoff_unix,
            self.max_per_chat,
            now_unix,
        )?;
        bump_chat_revisions(
            &transaction,
            account_user_id,
            &result.affected_chats.iter().cloned().collect(),
        )?;
        transaction.commit()?;
        if result.removed_messages > 0 {
            best_effort_incremental_vacuum(&connection, DEFAULT_INCREMENTAL_VACUUM_PAGES);
        }
        best_effort_wal_checkpoint_truncate(&connection);
        self.record_retention_sweep(account_user_id, now_unix);
        self.ensure_sidecars_restricted()?;
        Ok(Some(result))
    }

    /// Best-effort `PRAGMA wal_checkpoint(TRUNCATE)` on `message-cache.sqlite`
    /// to keep the `-wal` sidecar bounded. Returns `Ok(true)` if the checkpoint
    /// completed without busy readers, `Ok(false)` if the DB does not exist or
    /// readers were active.
    pub fn checkpoint_wal_truncate(&self) -> MessageCacheResult<bool> {
        if !self.path.exists() {
            return Ok(false);
        }
        let connection = self.connection()?;
        let stats = wal_checkpoint(&connection, "TRUNCATE")?;
        self.ensure_sidecars_restricted()?;
        Ok(!stats.busy)
    }

    /// Reclaim up to `max_pages` freelist pages via `PRAGMA incremental_vacuum`
    /// when `auto_vacuum = INCREMENTAL` is active, returning the count of freed
    /// freelist pages.
    pub fn incremental_vacuum(&self, max_pages: u32) -> MessageCacheResult<u64> {
        if !self.path.exists() || max_pages == 0 {
            return Ok(0);
        }
        let connection = self.connection()?;
        let freed = maybe_incremental_vacuum(&connection, max_pages)?;
        self.ensure_sidecars_restricted()?;
        Ok(freed)
    }

    /// Service compaction for `message-cache.sqlite`:
    /// - Validates integrity via `PRAGMA quick_check(1)` fail-closed before mutating.
    /// - Upgrades legacy `auto_vacuum != INCREMENTAL` databases via
    ///   `PRAGMA auto_vacuum = INCREMENTAL; VACUUM;` + `PRAGMA wal_checkpoint(TRUNCATE)`.
    /// - Compacts already-incremental databases via `PRAGMA incremental_vacuum;` +
    ///   `PRAGMA wal_checkpoint(TRUNCATE)`.
    ///
    /// Compact `message-cache.sqlite` using default fragmentation thresholds
    /// (`> 64 MiB` and `file_bytes / payload_bytes > 2.2`).
    pub fn vacuum_and_enable_incremental(
        &self,
        dry_run: bool,
    ) -> MessageCacheResult<MessageCacheVacuumReport> {
        self.vacuum_and_enable_incremental_with_thresholds(
            dry_run,
            DEFAULT_VACUUM_FRAGMENTATION_MIN_BYTES,
            DEFAULT_VACUUM_FRAGMENTATION_RATIO,
        )
    }

    /// Background-safe maintenance check: only runs full `VACUUM` + `wal_checkpoint(TRUNCATE)`
    /// when the main SQLite file exceeds `DEFAULT_VACUUM_FRAGMENTATION_MIN_BYTES` (64 MiB)
    /// and internal fragmentation exceeds `DEFAULT_VACUUM_FRAGMENTATION_RATIO` (2.2x).
    /// Returns `Ok(None)` immediately (without querying SQLite) for databases `<= 64 MiB`.
    pub fn compact_if_fragmented(&self) -> MessageCacheResult<Option<MessageCacheVacuumReport>> {
        let main_bytes = fs::symlink_metadata(&self.path).map(|m| m.len()).unwrap_or(0);
        if main_bytes <= DEFAULT_VACUUM_FRAGMENTATION_MIN_BYTES {
            return Ok(None);
        }
        let dry = self.vacuum_and_enable_incremental(true)?;
        if dry.mode == "full_vacuum_fragmented" || dry.mode == "full_vacuum_enable_incremental" {
            let report = self.vacuum_and_enable_incremental(false)?;
            Ok(Some(report))
        } else {
            Ok(None)
        }
    }

    pub fn vacuum_and_enable_incremental_with_thresholds(
        &self,
        dry_run: bool,
        fragmentation_min_bytes: u64,
        fragmentation_max_ratio: f64,
    ) -> MessageCacheResult<MessageCacheVacuumReport> {
        if !self.path.exists() {
            return Ok(MessageCacheVacuumReport {
                path: self.path.display().to_string(),
                dry_run,
                skipped_missing: true,
                auto_vacuum_before: 0,
                auto_vacuum_after: 0,
                page_size: 0,
                page_count_before: 0,
                page_count_after: 0,
                freelist_count_before: 0,
                freelist_count_after: 0,
                payload_bytes: 0,
                fragmentation_ratio_x100: 0,
                bytes_before: 0,
                bytes_after: 0,
                bytes_reclaimed: 0,
                wal_checkpoint_busy: false,
                wal_log_frames: 0,
                wal_checkpointed_frames: 0,
                mode: "missing".to_string(),
            });
        }

        let bytes_before = sqlite_bundle_size_bytes(&self.path);

        if dry_run {
            let dry_result = (|| -> MessageCacheResult<MessageCacheVacuumReport> {
                let ro = Connection::open_with_flags(
                    &self.path,
                    rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY
                        | rusqlite::OpenFlags::SQLITE_OPEN_NO_MUTEX,
                )?;
                let _ = ro.busy_timeout(std::time::Duration::from_secs(5));
                let quick: String = ro.query_row("PRAGMA quick_check(1)", [], |row| row.get(0))?;
                if !quick.eq_ignore_ascii_case("ok") {
                    return Err(MessageCacheError::CorruptData(format!(
                        "refusing to vacuum message-cache: PRAGMA quick_check(1) returned {quick:?}"
                    )));
                }
                let (auto_vacuum_before, page_size, page_count_before, freelist_count_before) =
                    read_sqlite_page_metrics(&ro)?;
                let payload_bytes = read_cache_payload_bytes(&ro)?;
                let db_file_bytes = page_size.saturating_mul(page_count_before);
                let fragmented = should_full_vacuum_for_fragmentation(
                    db_file_bytes,
                    payload_bytes,
                    fragmentation_min_bytes,
                    fragmentation_max_ratio,
                );
                let ratio_x100 = compute_fragmentation_ratio_x100(db_file_bytes, payload_bytes);
                let mode =
                    classify_vacuum_mode(auto_vacuum_before, freelist_count_before, fragmented);
                Ok(MessageCacheVacuumReport {
                    path: self.path.display().to_string(),
                    dry_run: true,
                    skipped_missing: false,
                    auto_vacuum_before,
                    auto_vacuum_after: auto_vacuum_before,
                    page_size,
                    page_count_before,
                    page_count_after: page_count_before,
                    freelist_count_before,
                    freelist_count_after: freelist_count_before,
                    payload_bytes,
                    fragmentation_ratio_x100: ratio_x100,
                    bytes_before,
                    bytes_after: bytes_before,
                    bytes_reclaimed: 0,
                    wal_checkpoint_busy: false,
                    wal_log_frames: 0,
                    wal_checkpointed_frames: 0,
                    mode: mode.to_string(),
                })
            })();
            // SQLite WAL read-only opens can materialize `-shm`/`-wal` sidecars; enforce 0o600.
            let restrict_res = restrict_private_sqlite_files(&self.path);
            return match (dry_result, restrict_res) {
                (Ok(report), Ok(())) => Ok(report),
                (Ok(_), Err(err)) => Err(MessageCacheError::Sqlite(err)),
                (Err(err), _) => Err(err),
            };
        }

        // Release pooled connections in this process so WAL checkpoints and VACUUM
        // do not self-contend on an open reader snapshot.
        let pool = shared_pool(&self.path, PoolProfile::PrivateWal(SynchronousMode::Normal));
        pool.invalidate_and_close();

        let live_result = (|| -> MessageCacheResult<MessageCacheVacuumReport> {
            let mut connection = open_private_wal(&self.path, SynchronousMode::Normal)?;
            connection.busy_timeout(std::time::Duration::from_secs(30))?;

            let pre_quick: String =
                connection.query_row("PRAGMA quick_check(1)", [], |row| row.get(0))?;
            if !pre_quick.eq_ignore_ascii_case("ok") {
                return Err(MessageCacheError::CorruptData(format!(
                    "refusing to vacuum message-cache: PRAGMA quick_check(1) returned {pre_quick:?}"
                )));
            }

            let (auto_vacuum_before, page_size_before, page_count_before, freelist_count_before) =
                read_sqlite_page_metrics(&connection)?;
            let payload_bytes = read_cache_payload_bytes(&connection)?;
            let db_file_bytes = page_size_before.saturating_mul(page_count_before);
            let fragmented = should_full_vacuum_for_fragmentation(
                db_file_bytes,
                payload_bytes,
                fragmentation_min_bytes,
                fragmentation_max_ratio,
            );
            let ratio_x100 = compute_fragmentation_ratio_x100(db_file_bytes, payload_bytes);
            let mode = classify_vacuum_mode(auto_vacuum_before, freelist_count_before, fragmented);

            if (auto_vacuum_before != AUTO_VACUUM_INCREMENTAL || fragmented)
                && page_size_before < DEFAULT_CACHE_PAGE_SIZE
            {
                // Close the WAL connection cleanly before switching journal_mode to DELETE
                // for the page_size upgrade + VACUUM, then reopen in WAL mode.
                drop(connection);
                let vacuum_conn = Connection::open(&self.path)?;
                vacuum_conn.busy_timeout(std::time::Duration::from_secs(30))?;
                run_full_vacuum_with_page_size(
                    &vacuum_conn,
                    page_size_before,
                    DEFAULT_CACHE_PAGE_SIZE,
                )?;
                drop(vacuum_conn);
                connection = open_private_wal(&self.path, SynchronousMode::Normal)?;
                connection.busy_timeout(std::time::Duration::from_secs(30))?;
            } else if auto_vacuum_before != AUTO_VACUUM_INCREMENTAL || fragmented {
                connection.pragma_update(None, "auto_vacuum", "INCREMENTAL")?;
                connection.execute_batch("VACUUM;")?;
            } else if freelist_count_before > 0 {
                run_incremental_vacuum_pragma(&connection, None)?;
            }
            // Bound checkpoint wait so an external long-lived reader snapshot surfaces
            // `wal_checkpoint_busy = true` promptly instead of stalling for 30 seconds.
            connection.busy_timeout(std::time::Duration::from_secs(1))?;
            let ckpt = wal_checkpoint(&connection, "TRUNCATE")?;
            connection.busy_timeout(std::time::Duration::from_secs(30))?;
            if ckpt.busy {
                tracing::warn!(
                    path = %self.path.display(),
                    wal_log_frames = ckpt.log_frames,
                    wal_checkpointed_frames = ckpt.checkpointed_frames,
                    "PRAGMA wal_checkpoint(TRUNCATE) reported busy; -wal could not be truncated"
                );
            }

            let post_quick: String =
                connection.query_row("PRAGMA quick_check(1)", [], |row| row.get(0))?;
            if !post_quick.eq_ignore_ascii_case("ok") {
                return Err(MessageCacheError::CorruptData(format!(
                    "message-cache failed post-vacuum quick_check(1): {post_quick:?}"
                )));
            }
            let (auto_vacuum_after, page_size_after, page_count_after, freelist_count_after) =
                read_sqlite_page_metrics(&connection)?;
            if auto_vacuum_after != AUTO_VACUUM_INCREMENTAL {
                return Err(MessageCacheError::CorruptData(format!(
                    "expected auto_vacuum={AUTO_VACUUM_INCREMENTAL} after vacuum, got {auto_vacuum_after}"
                )));
            }
            drop(connection);
            restrict_private_sqlite_files(&self.path)?;
            let bytes_after = sqlite_bundle_size_bytes(&self.path);

            Ok(MessageCacheVacuumReport {
                path: self.path.display().to_string(),
                dry_run: false,
                skipped_missing: false,
                auto_vacuum_before,
                auto_vacuum_after,
                page_size: page_size_after,
                page_count_before,
                page_count_after,
                freelist_count_before,
                freelist_count_after,
                payload_bytes,
                fragmentation_ratio_x100: ratio_x100,
                bytes_before,
                bytes_after,
                bytes_reclaimed: bytes_before.saturating_sub(bytes_after),
                wal_checkpoint_busy: ckpt.busy,
                wal_log_frames: ckpt.log_frames,
                wal_checkpointed_frames: ckpt.checkpointed_frames,
                mode: mode.to_string(),
            })
        })();

        if live_result.is_err() {
            let _ = restrict_private_sqlite_files(&self.path);
        }
        live_result
    }

    fn retention_cutoff(&self, now_unix: i64) -> MessageCacheResult<Option<i64>> {
        self.max_age_days
            .map(|days| {
                validate_retention_days(days)?;
                let retention_seconds =
                    i64::from(days).checked_mul(SECONDS_PER_DAY).ok_or_else(|| {
                        MessageCacheError::CorruptData(
                            "message-cache retention duration overflowed".to_string(),
                        )
                    })?;
                now_unix.checked_sub(retention_seconds).ok_or_else(|| {
                    MessageCacheError::CorruptData(
                        "message-cache retention cutoff overflowed".to_string(),
                    )
                })
            })
            .transpose()
    }

    fn retention_cutoff_now(&self) -> MessageCacheResult<Option<(i64, i64)>> {
        let now_unix = Utc::now().timestamp();
        Ok(self.retention_cutoff(now_unix)?.map(|cutoff_unix| (now_unix, cutoff_unix)))
    }

    fn should_run_write_retention_sweep(&self, account_user_id: i64, now_unix: i64) -> bool {
        let guard = self
            .last_write_retention_sweep
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let last_sweep = guard.get(&account_user_id).copied();
        should_run_throttled_retention_sweep(
            last_sweep,
            now_unix,
            self.write_retention_interval_secs,
        )
    }

    fn record_retention_sweep(&self, account_user_id: i64, now_unix: i64) {
        let mut guard = self
            .last_write_retention_sweep
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        guard.insert(account_user_id, now_unix);
    }

    fn enforce_configured_retention_throttled(
        &self,
        connection: &Connection,
        account_user_id: i64,
        retention_window: Option<(i64, i64)>,
    ) -> MessageCacheResult<Option<(i64, MessageRetentionResult)>> {
        if retention_window.is_none() && self.max_per_chat.is_none() {
            return Ok(None);
        }
        let (now_unix, cutoff_unix) = match retention_window {
            Some((now_unix, cutoff_unix)) => (now_unix, Some(cutoff_unix)),
            None => (Utc::now().timestamp(), None),
        };
        if !self.should_run_write_retention_sweep(account_user_id, now_unix) {
            return Ok(None);
        }
        let result = prune_messages_before_in_transaction(
            connection,
            account_user_id,
            cutoff_unix,
            self.max_per_chat,
            now_unix,
        )?;
        Ok(Some((now_unix, result)))
    }

    pub fn global_update_cursor(
        &self,
        account_user_id: i64,
    ) -> MessageCacheResult<Option<GlobalUpdateCursor>> {
        let connection = self.connection()?;
        require_account(&connection, account_user_id)?;
        load_global_update_cursor(&connection, account_user_id)
    }

    pub fn set_global_update_cursor(
        &self,
        account_user_id: i64,
        cursor: &GlobalUpdateCursor,
    ) -> MessageCacheResult<()> {
        self.set_global_update_cursor_inner(account_user_id, None, None, cursor)
    }

    pub fn set_global_update_cursor_if_state(
        &self,
        account_user_id: i64,
        expected_generation: u64,
        expected_cursor: Option<&GlobalUpdateCursor>,
        cursor: &GlobalUpdateCursor,
    ) -> MessageCacheResult<()> {
        self.set_global_update_cursor_inner(
            account_user_id,
            Some(expected_generation),
            Some(expected_cursor),
            cursor,
        )
    }

    fn set_global_update_cursor_inner(
        &self,
        account_user_id: i64,
        expected_generation: Option<u64>,
        expected_cursor: Option<Option<&GlobalUpdateCursor>>,
        cursor: &GlobalUpdateCursor,
    ) -> MessageCacheResult<()> {
        let mut connection = self.connection()?;
        let transaction = connection.transaction_with_behavior(TransactionBehavior::Immediate)?;
        if let Some(expected_generation) = expected_generation {
            require_expected_generation(&transaction, account_user_id, expected_generation)?;
        } else {
            require_account(&transaction, account_user_id)?;
        }
        if let Some(expected_cursor) = expected_cursor
            && load_global_update_cursor(&transaction, account_user_id)?.as_ref() != expected_cursor
        {
            return Err(MessageCacheError::StaleUpdateCursor);
        }
        if cursor.phase == CacheSyncPhase::ResyncRequired {
            invalidate_incoming_event_stream(
                &transaction,
                account_user_id,
                "telegram_resync",
                Utc::now().timestamp_millis(),
            )?;
        }
        upsert_global_update_cursor(&transaction, account_user_id, cursor)?;
        transaction.commit()?;
        self.ensure_sidecars_restricted()?;
        Ok(())
    }

    pub fn mark_global_update_degraded_if_generation(
        &self,
        account_user_id: i64,
        expected_generation: u64,
        error_code: &str,
    ) -> MessageCacheResult<()> {
        let mut connection = self.connection()?;
        let transaction = connection.transaction_with_behavior(TransactionBehavior::Immediate)?;
        require_expected_generation(&transaction, account_user_id, expected_generation)?;
        if let Some(mut cursor) = load_global_update_cursor(&transaction, account_user_id)?
            && cursor.phase != CacheSyncPhase::ResyncRequired
        {
            cursor.phase = CacheSyncPhase::Degraded;
            cursor.last_error_code = Some(error_code.to_string());
            upsert_global_update_cursor(&transaction, account_user_id, &cursor)?;
        }
        transaction.commit()?;
        self.ensure_sidecars_restricted()?;
        Ok(())
    }

    /// Resolve an existing opaque event cursor, or create a restart-safe
    /// checkpoint at the current journal head when no cursor is supplied.
    pub fn incoming_event_window(
        &self,
        account_user_id: i64,
        cursor: Option<&str>,
        now_unix_ms: i64,
    ) -> MessageCacheResult<IncomingEventWindow> {
        let mut connection = self.connection()?;
        let transaction = connection.transaction_with_behavior(TransactionBehavior::Immediate)?;
        require_account(&transaction, account_user_id)?;
        let cursor = match cursor {
            Some(token) => {
                let cursor = resolve_event_cursor(&transaction, account_user_id, token)?;
                ensure_event_stream_available(&transaction, account_user_id)?;
                cursor
            },
            None => {
                ensure_event_stream_available(&transaction, account_user_id)?;
                let baseline_event_id = latest_incoming_event_id(&transaction, account_user_id)?;
                persist_event_cursor(
                    &transaction,
                    account_user_id,
                    baseline_event_id,
                    &BTreeMap::new(),
                    now_unix_ms,
                )?
            },
        };
        ensure_event_cursor_retained(&transaction, account_user_id, &cursor)?;
        let events = load_unconsumed_incoming_events(&transaction, account_user_id, &cursor)?;
        transaction.commit()?;
        self.ensure_sidecars_restricted()?;
        Ok(IncomingEventWindow { cursor, events })
    }

    /// Advance past every event through the supplied journal identity. Events
    /// committed later remain visible from the returned immutable cursor.
    pub fn advance_incoming_event_cursor_all(
        &self,
        account_user_id: i64,
        cursor: &IncomingEventCursor,
        through_event_id: i64,
        now_unix_ms: i64,
    ) -> MessageCacheResult<String> {
        let mut connection = self.connection()?;
        let transaction = connection.transaction_with_behavior(TransactionBehavior::Immediate)?;
        require_account(&transaction, account_user_id)?;
        let cursor = resolve_event_cursor(&transaction, account_user_id, &cursor.token)?;
        ensure_event_stream_available(&transaction, account_user_id)?;
        ensure_event_cursor_retained(&transaction, account_user_id, &cursor)?;
        require_incoming_event(&transaction, account_user_id, None, through_event_id)?;
        if through_event_id < cursor.baseline_event_id {
            return Err(MessageCacheError::CorruptData(format!(
                "event cursor cannot move backward from {} to {through_event_id}",
                cursor.baseline_event_id
            )));
        }
        let mut consumed = cursor.consumed_through_by_chat.clone();
        for event in load_unconsumed_incoming_events(&transaction, account_user_id, &cursor)? {
            if event.event_id > through_event_id {
                break;
            }
            consumed
                .entry(event.chat_id)
                .and_modify(|current| *current = (*current).max(event.event_id))
                .or_insert(event.event_id);
        }
        let successor = compact_and_persist_event_cursor(
            &transaction,
            account_user_id,
            &cursor,
            consumed,
            now_unix_ms,
        )?;
        transaction.commit()?;
        self.ensure_sidecars_restricted()?;
        Ok(successor.token)
    }

    /// Mark one chat's settled burst as observed without consuming interleaved
    /// events from other chats. The persisted cursor is compacted whenever a
    /// fully consumed prefix can be represented by one global baseline.
    pub fn advance_incoming_event_cursor_chat(
        &self,
        account_user_id: i64,
        cursor: &IncomingEventCursor,
        chat_id: &str,
        through_event_id: i64,
        now_unix_ms: i64,
    ) -> MessageCacheResult<String> {
        let mut connection = self.connection()?;
        let transaction = connection.transaction_with_behavior(TransactionBehavior::Immediate)?;
        require_account(&transaction, account_user_id)?;
        let cursor = resolve_event_cursor(&transaction, account_user_id, &cursor.token)?;
        ensure_event_stream_available(&transaction, account_user_id)?;
        ensure_event_cursor_retained(&transaction, account_user_id, &cursor)?;
        require_incoming_event(&transaction, account_user_id, Some(chat_id), through_event_id)?;

        let mut consumed = cursor.consumed_through_by_chat.clone();
        consumed
            .entry(chat_id.to_string())
            .and_modify(|current| *current = (*current).max(through_event_id))
            .or_insert(through_event_id);

        let successor = compact_and_persist_event_cursor(
            &transaction,
            account_user_id,
            &cursor,
            consumed,
            now_unix_ms,
        )?;
        transaction.commit()?;
        self.ensure_sidecars_restricted()?;
        Ok(successor.token)
    }

    pub fn upsert_dialog(
        &self,
        account_user_id: i64,
        dialog: &DialogMetadata,
    ) -> MessageCacheResult<()> {
        let connection = self.connection()?;
        require_account(&connection, account_user_id)?;
        connection.execute(
            "INSERT INTO cache_dialogs (
                 account_user_id, chat_id, chat_ref, chat_kind, title, username,
                 observed_at_unix
             ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)
             ON CONFLICT(account_user_id, chat_id) DO UPDATE SET
                 chat_ref = excluded.chat_ref,
                 chat_kind = COALESCE(excluded.chat_kind, cache_dialogs.chat_kind),
                 title = excluded.title,
                 username = excluded.username,
                 observed_at_unix = excluded.observed_at_unix",
            params![
                account_user_id,
                dialog.chat_id,
                dialog.chat_ref,
                dialog.chat_kind,
                dialog.title,
                dialog.username,
                dialog.observed_at_unix,
            ],
        )?;
        Ok(())
    }

    pub fn upsert_dialog_checkpoint(
        &self,
        account_user_id: i64,
        checkpoint: &DialogCheckpoint,
    ) -> MessageCacheResult<()> {
        let mut connection = self.connection()?;
        let transaction = connection.transaction_with_behavior(TransactionBehavior::Immediate)?;
        require_account(&transaction, account_user_id)?;
        transaction.execute(
            "INSERT INTO cache_sync_state (
                 account_user_id, chat_id, frontier_message_id, oldest_message_id,
                 history_complete, observed_at_unix
             ) VALUES (?1, ?2, ?3, ?4, ?5, ?6)
             ON CONFLICT(account_user_id, chat_id) DO UPDATE SET
                 frontier_message_id = excluded.frontier_message_id,
                 oldest_message_id = excluded.oldest_message_id,
                 history_complete = excluded.history_complete,
                 observed_at_unix = excluded.observed_at_unix",
            params![
                account_user_id,
                checkpoint.chat_id,
                checkpoint.frontier_message_id,
                checkpoint.oldest_message_id,
                i64::from(checkpoint.history_complete),
                checkpoint.observed_at_unix,
            ],
        )?;
        bump_chat_revisions(
            &transaction,
            account_user_id,
            &BTreeSet::from([checkpoint.chat_id.clone()]),
        )?;
        transaction.commit()?;
        self.ensure_sidecars_restricted()?;
        Ok(())
    }

    pub fn dialog_checkpoint(
        &self,
        account_user_id: i64,
        chat_id: &str,
    ) -> MessageCacheResult<Option<DialogCheckpoint>> {
        let connection = self.connection()?;
        require_account(&connection, account_user_id)?;
        connection
            .query_row(
                "SELECT chat_id, frontier_message_id, oldest_message_id,
                        history_complete, observed_at_unix
                 FROM cache_sync_state
                 WHERE account_user_id = ?1 AND chat_id = ?2",
                params![account_user_id, chat_id],
                |row| {
                    Ok(DialogCheckpoint {
                        chat_id: row.get(0)?,
                        frontier_message_id: row.get(1)?,
                        oldest_message_id: row.get(2)?,
                        history_complete: row.get::<_, i64>(3)? != 0,
                        observed_at_unix: row.get(4)?,
                    })
                },
            )
            .optional()
            .map_err(Into::into)
    }

    pub fn upsert_message(
        &self,
        account_user_id: i64,
        message: &CachedMessageInput,
    ) -> MessageCacheResult<()> {
        self.upsert_messages(account_user_id, std::slice::from_ref(message))
    }

    pub fn upsert_messages(
        &self,
        account_user_id: i64,
        messages: &[CachedMessageInput],
    ) -> MessageCacheResult<()> {
        self.upsert_messages_inner(account_user_id, None, None, messages, true)
    }

    pub fn upsert_messages_if_generation(
        &self,
        account_user_id: i64,
        expected_generation: u64,
        messages: &[CachedMessageInput],
    ) -> MessageCacheResult<()> {
        self.upsert_messages_inner(account_user_id, Some(expected_generation), None, messages, true)
    }

    pub fn upsert_messages_if_state(
        &self,
        account_user_id: i64,
        expected_generation: u64,
        chat_id: &str,
        expected_chat_revision: u64,
        messages: &[CachedMessageInput],
    ) -> MessageCacheResult<()> {
        self.upsert_messages_inner(
            account_user_id,
            Some(expected_generation),
            Some((chat_id.to_string(), expected_chat_revision)),
            messages,
            true,
        )
    }

    /// Best-effort passive write-through used by live read tools (`read_chat`,
    /// `search_messages`, `get_message`). Still rejects incoming rows older
    /// than the configured retention cutoff in O(batch), but never runs a
    /// full-table retention sweep inside the write transaction.
    pub fn upsert_messages_passive_if_state(
        &self,
        account_user_id: i64,
        expected_generation: u64,
        chat_id: &str,
        expected_chat_revision: u64,
        messages: &[CachedMessageInput],
    ) -> MessageCacheResult<()> {
        self.upsert_messages_inner(
            account_user_id,
            Some(expected_generation),
            Some((chat_id.to_string(), expected_chat_revision)),
            messages,
            false,
        )
    }

    fn upsert_messages_inner(
        &self,
        account_user_id: i64,
        expected_generation: Option<u64>,
        expected_chat_state: Option<(String, u64)>,
        messages: &[CachedMessageInput],
        run_full_retention_sweep: bool,
    ) -> MessageCacheResult<()> {
        if let Some((chat_id, _)) = &expected_chat_state
            && messages.iter().any(|message| message.chat_id != *chat_id)
        {
            let actual = messages
                .iter()
                .find(|message| message.chat_id != *chat_id)
                .map(|message| message.chat_id.clone())
                .unwrap_or_default();
            return Err(MessageCacheError::DialogBatchChatMismatch {
                expected: chat_id.clone(),
                actual,
            });
        }
        let retention_window = self.retention_cutoff_now()?;
        let mut connection = self.connection()?;
        let transaction = connection.transaction_with_behavior(TransactionBehavior::Immediate)?;
        if let Some(expected_generation) = expected_generation {
            require_expected_generation(&transaction, account_user_id, expected_generation)?;
        } else {
            require_account(&transaction, account_user_id)?;
        }
        if let Some((chat_id, expected_revision)) = &expected_chat_state
            && chat_revision_in_connection(&transaction, account_user_id, chat_id)?
                != *expected_revision
        {
            return Err(MessageCacheError::StaleDialogCursor { chat_id: chat_id.clone() });
        }
        let mut affected_chats = BTreeSet::new();
        {
            let mut upsert = transaction.prepare_cached(
                "INSERT INTO cache_messages (
                     account_user_id, chat_id, message_id, message_json, sender_ref,
                     text, date_unix, edit_date, observed_at_unix, source
                 )
                 SELECT ?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10
                 WHERE NOT EXISTS (
                     SELECT 1 FROM cache_tombstones
                     WHERE account_user_id = ?1 AND chat_id = ?2 AND message_id = ?3
                 )
                   AND NOT EXISTS (
                     SELECT 1 FROM cache_global_tombstones
                     WHERE account_user_id = ?1 AND message_id = ?3
                       AND NOT EXISTS (
                           SELECT 1 FROM cache_dialogs
                           WHERE account_user_id = ?1 AND chat_id = ?2
                             AND chat_kind IN ('channel', 'supergroup', 'gigagroup')
                       )
                 )
                 ON CONFLICT(account_user_id, chat_id, message_id) DO UPDATE SET
                     message_json = excluded.message_json,
                     sender_ref = excluded.sender_ref,
                     text = excluded.text,
                     date_unix = excluded.date_unix,
                     edit_date = excluded.edit_date,
                     observed_at_unix = excluded.observed_at_unix,
                     source = excluded.source",
            )?;
            for cached in messages {
                if let Some((_, cutoff_unix)) = retention_window
                    && i64::from(cached.message.date) < cutoff_unix
                {
                    continue;
                }
                let message_json = encode_message_json_compact(&cached.message)?;
                let changed = upsert.execute(params![
                    account_user_id,
                    cached.chat_id,
                    cached.message.message_id,
                    message_json,
                    cached.message.sender_ref,
                    cached.message.text,
                    i64::from(cached.message.date),
                    cached.message.edit_date.map(i64::from),
                    cached.observed_at_unix,
                    cached.source.as_str(),
                ])?;
                if changed > 0 {
                    affected_chats.insert(cached.chat_id.clone());
                }
            }
        }
        let mut ran_retention_sweep_at = None;
        let mut retention_removed_rows = 0_u64;
        if run_full_retention_sweep
            && let Some((now_unix, retention)) = self.enforce_configured_retention_throttled(
                &transaction,
                account_user_id,
                retention_window,
            )?
        {
            affected_chats.extend(retention.affected_chats);
            retention_removed_rows = retention.removed_messages;
            ran_retention_sweep_at = Some(now_unix);
        }
        bump_chat_revisions(&transaction, account_user_id, &affected_chats)?;
        transaction.commit()?;
        if retention_removed_rows > 0 {
            best_effort_incremental_vacuum(&connection, DEFAULT_INCREMENTAL_VACUUM_PAGES);
        }
        if let Some(now_unix) = ran_retention_sweep_at {
            self.record_retention_sweep(account_user_id, now_unix);
        }
        self.ensure_sidecars_restricted()?;
        Ok(())
    }

    /// Atomically advances one dialog read-model: metadata and message rows are
    /// committed before the checkpoint becomes visible in the same transaction.
    pub fn apply_dialog_batch(
        &self,
        account_user_id: i64,
        dialog: Option<&DialogMetadata>,
        messages: &[CachedMessageInput],
        checkpoint: &DialogCheckpoint,
    ) -> MessageCacheResult<()> {
        self.apply_dialog_batch_inner(
            account_user_id,
            None,
            None,
            None,
            None,
            dialog,
            messages,
            checkpoint,
        )
    }

    #[allow(clippy::too_many_arguments)]
    pub fn apply_dialog_batch_if_state(
        &self,
        account_user_id: i64,
        expected_generation: u64,
        expected_chat_revision: u64,
        expected_frontier_message_id: Option<i32>,
        expected_checkpoint: Option<&DialogCheckpoint>,
        dialog: Option<&DialogMetadata>,
        messages: &[CachedMessageInput],
        checkpoint: &DialogCheckpoint,
    ) -> MessageCacheResult<()> {
        self.apply_dialog_batch_inner(
            account_user_id,
            Some(expected_generation),
            Some(expected_chat_revision),
            Some(expected_frontier_message_id),
            Some(expected_checkpoint),
            dialog,
            messages,
            checkpoint,
        )
    }

    #[allow(clippy::too_many_arguments)]
    fn apply_dialog_batch_inner(
        &self,
        account_user_id: i64,
        expected_generation: Option<u64>,
        expected_chat_revision: Option<u64>,
        expected_frontier_message_id: Option<Option<i32>>,
        expected_checkpoint: Option<Option<&DialogCheckpoint>>,
        dialog: Option<&DialogMetadata>,
        messages: &[CachedMessageInput],
        checkpoint: &DialogCheckpoint,
    ) -> MessageCacheResult<()> {
        if let Some(dialog) = dialog
            && dialog.chat_id != checkpoint.chat_id
        {
            return Err(MessageCacheError::DialogBatchChatMismatch {
                expected: checkpoint.chat_id.clone(),
                actual: dialog.chat_id.clone(),
            });
        }
        if let Some(message) = messages.iter().find(|message| message.chat_id != checkpoint.chat_id)
        {
            return Err(MessageCacheError::DialogBatchChatMismatch {
                expected: checkpoint.chat_id.clone(),
                actual: message.chat_id.clone(),
            });
        }

        let mut connection = self.connection()?;
        let transaction = connection.transaction_with_behavior(TransactionBehavior::Immediate)?;
        if let Some(expected_generation) = expected_generation {
            require_expected_generation(&transaction, account_user_id, expected_generation)?;
        } else {
            require_account(&transaction, account_user_id)?;
        }
        if let Some(expected_chat_revision) = expected_chat_revision
            && chat_revision_in_connection(&transaction, account_user_id, &checkpoint.chat_id)?
                != expected_chat_revision
        {
            return Err(MessageCacheError::StaleDialogCursor {
                chat_id: checkpoint.chat_id.clone(),
            });
        }
        if let Some(expected_frontier_message_id) = expected_frontier_message_id {
            let current_frontier_message_id =
                max_message_id_in_connection(&transaction, account_user_id, &checkpoint.chat_id)?;
            let current_checkpoint = dialog_checkpoint_in_connection(
                &transaction,
                account_user_id,
                &checkpoint.chat_id,
            )?;
            if current_frontier_message_id != expected_frontier_message_id
                || current_checkpoint.as_ref() != expected_checkpoint.flatten()
            {
                return Err(MessageCacheError::StaleDialogCursor {
                    chat_id: checkpoint.chat_id.clone(),
                });
            }
        }
        if let Some(dialog) = dialog {
            transaction.execute(
                "INSERT INTO cache_dialogs (
                     account_user_id, chat_id, chat_ref, chat_kind, title, username,
                     observed_at_unix
                 ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)
                 ON CONFLICT(account_user_id, chat_id) DO UPDATE SET
                     chat_ref = excluded.chat_ref,
                     chat_kind = COALESCE(excluded.chat_kind, cache_dialogs.chat_kind),
                     title = excluded.title,
                     username = excluded.username,
                     observed_at_unix = excluded.observed_at_unix",
                params![
                    account_user_id,
                    dialog.chat_id,
                    dialog.chat_ref,
                    dialog.chat_kind,
                    dialog.title,
                    dialog.username,
                    dialog.observed_at_unix,
                ],
            )?;
        }
        let retention_window = self.retention_cutoff_now()?;
        let mut dropped_expired_messages = false;
        {
            let mut upsert = transaction.prepare_cached(
                "INSERT INTO cache_messages (
                     account_user_id, chat_id, message_id, message_json, sender_ref,
                     text, date_unix, edit_date, observed_at_unix, source
                 )
                 SELECT ?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10
                 WHERE NOT EXISTS (
                     SELECT 1 FROM cache_tombstones
                     WHERE account_user_id = ?1 AND chat_id = ?2 AND message_id = ?3
                 )
                   AND NOT EXISTS (
                     SELECT 1 FROM cache_global_tombstones
                     WHERE account_user_id = ?1 AND message_id = ?3
                       AND NOT EXISTS (
                           SELECT 1 FROM cache_dialogs
                           WHERE account_user_id = ?1 AND chat_id = ?2
                             AND chat_kind IN ('channel', 'supergroup', 'gigagroup')
                       )
                 )
                 ON CONFLICT(account_user_id, chat_id, message_id) DO UPDATE SET
                     message_json = excluded.message_json,
                     sender_ref = excluded.sender_ref,
                     text = excluded.text,
                     date_unix = excluded.date_unix,
                     edit_date = excluded.edit_date,
                     observed_at_unix = excluded.observed_at_unix,
                     source = excluded.source",
            )?;
            for cached in messages {
                if let Some((_, cutoff_unix)) = retention_window
                    && i64::from(cached.message.date) < cutoff_unix
                {
                    dropped_expired_messages = true;
                    continue;
                }
                let message_json = encode_message_json_compact(&cached.message)?;
                upsert.execute(params![
                    account_user_id,
                    cached.chat_id,
                    cached.message.message_id,
                    message_json,
                    cached.message.sender_ref,
                    cached.message.text,
                    i64::from(cached.message.date),
                    cached.message.edit_date.map(i64::from),
                    cached.observed_at_unix,
                    cached.source.as_str(),
                ])?;
            }
        }
        let effective_history_complete = checkpoint.history_complete && !dropped_expired_messages;
        transaction.execute(
            "INSERT INTO cache_sync_state (
                 account_user_id, chat_id, frontier_message_id, oldest_message_id,
                 history_complete, observed_at_unix
             ) VALUES (?1, ?2, ?3, ?4, ?5, ?6)
             ON CONFLICT(account_user_id, chat_id) DO UPDATE SET
                 frontier_message_id = excluded.frontier_message_id,
                 oldest_message_id = excluded.oldest_message_id,
                 history_complete = excluded.history_complete,
                 observed_at_unix = excluded.observed_at_unix",
            params![
                account_user_id,
                checkpoint.chat_id,
                checkpoint.frontier_message_id,
                checkpoint.oldest_message_id,
                i64::from(effective_history_complete),
                checkpoint.observed_at_unix,
            ],
        )?;
        let mut affected_chats = BTreeSet::from([checkpoint.chat_id.clone()]);
        let mut ran_retention_sweep_at = None;
        let mut retention_removed_rows = 0_u64;
        if let Some((now_unix, retention)) = self.enforce_configured_retention_throttled(
            &transaction,
            account_user_id,
            retention_window,
        )? {
            affected_chats.extend(retention.affected_chats);
            retention_removed_rows = retention.removed_messages;
            ran_retention_sweep_at = Some(now_unix);
        }
        bump_chat_revisions(&transaction, account_user_id, &affected_chats)?;
        transaction.commit()?;
        if retention_removed_rows > 0 {
            best_effort_incremental_vacuum(&connection, DEFAULT_INCREMENTAL_VACUUM_PAGES);
        }
        if let Some(now_unix) = ran_retention_sweep_at {
            self.record_retention_sweep(account_user_id, now_unix);
        }
        self.ensure_sidecars_restricted()?;
        Ok(())
    }

    /// Atomically applies a global Telegram update difference and advances its
    /// cursor only after every typed cache row in that difference is durable.
    pub fn apply_update_batch(
        &self,
        account_user_id: i64,
        batch: &CacheUpdateBatch,
    ) -> MessageCacheResult<UpdateBatchApplyResult> {
        self.apply_update_batch_inner(account_user_id, None, None, batch)
    }

    pub fn apply_update_batch_if_state(
        &self,
        account_user_id: i64,
        expected_generation: u64,
        expected_cursor: &GlobalUpdateCursor,
        batch: &CacheUpdateBatch,
    ) -> MessageCacheResult<UpdateBatchApplyResult> {
        self.apply_update_batch_inner(
            account_user_id,
            Some(expected_generation),
            Some(expected_cursor),
            batch,
        )
    }

    fn apply_update_batch_inner(
        &self,
        account_user_id: i64,
        expected_generation: Option<u64>,
        expected_cursor: Option<&GlobalUpdateCursor>,
        batch: &CacheUpdateBatch,
    ) -> MessageCacheResult<UpdateBatchApplyResult> {
        let mut connection = self.connection()?;
        let transaction = connection.transaction_with_behavior(TransactionBehavior::Immediate)?;
        if let Some(expected_generation) = expected_generation {
            require_expected_generation(&transaction, account_user_id, expected_generation)?;
        } else {
            require_account(&transaction, account_user_id)?;
        }
        if let Some(expected_cursor) = expected_cursor
            && load_global_update_cursor(&transaction, account_user_id)?.as_ref()
                != Some(expected_cursor)
        {
            return Err(MessageCacheError::StaleUpdateCursor);
        }
        let mut affected_chats = BTreeSet::new();

        {
            let mut upsert_dialog = transaction.prepare_cached(
                "INSERT INTO cache_dialogs (
                     account_user_id, chat_id, chat_ref, chat_kind, title, username,
                     observed_at_unix
                 ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)
                 ON CONFLICT(account_user_id, chat_id) DO UPDATE SET
                     chat_ref = excluded.chat_ref,
                     chat_kind = COALESCE(excluded.chat_kind, cache_dialogs.chat_kind),
                     title = excluded.title,
                     username = excluded.username,
                     observed_at_unix = excluded.observed_at_unix",
            )?;
            for dialog in &batch.dialogs {
                upsert_dialog.execute(params![
                    account_user_id,
                    dialog.chat_id,
                    dialog.chat_ref,
                    dialog.chat_kind,
                    dialog.title,
                    dialog.username,
                    dialog.observed_at_unix,
                ])?;
            }
        }

        let mut inserted_incoming_events = 0_usize;
        if !batch.incoming_events.is_empty() {
            transaction.execute(
                "INSERT INTO cache_event_stream_state (
                     account_user_id, pruned_through_event_id
                 ) VALUES (?1, 0)
                 ON CONFLICT(account_user_id) DO NOTHING",
                [account_user_id],
            )?;
            {
                let mut insert_event = transaction.prepare_cached(
                    "INSERT OR IGNORE INTO cache_incoming_events (
                         account_user_id, chat_id, sender_user_id, sender_name,
                         sender_username, message_id, message_date_unix,
                         observed_at_unix_ms
                     ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8)",
                )?;
                for event in &batch.incoming_events {
                    inserted_incoming_events =
                        inserted_incoming_events.saturating_add(insert_event.execute(params![
                            account_user_id,
                            event.chat_id,
                            event.sender_user_id,
                            event.sender_name,
                            event.sender_username,
                            event.message_id,
                            event.message_date_unix,
                            event.observed_at_unix_ms,
                        ])?);
                }
            }
            prune_incoming_events(&transaction, account_user_id)?;
        }

        let retention_window = self.retention_cutoff_now()?;
        {
            let mut upsert_message = transaction.prepare_cached(
                "INSERT INTO cache_messages (
                     account_user_id, chat_id, message_id, message_json, sender_ref,
                     text, date_unix, edit_date, observed_at_unix, source
                 )
                 SELECT ?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10
                 WHERE NOT EXISTS (
                     SELECT 1 FROM cache_global_tombstones
                     WHERE account_user_id = ?1 AND message_id = ?3
                       AND NOT EXISTS (
                           SELECT 1 FROM cache_dialogs
                           WHERE account_user_id = ?1 AND chat_id = ?2
                             AND chat_kind IN ('channel', 'supergroup', 'gigagroup')
                       )
                 )
                 ON CONFLICT(account_user_id, chat_id, message_id) DO UPDATE SET
                     message_json = excluded.message_json,
                     sender_ref = excluded.sender_ref,
                     text = excluded.text,
                     date_unix = excluded.date_unix,
                     edit_date = excluded.edit_date,
                     observed_at_unix = excluded.observed_at_unix,
                     source = excluded.source",
            )?;
            let mut remove_channel_tombstone = transaction.prepare_cached(
                "DELETE FROM cache_tombstones
                 WHERE account_user_id = ?1 AND chat_id = ?2 AND message_id = ?3",
            )?;
            for cached in &batch.messages {
                if let Some((_, cutoff_unix)) = retention_window
                    && i64::from(cached.message.date) < cutoff_unix
                {
                    continue;
                }
                let message_json = encode_message_json_compact(&cached.message)?;
                let changed = upsert_message.execute(params![
                    account_user_id,
                    cached.chat_id,
                    cached.message.message_id,
                    message_json,
                    cached.message.sender_ref,
                    cached.message.text,
                    i64::from(cached.message.date),
                    cached.message.edit_date.map(i64::from),
                    cached.observed_at_unix,
                    cached.source.as_str(),
                ])?;
                if changed > 0 {
                    remove_channel_tombstone.execute(params![
                        account_user_id,
                        cached.chat_id,
                        cached.message.message_id,
                    ])?;
                    affected_chats.insert(cached.chat_id.clone());
                }
            }
        }

        {
            let mut remove_message = transaction.prepare_cached(
                "DELETE FROM cache_messages
                 WHERE account_user_id = ?1 AND chat_id = ?2 AND message_id = ?3",
            )?;
            let mut upsert_tombstone = transaction.prepare_cached(
                "INSERT INTO cache_tombstones (
                     account_user_id, chat_id, message_id, deleted_at_unix, source
                 ) VALUES (?1, ?2, ?3, ?4, ?5)
                 ON CONFLICT(account_user_id, chat_id, message_id) DO UPDATE SET
                     deleted_at_unix = excluded.deleted_at_unix,
                     source = excluded.source",
            )?;
            for tombstone in &batch.channel_tombstones {
                remove_message.execute(params![
                    account_user_id,
                    tombstone.chat_id,
                    tombstone.message_id,
                ])?;
                upsert_tombstone.execute(params![
                    account_user_id,
                    tombstone.chat_id,
                    tombstone.message_id,
                    tombstone.deleted_at_unix,
                    tombstone.source.as_str(),
                ])?;
                affected_chats.insert(tombstone.chat_id.clone());
            }
        }

        {
            let mut matching_chats = transaction.prepare_cached(
                "SELECT DISTINCT messages.chat_id
                 FROM cache_messages AS messages
                 LEFT JOIN cache_dialogs AS dialogs
                   ON dialogs.account_user_id = messages.account_user_id
                  AND dialogs.chat_id = messages.chat_id
                 WHERE messages.account_user_id = ?1 AND messages.message_id = ?2
                   AND (dialogs.chat_kind IS NULL OR dialogs.chat_kind NOT IN (
                       'channel', 'supergroup', 'gigagroup'
                   ))
                 ORDER BY messages.chat_id ASC",
            )?;
            let mut remove_messages = transaction.prepare_cached(DELETE_GLOBAL_MESSAGES_SQL)?;
            let mut upsert_global_tombstone = transaction.prepare_cached(
                "INSERT INTO cache_global_tombstones (
                     account_user_id, message_id, deleted_at_unix
                 ) VALUES (?1, ?2, ?3)
                 ON CONFLICT(account_user_id, message_id) DO UPDATE SET
                     deleted_at_unix = excluded.deleted_at_unix",
            )?;
            for message_id in &batch.global_deleted_message_ids {
                let chats = matching_chats
                    .query_map(params![account_user_id, message_id], |row| row.get::<_, String>(0))?
                    .collect::<rusqlite::Result<Vec<_>>>()?;
                affected_chats.extend(chats);
                remove_messages.execute(params![account_user_id, message_id])?;
                upsert_global_tombstone.execute(params![
                    account_user_id,
                    message_id,
                    batch.cursor.observed_at_unix,
                ])?;
            }
        }

        upsert_global_update_cursor(&transaction, account_user_id, &batch.cursor)?;
        let mut ran_retention_sweep_at = None;
        let mut retention_removed_rows = 0_u64;
        if let Some((now_unix, retention)) = self.enforce_configured_retention_throttled(
            &transaction,
            account_user_id,
            retention_window,
        )? {
            affected_chats.extend(retention.affected_chats);
            retention_removed_rows = retention.removed_messages;
            ran_retention_sweep_at = Some(now_unix);
        }
        bump_chat_revisions(&transaction, account_user_id, &affected_chats)?;
        transaction.commit()?;
        if retention_removed_rows > 0
            || !batch.channel_tombstones.is_empty()
            || !batch.global_deleted_message_ids.is_empty()
        {
            best_effort_incremental_vacuum(&connection, DEFAULT_INCREMENTAL_VACUUM_PAGES);
        }
        if let Some(now_unix) = ran_retention_sweep_at {
            self.record_retention_sweep(account_user_id, now_unix);
        }
        self.ensure_sidecars_restricted()?;
        Ok(UpdateBatchApplyResult { inserted_incoming_events })
    }

    pub fn tombstone_message(
        &self,
        account_user_id: i64,
        tombstone: &MessageTombstone,
    ) -> MessageCacheResult<()> {
        self.tombstone_messages(account_user_id, std::slice::from_ref(tombstone))
    }

    pub fn tombstone_messages(
        &self,
        account_user_id: i64,
        tombstones: &[MessageTombstone],
    ) -> MessageCacheResult<()> {
        let mut connection = self.connection()?;
        let transaction = connection.transaction_with_behavior(TransactionBehavior::Immediate)?;
        require_account(&transaction, account_user_id)?;
        let mut affected_chats = BTreeSet::new();
        {
            let mut remove_message = transaction.prepare_cached(
                "DELETE FROM cache_messages
                 WHERE account_user_id = ?1 AND chat_id = ?2 AND message_id = ?3",
            )?;
            let mut upsert_tombstone = transaction.prepare_cached(
                "INSERT INTO cache_tombstones (
                     account_user_id, chat_id, message_id, deleted_at_unix, source
                 ) VALUES (?1, ?2, ?3, ?4, ?5)
                 ON CONFLICT(account_user_id, chat_id, message_id) DO UPDATE SET
                     deleted_at_unix = excluded.deleted_at_unix,
                     source = excluded.source",
            )?;
            for tombstone in tombstones {
                remove_message.execute(params![
                    account_user_id,
                    tombstone.chat_id,
                    tombstone.message_id,
                ])?;
                upsert_tombstone.execute(params![
                    account_user_id,
                    tombstone.chat_id,
                    tombstone.message_id,
                    tombstone.deleted_at_unix,
                    tombstone.source.as_str(),
                ])?;
                affected_chats.insert(tombstone.chat_id.clone());
            }
        }
        bump_chat_revisions(&transaction, account_user_id, &affected_chats)?;
        transaction.commit()?;
        self.ensure_sidecars_restricted()?;
        Ok(())
    }

    pub fn exact_get(
        &self,
        account_user_id: i64,
        chat_id: &str,
        message_id: i32,
    ) -> MessageCacheResult<Option<CachedMessage>> {
        let connection = self.reader_connection()?;
        require_account(&connection, account_user_id)?;
        let sql = format!(
            "{MESSAGE_COLUMNS}
             WHERE account_user_id = ?1 AND chat_id = ?2 AND message_id = ?3"
        );
        let mut statement = connection.prepare_cached(&sql)?;
        let raw = statement
            .query_row(params![account_user_id, chat_id, message_id], map_raw_message)
            .optional()?;
        raw.map(decode_message).transpose()
    }

    pub fn query_newest(
        &self,
        account_user_id: i64,
        window: &MessageWindow,
        limit: usize,
    ) -> MessageCacheResult<MessagePage> {
        validate_window(window)?;
        validate_limit(limit, MAX_MESSAGE_QUERY_ROWS)?;
        let mut connection = self.reader_connection()?;
        let transaction = connection.transaction()?;
        let generation = required_generation(&transaction, account_user_id)?;
        let messages = load_messages(
            &transaction,
            account_user_id,
            window,
            None,
            false,
            limit,
            MessageOrder::NewestFirst,
        )?;
        transaction.commit()?;
        Ok(MessagePage { generation, messages })
    }

    pub fn regex_search(
        &self,
        account_user_id: i64,
        request: &RegexSearchRequest,
    ) -> MessageCacheResult<RegexSearchPage> {
        validate_window(&request.window)?;
        validate_limit(request.max_results, MAX_MESSAGE_QUERY_ROWS)?;
        validate_limit(request.max_scan_rows, MAX_REGEX_SCAN_ROWS)?;
        if request.pattern.len() > MAX_REGEX_PATTERN_BYTES {
            return Err(MessageCacheError::RegexPatternTooLong {
                actual: request.pattern.len(),
                maximum: MAX_REGEX_PATTERN_BYTES,
            });
        }
        let regex = RegexBuilder::new(&request.pattern)
            .case_insensitive(true)
            .build()
            .map_err(MessageCacheError::InvalidRegex)?;

        let mut connection = self.reader_connection()?;
        let transaction = connection.transaction()?;
        let generation = required_generation(&transaction, account_user_id)?;
        let fetch_limit = request.max_scan_rows.saturating_add(1);
        let mut raw = load_raw_messages(
            &transaction,
            account_user_id,
            &request.window,
            None,
            true,
            fetch_limit,
            MessageOrder::NewestFirst,
        )?;
        let more_candidates = raw.len() > request.max_scan_rows;
        raw.truncate(request.max_scan_rows);
        let scanned_rows = raw.len();
        let mut messages = Vec::new();
        let mut more_matches = false;
        for row in raw {
            let cached = decode_message(row)?;
            if regex.is_match(cached.message.text.as_deref().unwrap_or_default()) {
                if messages.len() < request.max_results {
                    messages.push(cached);
                } else {
                    more_matches = true;
                }
            }
        }
        transaction.commit()?;
        Ok(RegexSearchPage {
            generation,
            messages,
            scanned_rows,
            truncated: more_candidates || more_matches,
        })
    }

    pub fn fts_search(
        &self,
        account_user_id: i64,
        request: &FtsSearchRequest,
    ) -> MessageCacheResult<FtsSearchPage> {
        validate_window(&request.window)?;
        validate_limit(request.max_results, MAX_MESSAGE_QUERY_ROWS)?;
        let Some(fts_query) = build_fts5_query(&request.query) else {
            let mut connection = self.reader_connection()?;
            let transaction = connection.transaction()?;
            let generation = required_generation(&transaction, account_user_id)?;
            transaction.commit()?;
            return Ok(FtsSearchPage { generation, messages: Vec::new(), has_more: false });
        };

        let mut connection = self.reader_connection()?;
        let transaction = connection.transaction()?;
        let generation = required_generation(&transaction, account_user_id)?;
        let fetch_limit = request.max_results.saturating_add(1);
        let raw = {
            let mut statement = transaction.prepare_cached(
                "SELECT c.account_user_id, c.chat_id, c.message_id, c.message_json, c.sender_ref,
                        c.text, c.date_unix, c.edit_date, c.observed_at_unix, c.source
                 FROM cache_messages_fts f
                 JOIN cache_messages_fts_map m ON m.fts_rowid = f.rowid
                 JOIN cache_messages c
                   ON c.account_user_id = m.account_user_id
                  AND c.chat_id = m.chat_id
                  AND c.message_id = m.message_id
                 WHERE cache_messages_fts MATCH ?1
                   AND m.account_user_id = ?2
                   AND (?3 IS NULL OR m.chat_id = ?3)
                   AND (?4 IS NULL OR c.date_unix >= ?4)
                   AND (?5 IS NULL OR c.date_unix <= ?5)
                 ORDER BY c.date_unix DESC, c.message_id DESC, c.chat_id ASC
                 LIMIT ?6",
            )?;
            let mut rows = statement.query(params![
                fts_query,
                account_user_id,
                request.window.chat_id.as_deref(),
                request.window.after_unix,
                request.window.before_unix,
                usize_to_i64(fetch_limit)?,
            ])?;
            let mut matched = Vec::new();
            while let Some(row) = rows.next()? {
                matched.push(map_raw_message(row)?);
            }
            matched
        };
        let has_more = raw.len() > request.max_results;
        let mut messages = Vec::with_capacity(raw.len().min(request.max_results));
        for row in raw.into_iter().take(request.max_results) {
            messages.push(decode_message(row)?);
        }
        transaction.commit()?;
        Ok(FtsSearchPage { generation, messages, has_more })
    }

    pub fn top_senders(
        &self,
        account_user_id: i64,
        window: &MessageWindow,
        limit: usize,
    ) -> MessageCacheResult<Vec<SenderCount>> {
        validate_window(window)?;
        validate_limit(limit, MAX_MESSAGE_QUERY_ROWS)?;
        let connection = self.reader_connection()?;
        require_account(&connection, account_user_id)?;
        let mut statement = connection.prepare_cached(
            "SELECT sender_ref, COUNT(*)
             FROM cache_messages
             WHERE account_user_id = ?1
               AND sender_ref IS NOT NULL
               AND (?2 IS NULL OR chat_id = ?2)
               AND (?3 IS NULL OR date_unix >= ?3)
               AND (?4 IS NULL OR date_unix <= ?4)
             GROUP BY sender_ref
             ORDER BY COUNT(*) DESC, sender_ref ASC
             LIMIT ?5",
        )?;
        let mut rows = statement.query(params![
            account_user_id,
            window.chat_id.as_deref(),
            window.after_unix,
            window.before_unix,
            usize_to_i64(limit)?,
        ])?;
        let mut senders = Vec::new();
        while let Some(row) = rows.next()? {
            senders.push(SenderCount {
                sender_ref: row.get(0)?,
                message_count: count_to_u64(row.get(1)?)?,
            });
        }
        Ok(senders)
    }

    pub fn timeline(
        &self,
        account_user_id: i64,
        window: &MessageWindow,
        granularity: TimelineGranularity,
    ) -> MessageCacheResult<Vec<TimelinePoint>> {
        validate_window(window)?;
        let connection = self.reader_connection()?;
        require_account(&connection, account_user_id)?;
        let seconds = granularity.seconds();
        let mut statement = connection.prepare_cached(
            "SELECT date_unix - (((date_unix % ?5) + ?5) % ?5) AS bucket_start,
                    COUNT(*)
             FROM cache_messages
             WHERE account_user_id = ?1
               AND (?2 IS NULL OR chat_id = ?2)
               AND (?3 IS NULL OR date_unix >= ?3)
               AND (?4 IS NULL OR date_unix <= ?4)
             GROUP BY bucket_start
             ORDER BY bucket_start ASC",
        )?;
        let mut rows = statement.query(params![
            account_user_id,
            window.chat_id.as_deref(),
            window.after_unix,
            window.before_unix,
            seconds,
        ])?;
        let mut timeline = Vec::new();
        while let Some(row) = rows.next()? {
            timeline.push(TimelinePoint {
                start_unix: row.get(0)?,
                message_count: count_to_u64(row.get(1)?)?,
            });
        }
        Ok(timeline)
    }

    pub fn utc_today(
        &self,
        account_user_id: i64,
        chat_id: Option<&str>,
        now: DateTime<Utc>,
        limit: usize,
    ) -> MessageCacheResult<MessagePage> {
        validate_limit(limit, MAX_MESSAGE_QUERY_ROWS)?;
        let start_unix = now
            .date_naive()
            .and_hms_opt(0, 0, 0)
            .expect("midnight is always a valid naive time")
            .and_utc()
            .timestamp();
        let end_unix = start_unix.checked_add(24 * 60 * 60).ok_or_else(|| {
            MessageCacheError::CorruptData("UTC day upper bound overflowed".to_string())
        })?;
        let window = MessageWindow {
            chat_id: chat_id.map(str::to_owned),
            after_unix: Some(start_unix),
            before_unix: None,
        };
        let mut connection = self.connection()?;
        let transaction = connection.transaction()?;
        let generation = required_generation(&transaction, account_user_id)?;
        let messages = load_messages(
            &transaction,
            account_user_id,
            &window,
            Some(end_unix),
            false,
            limit,
            MessageOrder::Chronological,
        )?;
        transaction.commit()?;
        Ok(MessagePage { generation, messages })
    }

    pub fn chronological_source_rows(
        &self,
        account_user_id: i64,
        window: &MessageWindow,
        limit: usize,
    ) -> MessageCacheResult<SourceRowsPage> {
        validate_window(window)?;
        validate_limit(limit, MAX_SOURCE_ROWS)?;
        let mut connection = self.connection()?;
        let transaction = connection.transaction()?;
        let generation = required_generation(&transaction, account_user_id)?;
        let messages = load_messages(
            &transaction,
            account_user_id,
            window,
            None,
            false,
            limit,
            MessageOrder::Chronological,
        )?;
        let rows = messages.into_iter().map(MessageSourceRow::from).collect();
        transaction.commit()?;
        Ok(SourceRowsPage { generation, rows })
    }

    pub fn source_rows_json(
        &self,
        account_user_id: i64,
        window: &MessageWindow,
        limit: usize,
    ) -> MessageCacheResult<SourceExport> {
        let page = self.chronological_source_rows(account_user_id, window, limit)?;
        let body = serde_json::to_string(&page.rows)?;
        Ok(SourceExport { generation: page.generation, row_count: page.rows.len(), body })
    }

    pub fn source_rows_csv(
        &self,
        account_user_id: i64,
        window: &MessageWindow,
        limit: usize,
    ) -> MessageCacheResult<SourceExport> {
        let page = self.chronological_source_rows(account_user_id, window, limit)?;
        if page.rows.is_empty() {
            return Ok(SourceExport {
                generation: page.generation,
                row_count: 0,
                body: String::new(),
            });
        }
        let mut body = String::from(CSV_HEADER);
        for row in &page.rows {
            let message_json = serde_json::to_string(&row.message)?;
            let fields = [
                row.account_user_id.to_string(),
                row.chat_id.clone(),
                row.message_id.to_string(),
                row.sender_ref.clone().unwrap_or_default(),
                row.text.clone().unwrap_or_default(),
                row.date_unix.to_string(),
                row.edit_date.map(|value| value.to_string()).unwrap_or_default(),
                row.observed_at_unix.to_string(),
                row.source.as_str().to_string(),
                message_json,
            ];
            for (index, field) in fields.iter().enumerate() {
                if index > 0 {
                    body.push(',');
                }
                push_csv_field(&mut body, field);
            }
            body.push_str("\r\n");
        }
        Ok(SourceExport { generation: page.generation, row_count: page.rows.len(), body })
    }

    pub fn max_message_id(
        &self,
        account_user_id: i64,
        chat_id: &str,
    ) -> MessageCacheResult<Option<i32>> {
        let connection = self.connection()?;
        require_account(&connection, account_user_id)?;
        connection
            .query_row(
                "SELECT MAX(message_id) FROM cache_messages
                 WHERE account_user_id = ?1 AND chat_id = ?2",
                params![account_user_id, chat_id],
                |row| row.get(0),
            )
            .map_err(Into::into)
    }

    pub fn chat_stats(
        &self,
        account_user_id: i64,
        chat_id: &str,
    ) -> MessageCacheResult<Option<ChatCacheStats>> {
        let connection = self.connection()?;
        require_account(&connection, account_user_id)?;
        let mut stats = load_chat_stats(&connection, account_user_id, Some(chat_id))?;
        Ok(stats.pop())
    }

    pub fn per_chat_stats(&self, account_user_id: i64) -> MessageCacheResult<Vec<ChatCacheStats>> {
        let connection = self.connection()?;
        require_account(&connection, account_user_id)?;
        load_chat_stats(&connection, account_user_id, None)
    }

    pub fn account_stats(
        &self,
        account_user_id: i64,
    ) -> MessageCacheResult<Option<AccountCacheStats>> {
        let connection = self.connection()?;
        let raw = connection
            .query_row(
                "SELECT a.account_user_id, a.generation,
                        (SELECT COUNT(*) FROM cache_dialogs d
                         WHERE d.account_user_id = a.account_user_id),
                        (SELECT COUNT(*) FROM cache_messages m
                         WHERE m.account_user_id = a.account_user_id),
                        (SELECT COUNT(*) FROM cache_sync_state s
                         WHERE s.account_user_id = a.account_user_id),
                        (SELECT COUNT(*) FROM cache_sync_state s
                         WHERE s.account_user_id = a.account_user_id
                           AND s.history_complete = 1),
                        (SELECT COUNT(*) FROM cache_tombstones t
                         WHERE t.account_user_id = a.account_user_id),
                        (SELECT COUNT(*) FROM cache_global_tombstones t
                         WHERE t.account_user_id = a.account_user_id),
                        (SELECT COUNT(*) FROM cache_incoming_events e
                         WHERE e.account_user_id = a.account_user_id),
                        (SELECT COUNT(*) FROM cache_event_checkpoints c
                         WHERE c.account_user_id = a.account_user_id),
                        (SELECT MIN(date_unix) FROM cache_messages m
                         WHERE m.account_user_id = a.account_user_id),
                        (SELECT MAX(date_unix) FROM cache_messages m
                         WHERE m.account_user_id = a.account_user_id),
                        (SELECT MAX(observed_at_unix)
                         FROM (
                             SELECT observed_at_unix FROM cache_sync_state s
                             WHERE s.account_user_id = a.account_user_id
                             UNION ALL
                             SELECT observed_at_unix FROM cache_update_state u
                             WHERE u.account_user_id = a.account_user_id
                         ))
                 FROM cache_accounts a
                 WHERE a.account_user_id = ?1",
                [account_user_id],
                |row| {
                    Ok((
                        row.get::<_, i64>(0)?,
                        row.get::<_, i64>(1)?,
                        row.get::<_, i64>(2)?,
                        row.get::<_, i64>(3)?,
                        row.get::<_, i64>(4)?,
                        row.get::<_, i64>(5)?,
                        row.get::<_, i64>(6)?,
                        row.get::<_, i64>(7)?,
                        row.get::<_, i64>(8)?,
                        row.get::<_, i64>(9)?,
                        row.get::<_, Option<i64>>(10)?,
                        row.get::<_, Option<i64>>(11)?,
                        row.get::<_, Option<i64>>(12)?,
                    ))
                },
            )
            .optional()?;
        raw.map(|raw| {
            Ok(AccountCacheStats {
                account_user_id: raw.0,
                generation: generation_to_u64(raw.1)?,
                dialog_count: count_to_u64(raw.2)?,
                message_count: count_to_u64(raw.3)?,
                sync_state_count: count_to_u64(raw.4)?,
                complete_dialog_count: count_to_u64(raw.5)?,
                tombstone_count: count_to_u64(raw.6)?,
                global_tombstone_count: count_to_u64(raw.7)?,
                incoming_event_count: count_to_u64(raw.8)?,
                event_checkpoint_count: count_to_u64(raw.9)?,
                oldest_date_unix: raw.10,
                newest_date_unix: raw.11,
                last_checkpoint_unix: raw.12,
            })
        })
        .transpose()
    }

    pub fn clear_account(
        &self,
        account_user_id: i64,
        cleared_at_unix: i64,
    ) -> MessageCacheResult<ClearAccountResult> {
        self.clear_account_with_cursor(account_user_id, cleared_at_unix, None)
    }

    pub fn clear_account_with_cursor(
        &self,
        account_user_id: i64,
        cleared_at_unix: i64,
        successor_cursor: Option<&GlobalUpdateCursor>,
    ) -> MessageCacheResult<ClearAccountResult> {
        self.clear_account_with_cursor_inner(
            account_user_id,
            None,
            None,
            cleared_at_unix,
            successor_cursor,
        )
    }

    pub fn clear_account_with_cursor_if_generation(
        &self,
        account_user_id: i64,
        expected_generation: u64,
        cleared_at_unix: i64,
        successor_cursor: Option<&GlobalUpdateCursor>,
    ) -> MessageCacheResult<ClearAccountResult> {
        self.clear_account_with_cursor_inner(
            account_user_id,
            Some(expected_generation),
            None,
            cleared_at_unix,
            successor_cursor,
        )
    }

    pub fn clear_account_with_cursor_if_state(
        &self,
        account_user_id: i64,
        expected_generation: u64,
        expected_cursor: Option<&GlobalUpdateCursor>,
        cleared_at_unix: i64,
        successor_cursor: Option<&GlobalUpdateCursor>,
    ) -> MessageCacheResult<ClearAccountResult> {
        self.clear_account_with_cursor_inner(
            account_user_id,
            Some(expected_generation),
            Some(expected_cursor),
            cleared_at_unix,
            successor_cursor,
        )
    }

    fn clear_account_with_cursor_inner(
        &self,
        account_user_id: i64,
        expected_generation: Option<u64>,
        expected_cursor: Option<Option<&GlobalUpdateCursor>>,
        cleared_at_unix: i64,
        successor_cursor: Option<&GlobalUpdateCursor>,
    ) -> MessageCacheResult<ClearAccountResult> {
        let mut connection = self.connection()?;
        let transaction = connection.transaction_with_behavior(TransactionBehavior::Immediate)?;
        let previous_generation = required_generation(&transaction, account_user_id)?;
        if let Some(expected_generation) = expected_generation
            && previous_generation != expected_generation
        {
            return Err(MessageCacheError::StaleGeneration {
                expected: expected_generation,
                current: previous_generation,
            });
        }
        if let Some(expected_cursor) = expected_cursor
            && load_global_update_cursor(&transaction, account_user_id)?.as_ref() != expected_cursor
        {
            return Err(MessageCacheError::StaleUpdateCursor);
        }
        let generation = previous_generation.checked_add(1).ok_or_else(|| {
            MessageCacheError::CorruptData(format!(
                "generation overflow for account {account_user_id}"
            ))
        })?;
        let deleted_messages = transaction
            .execute("DELETE FROM cache_messages WHERE account_user_id = ?1", [account_user_id])?;
        let deleted_sync_states = transaction.execute(
            "DELETE FROM cache_sync_state WHERE account_user_id = ?1",
            [account_user_id],
        )?;
        let deleted_tombstones = transaction.execute(
            "DELETE FROM cache_tombstones WHERE account_user_id = ?1",
            [account_user_id],
        )?;
        let deleted_global_tombstones = transaction.execute(
            "DELETE FROM cache_global_tombstones WHERE account_user_id = ?1",
            [account_user_id],
        )?;
        let deleted_update_states = transaction.execute(
            "DELETE FROM cache_update_state WHERE account_user_id = ?1",
            [account_user_id],
        )?;
        let deleted_chat_revisions = transaction.execute(
            "DELETE FROM cache_chat_revisions WHERE account_user_id = ?1",
            [account_user_id],
        )?;
        tombstone_event_cursors(
            &transaction,
            account_user_id,
            "cache_clear",
            Utc::now().timestamp_millis(),
        )?;
        let deleted_event_checkpoints = transaction.execute(
            "DELETE FROM cache_event_checkpoints WHERE account_user_id = ?1",
            [account_user_id],
        )?;
        let deleted_incoming_events = transaction.execute(
            "DELETE FROM cache_incoming_events WHERE account_user_id = ?1",
            [account_user_id],
        )?;
        let deleted_event_stream_states = transaction.execute(
            "DELETE FROM cache_event_stream_state WHERE account_user_id = ?1",
            [account_user_id],
        )?;
        let deleted_dialogs = transaction
            .execute("DELETE FROM cache_dialogs WHERE account_user_id = ?1", [account_user_id])?;
        transaction.execute(
            "UPDATE cache_accounts
             SET generation = ?2, observed_at_unix = ?3
             WHERE account_user_id = ?1",
            params![account_user_id, u64_to_i64(generation)?, cleared_at_unix],
        )?;
        if let Some(cursor) = successor_cursor {
            upsert_global_update_cursor(&transaction, account_user_id, cursor)?;
        }
        prune_event_cursor_tombstones(&transaction, account_user_id)?;
        transaction.commit()?;
        if deleted_messages > 0 || deleted_incoming_events > 0 || deleted_dialogs > 0 {
            best_effort_incremental_vacuum(&connection, DEFAULT_INCREMENTAL_VACUUM_PAGES);
        }
        self.ensure_sidecars_restricted()?;
        Ok(ClearAccountResult {
            account_user_id,
            previous_generation,
            generation,
            deleted_dialogs: usize_count_to_u64(deleted_dialogs)?,
            deleted_messages: usize_count_to_u64(deleted_messages)?,
            deleted_sync_states: usize_count_to_u64(deleted_sync_states)?,
            deleted_tombstones: usize_count_to_u64(deleted_tombstones)?,
            deleted_global_tombstones: usize_count_to_u64(deleted_global_tombstones)?,
            deleted_update_states: usize_count_to_u64(deleted_update_states)?,
            deleted_incoming_events: usize_count_to_u64(deleted_incoming_events)?,
            deleted_event_checkpoints: usize_count_to_u64(deleted_event_checkpoints)?,
            deleted_event_stream_states: usize_count_to_u64(deleted_event_stream_states)?,
            deleted_chat_revisions: usize_count_to_u64(deleted_chat_revisions)?,
        })
    }

    fn ensure_sidecars_restricted(&self) -> MessageCacheResult<()> {
        shared_pool(&self.path, PoolProfile::PrivateWal(SynchronousMode::Normal))
            .ensure_sidecars_restricted()?;
        Ok(())
    }

    fn connection(&self) -> MessageCacheResult<PooledConnection> {
        let pool = shared_pool(&self.path, PoolProfile::PrivateWal(SynchronousMode::Normal));
        let pool_for_init = Arc::clone(&pool);
        pool.acquire_writer_with_init("message_cache", move |connection| {
            initialize_or_validate_schema(connection)?;
            pool_for_init.ensure_sidecars_restricted()?;
            Ok(())
        })
    }

    fn reader_connection(&self) -> MessageCacheResult<PooledConnection> {
        let pool = shared_pool(&self.path, PoolProfile::PrivateWal(SynchronousMode::Normal));
        let pool_for_init = Arc::clone(&pool);
        pool.acquire_reader_with_init("message_cache", move |connection| {
            initialize_or_validate_schema(connection)?;
            pool_for_init.ensure_sidecars_restricted()?;
            Ok(())
        })
    }
}

impl From<CachedMessage> for MessageSourceRow {
    fn from(cached: CachedMessage) -> Self {
        Self {
            account_user_id: cached.account_user_id,
            chat_id: cached.chat_id,
            message_id: cached.message.message_id,
            sender_ref: cached.message.sender_ref.clone(),
            text: cached.message.text.clone(),
            date_unix: i64::from(cached.message.date),
            edit_date: cached.message.edit_date.map(i64::from),
            observed_at_unix: cached.observed_at_unix,
            source: cached.source,
            message: cached.message,
        }
    }
}

#[derive(Debug)]
struct RawMessage {
    account_user_id: i64,
    chat_id: String,
    message_id: i32,
    message_json: String,
    sender_ref: Option<String>,
    text: Option<String>,
    date_unix: i64,
    edit_date: Option<i64>,
    observed_at_unix: i64,
    source: String,
}

#[derive(Debug, Clone, Copy)]
enum MessageOrder {
    NewestFirst,
    Chronological,
}

const MESSAGE_COLUMNS: &str =
    "SELECT account_user_id, chat_id, message_id, message_json, sender_ref, text,
            date_unix, edit_date, observed_at_unix, source
     FROM cache_messages";

fn load_messages(
    connection: &Connection,
    account_user_id: i64,
    window: &MessageWindow,
    upper_exclusive: Option<i64>,
    text_only: bool,
    limit: usize,
    order: MessageOrder,
) -> MessageCacheResult<Vec<CachedMessage>> {
    load_raw_messages(
        connection,
        account_user_id,
        window,
        upper_exclusive,
        text_only,
        limit,
        order,
    )?
    .into_iter()
    .map(decode_message)
    .collect()
}

fn load_raw_messages(
    connection: &Connection,
    account_user_id: i64,
    window: &MessageWindow,
    upper_exclusive: Option<i64>,
    text_only: bool,
    limit: usize,
    order: MessageOrder,
) -> MessageCacheResult<Vec<RawMessage>> {
    let order_sql = match order {
        MessageOrder::NewestFirst => "date_unix DESC, message_id DESC, chat_id ASC",
        MessageOrder::Chronological => "date_unix ASC, message_id ASC, chat_id ASC",
    };
    let sql = format!(
        "{MESSAGE_COLUMNS}
         WHERE account_user_id = ?1
           AND (?2 IS NULL OR chat_id = ?2)
           AND (?3 IS NULL OR date_unix >= ?3)
           AND (?4 IS NULL OR date_unix <= ?4)
           AND (?5 IS NULL OR date_unix < ?5)
           AND (?6 = 0 OR text IS NOT NULL)
         ORDER BY {order_sql}
         LIMIT ?7"
    );
    let mut statement = connection.prepare_cached(&sql)?;
    let mut rows = statement.query(params![
        account_user_id,
        window.chat_id.as_deref(),
        window.after_unix,
        window.before_unix,
        upper_exclusive,
        i64::from(text_only),
        usize_to_i64(limit)?,
    ])?;
    let mut messages = Vec::new();
    while let Some(row) = rows.next()? {
        messages.push(map_raw_message(row)?);
    }
    Ok(messages)
}

fn map_raw_message(row: &rusqlite::Row<'_>) -> rusqlite::Result<RawMessage> {
    Ok(RawMessage {
        account_user_id: row.get(0)?,
        chat_id: row.get(1)?,
        message_id: row.get(2)?,
        message_json: row.get(3)?,
        sender_ref: row.get(4)?,
        text: row.get(5)?,
        date_unix: row.get(6)?,
        edit_date: row.get(7)?,
        observed_at_unix: row.get(8)?,
        source: row.get(9)?,
    })
}

fn encode_message_json_compact(message: &MessageSummary) -> MessageCacheResult<String> {
    if message.text.is_none() {
        return Ok(serde_json::to_string(message)?);
    }
    let mut compact = message.clone();
    compact.text = None;
    Ok(serde_json::to_string(&compact)?)
}

fn decode_message(raw: RawMessage) -> MessageCacheResult<CachedMessage> {
    let mut message: MessageSummary = serde_json::from_str(&raw.message_json)?;
    // Schema v8+ deduplicates `text` out of `message_json` (storing `null` there)
    // and hydrates it from the dedicated `cache_messages.text` column on read.
    if message.text.is_none() && raw.text.is_some() {
        message.text = raw.text.clone();
    }
    if message.message_id != raw.message_id
        || message.sender_ref.as_deref() != raw.sender_ref.as_deref()
        || message.text.as_deref() != raw.text.as_deref()
        || i64::from(message.date) != raw.date_unix
        || message.edit_date.map(i64::from) != raw.edit_date
    {
        return Err(MessageCacheError::CorruptData(format!(
            "indexed fields disagree with message_json for account {}, chat {:?}, message {}",
            raw.account_user_id, raw.chat_id, raw.message_id
        )));
    }
    Ok(CachedMessage {
        account_user_id: raw.account_user_id,
        chat_id: raw.chat_id,
        message,
        observed_at_unix: raw.observed_at_unix,
        source: MessageSource::parse(raw.source)?,
    })
}

fn load_chat_stats(
    connection: &Connection,
    account_user_id: i64,
    chat_id: Option<&str>,
) -> MessageCacheResult<Vec<ChatCacheStats>> {
    let mut statement = connection.prepare_cached(
        "WITH chats(chat_id) AS (
             SELECT chat_id FROM cache_dialogs WHERE account_user_id = ?1
             UNION SELECT chat_id FROM cache_messages WHERE account_user_id = ?1
             UNION SELECT chat_id FROM cache_sync_state WHERE account_user_id = ?1
             UNION SELECT chat_id FROM cache_tombstones WHERE account_user_id = ?1
         )
         SELECT c.chat_id,
                COUNT(m.message_id),
                (SELECT COUNT(*) FROM cache_tombstones t
                 WHERE t.account_user_id = ?1 AND t.chat_id = c.chat_id),
                MIN(m.message_id), MAX(m.message_id),
                MIN(m.date_unix), MAX(m.date_unix),
                s.frontier_message_id,
                COALESCE(s.history_complete, 0),
                s.observed_at_unix
         FROM chats c
         LEFT JOIN cache_messages m
           ON m.account_user_id = ?1 AND m.chat_id = c.chat_id
         LEFT JOIN cache_sync_state s
           ON s.account_user_id = ?1 AND s.chat_id = c.chat_id
         WHERE (?2 IS NULL OR c.chat_id = ?2)
         GROUP BY c.chat_id, s.frontier_message_id, s.history_complete, s.observed_at_unix
         ORDER BY c.chat_id ASC",
    )?;
    let mut rows = statement.query(params![account_user_id, chat_id])?;
    let mut stats = Vec::new();
    while let Some(row) = rows.next()? {
        stats.push(ChatCacheStats {
            chat_id: row.get(0)?,
            message_count: count_to_u64(row.get(1)?)?,
            tombstone_count: count_to_u64(row.get(2)?)?,
            min_message_id: row.get(3)?,
            max_message_id: row.get(4)?,
            oldest_date_unix: row.get(5)?,
            newest_date_unix: row.get(6)?,
            frontier_message_id: row.get(7)?,
            history_complete: row.get::<_, i64>(8)? != 0,
            checkpoint_observed_at_unix: row.get(9)?,
        });
    }
    Ok(stats)
}

fn sqlite_bundle_size_bytes(path: &Path) -> u64 {
    let mut total = fs::symlink_metadata(path).map(|m| m.len()).unwrap_or(0);
    for suffix in ["-wal", "-shm"] {
        let mut sidecar = path.as_os_str().to_os_string();
        sidecar.push(suffix);
        if let Ok(meta) = fs::symlink_metadata(PathBuf::from(sidecar)) {
            total = total.saturating_add(meta.len());
        }
    }
    total
}

fn read_sqlite_page_metrics(connection: &Connection) -> MessageCacheResult<(i64, u64, u64, u64)> {
    let auto_vacuum: i64 = connection.pragma_query_value(None, "auto_vacuum", |row| row.get(0))?;
    let page_size: i64 = connection.pragma_query_value(None, "page_size", |row| row.get(0))?;
    let page_count: i64 = connection.pragma_query_value(None, "page_count", |row| row.get(0))?;
    let freelist_count: i64 =
        connection.pragma_query_value(None, "freelist_count", |row| row.get(0))?;
    Ok((
        auto_vacuum,
        u64::try_from(page_size.max(0)).unwrap_or(0),
        u64::try_from(page_count.max(0)).unwrap_or(0),
        u64::try_from(freelist_count.max(0)).unwrap_or(0),
    ))
}

struct WalCheckpointStats {
    busy: bool,
    log_frames: u64,
    checkpointed_frames: u64,
}

fn read_cache_payload_bytes(connection: &Connection) -> MessageCacheResult<u64> {
    let has_table: bool = connection
        .query_row(
            "SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = 'cache_messages')",
            [],
            |row| row.get::<_, i64>(0),
        )
        .map(|v| v != 0)?;
    if !has_table {
        return Ok(0);
    }
    let payload_i64: i64 = connection.query_row(
        "SELECT COALESCE(SUM(LENGTH(CAST(message_json AS BLOB))), 0) \
              + COALESCE(SUM(LENGTH(CAST(text AS BLOB))), 0) \
         FROM cache_messages",
        [],
        |row| row.get(0),
    )?;
    Ok(u64::try_from(payload_i64.max(0)).unwrap_or(0))
}

fn compute_fragmentation_ratio_x100(file_bytes: u64, payload_bytes: u64) -> u64 {
    if file_bytes == 0 || payload_bytes == 0 {
        return 0;
    }
    ((file_bytes as f64 / payload_bytes as f64) * 100.0).round().max(0.0) as u64
}

/// Run a full `VACUUM` ensuring `auto_vacuum = INCREMENTAL` and upgrading `page_size` to at
/// least `target_page_size`. SQLite ignores `PRAGMA page_size` changes during `VACUUM` while
/// `journal_mode = WAL`, so a page-size upgrade briefly switches to `DELETE`, vacuums, and
/// restores `WAL` (even on error).
fn run_full_vacuum_with_page_size(
    connection: &Connection,
    current_page_size: u64,
    target_page_size: u64,
) -> MessageCacheResult<()> {
    connection.flush_prepared_statement_cache();
    if current_page_size < target_page_size {
        let mode_after_delete: String =
            connection.query_row("PRAGMA journal_mode = DELETE", [], |row| row.get(0))?;
        if !mode_after_delete.eq_ignore_ascii_case("delete") {
            return Err(MessageCacheError::CorruptData(format!(
                "failed to switch journal_mode to DELETE before page_size upgrade (got {mode_after_delete:?})"
            )));
        }
        let upgrade_res = (|| -> MessageCacheResult<()> {
            let target_ps_i64 = i64::try_from(target_page_size).unwrap_or(32_768);
            connection.pragma_update(None, "page_size", target_ps_i64)?;
            connection.pragma_update(None, "auto_vacuum", "INCREMENTAL")?;
            connection.execute_batch("VACUUM;")?;
            Ok(())
        })();
        let wal_res: rusqlite::Result<String> =
            connection.query_row("PRAGMA journal_mode = WAL", [], |row| row.get(0));
        upgrade_res?;
        let _ = wal_res?;
    } else {
        connection.pragma_update(None, "auto_vacuum", "INCREMENTAL")?;
        connection.execute_batch("VACUUM;")?;
    }
    Ok(())
}

fn classify_vacuum_mode(
    auto_vacuum_before: i64,
    freelist_count_before: u64,
    fragmented: bool,
) -> &'static str {
    if auto_vacuum_before != AUTO_VACUUM_INCREMENTAL {
        "full_vacuum_enable_incremental"
    } else if fragmented {
        "full_vacuum_fragmented"
    } else if freelist_count_before > 0 {
        "incremental_vacuum"
    } else {
        "noop_already_compact"
    }
}

fn wal_checkpoint(connection: &Connection, mode: &str) -> MessageCacheResult<WalCheckpointStats> {
    let sql = format!("PRAGMA wal_checkpoint({mode})");
    let (busy, log, checkpointed): (i64, i64, i64) =
        connection.query_row(&sql, [], |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)))?;
    Ok(WalCheckpointStats {
        busy: busy != 0,
        log_frames: u64::try_from(log.max(0)).unwrap_or(0),
        checkpointed_frames: u64::try_from(checkpointed.max(0)).unwrap_or(0),
    })
}

/// Step `PRAGMA incremental_vacuum` to completion.
///
/// SQLite yields one `SQLITE_ROW` per freed page during `PRAGMA incremental_vacuum`,
/// so `execute_batch` (which stops after the first step) frees only 1–2 pages.
/// Draining `Rows::next()` steps until SQLite finishes freeing up to `max_pages`
/// (or all freelist pages when `max_pages` is `None`).
fn run_incremental_vacuum_pragma(
    connection: &Connection,
    max_pages: Option<u32>,
) -> MessageCacheResult<()> {
    let sql = match max_pages {
        Some(limit) => format!("PRAGMA incremental_vacuum({limit})"),
        None => "PRAGMA incremental_vacuum".to_string(),
    };
    let mut statement = connection.prepare(&sql)?;
    let mut rows = statement.query([])?;
    while rows.next()?.is_some() {}
    Ok(())
}

fn maybe_incremental_vacuum(connection: &Connection, max_pages: u32) -> MessageCacheResult<u64> {
    if max_pages == 0 {
        return Ok(0);
    }
    let auto_vacuum: i64 = connection.pragma_query_value(None, "auto_vacuum", |row| row.get(0))?;
    if auto_vacuum != AUTO_VACUUM_INCREMENTAL {
        return Ok(0);
    }
    let freelist_before: i64 =
        connection.pragma_query_value(None, "freelist_count", |row| row.get(0))?;
    if freelist_before <= 0 {
        return Ok(0);
    }
    run_incremental_vacuum_pragma(connection, Some(max_pages))?;
    let freelist_after: i64 =
        connection.pragma_query_value(None, "freelist_count", |row| row.get(0))?;
    let freed = u64::try_from(freelist_before.saturating_sub(freelist_after).max(0)).unwrap_or(0);
    if freed > 0
        && let Err(error) = wal_checkpoint(connection, "PASSIVE")
    {
        tracing::warn!(%error, freed, "post-incremental-vacuum passive wal_checkpoint failed");
    }
    Ok(freed)
}

fn best_effort_incremental_vacuum(connection: &Connection, max_pages: u32) {
    if let Err(error) = maybe_incremental_vacuum(connection, max_pages) {
        tracing::warn!(%error, max_pages, "post-prune incremental_vacuum skipped");
    }
}

fn best_effort_wal_checkpoint_truncate(connection: &Connection) {
    if let Err(error) = wal_checkpoint(connection, "TRUNCATE") {
        tracing::warn!(%error, "post-prune wal_checkpoint(TRUNCATE) skipped");
    }
}

fn initialize_or_validate_schema(connection: &mut Connection) -> MessageCacheResult<()> {
    // Fast read-only validation path for an already-initialized database so
    // pure readers never contend for SQLite's BEGIN IMMEDIATE write lock.
    {
        let read_tx = connection.transaction_with_behavior(TransactionBehavior::Deferred)?;
        let application_id: i64 =
            read_tx.pragma_query_value(None, "application_id", |row| row.get(0))?;
        let user_version: i64 =
            read_tx.pragma_query_value(None, "user_version", |row| row.get(0))?;
        if application_id == MESSAGE_CACHE_APPLICATION_ID
            && user_version == MESSAGE_CACHE_SCHEMA_VERSION
        {
            let metadata = read_tx
                .query_row(
                    "SELECT database_kind, schema_version FROM cache_meta WHERE singleton = 1",
                    [],
                    |row| Ok((row.get::<_, String>(0)?, row.get::<_, i64>(1)?)),
                )
                .optional()?;
            if let Some((database_kind, metadata_version)) = metadata
                && database_kind == MESSAGE_CACHE_KIND
                && metadata_version == MESSAGE_CACHE_SCHEMA_VERSION
                && user_tables(&read_tx)? == expected_tables(MESSAGE_CACHE_SCHEMA_VERSION)
            {
                return Ok(());
            }
        }
    }

    let transaction = connection.transaction_with_behavior(TransactionBehavior::Immediate)?;
    let application_id: i64 =
        transaction.pragma_query_value(None, "application_id", |row| row.get(0))?;
    let user_version: i64 =
        transaction.pragma_query_value(None, "user_version", |row| row.get(0))?;
    let tables = user_tables(&transaction)?;

    if application_id == 0 && user_version == 0 && tables.is_empty() {
        transaction.execute_batch(SCHEMA_V1)?;
        transaction.execute_batch(SCHEMA_V2)?;
        transaction.execute_batch(SCHEMA_V3)?;
        transaction.execute_batch(SCHEMA_V4)?;
        transaction.execute_batch(SCHEMA_V5)?;
        transaction.execute_batch(SCHEMA_V6)?;
        transaction.execute_batch(SCHEMA_V7)?;
        transaction.execute_batch(SCHEMA_V8)?;
        transaction.execute(
            "INSERT INTO cache_meta (singleton, database_kind, schema_version)
             VALUES (1, ?1, ?2)",
            params![MESSAGE_CACHE_KIND, MESSAGE_CACHE_SCHEMA_VERSION],
        )?;
        transaction.pragma_update(None, "application_id", MESSAGE_CACHE_APPLICATION_ID)?;
        transaction.pragma_update(None, "user_version", MESSAGE_CACHE_SCHEMA_VERSION)?;
        transaction.commit()?;

        // Only after proving under BEGIN IMMEDIATE that this was a brand-new empty
        // database and writing our verified identity, enable `auto_vacuum = INCREMENTAL`
        // and target `page_size = DEFAULT_CACHE_PAGE_SIZE` (sub-millisecond VACUUM on
        // the empty schema).
        let (current_av, current_page_size, _, _) = read_sqlite_page_metrics(connection)?;
        if current_av != AUTO_VACUUM_INCREMENTAL || current_page_size < DEFAULT_CACHE_PAGE_SIZE {
            run_full_vacuum_with_page_size(connection, current_page_size, DEFAULT_CACHE_PAGE_SIZE)?;
        }
        return Ok(());
    }

    if application_id != MESSAGE_CACHE_APPLICATION_ID {
        return Err(MessageCacheError::IncompatibleDatabase(format!(
            "application_id is {application_id}, expected {MESSAGE_CACHE_APPLICATION_ID}"
        )));
    }
    if user_version > MESSAGE_CACHE_SCHEMA_VERSION {
        return Err(MessageCacheError::UnsupportedSchema {
            found: user_version,
            supported: MESSAGE_CACHE_SCHEMA_VERSION,
        });
    }
    let metadata = transaction
        .query_row(
            "SELECT database_kind, schema_version FROM cache_meta WHERE singleton = 1",
            [],
            |row| Ok((row.get::<_, String>(0)?, row.get::<_, i64>(1)?)),
        )
        .optional()?;
    let Some((database_kind, metadata_version)) = metadata else {
        return Err(MessageCacheError::CorruptData(
            "cache_meta identity row is missing".to_string(),
        ));
    };
    if database_kind != MESSAGE_CACHE_KIND {
        return Err(MessageCacheError::IncompatibleDatabase(format!(
            "database kind is {database_kind:?}"
        )));
    }
    if metadata_version > MESSAGE_CACHE_SCHEMA_VERSION {
        return Err(MessageCacheError::UnsupportedSchema {
            found: metadata_version,
            supported: MESSAGE_CACHE_SCHEMA_VERSION,
        });
    }
    if metadata_version != user_version {
        return Err(MessageCacheError::CorruptData(format!(
            "cache_meta version {metadata_version} disagrees with user_version {user_version}"
        )));
    }

    let expected_before_migration = expected_tables(user_version);
    if tables != expected_before_migration {
        let extra = tables.difference(&expected_before_migration).cloned().collect::<Vec<_>>();
        let missing = expected_before_migration.difference(&tables).cloned().collect::<Vec<_>>();
        return Err(MessageCacheError::IncompatibleDatabase(format!(
            "table set mismatch for schema v{user_version}; extra={extra:?}, missing={missing:?}"
        )));
    }

    if user_version < MESSAGE_CACHE_SCHEMA_VERSION {
        if user_version == 1 {
            transaction.execute_batch(SCHEMA_V2)?;
        }
        if user_version <= 2 {
            transaction.execute_batch(SCHEMA_V3)?;
        }
        if user_version <= 3 {
            transaction.execute_batch(SCHEMA_V4)?;
        }
        if user_version <= 4 {
            transaction.execute_batch(SCHEMA_V5)?;
        }
        if user_version <= 5 {
            transaction.execute_batch(SCHEMA_V6)?;
        }
        if user_version <= 6 {
            transaction.execute_batch(SCHEMA_V7)?;
        }
        if user_version <= 7 {
            transaction.execute_batch(SCHEMA_V8)?;
        }
        transaction.execute(
            "UPDATE cache_meta SET schema_version = ?1 WHERE singleton = 1",
            [MESSAGE_CACHE_SCHEMA_VERSION],
        )?;
        transaction.pragma_update(None, "user_version", MESSAGE_CACHE_SCHEMA_VERSION)?;
    } else if user_version != MESSAGE_CACHE_SCHEMA_VERSION {
        return Err(MessageCacheError::CorruptData(format!(
            "schema version is {user_version}, expected 1..={MESSAGE_CACHE_SCHEMA_VERSION}"
        )));
    }

    let migrated_tables = user_tables(&transaction)?;
    let expected = expected_tables(MESSAGE_CACHE_SCHEMA_VERSION);
    if migrated_tables != expected {
        let extra = migrated_tables.difference(&expected).cloned().collect::<Vec<_>>();
        let missing = expected.difference(&migrated_tables).cloned().collect::<Vec<_>>();
        return Err(MessageCacheError::IncompatibleDatabase(format!(
            "table set mismatch after migration; extra={extra:?}, missing={missing:?}"
        )));
    }
    transaction.commit()?;
    Ok(())
}

fn user_tables(connection: &Connection) -> MessageCacheResult<BTreeSet<String>> {
    let mut statement = connection.prepare_cached(
        "SELECT name FROM sqlite_schema
         WHERE type = 'table' AND name NOT LIKE 'sqlite_%'
         ORDER BY name",
    )?;
    let rows = statement
        .query_map([], |row| row.get::<_, String>(0))?
        .collect::<rusqlite::Result<BTreeSet<_>>>()?;
    Ok(rows)
}

fn expected_tables(schema_version: i64) -> BTreeSet<String> {
    let mut tables = [
        "cache_accounts",
        "cache_dialogs",
        "cache_messages",
        "cache_meta",
        "cache_sync_state",
        "cache_tombstones",
    ]
    .into_iter()
    .map(str::to_owned)
    .collect::<BTreeSet<_>>();
    if schema_version >= 2 {
        tables.insert("cache_global_tombstones".to_string());
        tables.insert("cache_update_state".to_string());
    }
    if schema_version >= 3 {
        tables.insert("cache_event_checkpoints".to_string());
        tables.insert("cache_event_stream_state".to_string());
        tables.insert("cache_incoming_events".to_string());
    }
    if schema_version >= 4 {
        tables.insert("cache_event_cursor_tombstones".to_string());
    }
    if schema_version >= 5 {
        tables.insert("cache_chat_revisions".to_string());
    }
    if schema_version >= 7 {
        tables.insert("cache_messages_fts".to_string());
        tables.insert("cache_messages_fts_config".to_string());
        if schema_version == 7 {
            tables.insert("cache_messages_fts_content".to_string());
        }
        tables.insert("cache_messages_fts_data".to_string());
        tables.insert("cache_messages_fts_docsize".to_string());
        tables.insert("cache_messages_fts_idx".to_string());
        tables.insert("cache_messages_fts_map".to_string());
    }
    tables
}

fn resolve_event_cursor(
    connection: &Connection,
    account_user_id: i64,
    token: &str,
) -> MessageCacheResult<IncomingEventCursor> {
    if token.is_empty() || token.len() > 128 {
        return Err(MessageCacheError::InvalidEventCursor(token.to_string()));
    }
    let raw = connection
        .query_row(
            "SELECT baseline_event_id, consumed_through_json
             FROM cache_event_checkpoints
             WHERE account_user_id = ?1 AND cursor_token = ?2",
            params![account_user_id, token],
            |row| Ok((row.get::<_, i64>(0)?, row.get::<_, String>(1)?)),
        )
        .optional()?;
    let Some((baseline_event_id, consumed_json)) = raw else {
        let invalidated = connection
            .query_row(
                "SELECT 1
                 FROM cache_event_cursor_tombstones
                 WHERE account_user_id = ?1 AND cursor_token = ?2",
                params![account_user_id, token],
                |_| Ok(()),
            )
            .optional()?;
        return if invalidated.is_some() {
            Err(MessageCacheError::StaleEventCursor { cursor: token.to_string() })
        } else {
            Err(MessageCacheError::InvalidEventCursor(token.to_string()))
        };
    };
    if baseline_event_id < 0 {
        return Err(MessageCacheError::CorruptData(format!(
            "negative incoming-message cursor baseline {baseline_event_id}"
        )));
    }
    let consumed_through_by_chat: BTreeMap<String, i64> = serde_json::from_str(&consumed_json)?;
    if consumed_through_by_chat
        .iter()
        .any(|(chat_id, through)| chat_id.is_empty() || *through <= baseline_event_id)
    {
        return Err(MessageCacheError::CorruptData(format!(
            "incoming-message cursor {token:?} contains an invalid per-chat frontier"
        )));
    }
    Ok(IncomingEventCursor {
        token: token.to_string(),
        baseline_event_id,
        consumed_through_by_chat,
    })
}

fn persist_event_cursor(
    connection: &Connection,
    account_user_id: i64,
    baseline_event_id: i64,
    consumed_through_by_chat: &BTreeMap<String, i64>,
    now_unix_ms: i64,
) -> MessageCacheResult<IncomingEventCursor> {
    if baseline_event_id < 0 || now_unix_ms < 0 {
        return Err(MessageCacheError::CorruptData(
            "incoming-message cursor timestamps and baselines must be non-negative".to_string(),
        ));
    }
    if consumed_through_by_chat
        .iter()
        .any(|(chat_id, through)| chat_id.is_empty() || *through <= baseline_event_id)
    {
        return Err(MessageCacheError::CorruptData(
            "incoming-message cursor contains an invalid per-chat frontier".to_string(),
        ));
    }
    let consumed_json = serde_json::to_string(consumed_through_by_chat)?;
    let existing = connection
        .query_row(
            "SELECT cursor_token
             FROM cache_event_checkpoints
             WHERE account_user_id = ?1
               AND baseline_event_id = ?2
               AND consumed_through_json = ?3",
            params![account_user_id, baseline_event_id, consumed_json],
            |row| row.get::<_, String>(0),
        )
        .optional()?;
    let token = match existing {
        Some(token) => token,
        None => {
            let token = Uuid::new_v4().to_string();
            connection.execute(
                "INSERT INTO cache_event_checkpoints (
                     cursor_token, account_user_id, baseline_event_id,
                     consumed_through_json, created_at_unix_ms
                 ) VALUES (?1, ?2, ?3, ?4, ?5)",
                params![token, account_user_id, baseline_event_id, consumed_json, now_unix_ms,],
            )?;
            token
        },
    };
    prune_event_checkpoints(connection, account_user_id, &token, now_unix_ms)?;
    Ok(IncomingEventCursor {
        token,
        baseline_event_id,
        consumed_through_by_chat: consumed_through_by_chat.clone(),
    })
}

fn ensure_event_cursor_retained(
    connection: &Connection,
    account_user_id: i64,
    cursor: &IncomingEventCursor,
) -> MessageCacheResult<()> {
    let pruned_through = connection
        .query_row(
            "SELECT pruned_through_event_id
             FROM cache_event_stream_state
             WHERE account_user_id = ?1",
            [account_user_id],
            |row| row.get::<_, i64>(0),
        )
        .optional()?
        .unwrap_or(0);
    if cursor.baseline_event_id < pruned_through {
        Err(MessageCacheError::StaleEventCursor { cursor: cursor.token.clone() })
    } else {
        Ok(())
    }
}

fn ensure_event_stream_available(
    connection: &Connection,
    account_user_id: i64,
) -> MessageCacheResult<()> {
    let phase = connection
        .query_row(
            "SELECT phase
             FROM cache_update_state
             WHERE account_user_id = ?1",
            [account_user_id],
            |row| row.get::<_, String>(0),
        )
        .optional()?;
    if phase.as_deref() == Some(CacheSyncPhase::ResyncRequired.as_str()) {
        Err(MessageCacheError::EventStreamResyncRequired)
    } else {
        Ok(())
    }
}

fn compact_and_persist_event_cursor(
    connection: &Connection,
    account_user_id: i64,
    cursor: &IncomingEventCursor,
    mut consumed: BTreeMap<String, i64>,
    now_unix_ms: i64,
) -> MessageCacheResult<IncomingEventCursor> {
    let all_events =
        load_incoming_events_after(connection, account_user_id, cursor.baseline_event_id)?;
    let first_unconsumed = all_events.iter().find(|event| {
        event.event_id > consumed.get(&event.chat_id).copied().unwrap_or(cursor.baseline_event_id)
    });
    let baseline_event_id = match first_unconsumed {
        Some(event) => event.event_id.saturating_sub(1),
        None => latest_incoming_event_id(connection, account_user_id)?,
    };
    consumed.retain(|_, through| *through > baseline_event_id);
    persist_event_cursor(connection, account_user_id, baseline_event_id, &consumed, now_unix_ms)
}

fn latest_incoming_event_id(
    connection: &Connection,
    account_user_id: i64,
) -> MessageCacheResult<i64> {
    connection
        .query_row(
            "SELECT MAX(event_id)
             FROM cache_incoming_events
             WHERE account_user_id = ?1",
            [account_user_id],
            |row| row.get::<_, Option<i64>>(0),
        )
        .map(|value| value.unwrap_or(0))
        .map_err(Into::into)
}

fn load_incoming_events_after(
    connection: &Connection,
    account_user_id: i64,
    after_event_id: i64,
) -> MessageCacheResult<Vec<IncomingMessageEvent>> {
    let mut statement = connection.prepare_cached(
        "SELECT event_id, chat_id, sender_user_id, sender_name, sender_username,
                message_id, message_date_unix, observed_at_unix_ms
         FROM cache_incoming_events
         WHERE account_user_id = ?1 AND event_id > ?2
         ORDER BY event_id ASC",
    )?;
    let events = statement
        .query_map(params![account_user_id, after_event_id], |row| {
            Ok(IncomingMessageEvent {
                event_id: row.get(0)?,
                chat_id: row.get(1)?,
                sender_user_id: row.get(2)?,
                sender_name: row.get(3)?,
                sender_username: row.get(4)?,
                message_id: row.get(5)?,
                message_date_unix: row.get(6)?,
                observed_at_unix_ms: row.get(7)?,
            })
        })?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    Ok(events)
}

fn load_unconsumed_incoming_events(
    connection: &Connection,
    account_user_id: i64,
    cursor: &IncomingEventCursor,
) -> MessageCacheResult<Vec<IncomingMessageEvent>> {
    let events = load_incoming_events_after(connection, account_user_id, cursor.baseline_event_id)?;
    Ok(events
        .into_iter()
        .filter(|event| {
            event.event_id
                > cursor
                    .consumed_through_by_chat
                    .get(&event.chat_id)
                    .copied()
                    .unwrap_or(cursor.baseline_event_id)
        })
        .collect())
}

fn require_incoming_event(
    connection: &Connection,
    account_user_id: i64,
    chat_id: Option<&str>,
    event_id: i64,
) -> MessageCacheResult<()> {
    let exists = connection
        .query_row(
            "SELECT 1
             FROM cache_incoming_events
             WHERE account_user_id = ?1
               AND event_id = ?2
               AND (?3 IS NULL OR chat_id = ?3)",
            params![account_user_id, event_id, chat_id],
            |_| Ok(()),
        )
        .optional()?;
    exists.ok_or_else(|| MessageCacheError::InvalidEventCursor(format!("event:{event_id}")))
}

fn prune_incoming_events(connection: &Connection, account_user_id: i64) -> MessageCacheResult<()> {
    let count: i64 = connection.query_row(
        "SELECT COUNT(*) FROM cache_incoming_events WHERE account_user_id = ?1",
        [account_user_id],
        |row| row.get(0),
    )?;
    let maximum = usize_to_i64(MAX_INCOMING_EVENT_ROWS_PER_ACCOUNT)?;
    if count <= maximum {
        return Ok(());
    }
    let cutoff_event_id: i64 = connection.query_row(
        "SELECT event_id
         FROM cache_incoming_events
         WHERE account_user_id = ?1
         ORDER BY event_id DESC
         LIMIT 1 OFFSET ?2",
        params![account_user_id, maximum.saturating_sub(1)],
        |row| row.get(0),
    )?;
    let deleted_through = connection
        .query_row(
            "SELECT MAX(event_id)
             FROM cache_incoming_events
             WHERE account_user_id = ?1 AND event_id < ?2",
            params![account_user_id, cutoff_event_id],
            |row| row.get::<_, Option<i64>>(0),
        )?
        .unwrap_or(0);
    connection.execute(
        "DELETE FROM cache_incoming_events
         WHERE account_user_id = ?1 AND event_id < ?2",
        params![account_user_id, cutoff_event_id],
    )?;
    connection.execute(
        "INSERT INTO cache_event_stream_state (
             account_user_id, pruned_through_event_id
         ) VALUES (?1, ?2)
         ON CONFLICT(account_user_id) DO UPDATE SET
             pruned_through_event_id = MAX(
                 cache_event_stream_state.pruned_through_event_id,
                 excluded.pruned_through_event_id
             )",
        params![account_user_id, deleted_through],
    )?;
    Ok(())
}

fn prune_event_checkpoints(
    connection: &Connection,
    account_user_id: i64,
    protected_token: &str,
    now_unix_ms: i64,
) -> MessageCacheResult<()> {
    prune_event_checkpoints_with_limit(
        connection,
        account_user_id,
        protected_token,
        now_unix_ms,
        MAX_EVENT_CHECKPOINT_ROWS_PER_ACCOUNT,
    )
}

fn prune_event_checkpoints_with_limit(
    connection: &Connection,
    account_user_id: i64,
    protected_token: &str,
    now_unix_ms: i64,
    maximum: usize,
) -> MessageCacheResult<()> {
    let count: i64 = connection.query_row(
        "SELECT COUNT(*) FROM cache_event_checkpoints WHERE account_user_id = ?1",
        [account_user_id],
        |row| row.get(0),
    )?;
    let maximum = usize_to_i64(maximum)?;
    if count <= maximum {
        return Ok(());
    }
    let mut statement = connection.prepare_cached(
        "SELECT cursor_token
         FROM cache_event_checkpoints
         WHERE account_user_id = ?1 AND cursor_token <> ?2
         ORDER BY created_at_unix_ms ASC, cursor_token ASC
         LIMIT ?3",
    )?;
    let tokens = statement
        .query_map(
            params![account_user_id, protected_token, count.saturating_sub(maximum)],
            |row| row.get::<_, String>(0),
        )?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    drop(statement);
    for token in tokens {
        tombstone_event_cursor(
            connection,
            account_user_id,
            &token,
            "checkpoint_retention",
            now_unix_ms,
        )?;
        connection.execute(
            "DELETE FROM cache_event_checkpoints
             WHERE account_user_id = ?1 AND cursor_token = ?2",
            params![account_user_id, token],
        )?;
    }
    prune_event_cursor_tombstones(connection, account_user_id)?;
    Ok(())
}

fn tombstone_event_cursor(
    connection: &Connection,
    account_user_id: i64,
    cursor_token: &str,
    reason: &str,
    invalidated_at_unix_ms: i64,
) -> MessageCacheResult<()> {
    let invalidated_at_unix_ms = next_event_cursor_invalidation_timestamp(
        connection,
        account_user_id,
        invalidated_at_unix_ms,
    )?;
    connection.execute(
        "INSERT INTO cache_event_cursor_tombstones (
             cursor_token, account_user_id, reason, invalidated_at_unix_ms
         ) VALUES (?1, ?2, ?3, ?4)
         ON CONFLICT(cursor_token) DO UPDATE SET
             account_user_id = excluded.account_user_id,
             reason = excluded.reason,
             invalidated_at_unix_ms = excluded.invalidated_at_unix_ms",
        params![cursor_token, account_user_id, reason, invalidated_at_unix_ms],
    )?;
    Ok(())
}

fn tombstone_event_cursors(
    connection: &Connection,
    account_user_id: i64,
    reason: &str,
    invalidated_at_unix_ms: i64,
) -> MessageCacheResult<()> {
    let invalidated_at_unix_ms = next_event_cursor_invalidation_timestamp(
        connection,
        account_user_id,
        invalidated_at_unix_ms,
    )?;
    connection.execute(
        "INSERT INTO cache_event_cursor_tombstones (
             cursor_token, account_user_id, reason, invalidated_at_unix_ms
         )
         SELECT cursor_token, account_user_id, ?2, ?3
         FROM cache_event_checkpoints
         WHERE account_user_id = ?1
         ON CONFLICT(cursor_token) DO UPDATE SET
             account_user_id = excluded.account_user_id,
             reason = excluded.reason,
             invalidated_at_unix_ms = excluded.invalidated_at_unix_ms",
        params![account_user_id, reason, invalidated_at_unix_ms],
    )?;
    Ok(())
}

fn next_event_cursor_invalidation_timestamp(
    connection: &Connection,
    account_user_id: i64,
    observed_at_unix_ms: i64,
) -> MessageCacheResult<i64> {
    if observed_at_unix_ms < 0 {
        return Err(MessageCacheError::CorruptData(
            "event cursor invalidation timestamp cannot be negative".to_string(),
        ));
    }
    let newest: Option<i64> = connection.query_row(
        "SELECT MAX(invalidated_at_unix_ms)
         FROM cache_event_cursor_tombstones
         WHERE account_user_id = ?1",
        [account_user_id],
        |row| row.get(0),
    )?;
    match newest {
        Some(newest) if newest >= observed_at_unix_ms => newest.checked_add(1).ok_or_else(|| {
            MessageCacheError::CorruptData(
                "event cursor invalidation timestamp overflow".to_string(),
            )
        }),
        _ => Ok(observed_at_unix_ms),
    }
}

fn prune_event_cursor_tombstones(
    connection: &Connection,
    account_user_id: i64,
) -> MessageCacheResult<()> {
    prune_event_cursor_tombstones_with_limit(
        connection,
        account_user_id,
        MAX_EVENT_CURSOR_TOMBSTONES_PER_ACCOUNT,
    )
}

fn prune_event_cursor_tombstones_with_limit(
    connection: &Connection,
    account_user_id: i64,
    maximum: usize,
) -> MessageCacheResult<()> {
    let count: i64 = connection.query_row(
        "SELECT COUNT(*)
         FROM cache_event_cursor_tombstones
         WHERE account_user_id = ?1",
        [account_user_id],
        |row| row.get(0),
    )?;
    let maximum = usize_to_i64(maximum)?;
    if count > maximum {
        connection.execute(
            "DELETE FROM cache_event_cursor_tombstones
             WHERE cursor_token IN (
                 SELECT cursor_token
                 FROM cache_event_cursor_tombstones
                 WHERE account_user_id = ?1
                 ORDER BY invalidated_at_unix_ms ASC, cursor_token ASC
                 LIMIT ?2
             )",
            params![account_user_id, count.saturating_sub(maximum)],
        )?;
    }
    Ok(())
}

fn invalidate_incoming_event_stream(
    connection: &Connection,
    account_user_id: i64,
    reason: &str,
    invalidated_at_unix_ms: i64,
) -> MessageCacheResult<()> {
    tombstone_event_cursors(connection, account_user_id, reason, invalidated_at_unix_ms)?;
    connection.execute(
        "DELETE FROM cache_event_checkpoints WHERE account_user_id = ?1",
        [account_user_id],
    )?;
    connection.execute(
        "DELETE FROM cache_incoming_events WHERE account_user_id = ?1",
        [account_user_id],
    )?;
    connection.execute(
        "DELETE FROM cache_event_stream_state WHERE account_user_id = ?1",
        [account_user_id],
    )?;
    prune_event_cursor_tombstones(connection, account_user_id)
}

fn upsert_global_update_cursor(
    connection: &Connection,
    account_user_id: i64,
    cursor: &GlobalUpdateCursor,
) -> MessageCacheResult<()> {
    connection.execute(
        "INSERT INTO cache_update_state (
             account_user_id, pts, qts, date, seq, unread_count, phase,
             observed_at_unix, last_error_code
         ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9)
         ON CONFLICT(account_user_id) DO UPDATE SET
             pts = excluded.pts,
             qts = excluded.qts,
             date = excluded.date,
             seq = excluded.seq,
             unread_count = excluded.unread_count,
             phase = excluded.phase,
             observed_at_unix = excluded.observed_at_unix,
             last_error_code = excluded.last_error_code",
        params![
            account_user_id,
            cursor.pts,
            cursor.qts,
            cursor.date,
            cursor.seq,
            cursor.unread_count,
            cursor.phase.as_str(),
            cursor.observed_at_unix,
            cursor.last_error_code,
        ],
    )?;
    Ok(())
}

fn load_global_update_cursor(
    connection: &Connection,
    account_user_id: i64,
) -> MessageCacheResult<Option<GlobalUpdateCursor>> {
    connection
        .query_row(
            "SELECT pts, qts, date, seq, unread_count, phase,
                    observed_at_unix, last_error_code
             FROM cache_update_state
             WHERE account_user_id = ?1",
            [account_user_id],
            |row| {
                Ok((
                    row.get::<_, i32>(0)?,
                    row.get::<_, i32>(1)?,
                    row.get::<_, i32>(2)?,
                    row.get::<_, i32>(3)?,
                    row.get::<_, Option<i32>>(4)?,
                    row.get::<_, String>(5)?,
                    row.get::<_, i64>(6)?,
                    row.get::<_, Option<String>>(7)?,
                ))
            },
        )
        .optional()?
        .map(|raw| {
            Ok(GlobalUpdateCursor {
                pts: raw.0,
                qts: raw.1,
                date: raw.2,
                seq: raw.3,
                unread_count: raw.4,
                phase: CacheSyncPhase::parse(raw.5)?,
                observed_at_unix: raw.6,
                last_error_code: raw.7,
            })
        })
        .transpose()
}

fn max_message_id_in_connection(
    connection: &Connection,
    account_user_id: i64,
    chat_id: &str,
) -> MessageCacheResult<Option<i32>> {
    connection
        .query_row(
            "SELECT MAX(message_id)
             FROM cache_messages
             WHERE account_user_id = ?1 AND chat_id = ?2",
            params![account_user_id, chat_id],
            |row| row.get::<_, Option<i32>>(0),
        )
        .map_err(Into::into)
}

fn chat_revision_in_connection(
    connection: &Connection,
    account_user_id: i64,
    chat_id: &str,
) -> MessageCacheResult<u64> {
    let revision = connection
        .query_row(
            "SELECT revision
             FROM cache_chat_revisions
             WHERE account_user_id = ?1 AND chat_id = ?2",
            params![account_user_id, chat_id],
            |row| row.get::<_, i64>(0),
        )
        .optional()?
        .unwrap_or(0);
    generation_to_u64(revision)
}

fn bump_chat_revisions(
    connection: &Connection,
    account_user_id: i64,
    chat_ids: &BTreeSet<String>,
) -> MessageCacheResult<()> {
    for chat_id in chat_ids {
        let current = chat_revision_in_connection(connection, account_user_id, chat_id)?;
        let successor = current.checked_add(1).ok_or_else(|| {
            MessageCacheError::CorruptData(format!(
                "chat revision overflow for account {account_user_id}, chat {chat_id:?}"
            ))
        })?;
        connection.execute(
            "INSERT INTO cache_chat_revisions (account_user_id, chat_id, revision)
             VALUES (?1, ?2, ?3)
             ON CONFLICT(account_user_id, chat_id) DO UPDATE SET
                 revision = excluded.revision",
            params![account_user_id, chat_id, u64_to_i64(successor)?],
        )?;
    }
    Ok(())
}

fn dialog_checkpoint_in_connection(
    connection: &Connection,
    account_user_id: i64,
    chat_id: &str,
) -> MessageCacheResult<Option<DialogCheckpoint>> {
    connection
        .query_row(
            "SELECT chat_id, frontier_message_id, oldest_message_id,
                    history_complete, observed_at_unix
             FROM cache_sync_state
             WHERE account_user_id = ?1 AND chat_id = ?2",
            params![account_user_id, chat_id],
            |row| {
                Ok(DialogCheckpoint {
                    chat_id: row.get(0)?,
                    frontier_message_id: row.get(1)?,
                    oldest_message_id: row.get(2)?,
                    history_complete: row.get::<_, i64>(3)? != 0,
                    observed_at_unix: row.get(4)?,
                })
            },
        )
        .optional()
        .map_err(Into::into)
}

fn optional_generation(
    connection: &Connection,
    account_user_id: i64,
) -> MessageCacheResult<Option<u64>> {
    let generation = connection
        .query_row(
            "SELECT generation FROM cache_accounts WHERE account_user_id = ?1",
            [account_user_id],
            |row| row.get::<_, i64>(0),
        )
        .optional()?;
    generation.map(generation_to_u64).transpose()
}

fn required_generation(connection: &Connection, account_user_id: i64) -> MessageCacheResult<u64> {
    optional_generation(connection, account_user_id)?
        .ok_or(MessageCacheError::AccountNotBound { account_user_id })
}

fn require_expected_generation(
    connection: &Connection,
    account_user_id: i64,
    expected: u64,
) -> MessageCacheResult<()> {
    let current = required_generation(connection, account_user_id)?;
    if current == expected {
        Ok(())
    } else {
        Err(MessageCacheError::StaleGeneration { expected, current })
    }
}

fn require_account(connection: &Connection, account_user_id: i64) -> MessageCacheResult<()> {
    required_generation(connection, account_user_id).map(|_| ())
}

fn validate_retention_days(max_age_days: u32) -> MessageCacheResult<()> {
    if max_age_days == 0 || max_age_days > MAX_MESSAGE_CACHE_AGE_DAYS {
        Err(MessageCacheError::InvalidRetentionDays {
            requested: max_age_days,
            maximum: MAX_MESSAGE_CACHE_AGE_DAYS,
        })
    } else {
        Ok(())
    }
}

/// Returns `true` when a chat is a channel/supergroup/gigagroup subject to the
/// per-chat message retention cap. Personal DM (`user`) chats, basic groups,
/// and positive-ID dialogs with unknown kind are always preserved uncapped.
pub fn is_channel_or_supergroup_chat(chat_id: &str, chat_kind: Option<&str>) -> bool {
    match chat_kind {
        Some("channel" | "supergroup" | "gigagroup") => true,
        Some("user" | "group" | "chat") => false,
        Some(_) | None => chat_id.starts_with("-100"),
    }
}

fn prune_messages_before_in_transaction(
    connection: &Connection,
    account_user_id: i64,
    cutoff_unix: Option<i64>,
    max_per_chat: Option<u32>,
    observed_at_unix: i64,
) -> MessageCacheResult<MessageRetentionResult> {
    let mut affected_set = BTreeSet::new();
    let mut removed_messages: usize = 0;

    if let Some(cutoff) = cutoff_unix {
        let age_affected = {
            let mut statement = connection.prepare_cached(
                "SELECT DISTINCT chat_id
                 FROM cache_messages
                 WHERE account_user_id = ?1 AND date_unix < ?2
                 ORDER BY chat_id ASC",
            )?;
            statement
                .query_map(params![account_user_id, cutoff], |row| row.get::<_, String>(0))?
                .collect::<rusqlite::Result<Vec<_>>>()?
        };
        let removed_age = connection.execute(
            "DELETE FROM cache_messages
             WHERE account_user_id = ?1 AND date_unix < ?2",
            params![account_user_id, cutoff],
        )?;
        removed_messages = removed_messages.saturating_add(removed_age);
        affected_set.extend(age_affected);
    }

    if let Some(cap) = max_per_chat
        && cap > 0
    {
        let cap_i64 = i64::from(cap);
        let over_cap_chats = {
            let mut statement = connection.prepare_cached(
                "SELECT m.chat_id
                 FROM cache_messages AS m
                 LEFT JOIN cache_dialogs AS d
                   ON d.account_user_id = m.account_user_id
                  AND d.chat_id = m.chat_id
                 WHERE m.account_user_id = ?1
                   AND (
                       d.chat_kind IN ('channel', 'supergroup', 'gigagroup')
                       OR (d.chat_kind IS NULL AND m.chat_id LIKE '-100%')
                   )
                 GROUP BY m.chat_id
                 HAVING COUNT(*) > ?2
                 ORDER BY m.chat_id ASC",
            )?;
            statement
                .query_map(params![account_user_id, cap_i64], |row| row.get::<_, String>(0))?
                .collect::<rusqlite::Result<Vec<_>>>()?
        };
        let mut trim_chat = connection.prepare_cached(
            "DELETE FROM cache_messages
             WHERE account_user_id = ?1
               AND chat_id = ?2
               AND message_id IN (
                   SELECT message_id
                   FROM cache_messages
                   WHERE account_user_id = ?1 AND chat_id = ?2
                   ORDER BY date_unix DESC, message_id DESC
                   LIMIT -1 OFFSET ?3
               )",
        )?;
        for chat_id in over_cap_chats {
            let removed_cap = trim_chat.execute(params![account_user_id, chat_id, cap_i64])?;
            if removed_cap > 0 {
                removed_messages = removed_messages.saturating_add(removed_cap);
                affected_set.insert(chat_id);
            }
        }
    }

    let affected_chats: Vec<String> = affected_set.into_iter().collect();
    for chat_id in &affected_chats {
        connection.execute(
            "UPDATE cache_sync_state
             SET oldest_message_id = (
                     SELECT MIN(message_id)
                     FROM cache_messages
                     WHERE account_user_id = ?1 AND chat_id = ?2
                 ),
                 history_complete = 0,
                 observed_at_unix = CASE
                     WHEN observed_at_unix < ?3 THEN ?3
                     ELSE observed_at_unix
                 END
             WHERE account_user_id = ?1 AND chat_id = ?2",
            params![account_user_id, chat_id, observed_at_unix],
        )?;
    }
    Ok(MessageRetentionResult {
        account_user_id,
        cutoff_unix: cutoff_unix.unwrap_or(0),
        removed_messages: usize_count_to_u64(removed_messages)?,
        affected_chats,
    })
}

fn validate_window(window: &MessageWindow) -> MessageCacheResult<()> {
    if let (Some(after_unix), Some(before_unix)) = (window.after_unix, window.before_unix)
        && after_unix > before_unix
    {
        return Err(MessageCacheError::InvalidTimeRange { after_unix, before_unix });
    }
    Ok(())
}

fn validate_limit(requested: usize, maximum: usize) -> MessageCacheResult<()> {
    if requested == 0 || requested > maximum {
        Err(MessageCacheError::InvalidLimit { requested, maximum })
    } else {
        Ok(())
    }
}

fn generation_to_u64(value: i64) -> MessageCacheResult<u64> {
    u64::try_from(value)
        .map_err(|_| MessageCacheError::CorruptData(format!("negative cache generation {value}")))
}

fn count_to_u64(value: i64) -> MessageCacheResult<u64> {
    u64::try_from(value)
        .map_err(|_| MessageCacheError::CorruptData(format!("negative row count {value}")))
}

fn usize_count_to_u64(value: usize) -> MessageCacheResult<u64> {
    u64::try_from(value)
        .map_err(|_| MessageCacheError::CorruptData("row count does not fit u64".to_string()))
}

fn usize_to_i64(value: usize) -> MessageCacheResult<i64> {
    i64::try_from(value)
        .map_err(|_| MessageCacheError::CorruptData("row limit does not fit i64".to_string()))
}

fn u64_to_i64(value: u64) -> MessageCacheResult<i64> {
    i64::try_from(value)
        .map_err(|_| MessageCacheError::CorruptData("generation does not fit i64".to_string()))
}

fn push_csv_field(output: &mut String, value: &str) {
    let needs_quotes = value.bytes().any(|byte| matches!(byte, b',' | b'"' | b'\n' | b'\r'));
    if !needs_quotes {
        output.push_str(value);
        return;
    }
    output.push('"');
    for character in value.chars() {
        if character == '"' {
            output.push('"');
        }
        output.push(character);
    }
    output.push('"');
}

const SCHEMA_V1: &str = r#"
CREATE TABLE cache_meta (
    singleton INTEGER PRIMARY KEY CHECK (singleton = 1),
    database_kind TEXT NOT NULL,
    schema_version INTEGER NOT NULL CHECK (schema_version >= 1)
) WITHOUT ROWID;

CREATE TABLE cache_accounts (
    account_user_id INTEGER PRIMARY KEY,
    display_name TEXT,
    username TEXT,
    observed_at_unix INTEGER NOT NULL,
    generation INTEGER NOT NULL DEFAULT 0 CHECK (generation >= 0)
);

CREATE TABLE cache_dialogs (
    account_user_id INTEGER NOT NULL REFERENCES cache_accounts(account_user_id) ON DELETE CASCADE,
    chat_id TEXT NOT NULL,
    chat_ref TEXT,
    chat_kind TEXT,
    title TEXT,
    username TEXT,
    observed_at_unix INTEGER NOT NULL,
    PRIMARY KEY (account_user_id, chat_id)
) WITHOUT ROWID;

CREATE TABLE cache_messages (
    account_user_id INTEGER NOT NULL REFERENCES cache_accounts(account_user_id) ON DELETE CASCADE,
    chat_id TEXT NOT NULL,
    message_id INTEGER NOT NULL,
    message_json TEXT NOT NULL,
    sender_ref TEXT,
    text TEXT,
    date_unix INTEGER NOT NULL,
    edit_date INTEGER,
    observed_at_unix INTEGER NOT NULL,
    source TEXT NOT NULL CHECK (source IN (
        'dialog_history', 'search', 'live_update', 'exact_lookup', 'import', 'reconciliation'
    )),
    PRIMARY KEY (account_user_id, chat_id, message_id)
) WITHOUT ROWID;

CREATE INDEX cache_messages_account_date
ON cache_messages(account_user_id, date_unix DESC, message_id DESC, chat_id ASC);

CREATE INDEX cache_messages_chat_date
ON cache_messages(account_user_id, chat_id, date_unix DESC, message_id DESC);

CREATE INDEX cache_messages_sender
ON cache_messages(account_user_id, sender_ref, date_unix DESC);

CREATE TABLE cache_sync_state (
    account_user_id INTEGER NOT NULL REFERENCES cache_accounts(account_user_id) ON DELETE CASCADE,
    chat_id TEXT NOT NULL,
    frontier_message_id INTEGER,
    oldest_message_id INTEGER,
    history_complete INTEGER NOT NULL CHECK (history_complete IN (0, 1)),
    observed_at_unix INTEGER NOT NULL,
    PRIMARY KEY (account_user_id, chat_id)
) WITHOUT ROWID;

CREATE TABLE cache_tombstones (
    account_user_id INTEGER NOT NULL REFERENCES cache_accounts(account_user_id) ON DELETE CASCADE,
    chat_id TEXT NOT NULL,
    message_id INTEGER NOT NULL,
    deleted_at_unix INTEGER NOT NULL,
    source TEXT NOT NULL CHECK (source IN (
        'dialog_history', 'search', 'live_update', 'exact_lookup', 'import', 'reconciliation'
    )),
    PRIMARY KEY (account_user_id, chat_id, message_id)
) WITHOUT ROWID;
"#;

const SCHEMA_V2: &str = r#"
CREATE TABLE cache_update_state (
    account_user_id INTEGER PRIMARY KEY REFERENCES cache_accounts(account_user_id) ON DELETE CASCADE,
    pts INTEGER NOT NULL,
    qts INTEGER NOT NULL,
    date INTEGER NOT NULL,
    seq INTEGER NOT NULL,
    unread_count INTEGER,
    phase TEXT NOT NULL CHECK (phase IN (
        'uninitialized', 'catching_up', 'current', 'resync_required', 'degraded'
    )),
    observed_at_unix INTEGER NOT NULL,
    last_error_code TEXT
) WITHOUT ROWID;

CREATE TABLE cache_global_tombstones (
    account_user_id INTEGER NOT NULL REFERENCES cache_accounts(account_user_id) ON DELETE CASCADE,
    message_id INTEGER NOT NULL,
    deleted_at_unix INTEGER NOT NULL,
    PRIMARY KEY (account_user_id, message_id)
) WITHOUT ROWID;
"#;

const SCHEMA_V3: &str = r#"
CREATE TABLE cache_incoming_events (
    event_id INTEGER PRIMARY KEY AUTOINCREMENT,
    account_user_id INTEGER NOT NULL REFERENCES cache_accounts(account_user_id) ON DELETE CASCADE,
    chat_id TEXT NOT NULL,
    sender_user_id INTEGER NOT NULL,
    sender_name TEXT NOT NULL,
    sender_username TEXT,
    message_id INTEGER NOT NULL,
    message_date_unix INTEGER NOT NULL,
    observed_at_unix_ms INTEGER NOT NULL CHECK (observed_at_unix_ms >= 0),
    UNIQUE (account_user_id, chat_id, message_id)
);

CREATE INDEX cache_incoming_events_account_event
ON cache_incoming_events(account_user_id, event_id);

CREATE INDEX cache_incoming_events_account_chat_event
ON cache_incoming_events(account_user_id, chat_id, event_id);

CREATE TABLE cache_event_checkpoints (
    cursor_token TEXT PRIMARY KEY,
    account_user_id INTEGER NOT NULL REFERENCES cache_accounts(account_user_id) ON DELETE CASCADE,
    baseline_event_id INTEGER NOT NULL CHECK (baseline_event_id >= 0),
    consumed_through_json TEXT NOT NULL,
    created_at_unix_ms INTEGER NOT NULL CHECK (created_at_unix_ms >= 0),
    UNIQUE (account_user_id, baseline_event_id, consumed_through_json)
) WITHOUT ROWID;

CREATE INDEX cache_event_checkpoints_account_created
ON cache_event_checkpoints(account_user_id, created_at_unix_ms, cursor_token);

CREATE TABLE cache_event_stream_state (
    account_user_id INTEGER PRIMARY KEY REFERENCES cache_accounts(account_user_id) ON DELETE CASCADE,
    pruned_through_event_id INTEGER NOT NULL DEFAULT 0 CHECK (pruned_through_event_id >= 0)
) WITHOUT ROWID;
"#;

const SCHEMA_V4: &str = r#"
CREATE TABLE cache_event_cursor_tombstones (
    cursor_token TEXT PRIMARY KEY,
    account_user_id INTEGER NOT NULL REFERENCES cache_accounts(account_user_id) ON DELETE CASCADE,
    reason TEXT NOT NULL CHECK (reason IN (
        'telegram_resync', 'cache_clear', 'checkpoint_retention'
    )),
    invalidated_at_unix_ms INTEGER NOT NULL CHECK (invalidated_at_unix_ms >= 0)
) WITHOUT ROWID;

CREATE INDEX cache_event_cursor_tombstones_account_invalidated
ON cache_event_cursor_tombstones(account_user_id, invalidated_at_unix_ms, cursor_token);
"#;

const SCHEMA_V5: &str = r#"
CREATE TABLE cache_chat_revisions (
    account_user_id INTEGER NOT NULL REFERENCES cache_accounts(account_user_id) ON DELETE CASCADE,
    chat_id TEXT NOT NULL,
    revision INTEGER NOT NULL CHECK (revision >= 0),
    PRIMARY KEY (account_user_id, chat_id)
) WITHOUT ROWID;
"#;

const SCHEMA_V6: &str = r#"
CREATE INDEX IF NOT EXISTS cache_messages_account_message
ON cache_messages(account_user_id, message_id);
"#;

const SCHEMA_V7: &str = r#"
CREATE TABLE cache_messages_fts_map (
    fts_rowid INTEGER PRIMARY KEY AUTOINCREMENT,
    account_user_id INTEGER NOT NULL,
    chat_id TEXT NOT NULL,
    message_id INTEGER NOT NULL,
    UNIQUE (account_user_id, chat_id, message_id)
);

CREATE VIRTUAL TABLE cache_messages_fts USING fts5(
    text,
    tokenize = 'unicode61'
);

INSERT INTO cache_messages_fts_map (account_user_id, chat_id, message_id)
SELECT account_user_id, chat_id, message_id
FROM cache_messages
WHERE text IS NOT NULL AND text != '';

INSERT INTO cache_messages_fts (rowid, text)
SELECT m.fts_rowid, c.text
FROM cache_messages_fts_map m
JOIN cache_messages c
  ON c.account_user_id = m.account_user_id
 AND c.chat_id = m.chat_id
 AND c.message_id = m.message_id
WHERE c.text IS NOT NULL AND c.text != '';

CREATE TRIGGER cache_messages_fts_ai AFTER INSERT ON cache_messages
WHEN NEW.text IS NOT NULL AND NEW.text != ''
BEGIN
    INSERT INTO cache_messages_fts_map (account_user_id, chat_id, message_id)
    VALUES (NEW.account_user_id, NEW.chat_id, NEW.message_id);
    INSERT INTO cache_messages_fts (rowid, text)
    VALUES (last_insert_rowid(), NEW.text);
END;

CREATE TRIGGER cache_messages_fts_ad AFTER DELETE ON cache_messages
BEGIN
    DELETE FROM cache_messages_fts
    WHERE rowid = (
        SELECT fts_rowid FROM cache_messages_fts_map
        WHERE account_user_id = OLD.account_user_id
          AND chat_id = OLD.chat_id
          AND message_id = OLD.message_id
    );
    DELETE FROM cache_messages_fts_map
    WHERE account_user_id = OLD.account_user_id
      AND chat_id = OLD.chat_id
      AND message_id = OLD.message_id;
END;

CREATE TRIGGER cache_messages_fts_au AFTER UPDATE OF text ON cache_messages
BEGIN
    DELETE FROM cache_messages_fts
    WHERE rowid = (
        SELECT fts_rowid FROM cache_messages_fts_map
        WHERE account_user_id = OLD.account_user_id
          AND chat_id = OLD.chat_id
          AND message_id = OLD.message_id
    );
    DELETE FROM cache_messages_fts_map
    WHERE account_user_id = OLD.account_user_id
      AND chat_id = OLD.chat_id
      AND message_id = OLD.message_id;
    INSERT INTO cache_messages_fts_map (account_user_id, chat_id, message_id)
    SELECT NEW.account_user_id, NEW.chat_id, NEW.message_id
    WHERE NEW.text IS NOT NULL AND NEW.text != '';
    INSERT INTO cache_messages_fts (rowid, text)
    SELECT m.fts_rowid, NEW.text
    FROM cache_messages_fts_map m
    WHERE m.account_user_id = NEW.account_user_id
      AND m.chat_id = NEW.chat_id
      AND m.message_id = NEW.message_id
      AND NEW.text IS NOT NULL AND NEW.text != '';
END;
"#;

const SCHEMA_V8: &str = r#"
DROP TRIGGER IF EXISTS cache_messages_fts_ai;
DROP TRIGGER IF EXISTS cache_messages_fts_ad;
DROP TRIGGER IF EXISTS cache_messages_fts_au;
DROP TABLE IF EXISTS cache_messages_fts;
DELETE FROM cache_messages_fts_map;

CREATE VIRTUAL TABLE cache_messages_fts USING fts5(
    text,
    content = '',
    tokenize = 'unicode61'
);

INSERT INTO cache_messages_fts_map (account_user_id, chat_id, message_id)
SELECT account_user_id, chat_id, message_id
FROM cache_messages
WHERE text IS NOT NULL AND text != '';

INSERT INTO cache_messages_fts (rowid, text)
SELECT m.fts_rowid, c.text
FROM cache_messages_fts_map m
JOIN cache_messages c
  ON c.account_user_id = m.account_user_id
 AND c.chat_id = m.chat_id
 AND c.message_id = m.message_id
WHERE c.text IS NOT NULL AND c.text != '';

CREATE TRIGGER cache_messages_fts_ai AFTER INSERT ON cache_messages
WHEN NEW.text IS NOT NULL AND NEW.text != ''
BEGIN
    INSERT INTO cache_messages_fts_map (account_user_id, chat_id, message_id)
    VALUES (NEW.account_user_id, NEW.chat_id, NEW.message_id);
    INSERT INTO cache_messages_fts (rowid, text)
    VALUES (last_insert_rowid(), NEW.text);
END;

CREATE TRIGGER cache_messages_fts_ad AFTER DELETE ON cache_messages
WHEN OLD.text IS NOT NULL AND OLD.text != ''
BEGIN
    INSERT INTO cache_messages_fts (cache_messages_fts, rowid, text)
    SELECT 'delete', fts_rowid, OLD.text
    FROM cache_messages_fts_map
    WHERE account_user_id = OLD.account_user_id
      AND chat_id = OLD.chat_id
      AND message_id = OLD.message_id;
    DELETE FROM cache_messages_fts_map
    WHERE account_user_id = OLD.account_user_id
      AND chat_id = OLD.chat_id
      AND message_id = OLD.message_id;
END;

CREATE TRIGGER cache_messages_fts_au AFTER UPDATE OF text ON cache_messages
WHEN OLD.text IS NOT NEW.text
BEGIN
    INSERT INTO cache_messages_fts (cache_messages_fts, rowid, text)
    SELECT 'delete', fts_rowid, OLD.text
    FROM cache_messages_fts_map
    WHERE account_user_id = OLD.account_user_id
      AND chat_id = OLD.chat_id
      AND message_id = OLD.message_id
      AND OLD.text IS NOT NULL AND OLD.text != '';
    DELETE FROM cache_messages_fts_map
    WHERE account_user_id = OLD.account_user_id
      AND chat_id = OLD.chat_id
      AND message_id = OLD.message_id;
    INSERT INTO cache_messages_fts_map (account_user_id, chat_id, message_id)
    SELECT NEW.account_user_id, NEW.chat_id, NEW.message_id
    WHERE NEW.text IS NOT NULL AND NEW.text != '';
    INSERT INTO cache_messages_fts (rowid, text)
    SELECT m.fts_rowid, NEW.text
    FROM cache_messages_fts_map m
    WHERE m.account_user_id = NEW.account_user_id
      AND m.chat_id = NEW.chat_id
      AND m.message_id = NEW.message_id
      AND NEW.text IS NOT NULL AND NEW.text != '';
END;

UPDATE cache_messages
SET message_json = json_set(message_json, '$.text', NULL)
WHERE text IS NOT NULL;
"#;

fn prune_old_quarantine_backups(db_path: &Path, keep: usize) {
    let Some(parent) = db_path.parent() else {
        return;
    };
    let Some(file_name) = db_path.file_name().and_then(|n| n.to_str()) else {
        return;
    };
    let prefix = format!("{file_name}.corrupt-");
    let Ok(entries) = fs::read_dir(parent) else {
        return;
    };
    let mut backups: Vec<PathBuf> = entries
        .flatten()
        .map(|entry| entry.path())
        .filter(|path| {
            path.file_name().and_then(|n| n.to_str()).is_some_and(|name| name.starts_with(&prefix))
        })
        .collect();
    backups.sort();
    while backups.len() > keep {
        if let Some(oldest) = backups.first().cloned() {
            let _ = fs::remove_file(oldest);
        }
        let _ = backups.remove(0);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use chrono::TimeZone;

    fn cache() -> (tempfile::TempDir, MessageCache) {
        let temp = tempfile::tempdir().expect("tempdir");
        let cache = MessageCache::open(temp.path().join("state").join("messages.sqlite"))
            .expect("open cache");
        (temp, cache)
    }

    fn bind(cache: &MessageCache, account_user_id: i64) {
        cache
            .bind_account(&AccountMetadata {
                account_user_id,
                display_name: Some(format!("Account {account_user_id}")),
                username: Some(format!("user{account_user_id}")),
                observed_at_unix: 10,
            })
            .expect("bind account");
    }

    fn summary(message_id: i32, text: &str, date: i32, sender: Option<&str>) -> MessageSummary {
        MessageSummary {
            message_id,
            chat_ref: None,
            sender_ref: sender.map(str::to_owned),
            outgoing: false,
            pinned: false,
            silent: false,
            noforwards: false,
            text: Some(text.to_string()),
            date,
            edit_date: None,
            reply_to_message_id: None,
            views: None,
            forwards: None,
            reply_count: None,
            media_type: None,
            forward_origin: None,
            transcription: None,
        }
    }

    fn cached(chat_id: &str, message: MessageSummary) -> CachedMessageInput {
        CachedMessageInput {
            chat_id: chat_id.to_string(),
            observed_at_unix: i64::from(message.date) + 100,
            source: MessageSource::DialogHistory,
            message,
        }
    }

    #[test]
    fn creates_current_schema_and_persists_across_restart() {
        let (temp, cache) = cache();
        bind(&cache, 7);
        cache
            .upsert_message(7, &cached("chat-a", summary(1, "persisted", 100, Some("alice"))))
            .expect("upsert");
        let path = cache.path().to_path_buf();
        drop(cache);

        let reopened = MessageCache::open(path).expect("reopen");
        let message = reopened.exact_get(7, "chat-a", 1).expect("get").expect("persisted message");
        assert_eq!(message.message.text.as_deref(), Some("persisted"));
        assert_eq!(reopened.account_generation(7).expect("generation"), Some(0));
        drop(temp);
    }

    #[test]
    fn future_schema_fails_closed() {
        let (_temp, cache) = cache();
        let path = cache.path().to_path_buf();
        drop(cache);
        let connection = Connection::open(&path).expect("raw open");
        connection
            .pragma_update(None, "user_version", MESSAGE_CACHE_SCHEMA_VERSION + 1)
            .expect("set future version");
        drop(connection);

        let expected_found = MESSAGE_CACHE_SCHEMA_VERSION + 1;
        assert!(matches!(
            MessageCache::open(path),
            Err(MessageCacheError::UnsupportedSchema { found, supported })
                if found == expected_found && supported == MESSAGE_CACHE_SCHEMA_VERSION
        ));
    }

    #[test]
    fn migrates_v1_forward_without_losing_messages() {
        let temp = tempfile::tempdir().expect("tempdir");
        let path = temp.path().join("messages.sqlite");
        let message = summary(9, "kept through migration", 123, Some("alice"));
        let connection = Connection::open(&path).expect("raw open");
        connection.execute_batch(SCHEMA_V1).expect("create v1 schema");
        connection
            .execute(
                "INSERT INTO cache_meta (singleton, database_kind, schema_version)
                 VALUES (1, ?1, 1)",
                [MESSAGE_CACHE_KIND],
            )
            .expect("v1 metadata");
        connection
            .execute(
                "INSERT INTO cache_accounts (
                     account_user_id, display_name, username, observed_at_unix, generation
                 ) VALUES (7, 'Account 7', 'user7', 10, 0)",
                [],
            )
            .expect("v1 account");
        connection
            .execute(
                "INSERT INTO cache_messages (
                     account_user_id, chat_id, message_id, message_json, sender_ref,
                     text, date_unix, edit_date, observed_at_unix, source
                 ) VALUES (7, 'chat-a', 9, ?1, 'alice', 'kept through migration',
                           123, NULL, 223, 'dialog_history')",
                [serde_json::to_string(&message).expect("serialize message")],
            )
            .expect("v1 message");
        connection
            .pragma_update(None, "application_id", MESSAGE_CACHE_APPLICATION_ID)
            .expect("application id");
        connection.pragma_update(None, "user_version", 1_i64).expect("v1 version");
        drop(connection);

        let migrated = MessageCache::open(&path).expect("migrate");
        assert_eq!(
            migrated
                .exact_get(7, "chat-a", 9)
                .expect("get")
                .expect("preserved")
                .message
                .text
                .as_deref(),
            Some("kept through migration")
        );
        assert!(migrated.global_update_cursor(7).expect("cursor").is_none());
        let connection = Connection::open(&path).expect("inspect migrated db");
        let version: i64 =
            connection.pragma_query_value(None, "user_version", |row| row.get(0)).expect("version");
        assert_eq!(version, MESSAGE_CACHE_SCHEMA_VERSION);
        assert_eq!(user_tables(&connection).expect("tables"), expected_tables(MESSAGE_CACHE_SCHEMA_VERSION));
    }

    #[test]
    fn migrates_v2_forward_and_accepts_durable_event_cursors() {
        let temp = tempfile::tempdir().expect("tempdir");
        let path = temp.path().join("messages.sqlite");
        let connection = Connection::open(&path).expect("raw open");
        connection.execute_batch(SCHEMA_V1).expect("create v1 schema");
        connection.execute_batch(SCHEMA_V2).expect("create v2 schema");
        connection
            .execute(
                "INSERT INTO cache_meta (singleton, database_kind, schema_version)
                 VALUES (1, ?1, 2)",
                [MESSAGE_CACHE_KIND],
            )
            .expect("v2 metadata");
        connection
            .execute(
                "INSERT INTO cache_accounts (
                     account_user_id, display_name, username, observed_at_unix, generation
                 ) VALUES (7, 'Account 7', 'user7', 10, 0)",
                [],
            )
            .expect("v2 account");
        connection
            .pragma_update(None, "application_id", MESSAGE_CACHE_APPLICATION_ID)
            .expect("application id");
        connection.pragma_update(None, "user_version", 2_i64).expect("v2 version");
        drop(connection);

        let migrated = MessageCache::open(&path).expect("migrate");
        let cursor = migrated.incoming_event_window(7, None, 100).expect("new cursor");
        assert!(cursor.events.is_empty());
        assert!(!cursor.cursor.token.is_empty());
        let connection = Connection::open(&path).expect("inspect migrated db");
        let version: i64 =
            connection.pragma_query_value(None, "user_version", |row| row.get(0)).expect("version");
        assert_eq!(version, MESSAGE_CACHE_SCHEMA_VERSION);
        assert_eq!(user_tables(&connection).expect("tables"), expected_tables(MESSAGE_CACHE_SCHEMA_VERSION));
    }

    #[test]
    fn migrates_v3_forward_and_preserves_existing_event_checkpoints() {
        let temp = tempfile::tempdir().expect("tempdir");
        let path = temp.path().join("messages.sqlite");
        let connection = Connection::open(&path).expect("raw open");
        connection.execute_batch(SCHEMA_V1).expect("create v1 schema");
        connection.execute_batch(SCHEMA_V2).expect("create v2 schema");
        connection.execute_batch(SCHEMA_V3).expect("create v3 schema");
        connection
            .execute(
                "INSERT INTO cache_meta (singleton, database_kind, schema_version)
                 VALUES (1, ?1, 3)",
                [MESSAGE_CACHE_KIND],
            )
            .expect("v3 metadata");
        connection
            .execute(
                "INSERT INTO cache_accounts (
                     account_user_id, display_name, username, observed_at_unix, generation
                 ) VALUES (7, 'Account 7', 'user7', 10, 0)",
                [],
            )
            .expect("v3 account");
        connection
            .execute(
                "INSERT INTO cache_event_checkpoints (
                     cursor_token, account_user_id, baseline_event_id,
                     consumed_through_json, created_at_unix_ms
                 ) VALUES ('legacy-token', 7, 0, '{}', 100)",
                [],
            )
            .expect("v3 checkpoint");
        connection
            .pragma_update(None, "application_id", MESSAGE_CACHE_APPLICATION_ID)
            .expect("application id");
        connection.pragma_update(None, "user_version", 3_i64).expect("v3 version");
        drop(connection);

        let migrated = MessageCache::open(&path).expect("migrate");
        assert!(
            migrated
                .incoming_event_window(7, Some("legacy-token"), 200)
                .expect("legacy checkpoint remains usable")
                .events
                .is_empty()
        );
        let connection = Connection::open(&path).expect("inspect migrated db");
        let version: i64 =
            connection.pragma_query_value(None, "user_version", |row| row.get(0)).expect("version");
        assert_eq!(version, MESSAGE_CACHE_SCHEMA_VERSION);
        assert_eq!(user_tables(&connection).expect("tables"), expected_tables(MESSAGE_CACHE_SCHEMA_VERSION));
    }

    #[test]
    fn migrates_v4_forward_with_zero_initial_chat_revisions() {
        let temp = tempfile::tempdir().expect("tempdir");
        let path = temp.path().join("messages.sqlite");
        let connection = Connection::open(&path).expect("raw open");
        connection.execute_batch(SCHEMA_V1).expect("create v1 schema");
        connection.execute_batch(SCHEMA_V2).expect("create v2 schema");
        connection.execute_batch(SCHEMA_V3).expect("create v3 schema");
        connection.execute_batch(SCHEMA_V4).expect("create v4 schema");
        connection
            .execute(
                "INSERT INTO cache_meta (singleton, database_kind, schema_version)
                 VALUES (1, ?1, 4)",
                [MESSAGE_CACHE_KIND],
            )
            .expect("v4 metadata");
        connection
            .execute(
                "INSERT INTO cache_accounts (
                     account_user_id, display_name, username, observed_at_unix, generation
                 ) VALUES (7, 'Account 7', 'user7', 10, 0)",
                [],
            )
            .expect("v4 account");
        connection
            .pragma_update(None, "application_id", MESSAGE_CACHE_APPLICATION_ID)
            .expect("application id");
        connection.pragma_update(None, "user_version", 4_i64).expect("v4 version");
        drop(connection);

        let migrated = MessageCache::open(&path).expect("migrate");
        assert_eq!(migrated.chat_revision(7, "chat").expect("initial revision"), 0);
        let connection = Connection::open(&path).expect("inspect migrated db");
        let version: i64 =
            connection.pragma_query_value(None, "user_version", |row| row.get(0)).expect("version");
        assert_eq!(version, MESSAGE_CACHE_SCHEMA_VERSION);
        assert_eq!(user_tables(&connection).expect("tables"), expected_tables(MESSAGE_CACHE_SCHEMA_VERSION));
    }

    #[test]
    fn configured_retention_prunes_strictly_before_cutoff_and_repairs_checkpoints() {
        let (_temp, cache) = cache();
        bind(&cache, 1);
        bind(&cache, 2);
        cache.clear_account(1, 99).expect("advance account one generation");
        assert_eq!(
            cache.bound_account_generations().expect("bound accounts"),
            vec![(1, 1), (2, 0)]
        );
        cache
            .upsert_dialog_checkpoint(
                1,
                &DialogCheckpoint {
                    chat_id: "chat".to_string(),
                    frontier_message_id: Some(3),
                    oldest_message_id: Some(1),
                    history_complete: true,
                    observed_at_unix: 100,
                },
            )
            .expect("seed complete checkpoint");
        let now_unix = 200_000_i64;
        let cutoff_unix = now_unix - SECONDS_PER_DAY;
        cache
            .upsert_messages(
                1,
                &[
                    cached(
                        "chat",
                        summary(1, "expired", i32::try_from(cutoff_unix - 1).unwrap(), None),
                    ),
                    cached(
                        "chat",
                        summary(2, "boundary", i32::try_from(cutoff_unix).unwrap(), None),
                    ),
                    cached(
                        "chat",
                        summary(3, "recent", i32::try_from(cutoff_unix + 1).unwrap(), None),
                    ),
                ],
            )
            .expect("seed account one");
        cache
            .upsert_message(
                2,
                &cached(
                    "chat",
                    summary(1, "other account", i32::try_from(cutoff_unix - 1).unwrap(), None),
                ),
            )
            .expect("seed account two");
        let generation = cache.account_generation(1).expect("generation").expect("bound");
        let retained = cache.clone().with_max_age_days(1).expect("retention policy");
        let result = retained
            .prune_configured_messages_if_generation(1, generation, now_unix)
            .expect("prune")
            .expect("configured result");
        assert_eq!(result.cutoff_unix, cutoff_unix);
        assert_eq!(result.removed_messages, 1);
        assert_eq!(result.affected_chats, vec!["chat"]);
        assert!(retained.exact_get(1, "chat", 1).expect("expired get").is_none());
        assert!(retained.exact_get(1, "chat", 2).expect("boundary get").is_some());
        assert!(retained.exact_get(1, "chat", 3).expect("recent get").is_some());
        assert!(retained.exact_get(2, "chat", 1).expect("other account get").is_some());
        let checkpoint =
            retained.dialog_checkpoint(1, "chat").expect("checkpoint").expect("stored checkpoint");
        assert_eq!(checkpoint.frontier_message_id, Some(3));
        assert_eq!(checkpoint.oldest_message_id, Some(2));
        assert!(!checkpoint.history_complete);
        assert_eq!(checkpoint.observed_at_unix, now_unix);

        retained.clear_account(1, now_unix + 1).expect("advance generation");
        assert!(matches!(
            retained.prune_configured_messages_if_generation(1, generation, now_unix + 2),
            Err(MessageCacheError::StaleGeneration { .. })
        ));
    }

    #[test]
    fn configured_retention_is_enforced_inside_every_message_write() {
        let (_temp, cache) = cache();
        let cache = cache.with_max_age_days(1).expect("retention policy");
        bind(&cache, 1);
        let now_unix = Utc::now().timestamp();
        let expired_date = i32::try_from(now_unix - SECONDS_PER_DAY - 1).expect("expired date");
        let recent_date = i32::try_from(now_unix).expect("recent date");
        cache
            .upsert_messages(
                1,
                &[
                    cached("chat", summary(1, "expired", expired_date, None)),
                    cached("chat", summary(2, "recent", recent_date, None)),
                ],
            )
            .expect("write with retention");
        assert!(cache.exact_get(1, "chat", 1).expect("expired get").is_none());
        assert!(cache.exact_get(1, "chat", 2).expect("recent get").is_some());

        cache
            .apply_dialog_batch(
                1,
                None,
                &[cached("chat", summary(3, "expired again", expired_date, None))],
                &DialogCheckpoint {
                    chat_id: "chat".to_string(),
                    frontier_message_id: Some(3),
                    oldest_message_id: Some(2),
                    history_complete: true,
                    observed_at_unix: now_unix,
                },
            )
            .expect("dialog write with retention");
        assert!(cache.exact_get(1, "chat", 3).expect("expired dialog get").is_none());
        assert!(
            !cache
                .dialog_checkpoint(1, "chat")
                .expect("checkpoint")
                .expect("stored checkpoint")
                .history_complete
        );
    }

    #[test]
    fn global_update_batch_is_atomic_idempotent_and_preserves_ambiguous_deletes() {
        let (_temp, cache) = cache();
        bind(&cache, 1);
        cache
            .upsert_dialog(
                1,
                &DialogMetadata {
                    chat_id: "101".to_string(),
                    chat_ref: Some("101".to_string()),
                    chat_kind: Some("user".to_string()),
                    title: Some("Alex".to_string()),
                    username: Some("alex".to_string()),
                    observed_at_unix: 9,
                },
            )
            .expect("seed private dialog identity");
        cache
            .upsert_dialog(
                1,
                &DialogMetadata {
                    chat_id: "-100505".to_string(),
                    chat_ref: Some("@fixture_channel".to_string()),
                    chat_kind: Some("channel".to_string()),
                    title: Some("Fixture Channel".to_string()),
                    username: Some("fixture_channel".to_string()),
                    observed_at_unix: 9,
                },
            )
            .expect("seed channel dialog identity");
        cache
            .upsert_message(1, &cached("-100505", summary(49, "old", 10, Some("alice"))))
            .expect("seed channel message");
        cache
            .upsert_message(
                1,
                &cached("-100505", summary(41, "independent channel id", 10, Some("alice"))),
            )
            .expect("seed same-id channel message");
        cache
            .upsert_message(1, &cached("101", summary(41, "globally deleted", 11, Some("alex"))))
            .expect("seed global-delete candidate");
        cache
            .upsert_message(1, &cached("unclassified", summary(41, "unknown namespace", 11, None)))
            .expect("seed unclassified collision");
        cache
            .upsert_dialog(
                1,
                &DialogMetadata {
                    chat_id: "-100505".to_string(),
                    chat_ref: Some("-100505".to_string()),
                    chat_kind: None,
                    title: None,
                    username: None,
                    observed_at_unix: 12,
                },
            )
            .expect("fallback metadata must not erase the known channel namespace");

        let mut edited = summary(50, "edited payload", 20, Some("bob"));
        edited.edit_date = Some(25);
        let batch = CacheUpdateBatch {
            dialogs: Vec::new(),
            messages: vec![CachedMessageInput {
                chat_id: "-100505".to_string(),
                message: edited.clone(),
                observed_at_unix: 30,
                source: MessageSource::LiveUpdate,
            }],
            incoming_events: Vec::new(),
            channel_tombstones: vec![MessageTombstone {
                chat_id: "-100505".to_string(),
                message_id: 49,
                deleted_at_unix: 30,
                source: MessageSource::LiveUpdate,
            }],
            global_deleted_message_ids: vec![41, 42],
            cursor: GlobalUpdateCursor {
                pts: 120,
                qts: 7,
                date: 1_700_004_000,
                seq: 10,
                unread_count: Some(2),
                phase: CacheSyncPhase::Current,
                observed_at_unix: 30,
                last_error_code: None,
            },
        };

        cache.apply_update_batch(1, &batch).expect("apply update");
        cache.apply_update_batch(1, &batch).expect("idempotent replay");
        assert!(cache.exact_get(1, "-100505", 49).expect("deleted get").is_none());
        assert!(cache.exact_get(1, "101", 41).expect("global deleted get").is_none());
        assert!(
            cache.exact_get(1, "unclassified", 41).expect("unknown namespace get").is_none(),
            "an unclassified collision must fail closed instead of being exposed as live"
        );
        assert_eq!(
            cache
                .exact_get(1, "-100505", 41)
                .expect("same-id channel get")
                .expect("same-id channel row")
                .message
                .text
                .as_deref(),
            Some("independent channel id")
        );
        let cached_edit =
            cache.exact_get(1, "-100505", 50).expect("edited get").expect("edited row").message;
        assert_eq!(cached_edit.message_id, edited.message_id);
        assert_eq!(cached_edit.text, edited.text);
        assert_eq!(cached_edit.edit_date, edited.edit_date);
        assert_eq!(cache.global_update_cursor(1).expect("cursor"), Some(batch.cursor.clone()));
        let stats = cache.account_stats(1).expect("stats").expect("account");
        assert_eq!(stats.message_count, 2);
        assert_eq!(stats.tombstone_count, 1);
        assert_eq!(stats.global_tombstone_count, 2);
        assert_eq!(stats.last_checkpoint_unix, Some(30));

        let mut later_channel_edit = summary(41, "later channel edit", 10, Some("alice"));
        later_channel_edit.edit_date = Some(31);
        cache
            .apply_update_batch(
                1,
                &CacheUpdateBatch {
                    dialogs: batch.dialogs.clone(),
                    messages: vec![CachedMessageInput {
                        chat_id: "-100505".to_string(),
                        message: later_channel_edit,
                        observed_at_unix: 31,
                        source: MessageSource::LiveUpdate,
                    }],
                    incoming_events: Vec::new(),
                    channel_tombstones: Vec::new(),
                    global_deleted_message_ids: Vec::new(),
                    cursor: GlobalUpdateCursor {
                        pts: 121,
                        qts: 7,
                        date: 1_700_004_001,
                        seq: 11,
                        unread_count: Some(2),
                        phase: CacheSyncPhase::Current,
                        observed_at_unix: 31,
                        last_error_code: None,
                    },
                },
            )
            .expect("apply later channel edit");
        cache
            .upsert_message(1, &cached("101", summary(41, "stale private row", 11, Some("alex"))))
            .expect("stale private write is ignored by common tombstone");
        assert!(cache.exact_get(1, "101", 41).expect("private row remains deleted").is_none());
        assert_eq!(
            cache
                .exact_get(1, "-100505", 41)
                .expect("later channel edit get")
                .expect("later channel edit row")
                .message
                .text
                .as_deref(),
            Some("later channel edit")
        );

        let cleared = cache.clear_account(1, 40).expect("clear");
        assert_eq!(cleared.deleted_messages, 2);
        assert_eq!(cleared.deleted_tombstones, 1);
        assert_eq!(cleared.deleted_global_tombstones, 2);
        assert_eq!(cleared.deleted_update_states, 1);
        assert!(cache.global_update_cursor(1).expect("cleared cursor").is_none());
    }

    #[test]
    fn incoming_event_journal_is_idempotent_restart_safe_and_non_consuming_across_cursors() {
        let (temp, cache) = cache();
        bind(&cache, 1);
        let initial = cache.incoming_event_window(1, None, 100).expect("initial cursor");
        assert!(initial.events.is_empty());

        let batch = CacheUpdateBatch {
            dialogs: Vec::new(),
            messages: Vec::new(),
            incoming_events: vec![
                IncomingMessageEventInput {
                    chat_id: "101".to_string(),
                    sender_user_id: 101,
                    sender_name: "Alex".to_string(),
                    sender_username: Some("alex".to_string()),
                    message_id: 10,
                    message_date_unix: 1,
                    observed_at_unix_ms: 1_000,
                },
                IncomingMessageEventInput {
                    chat_id: "202".to_string(),
                    sender_user_id: 202,
                    sender_name: "Blair".to_string(),
                    sender_username: None,
                    message_id: 20,
                    message_date_unix: 1,
                    observed_at_unix_ms: 1_500,
                },
                IncomingMessageEventInput {
                    chat_id: "101".to_string(),
                    sender_user_id: 101,
                    sender_name: "Alex".to_string(),
                    sender_username: Some("alex".to_string()),
                    message_id: 11,
                    message_date_unix: 2,
                    observed_at_unix_ms: 2_000,
                },
            ],
            channel_tombstones: Vec::new(),
            global_deleted_message_ids: Vec::new(),
            cursor: GlobalUpdateCursor {
                pts: 1,
                qts: 0,
                date: 2,
                seq: 1,
                unread_count: Some(3),
                phase: CacheSyncPhase::Current,
                observed_at_unix: 2,
                last_error_code: None,
            },
        };
        assert_eq!(
            cache.apply_update_batch(1, &batch).expect("first apply").inserted_incoming_events,
            3
        );
        assert_eq!(
            cache.apply_update_batch(1, &batch).expect("replay").inserted_incoming_events,
            0
        );

        let first = cache
            .incoming_event_window(1, Some(&initial.cursor.token), 2_100)
            .expect("first client");
        let second = cache
            .incoming_event_window(1, Some(&initial.cursor.token), 2_100)
            .expect("second client");
        assert_eq!(first.events, second.events);
        assert_eq!(first.events.len(), 3);

        let alex_last =
            first.events.iter().rev().find(|event| event.chat_id == "101").expect("Alex event");
        let after_alex = cache
            .advance_incoming_event_cursor_chat(1, &first.cursor, "101", alex_last.event_id, 2_200)
            .expect("advance one chat");
        let remaining =
            cache.incoming_event_window(1, Some(&after_alex), 2_300).expect("remaining events");
        assert_eq!(
            remaining
                .events
                .iter()
                .map(|event| (event.chat_id.as_str(), event.message_id))
                .collect::<Vec<_>>(),
            vec![("202", 20)]
        );
        assert_eq!(
            cache
                .incoming_event_window(1, Some(&initial.cursor.token), 2_300)
                .expect("original cursor remains replayable")
                .events
                .len(),
            3
        );

        let path = cache.path().to_path_buf();
        drop(cache);
        let reopened = MessageCache::open(path).expect("reopen");
        assert_eq!(
            reopened
                .incoming_event_window(1, Some(&after_alex), 2_400)
                .expect("restart-safe cursor")
                .events
                .len(),
            1
        );
        let stats = reopened.account_stats(1).expect("stats").expect("account");
        assert_eq!(stats.incoming_event_count, 3);
        assert!(stats.event_checkpoint_count >= 2);

        let cleared = reopened.clear_account(1, 3).expect("clear");
        assert_eq!(cleared.deleted_incoming_events, 3);
        assert!(cleared.deleted_event_checkpoints >= 2);
        assert!(matches!(
            reopened.incoming_event_window(1, Some(&after_alex), 3_000),
            Err(MessageCacheError::StaleEventCursor { .. })
        ));
        drop(temp);
    }

    #[test]
    fn mixed_chat_then_global_advancement_does_not_resurrect_consumed_events() {
        let (_temp, cache) = cache();
        bind(&cache, 1);
        let initial = cache.incoming_event_window(1, None, 100).expect("initial cursor");
        let batch = CacheUpdateBatch {
            dialogs: Vec::new(),
            messages: Vec::new(),
            incoming_events: vec![
                IncomingMessageEventInput {
                    chat_id: "101".to_string(),
                    sender_user_id: 101,
                    sender_name: "Alex".to_string(),
                    sender_username: None,
                    message_id: 1,
                    message_date_unix: 1,
                    observed_at_unix_ms: 1_000,
                },
                IncomingMessageEventInput {
                    chat_id: "202".to_string(),
                    sender_user_id: 202,
                    sender_name: "Blair".to_string(),
                    sender_username: None,
                    message_id: 2,
                    message_date_unix: 2,
                    observed_at_unix_ms: 2_000,
                },
                IncomingMessageEventInput {
                    chat_id: "101".to_string(),
                    sender_user_id: 101,
                    sender_name: "Alex".to_string(),
                    sender_username: None,
                    message_id: 3,
                    message_date_unix: 3,
                    observed_at_unix_ms: 3_000,
                },
            ],
            channel_tombstones: Vec::new(),
            global_deleted_message_ids: Vec::new(),
            cursor: GlobalUpdateCursor {
                pts: 3,
                qts: 0,
                date: 3,
                seq: 3,
                unread_count: Some(3),
                phase: CacheSyncPhase::Current,
                observed_at_unix: 3,
                last_error_code: None,
            },
        };
        cache.apply_update_batch(1, &batch).expect("seed events");
        let all =
            cache.incoming_event_window(1, Some(&initial.cursor.token), 3_100).expect("all events");
        let alex_last = all.events.iter().find(|event| event.message_id == 3).expect("A3");
        let after_alex = cache
            .advance_incoming_event_cursor_chat(1, &all.cursor, "101", alex_last.event_id, 3_200)
            .expect("consume A1 and A3");
        let blair =
            cache.incoming_event_window(1, Some(&after_alex), 3_300).expect("only B2 remains");
        assert_eq!(blair.events.iter().map(|event| event.message_id).collect::<Vec<_>>(), vec![2]);
        let final_cursor = cache
            .advance_incoming_event_cursor_all(1, &blair.cursor, blair.events[0].event_id, 3_400)
            .expect("consume B2 globally");
        assert!(
            cache
                .incoming_event_window(1, Some(&final_cursor), 3_500)
                .expect("nothing can resurrect")
                .events
                .is_empty()
        );
    }

    #[test]
    fn cursor_advancement_revalidates_account_and_checkpoint_identity() {
        let (_temp, cache) = cache();
        bind(&cache, 1);
        bind(&cache, 2);
        let initial = cache.incoming_event_window(1, None, 100).expect("account one cursor");
        let batch = CacheUpdateBatch {
            dialogs: Vec::new(),
            messages: Vec::new(),
            incoming_events: vec![IncomingMessageEventInput {
                chat_id: "101".to_string(),
                sender_user_id: 101,
                sender_name: "Alex".to_string(),
                sender_username: None,
                message_id: 1,
                message_date_unix: 1,
                observed_at_unix_ms: 1_000,
            }],
            channel_tombstones: Vec::new(),
            global_deleted_message_ids: Vec::new(),
            cursor: GlobalUpdateCursor {
                pts: 1,
                qts: 0,
                date: 1,
                seq: 1,
                unread_count: Some(1),
                phase: CacheSyncPhase::Current,
                observed_at_unix: 1,
                last_error_code: None,
            },
        };
        cache.apply_update_batch(1, &batch).expect("seed event");
        let window = cache
            .incoming_event_window(1, Some(&initial.cursor.token), 1_100)
            .expect("event window");
        let event_id = window.events[0].event_id;
        assert!(matches!(
            cache.advance_incoming_event_cursor_all(2, &window.cursor, event_id, 1_200),
            Err(MessageCacheError::InvalidEventCursor(_))
        ));
        cache.clear_account(1, 2).expect("invalidate account one cursor");
        assert!(matches!(
            cache.advance_incoming_event_cursor_all(1, &window.cursor, event_id, 1_300),
            Err(MessageCacheError::StaleEventCursor { .. })
        ));
    }

    #[test]
    fn telegram_resync_invalidates_event_continuity_and_rejects_new_waits_until_rebased() {
        let (_temp, cache) = cache();
        bind(&cache, 1);
        let initial = cache.incoming_event_window(1, None, 100).expect("initial cursor");
        cache
            .apply_update_batch(
                1,
                &CacheUpdateBatch {
                    dialogs: Vec::new(),
                    messages: Vec::new(),
                    incoming_events: vec![IncomingMessageEventInput {
                        chat_id: "101".to_string(),
                        sender_user_id: 101,
                        sender_name: "Alex".to_string(),
                        sender_username: None,
                        message_id: 1,
                        message_date_unix: 1,
                        observed_at_unix_ms: 1_000,
                    }],
                    channel_tombstones: Vec::new(),
                    global_deleted_message_ids: Vec::new(),
                    cursor: GlobalUpdateCursor {
                        pts: 9,
                        qts: 0,
                        date: 9,
                        seq: 9,
                        unread_count: Some(1),
                        phase: CacheSyncPhase::Current,
                        observed_at_unix: 9,
                        last_error_code: None,
                    },
                },
            )
            .expect("seed event before gap");
        cache
            .set_global_update_cursor(
                1,
                &GlobalUpdateCursor {
                    pts: 10,
                    qts: 0,
                    date: 10,
                    seq: 10,
                    unread_count: Some(0),
                    phase: CacheSyncPhase::ResyncRequired,
                    observed_at_unix: 10,
                    last_error_code: Some("CACHE_RESYNC_REQUIRED".to_string()),
                },
            )
            .expect("mark resync");
        assert!(matches!(
            cache.incoming_event_window(1, Some(&initial.cursor.token), 10_100),
            Err(MessageCacheError::StaleEventCursor { .. })
        ));
        assert!(matches!(
            cache.incoming_event_window(1, None, 10_100),
            Err(MessageCacheError::EventStreamResyncRequired)
        ));
        let stats = cache.account_stats(1).expect("stats").expect("account");
        assert_eq!(stats.incoming_event_count, 0);
        assert_eq!(stats.event_checkpoint_count, 0);

        cache
            .set_global_update_cursor(
                1,
                &GlobalUpdateCursor {
                    pts: 20,
                    qts: 0,
                    date: 20,
                    seq: 20,
                    unread_count: Some(0),
                    phase: CacheSyncPhase::CatchingUp,
                    observed_at_unix: 20,
                    last_error_code: None,
                },
            )
            .expect("rebase cursor");
        assert!(cache.incoming_event_window(1, None, 20_100).expect("new epoch").events.is_empty());
    }

    #[test]
    fn checkpoint_retention_eviction_is_typed_stale_not_invalid() {
        let (_temp, cache) = cache();
        bind(&cache, 1);
        let first = cache.incoming_event_window(1, None, 100).expect("first cursor");
        let connection = cache.connection().expect("connection");
        connection
            .execute(
                "INSERT INTO cache_incoming_events (
                     account_user_id, chat_id, sender_user_id, sender_name,
                     sender_username, message_id, message_date_unix, observed_at_unix_ms
                 ) VALUES (1, '101', 101, 'Alex', NULL, 1, 1, 1000)",
                [],
            )
            .expect("seed event");
        drop(connection);
        let protected = cache.incoming_event_window(1, None, 200).expect("second cursor");
        let connection = cache.connection().expect("connection");
        for (token, invalidated_at_unix_ms) in [("future-a", 10_000), ("future-b", 10_001)] {
            connection
                .execute(
                    "INSERT INTO cache_event_cursor_tombstones (
                         cursor_token, account_user_id, reason, invalidated_at_unix_ms
                     ) VALUES (?1, 1, 'checkpoint_retention', ?2)",
                    params![token, invalidated_at_unix_ms],
                )
                .expect("seed future tombstone");
        }
        prune_event_checkpoints_with_limit(&connection, 1, &protected.cursor.token, 300, 1)
            .expect("prune oldest checkpoint");
        prune_event_cursor_tombstones_with_limit(&connection, 1, 2)
            .expect("apply bounded tombstone cap");
        drop(connection);
        assert!(matches!(
            cache.incoming_event_window(1, Some(&first.cursor.token), 400),
            Err(MessageCacheError::StaleEventCursor { .. })
        ));
        assert!(matches!(
            cache.incoming_event_window(1, Some("fabricated-token"), 400),
            Err(MessageCacheError::InvalidEventCursor(_))
        ));
    }

    #[test]
    fn newly_invalidated_resync_cursor_survives_old_tombstones_under_cap_pressure() {
        let (_temp, cache) = cache();
        bind(&cache, 1);
        let cursor = cache.incoming_event_window(1, None, 100).expect("cursor");
        let now_unix_ms = Utc::now().timestamp_millis();
        let connection = cache.connection().expect("connection");
        for (token, invalidated_at_unix_ms) in
            [("older-a", now_unix_ms - 2_000), ("older-b", now_unix_ms - 1_000)]
        {
            connection
                .execute(
                    "INSERT INTO cache_event_cursor_tombstones (
                         cursor_token, account_user_id, reason, invalidated_at_unix_ms
                     ) VALUES (?1, 1, 'checkpoint_retention', ?2)",
                    params![token, invalidated_at_unix_ms],
                )
                .expect("seed older tombstone");
        }
        drop(connection);

        cache
            .set_global_update_cursor(
                1,
                &GlobalUpdateCursor {
                    pts: 10,
                    qts: 0,
                    date: 10,
                    seq: 10,
                    unread_count: Some(0),
                    phase: CacheSyncPhase::ResyncRequired,
                    observed_at_unix: 1,
                    last_error_code: Some("CACHE_RESYNC_REQUIRED".to_string()),
                },
            )
            .expect("invalidate with current wall-clock ordering");
        let connection = cache.connection().expect("connection");
        prune_event_cursor_tombstones_with_limit(&connection, 1, 2).expect("apply bounded cap");
        let retained: bool = connection
            .query_row(
                "SELECT EXISTS(
                     SELECT 1 FROM cache_event_cursor_tombstones
                     WHERE account_user_id = 1 AND cursor_token = ?1
                 )",
                [&cursor.cursor.token],
                |row| row.get(0),
            )
            .expect("inspect resync tombstone");
        assert!(retained, "the newly invalidated cursor must not be the oldest tombstone");
        drop(connection);
        assert!(matches!(
            cache.incoming_event_window(1, Some(&cursor.cursor.token), now_unix_ms + 1),
            Err(MessageCacheError::StaleEventCursor { .. })
        ));
    }

    #[test]
    fn newly_invalidated_clear_cursor_survives_same_second_tombstones_under_cap_pressure() {
        let (_temp, cache) = cache();
        bind(&cache, 1);
        let cursor = cache.incoming_event_window(1, None, 100).expect("cursor");
        let connection = cache.connection().expect("connection");
        for (token, invalidated_at_unix_ms) in [("same-second-a", 1_001), ("same-second-b", 1_002)]
        {
            connection
                .execute(
                    "INSERT INTO cache_event_cursor_tombstones (
                         cursor_token, account_user_id, reason, invalidated_at_unix_ms
                     ) VALUES (?1, 1, 'checkpoint_retention', ?2)",
                    params![token, invalidated_at_unix_ms],
                )
                .expect("seed same-second tombstone");
        }
        drop(connection);

        cache.clear_account(1, 1).expect("clear account");
        let connection = cache.connection().expect("connection");
        prune_event_cursor_tombstones_with_limit(&connection, 1, 2).expect("apply bounded cap");
        let retained: bool = connection
            .query_row(
                "SELECT EXISTS(
                     SELECT 1 FROM cache_event_cursor_tombstones
                     WHERE account_user_id = 1 AND cursor_token = ?1
                 )",
                [&cursor.cursor.token],
                |row| row.get(0),
            )
            .expect("inspect clear tombstone");
        assert!(retained, "the newly invalidated clear cursor must be ordered after prior rows");
        drop(connection);
        assert!(matches!(
            cache.incoming_event_window(1, Some(&cursor.cursor.token), 200),
            Err(MessageCacheError::StaleEventCursor { .. })
        ));
    }

    #[test]
    fn pruned_event_frontier_fails_old_cursors_closed() {
        let (_temp, cache) = cache();
        bind(&cache, 1);
        let cursor = cache.incoming_event_window(1, None, 100).expect("cursor");
        let connection = cache.connection().expect("connection");
        connection
            .execute(
                "INSERT INTO cache_event_stream_state (
                     account_user_id, pruned_through_event_id
                 ) VALUES (1, 5)",
                [],
            )
            .expect("simulate retained frontier");
        drop(connection);
        assert!(matches!(
            cache.incoming_event_window(1, Some(&cursor.cursor.token), 200),
            Err(MessageCacheError::StaleEventCursor { .. })
        ));
    }

    #[test]
    fn refuses_to_mix_with_an_unrelated_sqlite_schema() {
        let temp = tempfile::tempdir().expect("tempdir");
        let path = temp.path().join("mixed.sqlite");
        Connection::open(&path)
            .expect("open")
            .execute("CREATE TABLE approvals (id TEXT PRIMARY KEY)", [])
            .expect("create unrelated table");
        assert!(matches!(
            MessageCache::open(path),
            Err(MessageCacheError::IncompatibleDatabase(_))
        ));
    }

    #[test]
    fn dialog_batch_commits_rows_metadata_and_checkpoint_atomically() {
        let (_temp, cache) = cache();
        bind(&cache, 1);
        let dialog = DialogMetadata {
            chat_id: "chat".to_string(),
            chat_ref: Some("@chat".to_string()),
            chat_kind: Some("group".to_string()),
            title: Some("A chat".to_string()),
            username: Some("chat".to_string()),
            observed_at_unix: 100,
        };
        let checkpoint = DialogCheckpoint {
            chat_id: "chat".to_string(),
            frontier_message_id: Some(2),
            oldest_message_id: Some(1),
            history_complete: true,
            observed_at_unix: 101,
        };
        let mismatched = [
            cached("chat", summary(1, "one", 10, Some("alice"))),
            cached("other-chat", summary(2, "wrong", 20, Some("alice"))),
        ];
        assert!(matches!(
            cache.apply_dialog_batch(1, Some(&dialog), &mismatched, &checkpoint),
            Err(MessageCacheError::DialogBatchChatMismatch { .. })
        ));
        assert!(cache.exact_get(1, "chat", 1).expect("get after rejected batch").is_none());
        assert!(cache.dialog_checkpoint(1, "chat").expect("checkpoint").is_none());

        let messages = [
            cached("chat", summary(1, "one", 10, Some("alice"))),
            cached("chat", summary(2, "two", 20, Some("bob"))),
        ];
        cache.apply_dialog_batch(1, Some(&dialog), &messages, &checkpoint).expect("atomic batch");
        assert_eq!(cache.account_stats(1).expect("stats").expect("account").message_count, 2);
        assert_eq!(
            cache.dialog_checkpoint(1, "chat").expect("checkpoint").expect("stored checkpoint"),
            checkpoint
        );
        let connection = Connection::open(cache.path()).expect("raw open");
        let title: String = connection
            .query_row(
                "SELECT title FROM cache_dialogs
                 WHERE account_user_id = 1 AND chat_id = 'chat'",
                [],
                |row| row.get(0),
            )
            .expect("dialog metadata");
        assert_eq!(title, "A chat");
    }

    #[test]
    fn account_scope_isolation_and_duplicate_ids_across_chats_are_preserved() {
        let (_temp, cache) = cache();
        bind(&cache, 1);
        bind(&cache, 2);
        cache
            .upsert_messages(
                1,
                &[
                    cached("chat-a", summary(5, "account-one-a", 100, Some("alice"))),
                    cached("chat-b", summary(5, "account-one-b", 100, Some("alice"))),
                ],
            )
            .expect("account one messages");
        cache
            .upsert_message(2, &cached("chat-a", summary(5, "account-two", 100, Some("bob"))))
            .expect("account two message");

        assert_eq!(
            cache.exact_get(1, "chat-a", 5).expect("get").expect("message").message.text.as_deref(),
            Some("account-one-a")
        );
        assert_eq!(
            cache.exact_get(2, "chat-a", 5).expect("get").expect("message").message.text.as_deref(),
            Some("account-two")
        );
        assert_eq!(cache.account_stats(1).expect("stats").expect("bound").message_count, 2);
    }

    #[test]
    fn full_upsert_reflects_edits() {
        let (_temp, cache) = cache();
        bind(&cache, 1);
        cache
            .upsert_message(1, &cached("chat", summary(8, "before", 100, Some("alice"))))
            .expect("initial upsert");
        let mut edited = summary(8, "after", 100, Some("alice"));
        edited.edit_date = Some(150);
        edited.pinned = true;
        cache
            .upsert_message(
                1,
                &CachedMessageInput {
                    chat_id: "chat".to_string(),
                    message: edited,
                    observed_at_unix: 151,
                    source: MessageSource::LiveUpdate,
                },
            )
            .expect("edit upsert");

        let cached = cache.exact_get(1, "chat", 8).expect("get").expect("message");
        assert_eq!(cached.message.text.as_deref(), Some("after"));
        assert_eq!(cached.message.edit_date, Some(150));
        assert!(cached.message.pinned);
        assert_eq!(cached.source, MessageSource::LiveUpdate);
    }

    #[test]
    fn inclusive_time_filters_and_tie_breakers_are_stable() {
        let (_temp, cache) = cache();
        bind(&cache, 1);
        cache
            .upsert_messages(
                1,
                &[
                    cached("chat-b", summary(10, "b10", 100, Some("s"))),
                    cached("chat-a", summary(10, "a10", 100, Some("s"))),
                    cached("chat-z", summary(9, "z9", 100, Some("s"))),
                    cached("chat-a", summary(11, "older", 99, Some("s"))),
                    cached("chat-a", summary(12, "newer", 101, Some("s"))),
                ],
            )
            .expect("upsert");

        let page = cache
            .query_newest(
                1,
                &MessageWindow { chat_id: None, after_unix: Some(100), before_unix: Some(100) },
                10,
            )
            .expect("query");
        let identities = page
            .messages
            .iter()
            .map(|message| (message.chat_id.as_str(), message.message.message_id))
            .collect::<Vec<_>>();
        assert_eq!(identities, vec![("chat-a", 10), ("chat-b", 10), ("chat-z", 9)]);
    }

    #[test]
    fn regex_is_case_insensitive_bounded_and_reports_invalid_patterns() {
        let (_temp, cache) = cache();
        bind(&cache, 1);
        cache
            .upsert_messages(
                1,
                &[
                    cached("chat", summary(1, "HeLLo there", 10, Some("alice"))),
                    cached("chat", summary(2, "newest non-match", 20, Some("alice"))),
                ],
            )
            .expect("upsert");

        let page = cache
            .regex_search(
                1,
                &RegexSearchRequest {
                    pattern: "hello".to_string(),
                    window: MessageWindow::default(),
                    max_results: 10,
                    max_scan_rows: 10,
                },
            )
            .expect("search");
        assert_eq!(page.messages.len(), 1);
        assert_eq!(page.messages[0].message.message_id, 1);

        let bounded = cache
            .regex_search(
                1,
                &RegexSearchRequest {
                    pattern: "hello".to_string(),
                    window: MessageWindow::default(),
                    max_results: 10,
                    max_scan_rows: 1,
                },
            )
            .expect("bounded search");
        assert_eq!(bounded.scanned_rows, 1);
        assert!(bounded.messages.is_empty());
        assert!(bounded.truncated);

        assert!(matches!(
            cache.regex_search(
                1,
                &RegexSearchRequest {
                    pattern: "[".to_string(),
                    window: MessageWindow::default(),
                    max_results: 10,
                    max_scan_rows: 10,
                }
            ),
            Err(MessageCacheError::InvalidRegex(_))
        ));
        assert!(matches!(
            cache.regex_search(
                1,
                &RegexSearchRequest {
                    pattern: "a".repeat(MAX_REGEX_PATTERN_BYTES + 1),
                    window: MessageWindow::default(),
                    max_results: 10,
                    max_scan_rows: 10,
                }
            ),
            Err(MessageCacheError::RegexPatternTooLong { .. })
        ));
    }

    #[test]
    fn analytics_timeline_and_utc_today_use_exact_utc_bounds() {
        let (_temp, cache) = cache();
        bind(&cache, 1);
        let now = Utc.with_ymd_and_hms(2026, 7, 23, 12, 0, 0).single().expect("fixture time");
        let start = now.date_naive().and_hms_opt(0, 0, 0).expect("midnight").and_utc().timestamp();
        let fixtures = [
            (1, "previous", start - 1, "alice"),
            (2, "midnight", start, "alice"),
            (3, "first-hour", start + 3_599, "alice"),
            (4, "second-hour", start + 3_600, "bob"),
            (5, "tomorrow", start + 86_400, "bob"),
        ]
        .into_iter()
        .map(|(id, text, date, sender)| {
            cached("chat", summary(id, text, i32::try_from(date).unwrap(), Some(sender)))
        })
        .collect::<Vec<_>>();
        cache.upsert_messages(1, &fixtures).expect("upsert");
        let today_window = MessageWindow {
            chat_id: None,
            after_unix: Some(start),
            before_unix: Some(start + 86_399),
        };

        assert_eq!(
            cache.top_senders(1, &today_window, 10).expect("top senders"),
            vec![
                SenderCount { sender_ref: "alice".to_string(), message_count: 2 },
                SenderCount { sender_ref: "bob".to_string(), message_count: 1 },
            ]
        );
        assert_eq!(
            cache.timeline(1, &today_window, TimelineGranularity::Hour).expect("hour timeline"),
            vec![
                TimelinePoint { start_unix: start, message_count: 2 },
                TimelinePoint { start_unix: start + 3_600, message_count: 1 },
            ]
        );
        assert_eq!(
            cache.timeline(1, &today_window, TimelineGranularity::Day).expect("day timeline"),
            vec![TimelinePoint { start_unix: start, message_count: 3 }]
        );
        let today = cache.utc_today(1, None, now, 10).expect("today");
        assert_eq!(
            today.messages.iter().map(|message| message.message.message_id).collect::<Vec<_>>(),
            vec![2, 3, 4]
        );
    }

    #[test]
    fn source_rows_are_chronological_and_csv_is_escaped() {
        let (_temp, cache) = cache();
        bind(&cache, 1);
        cache
            .upsert_messages(
                1,
                &[
                    cached("chat", summary(2, "later", 20, Some("alice"))),
                    cached("chat", summary(1, "hello, \"world\"\nnext", 10, Some("alice"))),
                ],
            )
            .expect("upsert");

        let json = cache.source_rows_json(1, &MessageWindow::default(), 10).expect("json");
        let value: serde_json::Value = serde_json::from_str(&json.body).expect("parse json");
        assert_eq!(value[0]["message_id"], 1);
        assert_eq!(value[1]["message_id"], 2);

        let csv = cache.source_rows_csv(1, &MessageWindow::default(), 10).expect("csv");
        assert!(csv.body.starts_with(CSV_HEADER));
        assert!(csv.body.contains("\"hello, \"\"world\"\"\nnext\""));

        bind(&cache, 2);
        let empty_json =
            cache.source_rows_json(2, &MessageWindow::default(), 10).expect("empty json");
        let empty_csv = cache.source_rows_csv(2, &MessageWindow::default(), 10).expect("empty csv");
        assert_eq!(empty_json.body, "[]");
        assert_eq!(empty_json.row_count, 0);
        assert_eq!(empty_csv.body, "");
        assert_eq!(empty_csv.row_count, 0);
    }

    #[test]
    fn chat_frontier_counts_and_account_stats_are_account_scoped() {
        let (_temp, cache) = cache();
        bind(&cache, 1);
        cache
            .upsert_dialog_checkpoint(
                1,
                &DialogCheckpoint {
                    chat_id: "chat".to_string(),
                    frontier_message_id: Some(50),
                    oldest_message_id: Some(2),
                    history_complete: true,
                    observed_at_unix: 100,
                },
            )
            .expect("checkpoint");
        cache
            .upsert_messages(
                1,
                &[
                    cached("chat", summary(2, "old", 10, Some("alice"))),
                    cached("chat", summary(49, "new", 20, Some("bob"))),
                ],
            )
            .expect("messages");
        cache
            .tombstone_message(
                1,
                &MessageTombstone {
                    chat_id: "chat".to_string(),
                    message_id: 3,
                    deleted_at_unix: 30,
                    source: MessageSource::LiveUpdate,
                },
            )
            .expect("tombstone");

        assert_eq!(cache.max_message_id(1, "chat").expect("max"), Some(49));
        let stats = cache.chat_stats(1, "chat").expect("stats").expect("chat");
        assert_eq!(stats.message_count, 2);
        assert_eq!(stats.tombstone_count, 1);
        assert_eq!(stats.min_message_id, Some(2));
        assert_eq!(stats.max_message_id, Some(49));
        assert_eq!(stats.frontier_message_id, Some(50));
        assert!(stats.history_complete);
        assert_eq!(stats.checkpoint_observed_at_unix, Some(100));
        let account = cache.account_stats(1).expect("account stats").expect("account");
        assert_eq!(account.message_count, 2);
        assert_eq!(account.sync_state_count, 1);
        assert_eq!(account.complete_dialog_count, 1);
        assert_eq!(account.tombstone_count, 1);
        assert_eq!(account.last_checkpoint_unix, Some(100));
    }

    #[test]
    fn clear_increments_generation_and_preserves_unrelated_accounts() {
        let (_temp, cache) = cache();
        bind(&cache, 1);
        bind(&cache, 2);
        cache
            .upsert_message(1, &cached("chat", summary(1, "one", 10, Some("alice"))))
            .expect("account one");
        cache
            .upsert_message(2, &cached("chat", summary(1, "two", 10, Some("bob"))))
            .expect("account two");

        let cleared = cache.clear_account(1, 100).expect("clear");
        assert_eq!(cleared.previous_generation, 0);
        assert_eq!(cleared.generation, 1);
        assert_eq!(cleared.deleted_messages, 1);
        assert_eq!(cache.account_generation(1).expect("generation"), Some(1));
        assert!(cache.exact_get(1, "chat", 1).expect("account one get").is_none());
        assert_eq!(
            cache
                .exact_get(2, "chat", 1)
                .expect("account two get")
                .expect("account two message")
                .message
                .text
                .as_deref(),
            Some("two")
        );
        assert!(matches!(
            cache.require_generation(1, 0),
            Err(MessageCacheError::StaleGeneration { expected: 0, current: 1 })
        ));
    }

    #[test]
    fn stale_async_writes_cannot_repopulate_or_regress_a_cleared_account() {
        let (_temp, cache) = cache();
        bind(&cache, 1);
        let pre_clear_cursor = GlobalUpdateCursor {
            pts: 10,
            qts: 0,
            date: 10,
            seq: 10,
            unread_count: Some(1),
            phase: CacheSyncPhase::Current,
            observed_at_unix: 10,
            last_error_code: None,
        };
        cache.set_global_update_cursor(1, &pre_clear_cursor).expect("seed cursor");
        let (generation, revision, frontier, checkpoint) =
            cache.dialog_sync_state(1, "chat").expect("capture pre-fetch dialog state");
        assert_eq!(generation, 0);
        let successor_cursor = GlobalUpdateCursor {
            pts: 20,
            qts: 0,
            date: 20,
            seq: 20,
            unread_count: Some(0),
            phase: CacheSyncPhase::Current,
            observed_at_unix: 20,
            last_error_code: None,
        };
        cache
            .clear_account_with_cursor_if_generation(1, generation, 20, Some(&successor_cursor))
            .expect("clear wins");

        let late_message = cached("chat", summary(1, "late", 10, Some("alice")));
        assert!(matches!(
            cache.upsert_messages_if_generation(1, generation, std::slice::from_ref(&late_message)),
            Err(MessageCacheError::StaleGeneration { expected: 0, current: 1 })
        ));
        let late_checkpoint = DialogCheckpoint {
            chat_id: "chat".to_string(),
            frontier_message_id: Some(1),
            oldest_message_id: Some(1),
            history_complete: false,
            observed_at_unix: 21,
        };
        assert!(matches!(
            cache.apply_dialog_batch_if_state(
                1,
                generation,
                revision,
                frontier,
                checkpoint.as_ref(),
                None,
                std::slice::from_ref(&late_message),
                &late_checkpoint,
            ),
            Err(MessageCacheError::StaleGeneration { expected: 0, current: 1 })
        ));
        let late_batch = CacheUpdateBatch {
            dialogs: Vec::new(),
            messages: vec![late_message],
            incoming_events: vec![IncomingMessageEventInput {
                chat_id: "101".to_string(),
                sender_user_id: 101,
                sender_name: "Alex".to_string(),
                sender_username: None,
                message_id: 1,
                message_date_unix: 10,
                observed_at_unix_ms: 10_000,
            }],
            channel_tombstones: Vec::new(),
            global_deleted_message_ids: Vec::new(),
            cursor: GlobalUpdateCursor {
                pts: 11,
                qts: 0,
                date: 11,
                seq: 11,
                unread_count: Some(1),
                phase: CacheSyncPhase::Current,
                observed_at_unix: 21,
                last_error_code: None,
            },
        };
        assert!(matches!(
            cache.apply_update_batch_if_state(1, generation, &pre_clear_cursor, &late_batch),
            Err(MessageCacheError::StaleGeneration { expected: 0, current: 1 })
        ));
        assert!(matches!(
            cache.set_global_update_cursor_if_state(
                1,
                generation,
                Some(&pre_clear_cursor),
                &late_batch.cursor,
            ),
            Err(MessageCacheError::StaleGeneration { expected: 0, current: 1 })
        ));

        let stats = cache.account_stats(1).expect("stats").expect("account");
        assert_eq!(stats.generation, 1);
        assert_eq!(stats.message_count, 0);
        assert_eq!(stats.dialog_count, 0);
        assert_eq!(stats.incoming_event_count, 0);
        assert_eq!(cache.global_update_cursor(1).expect("cursor"), Some(successor_cursor));
    }

    #[test]
    fn resync_reset_rejects_a_cursor_changed_after_its_snapshot_without_clearing() {
        let (_temp, cache) = cache();
        bind(&cache, 1);
        cache
            .upsert_message(1, &cached("chat", summary(1, "preserve", 10, Some("alice"))))
            .expect("seed message");
        let expected_cursor = GlobalUpdateCursor {
            pts: 10,
            qts: 0,
            date: 10,
            seq: 10,
            unread_count: Some(1),
            phase: CacheSyncPhase::ResyncRequired,
            observed_at_unix: 10,
            last_error_code: Some("CACHE_RESYNC_REQUIRED".to_string()),
        };
        cache.set_global_update_cursor(1, &expected_cursor).expect("seed resync cursor");
        let mut concurrent_cursor = expected_cursor.clone();
        concurrent_cursor.pts = 11;
        concurrent_cursor.phase = CacheSyncPhase::CatchingUp;
        concurrent_cursor.last_error_code = None;
        cache
            .set_global_update_cursor_if_state(1, 0, Some(&expected_cursor), &concurrent_cursor)
            .expect("advance cursor concurrently");
        let mut successor = concurrent_cursor.clone();
        successor.pts = 20;

        assert!(matches!(
            cache.clear_account_with_cursor_if_state(
                1,
                0,
                Some(&expected_cursor),
                20,
                Some(&successor),
            ),
            Err(MessageCacheError::StaleUpdateCursor)
        ));
        assert_eq!(cache.account_generation(1).expect("generation"), Some(0));
        assert!(cache.exact_get(1, "chat", 1).expect("preserved row").is_some());
        assert_eq!(cache.global_update_cursor(1).expect("cursor"), Some(concurrent_cursor));
    }

    #[test]
    fn async_batches_compare_the_exact_input_cursor_even_within_one_generation() {
        let (_temp, cache) = cache();
        bind(&cache, 1);
        let cursor = GlobalUpdateCursor {
            pts: 10,
            qts: 0,
            date: 10,
            seq: 10,
            unread_count: Some(0),
            phase: CacheSyncPhase::Current,
            observed_at_unix: 10,
            last_error_code: None,
        };
        cache.set_global_update_cursor(1, &cursor).expect("seed cursor");
        let mut wrong_cursor = cursor.clone();
        wrong_cursor.pts = 9;
        let batch = CacheUpdateBatch {
            dialogs: Vec::new(),
            messages: Vec::new(),
            incoming_events: Vec::new(),
            channel_tombstones: Vec::new(),
            global_deleted_message_ids: Vec::new(),
            cursor: cursor.clone(),
        };
        assert!(matches!(
            cache.apply_update_batch_if_state(1, 0, &wrong_cursor, &batch),
            Err(MessageCacheError::StaleUpdateCursor)
        ));

        let (_generation, revision, frontier, checkpoint) =
            cache.dialog_sync_state(1, "chat").expect("dialog state");
        cache
            .upsert_message(1, &cached("chat", summary(1, "concurrent", 1, Some("alice"))))
            .expect("concurrent cache write");
        let replacement_checkpoint = DialogCheckpoint {
            chat_id: "chat".to_string(),
            frontier_message_id: Some(2),
            oldest_message_id: Some(2),
            history_complete: false,
            observed_at_unix: 2,
        };
        assert!(matches!(
            cache.apply_dialog_batch_if_state(
                1,
                0,
                revision,
                frontier,
                checkpoint.as_ref(),
                None,
                &[cached("chat", summary(2, "late history", 2, Some("bob")))],
                &replacement_checkpoint,
            ),
            Err(MessageCacheError::StaleDialogCursor { .. })
        ));
        assert!(cache.exact_get(1, "chat", 2).expect("message 2").is_none());
    }

    #[test]
    fn same_generation_read_snapshot_cannot_overwrite_live_edit_or_deletion() {
        let (_temp, cache) = cache();
        bind(&cache, 1);
        cache
            .upsert_message(1, &cached("chat", summary(8, "before", 100, Some("alice"))))
            .expect("seed message");
        let (generation, stale_edit_revision, _, _) =
            cache.dialog_sync_state(1, "chat").expect("capture read snapshot");

        let mut edited = summary(8, "after", 100, Some("alice"));
        edited.edit_date = Some(150);
        cache
            .apply_update_batch(
                1,
                &CacheUpdateBatch {
                    dialogs: Vec::new(),
                    messages: vec![CachedMessageInput {
                        chat_id: "chat".to_string(),
                        message: edited,
                        observed_at_unix: 151,
                        source: MessageSource::LiveUpdate,
                    }],
                    incoming_events: Vec::new(),
                    channel_tombstones: Vec::new(),
                    global_deleted_message_ids: Vec::new(),
                    cursor: GlobalUpdateCursor {
                        pts: 2,
                        qts: 0,
                        date: 151,
                        seq: 2,
                        unread_count: Some(0),
                        phase: CacheSyncPhase::Current,
                        observed_at_unix: 151,
                        last_error_code: None,
                    },
                },
            )
            .expect("apply live edit");
        let stale_before = cached("chat", summary(8, "before", 100, Some("alice")));
        assert!(matches!(
            cache.upsert_messages_if_state(
                1,
                generation,
                "chat",
                stale_edit_revision,
                std::slice::from_ref(&stale_before),
            ),
            Err(MessageCacheError::StaleDialogCursor { .. })
        ));
        assert_eq!(
            cache
                .exact_get(1, "chat", 8)
                .expect("get edited")
                .expect("edited message")
                .message
                .text
                .as_deref(),
            Some("after")
        );

        let (_, stale_delete_revision, _, _) =
            cache.dialog_sync_state(1, "chat").expect("capture delete race snapshot");
        cache
            .apply_update_batch(
                1,
                &CacheUpdateBatch {
                    dialogs: Vec::new(),
                    messages: Vec::new(),
                    incoming_events: Vec::new(),
                    channel_tombstones: vec![MessageTombstone {
                        chat_id: "chat".to_string(),
                        message_id: 8,
                        deleted_at_unix: 160,
                        source: MessageSource::LiveUpdate,
                    }],
                    global_deleted_message_ids: Vec::new(),
                    cursor: GlobalUpdateCursor {
                        pts: 3,
                        qts: 0,
                        date: 160,
                        seq: 3,
                        unread_count: Some(0),
                        phase: CacheSyncPhase::Current,
                        observed_at_unix: 160,
                        last_error_code: None,
                    },
                },
            )
            .expect("apply live deletion");
        assert!(matches!(
            cache.upsert_messages_if_state(
                1,
                generation,
                "chat",
                stale_delete_revision,
                std::slice::from_ref(&stale_before),
            ),
            Err(MessageCacheError::StaleDialogCursor { .. })
        ));
        let current_revision = cache.chat_revision(1, "chat").expect("current revision");
        cache
            .upsert_messages_if_state(
                1,
                generation,
                "chat",
                current_revision,
                std::slice::from_ref(&stale_before),
            )
            .expect("post-delete stale provider row is ignored by tombstone");
        assert!(cache.exact_get(1, "chat", 8).expect("deleted get").is_none());
        assert_eq!(cache.chat_revision(1, "chat").expect("unchanged revision"), current_revision);
    }

    #[test]
    fn schema_has_only_typed_message_json_and_no_raw_provider_or_secret_columns() {
        let (_temp, cache) = cache();
        let connection = Connection::open(cache.path()).expect("raw open");
        let mut statement =
            connection.prepare("PRAGMA table_info(cache_messages)").expect("table info");
        let columns = statement
            .query_map([], |row| row.get::<_, String>(1))
            .expect("columns")
            .collect::<rusqlite::Result<Vec<_>>>()
            .expect("column names");
        assert_eq!(
            columns
                .iter()
                .filter(|column| column.ends_with("_json"))
                .map(String::as_str)
                .collect::<Vec<_>>(),
            vec!["message_json"]
        );
        for forbidden in
            ["raw_json", "session_path", "access_hash", "api_hash", "proxy", "bot_token", "invite"]
        {
            assert!(!columns.iter().any(|column| column == forbidden));
        }
    }

    #[test]
    fn should_run_throttled_retention_sweep_satisfies_invariants_across_256_cases() {
        // Deterministic LCG property sweep over (last_sweep, now, interval)
        // covering boundary, monotonicity, clock-skew, and non-positive intervals.
        let mut seed: u64 = 0x5EED_CAFE_BABE_1234;
        let mut next_u64 = || {
            seed = seed
                .wrapping_mul(6_364_136_223_846_793_005)
                .wrapping_add(1_442_695_040_888_963_407);
            seed
        };

        for _ in 0..256 {
            let now_unix = 1_700_000_000_i64 + (next_u64() % 100_000_000) as i64;
            let interval_secs = ((next_u64() % 7_200) as i64) + 1;

            // Property 1: First sweep (None) is always due.
            assert!(should_run_throttled_retention_sweep(None, now_unix, interval_secs));

            // Property 2: Non-positive interval always runs.
            let non_positive = -((next_u64() % 600) as i64);
            assert!(should_run_throttled_retention_sweep(Some(now_unix), now_unix, non_positive));

            // Property 3: Exact boundary at last + interval - 1 vs last + interval.
            let before_boundary = now_unix + interval_secs - 1;
            let at_boundary = now_unix + interval_secs;
            assert!(!should_run_throttled_retention_sweep(
                Some(now_unix),
                before_boundary,
                interval_secs,
            ));
            assert!(should_run_throttled_retention_sweep(
                Some(now_unix),
                at_boundary,
                interval_secs,
            ));

            // Property 4: Backward wall-clock skew always triggers a sweep.
            let skew = ((next_u64() % 3_600) as i64) + 1;
            assert!(should_run_throttled_retention_sweep(
                Some(now_unix),
                now_unix - skew,
                interval_secs,
            ));

            // Property 5: Monotonicity for t1 <= t2 >= last.
            let delta1 = (next_u64() % (interval_secs as u64 * 2)) as i64;
            let delta2 = delta1 + (next_u64() % (interval_secs as u64 + 1)) as i64;
            let due1 = should_run_throttled_retention_sweep(
                Some(now_unix),
                now_unix + delta1,
                interval_secs,
            );
            let due2 = should_run_throttled_retention_sweep(
                Some(now_unix),
                now_unix + delta2,
                interval_secs,
            );
            assert!(!due1 || due2, "monotonicity violated: due1={due1}, due2={due2}");
        }
    }

    #[test]
    fn bind_account_and_reads_do_not_block_on_external_sqlite_write_lock() {
        let (_temp, cache) = cache();
        let now_unix = Utc::now().timestamp();
        let metadata = AccountMetadata {
            account_user_id: 42,
            display_name: Some("Reader".to_string()),
            username: Some("reader".to_string()),
            observed_at_unix: now_unix,
        };
        let initial_gen = cache.bind_account(&metadata).expect("initial bind");

        // Hold an exclusive SQLite write lock from an external connection.
        let mut locker = Connection::open(cache.path()).expect("open locker");
        let tx = locker
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .expect("acquire external write lock");

        let started = std::time::Instant::now();
        let repeat_gen = cache
            .bind_account(&AccountMetadata { observed_at_unix: now_unix + 5, ..metadata.clone() })
            .expect("steady-state bind_account must stay read-only");
        assert_eq!(repeat_gen, initial_gen);
        let (sync_gen, _, _, _) =
            cache.dialog_sync_state(42, "chat").expect("dialog_sync_state must stay read-only");
        assert_eq!(sync_gen, initial_gen);
        assert!(
            started.elapsed() < std::time::Duration::from_secs(1),
            "read-only cache path stalled under external write lock: {:?}",
            started.elapsed()
        );

        drop(tx);
    }

    #[test]
    fn throttled_write_retention_skips_redundant_full_table_scan_while_filtering_expired_inputs() {
        let (_temp, base_cache) = cache();
        let cache = base_cache
            .with_max_age_days(1)
            .expect("1 day retention")
            .with_write_retention_interval_secs(3_600);
        bind(&cache, 1);

        let now_unix = Utc::now().timestamp();
        let expired_date = i32::try_from(now_unix - 3 * SECONDS_PER_DAY).expect("expired date");
        let recent_date = i32::try_from(now_unix - 60).expect("recent date");

        // First write runs the full-table sweep and arms the 1h throttle.
        cache
            .upsert_messages(
                1,
                &[cached("chat", summary(1, "recent-1", recent_date, Some("alice")))],
            )
            .expect("first upsert");

        // Seed an expired row directly in SQLite to detect whether a second write
        // performs a full-table scan inside the 1h throttle window.
        let raw_conn = Connection::open(cache.path()).expect("raw conn");
        let seeded_msg = summary(99, "raw-expired", expired_date, Some("alice"));
        let seeded_json = serde_json::to_string(&seeded_msg).expect("json");
        raw_conn
            .execute(
                "INSERT INTO cache_messages (
                     account_user_id, chat_id, message_id, message_json, sender_ref,
                     text, date_unix, edit_date, observed_at_unix, source
                 ) VALUES (1, 'chat', 99, ?1, 'alice', 'raw-expired', ?2, NULL, ?3, 'dialog_history')",
                params![seeded_json, i64::from(expired_date), now_unix],
            )
            .expect("insert raw expired");
        drop(raw_conn);

        // Second write within 1h: must still reject incoming expired row (id=2)
        // in O(batch), accept recent row (id=3), and skip full-table scan (id=99 untouched).
        let (generation, revision, _, _) = cache.dialog_sync_state(1, "chat").expect("sync state");
        cache
            .upsert_messages_passive_if_state(
                1,
                generation,
                "chat",
                revision,
                &[
                    cached("chat", summary(2, "incoming-expired", expired_date, Some("alice"))),
                    cached("chat", summary(3, "incoming-recent", recent_date, Some("alice"))),
                ],
            )
            .expect("passive upsert");

        assert!(cache.exact_get(1, "chat", 2).expect("get 2").is_none());
        assert!(cache.exact_get(1, "chat", 3).expect("get 3").is_some());
        assert!(
            cache.exact_get(1, "chat", 99).expect("get 99").is_some(),
            "passive write must not run full-table retention sweep"
        );
    }

    #[test]
    fn pooled_message_cache_hot_reads_significantly_outperform_per_call_open() {
        let (_temp, cache) = cache();
        bind(&cache, 1);
        let now_unix = i32::try_from(Utc::now().timestamp() - 30).expect("now_unix");
        cache
            .upsert_messages(
                1,
                &[cached("bench-chat", summary(777, "hot-cache-payload", now_unix, Some("alice")))],
            )
            .expect("seed message");

        // Baseline: fresh open_private_wal + uncached prepare on every read (100 iterations).
        let unpooled_start = std::time::Instant::now();
        for _ in 0..100 {
            let conn = crate::state_db::open_private_wal(cache.path(), SynchronousMode::Normal)
                .expect("unpooled open");
            let mut stmt = conn
                .prepare(
                    "SELECT text FROM cache_messages
                     WHERE account_user_id = ?1 AND chat_id = ?2 AND message_id = ?3",
                )
                .expect("unpooled prepare");
            let text: String = stmt
                .query_row(params![1i64, "bench-chat", 777i64], |row| row.get(0))
                .expect("unpooled query");
            assert_eq!(text, "hot-cache-payload");
        }
        let unpooled_elapsed = unpooled_start.elapsed();

        // Warm up the shared MessageCache reader pool + prepared statement cache.
        let warm = cache.exact_get(1, "bench-chat", 777).expect("warmup exact_get");
        assert_eq!(
            warm.as_ref().and_then(|m| m.message.text.as_deref()),
            Some("hot-cache-payload")
        );

        // Pooled: 100 consecutive MessageCache::exact_get calls reusing pooled reader + prepare_cached.
        let pooled_start = std::time::Instant::now();
        for _ in 0..100 {
            let msg = cache.exact_get(1, "bench-chat", 777).expect("pooled exact_get");
            assert_eq!(
                msg.as_ref().and_then(|m| m.message.text.as_deref()),
                Some("hot-cache-payload")
            );
        }
        let pooled_elapsed = pooled_start.elapsed();

        let speedup = unpooled_elapsed.as_secs_f64() / pooled_elapsed.as_secs_f64().max(1e-9);
        eprintln!(
            "message_cache 100-read bench: unpooled={:.2}ms pooled={:.2}ms speedup={:.1}x",
            unpooled_elapsed.as_secs_f64() * 1000.0,
            pooled_elapsed.as_secs_f64() * 1000.0,
            speedup
        );
        assert!(
            unpooled_elapsed > pooled_elapsed * 5,
            "expected >=5x speedup on 100 message_cache hot reads: unpooled={unpooled_elapsed:?}, pooled={pooled_elapsed:?}"
        );
    }

    #[test]
    fn schema_v6_creates_account_message_index_and_uses_it_for_global_deletes() {
        let (_temp, cache) = cache();
        let conn = cache.connection().expect("writer conn");
        let plan: Vec<String> = conn
            .prepare(&format!("EXPLAIN QUERY PLAN {DELETE_GLOBAL_MESSAGES_SQL}"))
            .expect("explain")
            .query_map(params![1_i64, 42_i32], |row| row.get::<_, String>(3))
            .expect("query plan")
            .map(|r| r.expect("row"))
            .collect();
        assert!(
            plan.iter().any(|line| line.contains("cache_messages_account_message")),
            "global delete query plan must use cache_messages_account_message, got: {plan:?}"
        );
    }

    #[test]
    fn corrupt_message_cache_is_detected_quarantined_and_rebuilt_without_touching_state_db() {
        let temp = tempfile::tempdir().expect("tempdir");
        let state_dir = temp.path().join("state");
        fs::create_dir_all(&state_dir).expect("create state dir");
        let sibling_state_db = state_dir.join("state.sqlite");
        fs::write(&sibling_state_db, b"precious-state-db-bytes")
            .expect("seed sibling state.sqlite");

        let cache_path = state_dir.join("message-cache.sqlite");
        let cache = MessageCache::open(&cache_path).expect("open initial cache");
        bind(&cache, 1);
        assert!(cache.check_integrity().expect("healthy quick_check"));

        // Simulate severe on-disk corruption of message-cache.sqlite.
        let pool = shared_pool(&cache_path, PoolProfile::PrivateWal(SynchronousMode::Normal));
        pool.invalidate_and_close();
        fs::write(&cache_path, b"not-a-valid-sqlite-database-header-corrupted-bytes")
            .expect("corrupt cache file");

        assert!(
            !cache.check_integrity().expect("corrupt quick_check returns Ok(false)"),
            "corrupt sqlite file must fail integrity check"
        );
        let degraded = cache.health_snapshot();
        assert!(degraded.degraded);
        assert!(!degraded.integrity_ok);
        assert_eq!(degraded.status, "degraded");

        let report = cache
            .ensure_healthy_or_rebuild()
            .expect("auto rebuild succeeds")
            .expect("rebuild report returned");
        assert_eq!(report.rebuild_count, 1);
        assert!(
            report.quarantined_path.as_ref().is_some_and(|p| p.exists()),
            "corrupt file must be quarantined rather than silently lost"
        );

        // Rebuilt cache is immediately writable and passes integrity check.
        assert!(cache.check_integrity().expect("rebuilt quick_check"));
        bind(&cache, 1);
        cache
            .upsert_message(1, &cached("chat-1", summary(10, "after rebuild", 200, Some("ivan"))))
            .expect("write after rebuild");
        let fetched = cache.exact_get(1, "chat-1", 10).expect("read after rebuild");
        assert_eq!(fetched.as_ref().and_then(|m| m.message.text.as_deref()), Some("after rebuild"));

        let healthy = cache.health_snapshot();
        assert!(healthy.integrity_ok);
        assert!(!healthy.degraded);
        assert_eq!(healthy.rebuild_count, 1);
        assert!(healthy.db_size_bytes > 0);

        // Sibling state.sqlite must be completely untouched.
        assert_eq!(
            fs::read(&sibling_state_db).expect("read sibling state.sqlite"),
            b"precious-state-db-bytes"
        );
    }

    #[test]
    fn transient_busy_error_marks_degraded_without_wiping_healthy_cache() {
        let (_temp, cache) = cache();
        bind(&cache, 1);
        cache
            .upsert_message(1, &cached("chat-1", summary(1, "keep me", 100, Some("alice"))))
            .expect("seed message");

        let busy = rusqlite::Error::SqliteFailure(
            rusqlite::ffi::Error {
                code: ErrorCode::DatabaseBusy,
                extended_code: rusqlite::ffi::SQLITE_BUSY,
            },
            Some("database is locked".to_string()),
        );
        assert!(!is_sqlite_corruption_error(&busy));

        let rebuilt = cache.record_write_failure(&MessageCacheError::Sqlite(busy));
        assert!(rebuilt.is_none(), "transient SQLITE_BUSY must never trigger cache rebuild");

        let snap = cache.health_snapshot();
        assert!(snap.degraded);
        assert!(snap.integrity_ok);
        assert_eq!(snap.consecutive_write_errors, 1);
        assert_eq!(snap.total_write_errors, 1);
        assert_eq!(snap.rebuild_count, 0);
        assert_eq!(snap.last_error_code.as_deref(), Some("CACHE_STORAGE_ERROR"));

        // Existing message is still intact.
        assert!(cache.exact_get(1, "chat-1", 1).expect("read").is_some());

        // Subsequent write success clears degraded status.
        cache.record_write_success();
        let recovered = cache.health_snapshot();
        assert!(!recovered.degraded);
        assert_eq!(recovered.consecutive_write_errors, 0);
        assert_eq!(recovered.total_write_errors, 1);
        assert_eq!(recovered.status, "healthy");
    }

    mod health_proptests {
        use super::*;
        use proptest::prelude::*;

        #[derive(Debug, Clone, Copy)]
        enum HealthOp {
            Success,
            TransientError,
        }

        proptest! {
            #![proptest_config(ProptestConfig::with_cases(24))]

            #[test]
            fn health_state_machine_invariants_hold_under_arbitrary_event_sequences(
                ops in proptest::collection::vec(
                    prop_oneof![Just(HealthOp::Success), Just(HealthOp::TransientError)],
                    1..40,
                )
            ) {
                let (_temp, cache) = cache();
                let mut expected_consecutive = 0_u64;
                let mut expected_total = 0_u64;

                for op in ops {
                    match op {
                        HealthOp::Success => {
                            cache.record_write_success();
                            expected_consecutive = 0;
                        },
                        HealthOp::TransientError => {
                            let c = cache.record_external_error("CACHE_STORAGE_ERROR", "database is locked");
                            expected_consecutive += 1;
                            expected_total += 1;
                            prop_assert_eq!(c, expected_consecutive);
                        },
                    }
                    let snap = cache.health_snapshot();
                    prop_assert_eq!(snap.consecutive_write_errors, expected_consecutive);
                    prop_assert_eq!(snap.total_write_errors, expected_total);
                    prop_assert!(snap.total_write_errors >= snap.consecutive_write_errors);
                    prop_assert_eq!(snap.degraded, expected_consecutive > 0);
                    prop_assert_eq!(snap.status == "degraded", snap.degraded);
                    prop_assert_eq!(snap.rebuild_count, 0);
                }
            }
        }
    }

    fn bind_with_generation(
        cache: &MessageCache,
        account_user_id: i64,
        observed_at_unix: i64,
    ) -> u64 {
        cache
            .bind_account(&AccountMetadata {
                account_user_id,
                display_name: Some(format!("Account {account_user_id}")),
                username: Some(format!("user{account_user_id}")),
                observed_at_unix,
            })
            .expect("bind account")
    }

    #[test]
    fn fresh_message_cache_enables_incremental_auto_vacuum_and_reclaims_after_prune() {
        let temp = tempfile::tempdir().expect("tempdir");
        let db_path = temp.path().join("message-cache.sqlite");
        let cache =
            MessageCache::open(&db_path).expect("open").with_max_age_days(30).expect("max age");
        let generation = bind_with_generation(&cache, 1001, 10_000_000);

        let conn = Connection::open(&db_path).expect("raw open");
        let av: i64 = conn.pragma_query_value(None, "auto_vacuum", |r| r.get(0)).expect("av");
        assert_eq!(av, AUTO_VACUUM_INCREMENTAL, "fresh DB must enable auto_vacuum=INCREMENTAL");
        drop(conn);

        let now_unix = 2_000_000_000_i64;
        let old_date = i32::try_from(now_unix - 60 * 86_400).expect("old date");
        let recent_date = i32::try_from(now_unix - 2 * 86_400).expect("recent date");

        let mut messages = Vec::new();
        let bulk = "x".repeat(4096);
        for id in 1..=120_i32 {
            messages.push(CachedMessageInput {
                chat_id: "chat-1".to_string(),
                message: summary(id, &format!("old-{id}-{bulk}"), old_date, Some("u:1")),
                observed_at_unix: now_unix - 60 * 86_400,
                source: MessageSource::DialogHistory,
            });
        }
        for id in 121..=130_i32 {
            messages.push(CachedMessageInput {
                chat_id: "chat-1".to_string(),
                message: summary(id, &format!("recent-{id}"), recent_date, Some("u:1")),
                observed_at_unix: now_unix,
                source: MessageSource::LiveUpdate,
            });
        }

        // Insert with max_age disabled first so old rows actually land on disk, then prune.
        let unpruned_cache = MessageCache::open(&db_path).expect("unpruned open");
        unpruned_cache.upsert_messages_if_generation(1001, generation, &messages).expect("upsert");

        let before_pages: i64 = {
            let c = Connection::open(&db_path).expect("raw");
            c.pragma_query_value(None, "page_count", |r| r.get(0)).expect("page_count")
        };

        let pruned = cache
            .prune_configured_messages_if_generation(1001, generation, now_unix)
            .expect("prune")
            .expect("retention result");
        assert_eq!(pruned.removed_messages, 120);

        let (after_pages, after_freelist): (i64, i64) = {
            let c = Connection::open(&db_path).expect("raw");
            (
                c.pragma_query_value(None, "page_count", |r| r.get(0)).expect("page_count"),
                c.pragma_query_value(None, "freelist_count", |r| r.get(0)).expect("freelist"),
            )
        };
        assert!(
            after_pages < before_pages,
            "incremental_vacuum after prune must shrink page_count ({before_pages} -> {after_pages})"
        );
        assert_eq!(
            after_freelist, 0,
            "all 120 pruned rows' freelist pages fit within 4096-page budget"
        );

        // All 10 recent messages must remain intact.
        let stats = cache.account_stats(1001).expect("stats").expect("some stats");
        assert_eq!(stats.message_count, 10);
    }

    #[test]
    fn vacuum_and_enable_incremental_upgrades_legacy_auto_vacuum_0_and_preserves_live_rows() {
        let temp = tempfile::tempdir().expect("tempdir");
        let db_path = temp.path().join("legacy-message-cache.sqlite");
        let cache = MessageCache::open(&db_path).expect("open");
        let generation = bind_with_generation(&cache, 2002, 10_000_000);

        // Force legacy `auto_vacuum = NONE (0)` and `page_size = 4096` via VACUUM,
        // mimicking pre-fix production DB.
        {
            let pool = shared_pool(&db_path, PoolProfile::PrivateWal(SynchronousMode::Normal));
            pool.invalidate_and_close();
            let raw = Connection::open(&db_path).expect("raw");
            raw.pragma_update(None, "journal_mode", "DELETE").expect("delete mode");
            raw.pragma_update(None, "page_size", 4096_i64).expect("ps 4096");
            raw.pragma_update(None, "auto_vacuum", "NONE").expect("av none");
            raw.execute_batch("VACUUM;").expect("legacy vacuum");
            raw.pragma_update(None, "journal_mode", "WAL").expect("wal mode");
            raw.execute_batch("PRAGMA wal_checkpoint(TRUNCATE);").expect("ckpt");
            let (av, ps, _, _) = read_sqlite_page_metrics(&raw).expect("metrics");
            assert_eq!(av, 0);
            assert_eq!(ps, 4096);
        }

        let now_unix = 2_000_000_000_i64;
        let bulk = "z".repeat(12_288);
        let mut msgs = Vec::new();
        for id in 1..=150_i32 {
            let date =
                i32::try_from(now_unix - if id <= 140 { 60 * 86_400 } else { 3600 }).unwrap();
            msgs.push(CachedMessageInput {
                chat_id: "chat-legacy".to_string(),
                message: summary(id, &format!("legacy-{id}-{bulk}"), date, Some("u:2")),
                observed_at_unix: now_unix,
                source: MessageSource::DialogHistory,
            });
        }
        cache.upsert_messages_if_generation(2002, generation, &msgs).expect("upsert");

        // Prune 140 old rows under auto_vacuum=0 -> leaves huge dead freelist!
        let retention_cache = cache.clone().with_max_age_days(30).expect("max age");
        let pruned = retention_cache
            .prune_configured_messages_if_generation(2002, generation, now_unix)
            .expect("prune")
            .expect("result");
        assert_eq!(pruned.removed_messages, 140);

        let dry = retention_cache.vacuum_and_enable_incremental(true).expect("dry run");
        assert_eq!(dry.mode, "full_vacuum_enable_incremental");
        assert_eq!(dry.auto_vacuum_before, 0);
        assert_eq!(dry.auto_vacuum_after, 0);
        assert!(
            dry.freelist_count_before > 50,
            "expected dead freelist on legacy auto_vacuum=0 DB"
        );
        assert_eq!(dry.bytes_reclaimed, 0);

        let live = retention_cache.vacuum_and_enable_incremental(false).expect("live vacuum");
        assert_eq!(live.mode, "full_vacuum_enable_incremental");
        assert_eq!(live.auto_vacuum_before, 0);
        assert_eq!(live.auto_vacuum_after, AUTO_VACUUM_INCREMENTAL);
        assert_eq!(live.freelist_count_after, 0);
        assert!(live.page_count_after < live.page_count_before);
        assert!(live.bytes_reclaimed > 0);
        assert!(retention_cache.check_integrity().expect("quick_check"));

        // Second invocation is an idempotent no-op.
        let second = retention_cache.vacuum_and_enable_incremental(false).expect("second");
        assert_eq!(second.mode, "noop_already_compact");
        assert_eq!(second.auto_vacuum_after, AUTO_VACUUM_INCREMENTAL);
        assert_eq!(second.freelist_count_after, 0);

        // Live 10 rows survived intact.
        let stats = retention_cache.account_stats(2002).expect("stats").expect("some");
        assert_eq!(stats.message_count, 10);
        assert!(!live.wal_checkpoint_busy);
    }

    #[test]
    fn vacuum_and_enable_incremental_rejects_corrupt_db_and_covers_incremental_mode_busy_and_0600_permissions()
     {
        // 1. Corrupt DB rejected fail-closed in both dry_run and live modes.
        {
            let temp = tempfile::tempdir().expect("tempdir");
            let corrupt_path = temp.path().join("corrupt-cache.sqlite");
            let garbage = b"definitely not a valid sqlite database header!!";
            fs::write(&corrupt_path, garbage).expect("write corrupt");
            let cache = MessageCache::new(corrupt_path.clone());
            assert!(cache.vacuum_and_enable_incremental(true).is_err());
            assert!(cache.vacuum_and_enable_incremental(false).is_err());
            assert_eq!(fs::read(&corrupt_path).expect("read back"), garbage);
        }

        // 2. Already-incremental DB with freelist: page-budget cap, incremental_vacuum mode,
        //    wal_checkpoint_busy telemetry, and 0o600 permissions on main + sidecars.
        {
            let temp = tempfile::tempdir().expect("tempdir");
            let db_path = temp.path().join("inc-cache.sqlite");
            let cache = MessageCache::open(&db_path).expect("open");
            let generation = bind_with_generation(&cache, 4004, 10_000_000);

            let now_unix = 2_000_000_000_i64;
            let bulk = "m".repeat(12_288);
            let mut msgs = Vec::new();
            for id in 1..=120_i32 {
                let date = i32::try_from(now_unix - 3600).unwrap();
                msgs.push(CachedMessageInput {
                    chat_id: "chat-inc".to_string(),
                    message: summary(id, &format!("inc-{id}-{bulk}"), date, None),
                    observed_at_unix: now_unix,
                    source: MessageSource::LiveUpdate,
                });
            }
            cache.upsert_messages_if_generation(4004, generation, &msgs).expect("upsert");

            // Delete 100 rows directly in SQL to leave >50 freelist pages on an INCREMENTAL DB.
            {
                let pool = shared_pool(&db_path, PoolProfile::PrivateWal(SynchronousMode::Normal));
                pool.invalidate_and_close();
                let raw = Connection::open(&db_path).expect("raw");
                raw.execute("DELETE FROM cache_messages WHERE message_id <= 100", [])
                    .expect("sql delete");
                raw.execute_batch("PRAGMA wal_checkpoint(TRUNCATE);").expect("ckpt");
            }

            // Budget 0 frees nothing.
            assert_eq!(cache.incremental_vacuum(0).expect("max_pages=0"), 0);
            let freelist_before_cap: u64 = {
                let raw = Connection::open(&db_path).expect("raw");
                read_sqlite_page_metrics(&raw).expect("metrics").3
            };
            assert!(
                freelist_before_cap > 40,
                "expected >40 freelist pages, got {freelist_before_cap}"
            );

            // Bounded budget (5 pages) frees <= 5 pages and leaves remaining freelist > 0.
            let freed_small = cache.incremental_vacuum(5).expect("max_pages=5");
            assert!(freed_small > 0 && freed_small <= 5, "freed_small={freed_small}");
            let freelist_after_cap: u64 = {
                let raw = Connection::open(&db_path).expect("raw");
                read_sqlite_page_metrics(&raw).expect("metrics").3
            };
            assert!(freelist_after_cap > 0 && freelist_after_cap < freelist_before_cap);

            // Dry-run reports `incremental_vacuum` mode without modifying freelist.
            let dry = cache.vacuum_and_enable_incremental(true).expect("dry");
            assert_eq!(dry.mode, "incremental_vacuum");
            assert_eq!(dry.auto_vacuum_before, AUTO_VACUUM_INCREMENTAL);
            assert_eq!(dry.freelist_count_before, freelist_after_cap);
            assert_eq!(dry.bytes_reclaimed, 0);

            #[cfg(unix)]
            {
                use std::os::unix::fs::PermissionsExt;
                for suffix in ["", "-wal", "-shm"] {
                    let mut p = db_path.as_os_str().to_os_string();
                    p.push(suffix);
                    let path = PathBuf::from(p);
                    if path.exists() {
                        let mode =
                            fs::symlink_metadata(&path).unwrap().permissions().mode() & 0o777;
                        assert_eq!(
                            mode,
                            0o600,
                            "dry_run left non-0o600 mode on {}",
                            path.display()
                        );
                    }
                }
            }

            // Hold an open reader snapshot so `wal_checkpoint(TRUNCATE)` reports busy=true.
            let reader_conn = Connection::open_with_flags(
                &db_path,
                rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY
                    | rusqlite::OpenFlags::SQLITE_OPEN_NO_MUTEX,
            )
            .expect("reader");
            reader_conn
                .execute_batch("BEGIN DEFERRED; SELECT COUNT(*) FROM cache_messages;")
                .expect("hold read tx");

            let busy_report =
                cache.vacuum_and_enable_incremental(false).expect("live incremental with reader");
            assert_eq!(busy_report.mode, "incremental_vacuum");
            assert_eq!(busy_report.freelist_count_after, 0);
            assert!(
                busy_report.wal_checkpoint_busy,
                "active reader snapshot must surface wal_checkpoint_busy=true"
            );

            drop(reader_conn);

            // Once reader is gone, follow-up checkpoint completes cleanly (busy=false) with 0o600 perms.
            let clean = cache.vacuum_and_enable_incremental(false).expect("clean followup");
            assert_eq!(clean.mode, "noop_already_compact");
            assert!(!clean.wal_checkpoint_busy);
            assert_eq!(clean.freelist_count_after, 0);

            #[cfg(unix)]
            {
                use std::os::unix::fs::PermissionsExt;
                for suffix in ["", "-wal", "-shm"] {
                    let mut p = db_path.as_os_str().to_os_string();
                    p.push(suffix);
                    let path = PathBuf::from(p);
                    if path.exists() {
                        let mode =
                            fs::symlink_metadata(&path).unwrap().permissions().mode() & 0o777;
                        assert_eq!(
                            mode,
                            0o600,
                            "live vacuum left non-0o600 mode on {}",
                            path.display()
                        );
                    }
                }
            }
        }
    }

    mod vacuum_proptests {
        use super::*;
        use proptest::prelude::*;

        proptest! {
            #![proptest_config(ProptestConfig::with_cases(16))]

            #[test]
            fn pbt_insert_prune_incremental_vacuum_preserves_live_rows_and_zeros_freelist(
                old_count in 10usize..50,
                live_count in 1usize..20,
            ) {
                let temp = tempfile::tempdir().expect("tempdir");
                let db_path = temp.path().join("pbt-cache.sqlite");
                let cache = MessageCache::open(&db_path).expect("open");
                let generation = bind_with_generation(&cache, 3003, 10_000_000);

                let now_unix = 2_000_000_000_i64;
                let payload = "p".repeat(2048);
                let mut rows = Vec::with_capacity(old_count + live_count);
                let mut expected_live: Vec<(i32, String)> = Vec::with_capacity(live_count);
                for i in 0..old_count {
                    let id = i32::try_from(i + 1).expect("id");
                    let date = i32::try_from(now_unix - 45 * 86_400).unwrap();
                    rows.push(CachedMessageInput {
                        chat_id: "chat-pbt".to_string(),
                        message: summary(id, &format!("old-{id}-{payload}"), date, None),
                        observed_at_unix: now_unix - 45 * 86_400,
                        source: MessageSource::DialogHistory,
                    });
                }
                for j in 0..live_count {
                    let id = i32::try_from(old_count + j + 1).expect("id");
                    let text = format!("live-{id}");
                    let date = i32::try_from(now_unix - 3600).unwrap();
                    expected_live.push((id, text.clone()));
                    rows.push(CachedMessageInput {
                        chat_id: "chat-pbt".to_string(),
                        message: summary(id, &text, date, None),
                        observed_at_unix: now_unix,
                        source: MessageSource::LiveUpdate,
                    });
                }

                cache.upsert_messages_if_generation(3003, generation, &rows).expect("upsert");

                let retention_cache = cache.clone().with_max_age_days(30).expect("max age");
                let pruned = retention_cache
                    .prune_configured_messages_if_generation(3003, generation, now_unix)
                    .expect("prune")
                    .expect("res");
                prop_assert_eq!(pruned.removed_messages, u64::try_from(old_count).unwrap());

                let conn = Connection::open(&db_path).expect("open raw");
                let (av, _ps, _pc, freelist) = read_sqlite_page_metrics(&conn).expect("metrics");
                prop_assert_eq!(av, AUTO_VACUUM_INCREMENTAL);
                prop_assert_eq!(freelist, 0);

                // Verify exact surviving row IDs and message texts, not just aggregate count.
                let mut stmt = conn
                    .prepare(
                        "SELECT message_id, text FROM cache_messages
                         WHERE account_user_id = 3003 AND chat_id = 'chat-pbt'
                         ORDER BY message_id ASC",
                    )
                    .expect("prepare");
                let actual_live: Vec<(i32, String)> = stmt
                    .query_map([], |row| Ok((row.get(0)?, row.get(1)?)))
                    .expect("query")
                    .collect::<rusqlite::Result<Vec<_>>>()
                    .expect("collect");
                prop_assert_eq!(actual_live, expected_live);

                let stats = retention_cache.account_stats(3003).expect("stats").expect("some");
                prop_assert_eq!(stats.message_count, u64::try_from(live_count).unwrap());
                prop_assert!(retention_cache.check_integrity().expect("integrity"));
            }

            #[test]
            fn pbt_should_full_vacuum_for_fragmentation_thresholds_and_monotonicity(
                file_bytes in 0u64..1_000_000_000u64,
                payload_bytes in 0u64..1_000_000_000u64,
                min_bytes in 0u64..200_000_000u64,
                max_ratio_tenths in 10u32..50u32,
            ) {
                let max_ratio = f64::from(max_ratio_tenths) / 10.0;
                let decision = should_full_vacuum_for_fragmentation(
                    file_bytes,
                    payload_bytes,
                    min_bytes,
                    max_ratio,
                );

                // 1. Files <= min_bytes never trigger full vacuum.
                if file_bytes <= min_bytes {
                    prop_assert!(!decision);
                }
                // 2. Files > min_bytes with zero payload always trigger full vacuum.
                if file_bytes > min_bytes && payload_bytes == 0 {
                    prop_assert!(decision);
                }
                // 3. Invalid ratios fail closed.
                prop_assert!(!should_full_vacuum_for_fragmentation(file_bytes, payload_bytes, min_bytes, 0.0));
                prop_assert!(!should_full_vacuum_for_fragmentation(file_bytes, payload_bytes, min_bytes, -2.2));
                prop_assert!(!should_full_vacuum_for_fragmentation(file_bytes, payload_bytes, min_bytes, f64::NAN));
                prop_assert!(!should_full_vacuum_for_fragmentation(file_bytes, payload_bytes, min_bytes, f64::INFINITY));

                // 4. Monotonicity: larger file_bytes cannot turn true -> false.
                if decision {
                    prop_assert!(should_full_vacuum_for_fragmentation(
                        file_bytes.saturating_add(4096),
                        payload_bytes,
                        min_bytes,
                        max_ratio,
                    ));
                }
                // 5. Monotonicity: larger payload_bytes cannot turn false -> true.
                if !decision {
                    prop_assert!(!should_full_vacuum_for_fragmentation(
                        file_bytes,
                        payload_bytes.saturating_add(4096),
                        min_bytes,
                        max_ratio,
                    ));
                }
                // 6. Monotonicity: stricter (higher) max_ratio cannot turn false -> true.
                if !decision {
                    prop_assert!(!should_full_vacuum_for_fragmentation(
                        file_bytes,
                        payload_bytes,
                        min_bytes,
                        max_ratio + 0.5,
                    ));
                }
            }
        }
    }

    #[test]
    fn vacuum_and_enable_incremental_compacts_fragmented_incremental_db_with_zero_freelist() {
        let temp = tempfile::tempdir().expect("tempdir");
        let db_path = temp.path().join("fragmented-message-cache.sqlite");
        let cache = MessageCache::open(&db_path).expect("open");
        let generation = bind_with_generation(&cache, 5005, 10_000_000);

        // Downgrade to legacy 4 KiB page_size with auto_vacuum=INCREMENTAL to reproduce the exact
        // production bloat physics: `cache_messages` is `WITHOUT ROWID` (maxLocal ~= 1001 B on
        // 4 KiB pages), so every ~1.2 KiB row spills ~200 B onto a dedicated 4 KiB overflow page
        // even with freelist == 0 (ratio > 2.2x). Upgrading to 32 KiB pages via full VACUUM
        // eliminates overflow spilling and brings the ratio well below 2.2x.
        {
            let pool = shared_pool(&db_path, PoolProfile::PrivateWal(SynchronousMode::Normal));
            pool.invalidate_and_close();
            let raw = Connection::open(&db_path).expect("raw");
            raw.pragma_update(None, "journal_mode", "DELETE").expect("delete mode");
            raw.pragma_update(None, "page_size", 4096_i64).expect("ps 4096");
            raw.pragma_update(None, "auto_vacuum", "INCREMENTAL").expect("av inc");
            raw.execute_batch("VACUUM;").expect("4k vacuum");
            raw.pragma_update(None, "journal_mode", "WAL").expect("wal mode");
            raw.execute_batch("PRAGMA wal_checkpoint(TRUNCATE);").expect("ckpt");
            let (av, ps, _, _) = read_sqlite_page_metrics(&raw).expect("metrics");
            assert_eq!(av, AUTO_VACUUM_INCREMENTAL);
            assert_eq!(ps, 4096);
        }

        let now_unix = 2_000_000_000_i64;
        let bulk = "f".repeat(950);
        let mut msgs = Vec::new();
        for id in 1..=2000_i32 {
            let date = i32::try_from(now_unix - 3600).unwrap();
            msgs.push(CachedMessageInput {
                chat_id: "chat-frag".to_string(),
                message: summary(id, &format!("msg-{id:04}-{bulk}"), date, Some("u:5")),
                observed_at_unix: now_unix,
                source: MessageSource::DialogHistory,
            });
        }
        cache.upsert_messages_if_generation(5005, generation, &msgs).expect("upsert");

        {
            let pool = shared_pool(&db_path, PoolProfile::PrivateWal(SynchronousMode::Normal));
            pool.invalidate_and_close();
            let raw = Connection::open(&db_path).expect("raw");
            run_incremental_vacuum_pragma(&raw, None).expect("inc vac");
            raw.execute_batch("PRAGMA wal_checkpoint(TRUNCATE);").expect("ckpt");
            let (av, ps, _pc, freelist) = read_sqlite_page_metrics(&raw).expect("metrics");
            assert_eq!(av, AUTO_VACUUM_INCREMENTAL);
            assert_eq!(ps, 4096);
            assert_eq!(
                freelist, 0,
                "freelist must be 0 to prove internal B-tree overflow bloat path"
            );
        }

        // With lowered test min_bytes (64 KiB) and production ratio (2.2x), dry-run detects bloat.
        let dry = cache
            .vacuum_and_enable_incremental_with_thresholds(
                true,
                64 * 1024,
                DEFAULT_VACUUM_FRAGMENTATION_RATIO,
            )
            .expect("dry fragmented");
        assert_eq!(dry.mode, "full_vacuum_fragmented");
        assert_eq!(dry.freelist_count_before, 0);
        assert!(dry.payload_bytes > 0);
        assert!(dry.fragmentation_ratio_x100 > 220);
        assert_eq!(dry.bytes_reclaimed, 0);

        // Live run compacts via full VACUUM + 32 KiB page_size upgrade + wal_checkpoint(TRUNCATE).
        let live = cache
            .vacuum_and_enable_incremental_with_thresholds(
                false,
                64 * 1024,
                DEFAULT_VACUUM_FRAGMENTATION_RATIO,
            )
            .expect("live fragmented");
        assert_eq!(live.mode, "full_vacuum_fragmented");
        assert_eq!(live.auto_vacuum_after, AUTO_VACUUM_INCREMENTAL);
        assert_eq!(live.page_size, DEFAULT_CACHE_PAGE_SIZE);
        assert_eq!(live.freelist_count_after, 0);
        assert!(live.bytes_after < live.bytes_before);
        assert!(live.bytes_reclaimed > 0);
        assert!(cache.check_integrity().expect("post-vacuum integrity"));

        // Second run is an idempotent no-op because ratio is now compact.
        let second = cache
            .vacuum_and_enable_incremental_with_thresholds(
                false,
                64 * 1024,
                DEFAULT_VACUUM_FRAGMENTATION_RATIO,
            )
            .expect("second fragmented");
        assert_eq!(
            second.mode, "noop_already_compact",
            "expected compact post-vacuum db, got mode={} ratio_x100={} bytes={} payload={}",
            second.mode, second.fragmentation_ratio_x100, second.bytes_before, second.payload_bytes
        );
        assert!(second.fragmentation_ratio_x100 <= 220);

        // All 2000 rows remain intact.
        let stats = cache.account_stats(5005).expect("stats").expect("some");
        assert_eq!(stats.message_count, 2000);
    }

    #[test]
    fn fts5_cyrillic_case_insensitive_search_and_sync_triggers() {
        let dir = tempfile::tempdir().expect("tempdir");
        let cache = MessageCache::open(dir.path().join("fts.sqlite")).expect("open");
        let generation = bind_with_generation(&cache, 77, 1_800_000_000);
        let now_unix: i64 = 1_800_000_000;
        let now_i32: i32 = 1_800_000_000;
        let msgs = vec![
            CachedMessageInput {
                chat_id: "chat-ru".to_string(),
                message: summary(1, "Подписали Договор поставки на май", now_i32 - 30, Some("u:1")),
                observed_at_unix: now_unix,
                source: MessageSource::DialogHistory,
            },
            CachedMessageInput {
                chat_id: "chat-ru".to_string(),
                message: summary(2, "Оплата счёта за сервер", now_i32 - 20, Some("u:2")),
                observed_at_unix: now_unix,
                source: MessageSource::DialogHistory,
            },
            CachedMessageInput {
                chat_id: "chat-ru".to_string(),
                message: summary(3, "Договорённость по рекламе закрыта", now_i32 - 10, Some("u:3")),
                observed_at_unix: now_unix,
                source: MessageSource::DialogHistory,
            },
        ];
        cache.upsert_messages_if_generation(77, generation, &msgs).expect("upsert");

        let page = cache
            .fts_search(
                77,
                &FtsSearchRequest {
                    query: "договор".to_string(),
                    window: MessageWindow::default(),
                    max_results: 20,
                },
            )
            .expect("fts search");
        let ids: Vec<i32> = page.messages.iter().map(|m| m.message.message_id).collect();
        assert_eq!(ids, vec![3, 1]);
        assert!(!page.has_more);

        // Update message 1 to remove the keyword and verify trigger updates FTS5.
        let updated = vec![CachedMessageInput {
            chat_id: "chat-ru".to_string(),
            message: summary(1, "Просто приветствие без контракта", now_i32 - 30, Some("u:1")),
            observed_at_unix: now_unix + 5,
            source: MessageSource::LiveUpdate,
        }];
        cache.upsert_messages_if_generation(77, generation, &updated).expect("update");
        let after_update = cache
            .fts_search(
                77,
                &FtsSearchRequest {
                    query: "договор".to_string(),
                    window: MessageWindow::default(),
                    max_results: 20,
                },
            )
            .expect("fts after update");
        let ids_after: Vec<i32> = after_update.messages.iter().map(|m| m.message.message_id).collect();
        assert_eq!(ids_after, vec![3]);
    }

    #[test]
    fn fts5_migration_from_v6_backfills_existing_cyrillic_messages() {
        let dir = tempfile::tempdir().expect("tempdir");
        let db_path = dir.path().join("migrate-v6.sqlite");
        {
            let conn = Connection::open(&db_path).expect("raw open");
            conn.execute_batch(SCHEMA_V1).expect("v1");
            conn.execute_batch(SCHEMA_V2).expect("v2");
            conn.execute_batch(SCHEMA_V3).expect("v3");
            conn.execute_batch(SCHEMA_V4).expect("v4");
            conn.execute_batch(SCHEMA_V5).expect("v5");
            conn.execute_batch(SCHEMA_V6).expect("v6");
            conn.execute(
                "INSERT INTO cache_meta (singleton, database_kind, schema_version) VALUES (1, ?1, 6)",
                params![MESSAGE_CACHE_KIND],
            )
            .expect("meta");
            conn.pragma_update(None, "application_id", MESSAGE_CACHE_APPLICATION_ID).expect("app_id");
            conn.pragma_update(None, "user_version", 6).expect("v6");
            conn.execute(
                "INSERT INTO cache_accounts (account_user_id, observed_at_unix, generation)
                 VALUES (88, 100, 1)",
                [],
            )
            .expect("acct");
            let msg = summary(10, "Старый Протокол встречи в Москве", 1_700_000_010, Some("u:8"));
            let json = serde_json::to_string(&msg).expect("json");
            conn.execute(
                "INSERT INTO cache_messages (
                     account_user_id, chat_id, message_id, message_json, sender_ref,
                     text, date_unix, edit_date, observed_at_unix, source
                 ) VALUES (88, 'chat-old', 10, ?1, 'u:8', 'Старый Протокол встречи в Москве',
                           1700000010, NULL, 1700000010, 'dialog_history')",
                params![json],
            )
            .expect("seed v6 msg");
        }
        let cache = MessageCache::open(&db_path).expect("migrate v6 -> v7");
        let page = cache
            .fts_search(
                88,
                &FtsSearchRequest {
                    query: "протокол москв".to_string(),
                    window: MessageWindow::default(),
                    max_results: 10,
                },
            )
            .expect("fts search after v6 migration");
        assert_eq!(page.messages.len(), 1);
        assert_eq!(page.messages[0].message.message_id, 10);
    }

    #[test]
    fn prop_build_fts5_query_never_causes_sqlite_syntax_error() {
        let dir = tempfile::tempdir().expect("tempdir");
        let cache = MessageCache::open(dir.path().join("pbt-fts.sqlite")).expect("open");
        let _ = bind_with_generation(&cache, 1, 1_800_000_000);
        let mut runner = proptest::test_runner::TestRunner::default();
        runner
            .run(&".{0,128}", |raw| {
                let res = cache.fts_search(
                    1,
                    &FtsSearchRequest {
                        query: raw,
                        window: MessageWindow::default(),
                        max_results: 5,
                    },
                );
                proptest::prop_assert!(res.is_ok(), "fts_search failed: {:?}", res.err());
                Ok(())
            })
            .expect("proptest fts5 query");
    }

    #[test]
    fn schema_v7_to_v8_migration_drops_fts_content_dedups_message_json_and_preserves_fts5_search() {
        let dir = tempfile::tempdir().expect("tempdir");
        let db_path = dir.path().join("v7-upgrade.sqlite");
        {
            let conn = Connection::open(&db_path).expect("open raw");
            conn.execute_batch(SCHEMA_V1).expect("v1");
            conn.execute_batch(SCHEMA_V2).expect("v2");
            conn.execute_batch(SCHEMA_V3).expect("v3");
            conn.execute_batch(SCHEMA_V4).expect("v4");
            conn.execute_batch(SCHEMA_V5).expect("v5");
            conn.execute_batch(SCHEMA_V6).expect("v6");
            conn.execute_batch(SCHEMA_V7).expect("v7");
            conn.execute(
                "INSERT INTO cache_meta (singleton, database_kind, schema_version) VALUES (1, ?1, 7)",
                params![MESSAGE_CACHE_KIND],
            )
            .expect("meta");
            conn.pragma_update(None, "application_id", MESSAGE_CACHE_APPLICATION_ID).expect("aid");
            conn.pragma_update(None, "user_version", 7_i64).expect("uv");
            conn.execute(
                "INSERT INTO cache_accounts (account_user_id, observed_at_unix, generation)
                 VALUES (99, 1700000000, 1)",
                [],
            )
            .expect("acc");
            let msg = summary(10, "Смета по фундаменту обновлена", 1700000010, Some("u:9"));
            let json = serde_json::to_string(&msg).expect("json");
            assert!(json.contains("Смета по фундаменту"));
            conn.execute(
                "INSERT INTO cache_messages (
                     account_user_id, chat_id, message_id, message_json, sender_ref,
                     text, date_unix, edit_date, observed_at_unix, source
                 ) VALUES (99, '-100555', 10, ?1, 'u:9', 'Смета по фундаменту обновлена',
                           1700000010, NULL, 1700000010, 'dialog_history')",
                params![json],
            )
            .expect("seed v7 msg");
            let has_v7_content: i64 = conn
                .query_row(
                    "SELECT COUNT(*) FROM sqlite_schema WHERE type='table' AND name='cache_messages_fts_content'",
                    [],
                    |row| row.get(0),
                )
                .expect("check v7 content");
            assert_eq!(has_v7_content, 1);
        }

        let cache = MessageCache::open(&db_path).expect("migrate v7 -> v8");
        {
            let conn = Connection::open(&db_path).expect("inspect v8");
            let uv: i64 = conn.pragma_query_value(None, "user_version", |r| r.get(0)).expect("uv");
            assert_eq!(uv, 8);
            let has_content: i64 = conn
                .query_row(
                    "SELECT COUNT(*) FROM sqlite_schema WHERE type='table' AND name='cache_messages_fts_content'",
                    [],
                    |row| row.get(0),
                )
                .expect("check v8 content");
            assert_eq!(has_content, 0, "contentless FTS5 must not create _content shadow table");
            let json_text: Option<String> = conn
                .query_row(
                    "SELECT json_extract(message_json, '$.text') FROM cache_messages WHERE message_id = 10",
                    [],
                    |row| row.get(0),
                )
                .expect("check deduped json");
            assert!(json_text.is_none(), "v8 migration must strip duplicate text from message_json");
        }

        // Read path hydrates `message.text` from `cache_messages.text` seamlessly.
        let page = cache
            .fts_search(
                99,
                &FtsSearchRequest {
                    query: "фундамент".to_string(),
                    window: MessageWindow::default(),
                    max_results: 10,
                },
            )
            .expect("fts search after v8 migration");
        assert_eq!(page.messages.len(), 1);
        assert_eq!(page.messages[0].message.text.as_deref(), Some("Смета по фундаменту обновлена"));

        // Contentless FTS5 UPDATE trigger removes old token and indexes new token.
        cache
            .upsert_messages_if_generation(
                99,
                1,
                &[CachedMessageInput {
                    chat_id: "-100555".to_string(),
                    message: summary(10, "Смета по кровле согласована", 1700000010, Some("u:9")),
                    observed_at_unix: 1700000020,
                    source: MessageSource::LiveUpdate,
                }],
            )
            .expect("update text");
        let old_hits = cache
            .fts_search(
                99,
                &FtsSearchRequest {
                    query: "фундамент".to_string(),
                    window: MessageWindow::default(),
                    max_results: 10,
                },
            )
            .expect("old token search");
        assert!(old_hits.messages.is_empty(), "old token must be deleted from contentless FTS5");
        let new_hits = cache
            .fts_search(
                99,
                &FtsSearchRequest {
                    query: "кровл".to_string(),
                    window: MessageWindow::default(),
                    max_results: 10,
                },
            )
            .expect("new token search");
        assert_eq!(new_hits.messages.len(), 1);
        assert_eq!(
            new_hits.messages[0].message.text.as_deref(),
            Some("Смета по кровле согласована")
        );

        // New writes also store `$.text = null` in `message_json`.
        {
            let conn = Connection::open(&db_path).expect("inspect compact write");
            let json_text: Option<String> = conn
                .query_row(
                    "SELECT json_extract(message_json, '$.text') FROM cache_messages WHERE message_id = 10",
                    [],
                    |row| row.get(0),
                )
                .expect("check compact write json");
            assert!(json_text.is_none());
        }

        // Contentless FTS5 DELETE trigger cleanly removes deleted rows.
        cache.clear_account(99, 1700000030).expect("clear account");
        let after_clear = cache
            .fts_search(
                99,
                &FtsSearchRequest {
                    query: "кровл".to_string(),
                    window: MessageWindow::default(),
                    max_results: 10,
                },
            )
            .expect("search after clear");
        assert!(after_clear.messages.is_empty());
    }

    #[test]
    fn per_chat_cap_trims_channels_and_supergroups_while_preserving_personal_dms() {
        let dir = tempfile::tempdir().expect("tempdir");
        let cache = MessageCache::open(dir.path().join("cap.sqlite")).expect("open");
        let generation = bind_with_generation(&cache, 42, 1_800_000_000);
        let now_unix = 1_800_000_000_i64;

        for dialog in [
            DialogMetadata {
                chat_id: "-100111".to_string(),
                chat_ref: Some("chat:-100111".to_string()),
                chat_kind: Some("supergroup".to_string()),
                title: Some("SG".to_string()),
                username: None,
                observed_at_unix: now_unix,
            },
            DialogMetadata {
                chat_id: "-100222".to_string(),
                chat_ref: Some("chat:-100222".to_string()),
                chat_kind: Some("channel".to_string()),
                title: Some("CH".to_string()),
                username: None,
                observed_at_unix: now_unix,
            },
            DialogMetadata {
                chat_id: "123456".to_string(),
                chat_ref: Some("user:123456".to_string()),
                chat_kind: Some("user".to_string()),
                title: Some("Personal DM".to_string()),
                username: None,
                observed_at_unix: now_unix,
            },
        ] {
            cache.upsert_dialog(42, &dialog).expect("dialog");
        }

        let mut batch = Vec::new();
        for (chat_id, count) in [
            ("-100111", 10_i32),
            ("-100222", 8_i32),
            ("-100333", 7_i32), // NULL chat_kind with -100 prefix -> capped
            ("123456", 12_i32), // Personal DM -> preserved uncapped
            ("7890", 6_i32),    // NULL chat_kind with positive ID -> preserved uncapped
        ] {
            for id in 1..=count {
                batch.push(CachedMessageInput {
                    chat_id: chat_id.to_string(),
                    message: summary(
                        id,
                        &format!("chat_{chat_id}_msg_{id:04}"),
                        1_799_000_000 + id * 10,
                        Some("u:1"),
                    ),
                    observed_at_unix: now_unix,
                    source: MessageSource::DialogHistory,
                });
            }
        }
        cache.upsert_messages_passive_if_state(42, generation, "-100111", 0, &[]).expect("noop");
        cache.upsert_messages_if_generation(42, generation, &batch).expect("upsert");

        let cache = cache.with_max_per_chat(4).expect("max_per_chat");
        let pruned = cache
            .prune_configured_messages_if_generation(42, generation, now_unix + 3600)
            .expect("prune")
            .expect("some");
        assert_eq!(pruned.removed_messages, (10 - 4) + (8 - 4) + (7 - 4));
        assert_eq!(pruned.affected_chats, vec!["-100111", "-100222", "-100333"]);

        let sg = cache.chat_stats(42, "-100111").expect("sg").expect("some");
        assert_eq!(sg.message_count, 4);
        assert_eq!(sg.min_message_id, Some(7));
        assert_eq!(sg.max_message_id, Some(10));

        let ch = cache.chat_stats(42, "-100222").expect("ch").expect("some");
        assert_eq!(ch.message_count, 4);
        assert_eq!(ch.min_message_id, Some(5));

        let unknown_neg = cache.chat_stats(42, "-100333").expect("unk").expect("some");
        assert_eq!(unknown_neg.message_count, 4);

        let dm = cache.chat_stats(42, "123456").expect("dm").expect("some");
        assert_eq!(dm.message_count, 12, "personal DM user chats must never be capped");

        let pos_unknown = cache.chat_stats(42, "7890").expect("pos").expect("some");
        assert_eq!(pos_unknown.message_count, 6, "positive-ID chats must never be capped");

        // Evicted supergroup message is gone from FTS5, while newest + DM remain searchable.
        let evicted = cache
            .fts_search(
                42,
                &FtsSearchRequest {
                    query: "chat_-100111_msg_0001".to_string(),
                    window: MessageWindow::default(),
                    max_results: 10,
                },
            )
            .expect("fts evicted");
        assert!(evicted.messages.is_empty());
        let kept_dm = cache
            .fts_search(
                42,
                &FtsSearchRequest {
                    query: "chat_123456_msg_0001".to_string(),
                    window: MessageWindow::default(),
                    max_results: 10,
                },
            )
            .expect("fts dm");
        assert_eq!(kept_dm.messages.len(), 1);
    }

    #[test]
    fn prop_is_channel_or_supergroup_chat_never_caps_personal_users() {
        let mut runner = proptest::test_runner::TestRunner::default();
        runner
            .run(&("[-0-9a-zA-Z_]{1,24}", 0usize..8usize), |(chat_id, kind_idx)| {
                let kind = match kind_idx {
                    0 => Some("user"),
                    1 => Some("group"),
                    2 => Some("chat"),
                    3 => Some("channel"),
                    4 => Some("supergroup"),
                    5 => Some("gigagroup"),
                    6 => Some("other"),
                    _ => None,
                };
                let capped = is_channel_or_supergroup_chat(&chat_id, kind);
                match kind {
                    Some("user" | "group" | "chat") => proptest::prop_assert!(!capped),
                    Some("channel" | "supergroup" | "gigagroup") => proptest::prop_assert!(capped),
                    _ => proptest::prop_assert_eq!(capped, chat_id.starts_with("-100")),
                }
                Ok(())
            })
            .expect("proptest is_channel_or_supergroup_chat");
    }
}
