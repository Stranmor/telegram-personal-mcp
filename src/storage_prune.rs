//! Bounded retention for downloaded attachments and orphan `broker-*` directories.
//!
//! Safety invariants (fail-closed):
//! - Never follow symlinks when walking or deleting.
//! - Never delete the canonical `broker` directory (only `broker-*` siblings).
//! - Never delete a `broker-*` directory whose `daemon.lock` is exclusively held
//!   by a live process, whose Unix socket accepts connections, or whose contents
//!   are newer than `max_broker_age_days`.
//! - Never delete active `.part` files newer than 1 hour, `delete-recovery-*`
//!   captures, `approved-uploads` snapshots, or explicitly protected paths.

use std::collections::{HashMap, HashSet};
use std::fs::{self, OpenOptions};
use std::io;
use std::path::{Path, PathBuf};
use std::time::{SystemTime, UNIX_EPOCH};

use anyhow::{Context, Result, bail};
use fs2::FileExt;
use rusqlite::{Connection, OpenFlags, TransactionBehavior};
use serde::Serialize;
use uuid::Uuid;

/// Default maximum total size of the attachment cache (256 MiB).
pub const DEFAULT_ATTACHMENT_CACHE_MAX_BYTES: u64 = 256 * 1024 * 1024;
/// Default maximum age of cached attachments in days.
pub const DEFAULT_ATTACHMENT_CACHE_MAX_AGE_DAYS: u64 = 14;
/// Default maximum age of orphan `broker-*` directories in days.
pub const DEFAULT_BROKER_DIR_MAX_AGE_DAYS: u64 = 7;
/// Default maximum age of orphan `state.outbox/<uuid>` snapshot directories in hours.
pub const DEFAULT_OUTBOX_MAX_AGE_HOURS: u64 = 72;
/// Default maximum age in days for `applied` `delete_messages` restore snapshots in `state.outbox`.
pub const DEFAULT_RESTORE_SNAPSHOT_MAX_AGE_DAYS: u64 = 14;
/// Default maximum total retained size of `state.outbox` in bytes (128 MiB; LRU-evicts oldest `applied` restore snapshots).
pub const DEFAULT_OUTBOX_MAX_BYTES: u64 = 128 * 1024 * 1024;
/// Default maximum age in days for stale `archive/*.sqlite` backups (+ `-wal`/`-shm` sidecars).
pub const DEFAULT_ARCHIVE_SQLITE_MAX_AGE_DAYS: u64 = 7;
/// Default maximum age in days for stale `build/*` directories and files.
pub const DEFAULT_BUILD_DIR_MAX_AGE_DAYS: u64 = 7;
/// Default minimum interval between periodic background storage sweeps (15 min).
pub const DEFAULT_STORAGE_PRUNE_INTERVAL_SECS: i64 = 15 * 60;
/// Grace window for in-flight `.part` temporary downloads (1 hour).
pub const IN_FLIGHT_PART_GRACE_SECS: i64 = 3600;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
pub struct StoragePrunePolicy {
    /// Maximum total bytes retained in `attachment_cache_dir` (0 disables byte cap).
    pub max_attachment_bytes: u64,
    /// Maximum age in days for cached attachments (0 disables age cap).
    pub max_attachment_age_days: u64,
    /// Maximum age in days for orphan `broker-*` directories (0 disables broker pruning).
    pub max_broker_age_days: u64,
    /// Maximum age in hours for orphan `state.outbox/<uuid>` dirs without active ledger rows (0 disables).
    pub max_outbox_age_hours: u64,
    /// Maximum age in days for `applied` `delete_messages` restore snapshots in `state.outbox` (0 disables TTL).
    pub max_restore_snapshot_age_days: u64,
    /// Maximum total bytes retained in `state.outbox` via LRU eviction of oldest `applied` restore snapshots (0 disables byte cap).
    pub max_outbox_bytes: u64,
    /// Maximum age in days for stale `archive/*.sqlite` files and their `-wal`/`-shm` sidecars (0 disables).
    pub max_archive_sqlite_age_days: u64,
    /// Maximum age in days for stale `build/*` directories and files (0 disables).
    pub max_build_age_days: u64,
}

impl Default for StoragePrunePolicy {
    fn default() -> Self {
        Self {
            max_attachment_bytes: DEFAULT_ATTACHMENT_CACHE_MAX_BYTES,
            max_attachment_age_days: DEFAULT_ATTACHMENT_CACHE_MAX_AGE_DAYS,
            max_broker_age_days: DEFAULT_BROKER_DIR_MAX_AGE_DAYS,
            max_outbox_age_hours: DEFAULT_OUTBOX_MAX_AGE_HOURS,
            max_restore_snapshot_age_days: DEFAULT_RESTORE_SNAPSHOT_MAX_AGE_DAYS,
            max_outbox_bytes: DEFAULT_OUTBOX_MAX_BYTES,
            max_archive_sqlite_age_days: DEFAULT_ARCHIVE_SQLITE_MAX_AGE_DAYS,
            max_build_age_days: DEFAULT_BUILD_DIR_MAX_AGE_DAYS,
        }
    }
}

impl StoragePrunePolicy {
    pub fn from_env() -> Self {
        let defaults = Self::default();
        let parse_u64 = |key: &str, fallback: u64| -> u64 {
            std::env::var(key)
                .ok()
                .and_then(|raw| raw.trim().parse::<u64>().ok())
                .unwrap_or(fallback)
        };
        Self {
            max_attachment_bytes: parse_u64(
                "TELEGRAM_MCP_ATTACHMENT_CACHE_MAX_BYTES",
                defaults.max_attachment_bytes,
            ),
            max_attachment_age_days: parse_u64(
                "TELEGRAM_MCP_ATTACHMENT_CACHE_MAX_AGE_DAYS",
                defaults.max_attachment_age_days,
            ),
            max_broker_age_days: parse_u64(
                "TELEGRAM_MCP_BROKER_DIR_MAX_AGE_DAYS",
                defaults.max_broker_age_days,
            ),
            max_outbox_age_hours: parse_u64(
                "TELEGRAM_MCP_OUTBOX_MAX_AGE_HOURS",
                defaults.max_outbox_age_hours,
            ),
            max_restore_snapshot_age_days: parse_u64(
                "TELEGRAM_MCP_RESTORE_SNAPSHOT_MAX_AGE_DAYS",
                defaults.max_restore_snapshot_age_days,
            ),
            max_outbox_bytes: parse_u64("TELEGRAM_MCP_OUTBOX_MAX_BYTES", defaults.max_outbox_bytes),
            max_archive_sqlite_age_days: parse_u64(
                "TELEGRAM_MCP_ARCHIVE_SQLITE_MAX_AGE_DAYS",
                defaults.max_archive_sqlite_age_days,
            ),
            max_build_age_days: parse_u64(
                "TELEGRAM_MCP_BUILD_DIR_MAX_AGE_DAYS",
                defaults.max_build_age_days,
            ),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AttachmentEntry {
    pub path: PathBuf,
    pub size_bytes: u64,
    pub mtime_unix: i64,
    pub protected: bool,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AttachmentEvictionPlan {
    pub to_remove: Vec<AttachmentEntry>,
    pub total_bytes_before: u64,
    pub bytes_to_reclaim: u64,
    pub bytes_remaining: u64,
    pub expired_count: usize,
    pub over_budget_count: usize,
}

/// Pure eviction planner: removes expired unprotected entries first, then oldest-mtime
/// unprotected entries until total remaining bytes <= `max_bytes`.
pub fn plan_attachment_evictions(
    entries: &[AttachmentEntry],
    max_bytes: u64,
    cutoff_unix: Option<i64>,
) -> AttachmentEvictionPlan {
    let total_bytes_before: u64 =
        entries.iter().map(|e| e.size_bytes).fold(0u64, u64::saturating_add);
    let mut to_remove: Vec<AttachmentEntry> = Vec::new();
    let mut candidates: Vec<AttachmentEntry> = Vec::new();
    let mut protected_bytes: u64 = 0;
    let mut expired_count: usize = 0;

    for entry in entries {
        if entry.protected {
            protected_bytes = protected_bytes.saturating_add(entry.size_bytes);
            continue;
        }
        if let Some(cutoff) = cutoff_unix
            && entry.mtime_unix < cutoff
        {
            expired_count += 1;
            to_remove.push(entry.clone());
            continue;
        }
        candidates.push(entry.clone());
    }

    // Deterministic oldest-first ordering (mtime ASC, path ASC).
    candidates.sort_by(|a, b| a.mtime_unix.cmp(&b.mtime_unix).then_with(|| a.path.cmp(&b.path)));

    let mut remaining_bytes: u64 =
        candidates.iter().map(|e| e.size_bytes).fold(protected_bytes, u64::saturating_add);
    let mut over_budget_count: usize = 0;

    if max_bytes > 0 && remaining_bytes > max_bytes {
        for entry in candidates {
            if remaining_bytes <= max_bytes {
                break;
            }
            remaining_bytes = remaining_bytes.saturating_sub(entry.size_bytes);
            over_budget_count += 1;
            to_remove.push(entry);
        }
    }

    let bytes_to_reclaim: u64 =
        to_remove.iter().map(|e| e.size_bytes).fold(0u64, u64::saturating_add);
    let bytes_remaining = total_bytes_before.saturating_sub(bytes_to_reclaim);

    AttachmentEvictionPlan {
        to_remove,
        total_bytes_before,
        bytes_to_reclaim,
        bytes_remaining,
        expired_count,
        over_budget_count,
    }
}

#[derive(Debug, Clone, Default, Serialize)]
pub struct AttachmentPruneReport {
    pub scanned_files: usize,
    pub protected_files: usize,
    pub total_bytes_before: u64,
    pub files_removed: usize,
    pub expired_removed: usize,
    pub over_budget_removed: usize,
    pub bytes_reclaimed: u64,
    pub bytes_remaining: u64,
    pub empty_dirs_removed: usize,
}

#[derive(Debug, Clone, Default, Serialize)]
pub struct BrokerDirPruneReport {
    pub scanned_dirs: usize,
    pub removed_dirs: usize,
    pub bytes_reclaimed: u64,
    pub skipped_recent: usize,
    pub skipped_active_lock: usize,
    pub skipped_active_socket: usize,
    pub removed_names: Vec<String>,
}

#[derive(Debug, Clone, Default, Serialize)]
pub struct OutboxPruneReport {
    pub outbox_dir: String,
    pub scanned_entries: usize,
    pub removed_dirs: usize,
    pub expired_restore_dirs: usize,
    pub over_budget_restore_dirs: usize,
    pub failed_dirs: usize,
    pub bytes_reclaimed: u64,
    pub bytes_remaining: u64,
    pub skipped_non_uuid: usize,
    pub skipped_recent: usize,
    pub skipped_active: usize,
    pub skipped_restore_fresh: usize,
    pub active_artifact_ids_count: usize,
    pub applied_restore_ids_count: usize,
    pub removed_names: Vec<String>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OutboxDirCandidate {
    pub name: String,
    pub path: PathBuf,
    pub size_bytes: u64,
    pub newest_mtime_unix: i64,
    pub is_canonical_uuid: bool,
    pub is_symlink: bool,
    pub is_dir: bool,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OutboxEvictionPlan {
    pub to_remove: Vec<OutboxDirCandidate>,
    pub skipped_non_uuid: usize,
    pub skipped_recent: usize,
    pub skipped_active: usize,
    pub skipped_restore_fresh: usize,
    pub expired_restore_count: usize,
    pub over_budget_restore_count: usize,
    pub bytes_to_reclaim: u64,
    pub bytes_remaining: u64,
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct OutboxLedgerSnapshot {
    /// Strictly protected artifact IDs referenced by non-applied mutations or active approvals.
    /// Never evicted regardless of age or outbox byte budget.
    pub active_ids: HashSet<String>,
    /// Artifact IDs belonging to `applied` `delete_messages` rows or `"restore"` subtrees,
    /// mapped to the latest `created_at` unix timestamp (when present in the schema).
    pub applied_restore_ids: HashMap<String, Option<i64>>,
}

/// Returns `true` iff `name` is a canonical hyphenated lowercase UUID string.
#[must_use]
pub fn is_canonical_uuid_str(name: &str) -> bool {
    Uuid::parse_str(name).ok().is_some_and(|parsed| parsed.to_string() == name)
}

/// Pure eviction planner for `state.outbox/<uuid>` directories (orphan-only compatibility wrapper):
/// - Never evicts symlinks, non-directories, or non-canonical UUID names.
/// - Never evicts any UUID referenced by an active ledger entry (`active_artifact_ids`),
///   regardless of age.
/// - Never evicts entries whose newest mtime is >= `cutoff_unix`.
pub fn plan_outbox_evictions(
    candidates: &[OutboxDirCandidate],
    active_artifact_ids: &HashSet<String>,
    cutoff_unix: i64,
) -> OutboxEvictionPlan {
    let empty_restores = HashMap::new();
    plan_outbox_evictions_with_policy(
        candidates,
        active_artifact_ids,
        &empty_restores,
        Some(cutoff_unix),
        None,
        0,
    )
}

/// Pure eviction planner for `state.outbox/<uuid>` directories with bounded TTL and LRU byte cap
/// for `applied` restore snapshots:
/// - Never evicts symlinks, non-directories, or non-canonical UUID names.
/// - Never evicts any UUID in `active_artifact_ids` (pending/in-flight/unknown mutations),
///   regardless of age or `max_outbox_bytes`.
/// - Evicts orphan UUID dirs (neither active nor applied-restore) when `newest_mtime_unix < orphan_cutoff_unix`.
/// - Evicts `applied` restore snapshots when `max(ledger_created_at, newest_mtime_unix) < restore_cutoff_unix`.
/// - If `max_outbox_bytes > 0` and remaining outbox bytes still exceed `max_outbox_bytes`,
///   LRU-evicts oldest surviving `applied` restore snapshots (by effective timestamp ASC, mtime ASC, name ASC)
///   until `bytes_remaining <= max_outbox_bytes` or no applied restore snapshots remain.
pub fn plan_outbox_evictions_with_policy(
    candidates: &[OutboxDirCandidate],
    active_artifact_ids: &HashSet<String>,
    applied_restore_ids: &HashMap<String, Option<i64>>,
    orphan_cutoff_unix: Option<i64>,
    restore_cutoff_unix: Option<i64>,
    max_outbox_bytes: u64,
) -> OutboxEvictionPlan {
    let mut to_remove = Vec::new();
    let mut skipped_non_uuid = 0_usize;
    let mut skipped_recent = 0_usize;
    let mut skipped_active = 0_usize;
    let mut skipped_restore_fresh = 0_usize;
    let mut expired_restore_count = 0_usize;
    let mut over_budget_restore_count = 0_usize;

    let mut surviving_non_evictable_bytes = 0_u64;
    let mut surviving_restores: Vec<(i64, &OutboxDirCandidate)> = Vec::new();

    for candidate in candidates {
        if candidate.is_symlink || !candidate.is_dir || !candidate.is_canonical_uuid {
            skipped_non_uuid += 1;
            continue;
        }
        if active_artifact_ids.contains(&candidate.name) {
            skipped_active += 1;
            surviving_non_evictable_bytes =
                surviving_non_evictable_bytes.saturating_add(candidate.size_bytes);
            continue;
        }
        if let Some(ledger_created_at) = applied_restore_ids.get(&candidate.name) {
            // Fail-closed freshness: never treat a snapshot as older than its newest file mtime
            // or its recorded ledger creation timestamp.
            let effective_ts = match ledger_created_at {
                Some(ts) => (*ts).max(candidate.newest_mtime_unix),
                None => candidate.newest_mtime_unix,
            };
            if let Some(cutoff) = restore_cutoff_unix
                && effective_ts < cutoff
            {
                expired_restore_count += 1;
                to_remove.push(candidate.clone());
            } else {
                surviving_restores.push((effective_ts, candidate));
            }
            continue;
        }
        if let Some(cutoff) = orphan_cutoff_unix
            && candidate.newest_mtime_unix < cutoff
        {
            to_remove.push(candidate.clone());
        } else {
            skipped_recent += 1;
            surviving_non_evictable_bytes =
                surviving_non_evictable_bytes.saturating_add(candidate.size_bytes);
        }
    }

    // Deterministic oldest-first ordering for LRU byte-cap eviction of applied restore snapshots.
    surviving_restores.sort_by(|(ts_a, a), (ts_b, b)| {
        ts_a.cmp(ts_b)
            .then_with(|| a.newest_mtime_unix.cmp(&b.newest_mtime_unix))
            .then_with(|| a.name.cmp(&b.name))
    });

    let mut remaining_bytes = surviving_restores
        .iter()
        .map(|(_, c)| c.size_bytes)
        .fold(surviving_non_evictable_bytes, u64::saturating_add);

    for (_, candidate) in surviving_restores {
        if max_outbox_bytes > 0 && remaining_bytes > max_outbox_bytes {
            remaining_bytes = remaining_bytes.saturating_sub(candidate.size_bytes);
            over_budget_restore_count += 1;
            to_remove.push(candidate.clone());
        } else {
            skipped_restore_fresh += 1;
            skipped_active += 1;
        }
    }

    to_remove.sort_by(|a, b| a.name.cmp(&b.name));
    let bytes_to_reclaim = to_remove.iter().map(|c| c.size_bytes).fold(0u64, u64::saturating_add);

    OutboxEvictionPlan {
        to_remove,
        skipped_non_uuid,
        skipped_recent,
        skipped_active,
        skipped_restore_fresh,
        expired_restore_count,
        over_budget_restore_count,
        bytes_to_reclaim,
        bytes_remaining: remaining_bytes,
    }
}

#[derive(Debug, Clone, Default, Serialize)]
pub struct ArchiveSqlitePruneReport {
    pub archive_dir: String,
    pub scanned_entries: usize,
    pub removed_files: usize,
    pub removed_sidecars: usize,
    pub bytes_reclaimed: u64,
    pub skipped_non_sqlite: usize,
    pub skipped_recent: usize,
    pub removed_names: Vec<String>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ArchiveSqliteCandidate {
    pub name: String,
    pub path: PathBuf,
    pub sidecar_paths: Vec<PathBuf>,
    pub size_bytes: u64,
    pub effective_mtime_unix: i64,
    pub is_symlink: bool,
    pub is_file: bool,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ArchiveSqliteEvictionPlan {
    pub to_remove: Vec<ArchiveSqliteCandidate>,
    pub skipped_non_sqlite: usize,
    pub skipped_recent: usize,
    pub bytes_to_reclaim: u64,
}

/// Pure eviction planner for stale `archive/*.sqlite` backup files (+ `-wal`/`-shm` sidecars):
/// - Never evicts symlinks, non-files, or entries whose filename does not end with `.sqlite`.
/// - Never evicts entries whose `effective_mtime_unix` (max across `.sqlite` and sidecars) >= `cutoff_unix`.
pub fn plan_archive_sqlite_evictions(
    candidates: &[ArchiveSqliteCandidate],
    cutoff_unix: i64,
) -> ArchiveSqliteEvictionPlan {
    let mut to_remove = Vec::new();
    let mut skipped_non_sqlite = 0_usize;
    let mut skipped_recent = 0_usize;

    for candidate in candidates {
        if candidate.is_symlink || !candidate.is_file || !candidate.name.ends_with(".sqlite") {
            skipped_non_sqlite += 1;
            continue;
        }
        if candidate.effective_mtime_unix >= cutoff_unix {
            skipped_recent += 1;
            continue;
        }
        to_remove.push(candidate.clone());
    }

    to_remove.sort_by(|a, b| a.name.cmp(&b.name));
    let bytes_to_reclaim = to_remove.iter().map(|c| c.size_bytes).fold(0u64, u64::saturating_add);

    ArchiveSqliteEvictionPlan { to_remove, skipped_non_sqlite, skipped_recent, bytes_to_reclaim }
}

#[derive(Debug, Clone, Default, Serialize)]
pub struct BuildDirPruneReport {
    pub build_dir: String,
    pub scanned_entries: usize,
    pub removed_entries: usize,
    pub bytes_reclaimed: u64,
    pub skipped_symlinks: usize,
    pub skipped_recent: usize,
    pub removed_names: Vec<String>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BuildEntryCandidate {
    pub name: String,
    pub path: PathBuf,
    pub size_bytes: u64,
    pub newest_mtime_unix: i64,
    pub is_symlink: bool,
    pub is_dir: bool,
    pub is_file: bool,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BuildDirEvictionPlan {
    pub to_remove: Vec<BuildEntryCandidate>,
    pub skipped_symlinks: usize,
    pub skipped_recent: usize,
    pub bytes_to_reclaim: u64,
}

/// Pure eviction planner for stale `build/*` directories and regular files:
/// - Never evicts or follows symlinks (`is_symlink == true`).
/// - Never evicts entries whose `newest_mtime_unix >= cutoff_unix`.
pub fn plan_build_dir_evictions(
    candidates: &[BuildEntryCandidate],
    cutoff_unix: i64,
) -> BuildDirEvictionPlan {
    let mut to_remove = Vec::new();
    let mut skipped_symlinks = 0_usize;
    let mut skipped_recent = 0_usize;

    for candidate in candidates {
        if candidate.is_symlink || (!candidate.is_dir && !candidate.is_file) {
            skipped_symlinks += 1;
            continue;
        }
        if candidate.newest_mtime_unix >= cutoff_unix {
            skipped_recent += 1;
            continue;
        }
        to_remove.push(candidate.clone());
    }

    to_remove.sort_by(|a, b| a.name.cmp(&b.name));
    let bytes_to_reclaim = to_remove.iter().map(|c| c.size_bytes).fold(0u64, u64::saturating_add);

    BuildDirEvictionPlan { to_remove, skipped_symlinks, skipped_recent, bytes_to_reclaim }
}

#[derive(Debug, Clone, Serialize)]
pub struct StoragePruneReport {
    pub dry_run: bool,
    pub policy: StoragePrunePolicy,
    pub attachment_cache_dir: String,
    pub state_dir: String,
    pub attachments: AttachmentPruneReport,
    pub broker_dirs: BrokerDirPruneReport,
    pub outbox: OutboxPruneReport,
    pub archive_sqlite: ArchiveSqlitePruneReport,
    pub build_entries: BuildDirPruneReport,
}

fn system_time_to_unix(time: SystemTime) -> i64 {
    match time.duration_since(UNIX_EPOCH) {
        Ok(d) => i64::try_from(d.as_secs()).unwrap_or(i64::MAX),
        Err(e) => -(i64::try_from(e.duration().as_secs()).unwrap_or(i64::MAX)),
    }
}

pub fn now_unix_secs() -> i64 {
    system_time_to_unix(SystemTime::now())
}

fn is_protected_dir_name(name: &str) -> bool {
    name.starts_with("delete-recovery-") || name == "approved-uploads"
}

fn is_in_flight_part_file(path: &Path, mtime_unix: i64, now_unix: i64) -> bool {
    let Some(name) = path.file_name().and_then(|n| n.to_str()) else {
        return false;
    };
    name.ends_with(".part") && now_unix.saturating_sub(mtime_unix) < IN_FLIGHT_PART_GRACE_SECS
}

fn collect_attachment_entries(
    dir: &Path,
    in_protected_subtree: bool,
    now_unix: i64,
    protected_paths: &HashSet<PathBuf>,
    out: &mut Vec<AttachmentEntry>,
) -> io::Result<()> {
    let read_dir = match fs::read_dir(dir) {
        Ok(rd) => rd,
        Err(err) if err.kind() == io::ErrorKind::NotFound => return Ok(()),
        Err(err) => return Err(err),
    };
    for entry_res in read_dir {
        let entry = match entry_res {
            Ok(e) => e,
            Err(_) => continue,
        };
        let path = entry.path();
        let meta = match fs::symlink_metadata(&path) {
            Ok(m) => m,
            Err(_) => continue,
        };
        if meta.file_type().is_symlink() {
            continue;
        }
        if meta.is_dir() {
            let dir_name = entry.file_name();
            let dir_protected =
                in_protected_subtree || dir_name.to_str().is_some_and(is_protected_dir_name);
            let _ =
                collect_attachment_entries(&path, dir_protected, now_unix, protected_paths, out);
        } else if meta.is_file() {
            let mtime_unix = meta.modified().map(system_time_to_unix).unwrap_or(now_unix);
            let protected = in_protected_subtree
                || protected_paths.contains(&path)
                || is_in_flight_part_file(&path, mtime_unix, now_unix);
            out.push(AttachmentEntry { path, size_bytes: meta.len(), mtime_unix, protected });
        }
    }
    Ok(())
}

fn remove_empty_subdirs(dir: &Path, is_root: bool) -> usize {
    let Ok(read_dir) = fs::read_dir(dir) else {
        return 0;
    };
    let mut removed = 0;
    let mut has_entries = false;
    for entry_res in read_dir {
        let Ok(entry) = entry_res else {
            has_entries = true;
            continue;
        };
        let path = entry.path();
        let Ok(meta) = fs::symlink_metadata(&path) else {
            has_entries = true;
            continue;
        };
        if meta.file_type().is_symlink() {
            has_entries = true;
            continue;
        }
        if meta.is_dir() {
            let dir_protected = entry.file_name().to_str().is_some_and(is_protected_dir_name);
            if dir_protected {
                has_entries = true;
                continue;
            }
            removed += remove_empty_subdirs(&path, false);
            if path.exists() {
                has_entries = true;
            }
        } else {
            has_entries = true;
        }
    }
    if !is_root && !has_entries && fs::remove_dir(dir).is_ok() {
        removed += 1;
    }
    removed
}

pub fn prune_attachment_cache(
    root: &Path,
    policy: &StoragePrunePolicy,
    now_unix: i64,
    dry_run: bool,
    protected_paths: &HashSet<PathBuf>,
) -> Result<AttachmentPruneReport> {
    if !root.exists() {
        return Ok(AttachmentPruneReport::default());
    }
    let meta = fs::symlink_metadata(root)
        .with_context(|| format!("failed to stat attachment cache dir {}", root.display()))?;
    if meta.file_type().is_symlink() || !meta.is_dir() {
        return Ok(AttachmentPruneReport::default());
    }

    let mut entries = Vec::new();
    collect_attachment_entries(root, false, now_unix, protected_paths, &mut entries)
        .with_context(|| format!("failed to scan attachment cache dir {}", root.display()))?;

    let protected_files = entries.iter().filter(|e| e.protected).count();
    let cutoff_unix = if policy.max_attachment_age_days > 0 {
        let age_secs = i64::try_from(policy.max_attachment_age_days.saturating_mul(86_400))
            .unwrap_or(i64::MAX);
        Some(now_unix.saturating_sub(age_secs))
    } else {
        None
    };

    let plan = plan_attachment_evictions(&entries, policy.max_attachment_bytes, cutoff_unix);
    let mut files_removed = 0usize;
    let mut bytes_reclaimed = 0u64;

    if dry_run {
        files_removed = plan.to_remove.len();
        bytes_reclaimed = plan.bytes_to_reclaim;
    } else {
        for item in &plan.to_remove {
            match fs::remove_file(&item.path) {
                Ok(()) => {
                    files_removed += 1;
                    bytes_reclaimed = bytes_reclaimed.saturating_add(item.size_bytes);
                },
                Err(err) if err.kind() == io::ErrorKind::NotFound => {},
                Err(_) => {},
            }
        }
    }

    let empty_dirs_removed = if dry_run { 0 } else { remove_empty_subdirs(root, true) };

    Ok(AttachmentPruneReport {
        scanned_files: entries.len(),
        protected_files,
        total_bytes_before: plan.total_bytes_before,
        files_removed,
        expired_removed: plan.expired_count,
        over_budget_removed: plan.over_budget_count,
        bytes_reclaimed,
        bytes_remaining: plan.total_bytes_before.saturating_sub(bytes_reclaimed),
        empty_dirs_removed,
    })
}

fn dir_stats_and_sockets(dir: &Path, now_unix: i64) -> (i64, u64, Vec<PathBuf>) {
    let mut newest_mtime = fs::symlink_metadata(dir)
        .and_then(|m| m.modified())
        .map(system_time_to_unix)
        .unwrap_or(now_unix);
    let mut total_bytes = 0u64;
    let mut sockets = Vec::new();
    let mut stack = vec![dir.to_path_buf()];

    while let Some(current) = stack.pop() {
        let Ok(read_dir) = fs::read_dir(&current) else {
            continue;
        };
        for entry_res in read_dir {
            let Ok(entry) = entry_res else {
                continue;
            };
            let path = entry.path();
            let Ok(meta) = fs::symlink_metadata(&path) else {
                continue;
            };
            if let Ok(m) = meta.modified() {
                let ts = system_time_to_unix(m);
                if ts > newest_mtime {
                    newest_mtime = ts;
                }
            }
            if meta.file_type().is_symlink() {
                continue;
            }
            if meta.is_dir() {
                stack.push(path);
            } else if meta.is_file() {
                total_bytes = total_bytes.saturating_add(meta.len());
            } else {
                #[cfg(unix)]
                {
                    use std::os::unix::fs::FileTypeExt;
                    if meta.file_type().is_socket() {
                        sockets.push(path);
                    }
                }
            }
        }
    }

    (newest_mtime, total_bytes, sockets)
}

fn is_daemon_lock_held(broker_dir: &Path) -> bool {
    let lock_path = broker_dir.join("daemon.lock");
    let Ok(meta) = fs::symlink_metadata(&lock_path) else {
        return false;
    };
    if meta.file_type().is_symlink() || !meta.is_file() {
        return true;
    }
    let Ok(file) = OpenOptions::new().read(true).write(true).open(&lock_path) else {
        return true;
    };
    match file.try_lock_exclusive() {
        Ok(()) => {
            let _ = file.unlock();
            false
        },
        Err(_) => true,
    }
}

#[cfg(unix)]
fn is_unix_socket_active(path: &Path) -> bool {
    std::os::unix::net::UnixStream::connect(path).is_ok()
}

#[cfg(not(unix))]
fn is_unix_socket_active(_path: &Path) -> bool {
    false
}

pub fn prune_orphan_broker_dirs(
    state_dir: &Path,
    max_age_days: u64,
    now_unix: i64,
    dry_run: bool,
) -> Result<BrokerDirPruneReport> {
    if max_age_days == 0 || !state_dir.exists() {
        return Ok(BrokerDirPruneReport::default());
    }
    let meta = fs::symlink_metadata(state_dir)
        .with_context(|| format!("failed to stat state dir {}", state_dir.display()))?;
    if meta.file_type().is_symlink() || !meta.is_dir() {
        return Ok(BrokerDirPruneReport::default());
    }

    let age_secs = i64::try_from(max_age_days.saturating_mul(86_400)).unwrap_or(i64::MAX);
    let cutoff_unix = now_unix.saturating_sub(age_secs);
    let mut report = BrokerDirPruneReport::default();

    let read_dir = fs::read_dir(state_dir)
        .with_context(|| format!("failed to read state dir {}", state_dir.display()))?;
    let mut entries: Vec<(String, PathBuf)> = Vec::new();
    for entry_res in read_dir {
        let Ok(entry) = entry_res else {
            continue;
        };
        let Some(name) = entry.file_name().to_str().map(str::to_string) else {
            continue;
        };
        // Strictly match `broker-*` (never the canonical `broker` directory).
        if !name.starts_with("broker-") {
            continue;
        }
        let path = entry.path();
        let Ok(m) = fs::symlink_metadata(&path) else {
            continue;
        };
        if m.file_type().is_symlink() || !m.is_dir() {
            continue;
        }
        entries.push((name, path));
    }
    entries.sort_by(|a, b| a.0.cmp(&b.0));

    for (name, path) in entries {
        report.scanned_dirs += 1;
        let (newest_mtime, dir_bytes, sockets) = dir_stats_and_sockets(&path, now_unix);
        if newest_mtime >= cutoff_unix {
            report.skipped_recent += 1;
            continue;
        }
        if is_daemon_lock_held(&path) {
            report.skipped_active_lock += 1;
            continue;
        }
        if sockets.iter().any(|sock| is_unix_socket_active(sock)) {
            report.skipped_active_socket += 1;
            continue;
        }
        if dry_run || fs::remove_dir_all(&path).is_ok() {
            report.removed_dirs += 1;
            report.bytes_reclaimed = report.bytes_reclaimed.saturating_add(dir_bytes);
            report.removed_names.push(name);
        }
    }

    Ok(report)
}

fn collect_artifact_ids_from_json(value: &serde_json::Value, out: &mut HashSet<String>) {
    match value {
        serde_json::Value::Object(map) => {
            for (key, val) in map {
                if key == "artifact_id"
                    && let Some(s) = val.as_str()
                {
                    let trimmed = s.trim();
                    if !trimmed.is_empty() {
                        out.insert(trimmed.to_string());
                    }
                }
                collect_artifact_ids_from_json(val, out);
            }
        },
        serde_json::Value::Array(items) => {
            for item in items {
                collect_artifact_ids_from_json(item, out);
            }
        },
        serde_json::Value::String(s) => {
            // Fail-closed: protect any canonical UUID found inside a protected action payload.
            if is_canonical_uuid_str(s) {
                out.insert(s.clone());
            }
        },
        serde_json::Value::Null | serde_json::Value::Bool(_) | serde_json::Value::Number(_) => {},
    }
}

/// Protect any artifact IDs nested inside `"restore"` sub-objects (e.g. deleted-message
/// media recovery snapshots) even when their parent mutation is already `applied`.
fn collect_restore_artifact_ids_from_json(value: &serde_json::Value, out: &mut HashSet<String>) {
    match value {
        serde_json::Value::Object(map) => {
            for (key, val) in map {
                if key == "restore" {
                    collect_artifact_ids_from_json(val, out);
                } else {
                    collect_restore_artifact_ids_from_json(val, out);
                }
            }
        },
        serde_json::Value::Array(items) => {
            for item in items {
                collect_restore_artifact_ids_from_json(item, out);
            }
        },
        serde_json::Value::Null
        | serde_json::Value::Bool(_)
        | serde_json::Value::Number(_)
        | serde_json::Value::String(_) => {},
    }
}

/// Fail-closed snapshot lookup of all outbox `artifact_id` values that MUST be preserved:
/// - Any non-terminal row in `prepared_mutations` (`state != 'applied'`),
/// - Any `delete_messages` row or `"restore"` snapshot in `prepared_mutations`
///   (even when `state == 'applied'`, because `prepare_restore_deleted_messages`
///   reads those snapshots after deletion is applied),
/// - Any row referenced by a non-terminal `mutation_approvals` or
///   `mutation_batch_approvals` entry.
///
/// Classify all outbox artifact IDs referenced in `state.sqlite` into:
/// - `active_ids`: non-applied mutations and non-terminal approvals (strictly protected forever),
/// - `applied_restore_ids`: `applied` `delete_messages` rows and `"restore"` subtrees with their
///   latest `created_at` timestamp (bounded by restore snapshot TTL and outbox byte cap).
///
/// All schema and table reads execute inside a single `DEFERRED` snapshot transaction.
/// Any missing/corrupt `state.sqlite`, missing `prepared_mutations` table, or malformed
/// `action_json` returns `Err(...)` so callers NEVER delete outbox snapshots unverified.
pub fn classify_outbox_artifact_ids(state_db_path: &Path) -> Result<OutboxLedgerSnapshot> {
    if !state_db_path.exists() {
        bail!(
            "refusing to prune outbox: state database {} does not exist",
            state_db_path.display()
        );
    }
    let meta = fs::symlink_metadata(state_db_path)
        .with_context(|| format!("failed to stat state database {}", state_db_path.display()))?;
    if meta.file_type().is_symlink() || !meta.is_file() {
        bail!(
            "refusing to prune outbox: state database {} is not a regular file",
            state_db_path.display()
        );
    }

    let read_result = (|| -> Result<OutboxLedgerSnapshot> {
        let mut conn = Connection::open_with_flags(
            state_db_path,
            OpenFlags::SQLITE_OPEN_READ_ONLY | OpenFlags::SQLITE_OPEN_NO_MUTEX,
        )
        .with_context(|| {
            format!("failed to open state database {} read-only", state_db_path.display())
        })?;
        conn.busy_timeout(std::time::Duration::from_secs(5))
            .context("failed to configure busy_timeout on state database")?;

        let tx = conn
            .transaction_with_behavior(TransactionBehavior::Deferred)
            .context("failed to open snapshot transaction on state database")?;

        let quick: String = tx
            .query_row("PRAGMA quick_check(1)", [], |row| row.get(0))
            .context("state database failed PRAGMA quick_check(1)")?;
        if !quick.eq_ignore_ascii_case("ok") {
            bail!("refusing to prune outbox: state database quick_check returned {quick:?}");
        }

        let mut tables = HashSet::new();
        {
            let mut stmt = tx
                .prepare("SELECT name FROM sqlite_master WHERE type = 'table'")
                .context("failed to inspect sqlite_master in state database")?;
            let rows = stmt
                .query_map([], |row| row.get::<_, String>(0))
                .context("failed to list tables in state database")?;
            for row in rows {
                tables.insert(row.context("failed to read table name from state database")?);
            }
        }

        if !tables.contains("prepared_mutations") {
            bail!(
                "refusing to prune outbox: state database {} is missing prepared_mutations table",
                state_db_path.display()
            );
        }

        let mut has_created_at = false;
        {
            let mut stmt = tx
                .prepare("PRAGMA table_info(prepared_mutations)")
                .context("failed to inspect prepared_mutations columns")?;
            let cols = stmt.query_map([], |row| row.get::<_, String>(1))?;
            for col in cols {
                if col? == "created_at" {
                    has_created_at = true;
                    break;
                }
            }
        }

        let mut active_ids = HashSet::new();
        let mut applied_restore_ids: HashMap<String, Option<i64>> = HashMap::new();

        // Inspect all prepared_mutations within the snapshot:
        // - Non-applied rows protect all artifact IDs in their payload strictly.
        // - Applied `delete_messages` rows and any `"restore"` subtrees are tracked separately
        //   so they remain protected within TTL/byte budget and get evicted once expired/over-budget.
        {
            let sql = if has_created_at {
                "SELECT state, action_json, created_at FROM prepared_mutations"
            } else {
                "SELECT state, action_json, NULL FROM prepared_mutations"
            };
            let mut stmt = tx.prepare(sql).context("failed to prepare prepared_mutations scan")?;
            let rows = stmt.query_map([], |row| {
                Ok((
                    row.get::<_, String>(0)?,
                    row.get::<_, String>(1)?,
                    row.get::<_, Option<i64>>(2)?,
                ))
            })?;
            for row in rows {
                let (state, raw_json, created_at) = row?;
                let parsed: serde_json::Value = serde_json::from_str(&raw_json).with_context(
                    || "refusing to prune outbox: prepared_mutations row has invalid action_json",
                )?;
                if state != "applied" {
                    collect_artifact_ids_from_json(&parsed, &mut active_ids);
                } else {
                    let mut row_restore_ids = HashSet::new();
                    if parsed.get("kind").and_then(serde_json::Value::as_str)
                        == Some("delete_messages")
                    {
                        collect_artifact_ids_from_json(&parsed, &mut row_restore_ids);
                    } else {
                        collect_restore_artifact_ids_from_json(&parsed, &mut row_restore_ids);
                    }
                    for id in row_restore_ids {
                        applied_restore_ids
                            .entry(id)
                            .and_modify(|existing| {
                                *existing = match (*existing, created_at) {
                                    (Some(a), Some(b)) => Some(a.max(b)),
                                    (Some(a), None) => Some(a),
                                    (None, Some(b)) => Some(b),
                                    (None, None) => None,
                                };
                            })
                            .or_insert(created_at);
                    }
                }
            }
        }

        let mut collect_joined_active = |sql: &str| -> Result<()> {
            let mut stmt = tx.prepare(sql).with_context(|| format!("failed to prepare {sql}"))?;
            let rows = stmt.query_map([], |row| row.get::<_, String>(0))?;
            for row in rows {
                let raw_json = row?;
                let parsed: serde_json::Value = serde_json::from_str(&raw_json).with_context(
                    || "refusing to prune outbox: active approval row has invalid action_json",
                )?;
                collect_artifact_ids_from_json(&parsed, &mut active_ids);
            }
            Ok(())
        };

        if tables.contains("mutation_approvals") {
            collect_joined_active(
                "SELECT pm.action_json
                 FROM mutation_approvals ma
                 JOIN prepared_mutations pm ON pm.mutation_id = ma.mutation_id
                 WHERE ma.state IN (
                     'dispatching_card', 'pending', 'card_delivery_uncertain',
                     'applying', 'outcome_unknown'
                 )",
            )?;
        }
        if tables.contains("mutation_batch_approvals")
            && tables.contains("mutation_batch_approval_items")
        {
            collect_joined_active(
                "SELECT pm.action_json
                 FROM mutation_batch_approval_items bi
                 JOIN mutation_batch_approvals ba ON ba.batch_approval_id = bi.batch_approval_id
                 JOIN prepared_mutations pm ON pm.mutation_id = bi.mutation_id
                 WHERE ba.state NOT IN ('applied', 'cancelled', 'expired', 'failed')",
            )?;
        }

        // Strict precedence: any artifact referenced by an active mutation/approval is never
        // classified as an evictable applied restore snapshot.
        for active_id in &active_ids {
            applied_restore_ids.remove(active_id);
        }

        Ok(OutboxLedgerSnapshot { active_ids, applied_restore_ids })
    })();

    // SQLite 3.22+ may materialize `-shm`/`-wal` sidecars even on read-only WAL opens
    // when the parent directory is writable; enforce 0o600 after closing the handle.
    let restrict_result = crate::state_db::restrict_private_sqlite_files(state_db_path);
    match (read_result, restrict_result) {
        (Ok(snapshot), Ok(())) => Ok(snapshot),
        (Ok(_), Err(err)) => Err(err).with_context(|| {
            format!("failed to restrict sqlite sidecars for {}", state_db_path.display())
        }),
        (Err(err), _) => Err(err),
    }
}

/// Compatibility helper returning the union of active and applied-restore artifact IDs.
pub fn active_outbox_artifact_ids(state_db_path: &Path) -> Result<HashSet<String>> {
    let snapshot = classify_outbox_artifact_ids(state_db_path)?;
    let mut all = snapshot.active_ids;
    all.extend(snapshot.applied_restore_ids.into_keys());
    Ok(all)
}

fn outbox_dir_stats(dir: &Path, now_unix: i64) -> (i64, u64) {
    let mut newest_mtime = match fs::symlink_metadata(dir).and_then(|m| m.modified()) {
        Ok(m) => system_time_to_unix(m),
        Err(_) => return (now_unix, 0),
    };
    let mut total_bytes = 0u64;
    let mut stack = vec![dir.to_path_buf()];

    while let Some(current) = stack.pop() {
        let Ok(read_dir) = fs::read_dir(&current) else {
            // Fail-closed: unreadable subdirectory prevents deletion.
            return (now_unix, total_bytes);
        };
        for entry_res in read_dir {
            let Ok(entry) = entry_res else {
                return (now_unix, total_bytes);
            };
            let path = entry.path();
            let Ok(meta) = fs::symlink_metadata(&path) else {
                return (now_unix, total_bytes);
            };
            match meta.modified() {
                Ok(m) => {
                    let ts = system_time_to_unix(m);
                    if ts > newest_mtime {
                        newest_mtime = ts;
                    }
                },
                Err(_) => return (now_unix, total_bytes),
            }
            if meta.file_type().is_symlink() {
                // Fail-closed: unexpected symlink inside outbox entry prevents deletion.
                return (now_unix, total_bytes);
            }
            if meta.is_dir() {
                stack.push(path);
            } else if meta.is_file() {
                total_bytes = total_bytes.saturating_add(meta.len());
            }
        }
    }
    (newest_mtime, total_bytes)
}

/// Safely garbage-collect orphan `state.outbox/<uuid>` snapshot directories older than
/// `max_age_hours` (using default restore-snapshot TTL and outbox byte cap) that are not
/// referenced by any active row in `state.sqlite`.
pub fn prune_orphan_outbox_dirs(
    state_db_path: &Path,
    max_age_hours: u64,
    now_unix: i64,
    dry_run: bool,
) -> Result<OutboxPruneReport> {
    if max_age_hours == 0 {
        let outbox_dir = state_db_path.with_extension("outbox");
        return Ok(OutboxPruneReport {
            outbox_dir: outbox_dir.display().to_string(),
            ..OutboxPruneReport::default()
        });
    }
    let policy =
        StoragePrunePolicy { max_outbox_age_hours: max_age_hours, ..StoragePrunePolicy::default() };
    prune_orphan_outbox_dirs_with_policy(state_db_path, &policy, now_unix, dry_run)
}

/// Safely garbage-collect `state.outbox/<uuid>` snapshot directories according to `policy`:
/// - Strictly protects all active/pending/in-flight/outcome_unknown mutation & approval artifacts.
/// - Evicts orphan UUID dirs older than `policy.max_outbox_age_hours`.
/// - Evicts `applied` restore snapshots older than `policy.max_restore_snapshot_age_days`.
/// - If total retained outbox bytes still exceed `policy.max_outbox_bytes` (> 0), LRU-evicts
///   oldest `applied` restore snapshots until within budget (never touching active artifacts).
pub fn prune_orphan_outbox_dirs_with_policy(
    state_db_path: &Path,
    policy: &StoragePrunePolicy,
    now_unix: i64,
    dry_run: bool,
) -> Result<OutboxPruneReport> {
    let outbox_dir = state_db_path.with_extension("outbox");
    let mut report = OutboxPruneReport {
        outbox_dir: outbox_dir.display().to_string(),
        ..OutboxPruneReport::default()
    };
    if (policy.max_outbox_age_hours == 0
        && policy.max_restore_snapshot_age_days == 0
        && policy.max_outbox_bytes == 0)
        || !outbox_dir.exists()
    {
        return Ok(report);
    }
    let root_meta = fs::symlink_metadata(&outbox_dir)
        .with_context(|| format!("failed to stat outbox dir {}", outbox_dir.display()))?;
    if root_meta.file_type().is_symlink() || !root_meta.is_dir() {
        return Ok(report);
    }

    let read_dir = fs::read_dir(&outbox_dir)
        .with_context(|| format!("failed to read outbox dir {}", outbox_dir.display()))?;
    let mut candidates: Vec<OutboxDirCandidate> = Vec::new();
    let mut has_uuid_dir_candidates = false;
    for entry_res in read_dir {
        let entry = entry_res
            .with_context(|| format!("failed reading entry in {}", outbox_dir.display()))?;
        let path = entry.path();
        let meta = fs::symlink_metadata(&path)
            .with_context(|| format!("failed to stat outbox entry {}", path.display()))?;
        let name = entry.file_name().to_string_lossy().into_owned();
        let is_symlink = meta.file_type().is_symlink();
        let is_dir = !is_symlink && meta.is_dir();
        let is_canonical_uuid = is_canonical_uuid_str(&name);
        let (newest_mtime_unix, size_bytes) = if is_dir && is_canonical_uuid {
            has_uuid_dir_candidates = true;
            outbox_dir_stats(&path, now_unix)
        } else {
            (now_unix, 0)
        };
        candidates.push(OutboxDirCandidate {
            name,
            path,
            size_bytes,
            newest_mtime_unix,
            is_canonical_uuid,
            is_symlink,
            is_dir,
        });
    }
    report.scanned_entries = candidates.len();

    if !has_uuid_dir_candidates {
        report.skipped_non_uuid = candidates.len();
        return Ok(report);
    }

    // Fail-closed: verify active and applied-restore artifact IDs from state.sqlite before planning any deletion.
    let ledger = classify_outbox_artifact_ids(state_db_path)?;
    report.active_artifact_ids_count = ledger.active_ids.len();
    report.applied_restore_ids_count = ledger.applied_restore_ids.len();

    let orphan_cutoff_unix = if policy.max_outbox_age_hours > 0 {
        let age_secs =
            i64::try_from(policy.max_outbox_age_hours.saturating_mul(3600)).unwrap_or(i64::MAX);
        Some(now_unix.saturating_sub(age_secs))
    } else {
        None
    };
    let restore_cutoff_unix = if policy.max_restore_snapshot_age_days > 0 {
        let age_secs = i64::try_from(policy.max_restore_snapshot_age_days.saturating_mul(86_400))
            .unwrap_or(i64::MAX);
        Some(now_unix.saturating_sub(age_secs))
    } else {
        None
    };

    let plan = plan_outbox_evictions_with_policy(
        &candidates,
        &ledger.active_ids,
        &ledger.applied_restore_ids,
        orphan_cutoff_unix,
        restore_cutoff_unix,
        policy.max_outbox_bytes,
    );
    report.skipped_non_uuid = plan.skipped_non_uuid;
    report.skipped_recent = plan.skipped_recent;
    report.skipped_active = plan.skipped_active;
    report.skipped_restore_fresh = plan.skipped_restore_fresh;
    report.expired_restore_dirs = plan.expired_restore_count;
    report.over_budget_restore_dirs = plan.over_budget_restore_count;
    let total_uuid_bytes: u64 = candidates
        .iter()
        .filter(|c| !c.is_symlink && c.is_dir && c.is_canonical_uuid)
        .map(|c| c.size_bytes)
        .fold(0u64, u64::saturating_add);

    for target in plan.to_remove {
        if dry_run {
            report.removed_dirs += 1;
            report.bytes_reclaimed = report.bytes_reclaimed.saturating_add(target.size_bytes);
            report.removed_names.push(target.name);
        } else {
            match fs::remove_dir_all(&target.path) {
                Ok(()) => {
                    report.removed_dirs += 1;
                    report.bytes_reclaimed =
                        report.bytes_reclaimed.saturating_add(target.size_bytes);
                    report.removed_names.push(target.name);
                },
                Err(err) if err.kind() == io::ErrorKind::NotFound => {},
                Err(err) => {
                    report.failed_dirs += 1;
                    tracing::warn!(
                        path = %target.path.display(),
                        error = %err,
                        "failed to remove outbox directory"
                    );
                },
            }
        }
    }
    report.bytes_remaining = total_uuid_bytes.saturating_sub(report.bytes_reclaimed);

    Ok(report)
}

const MAX_PERM_ERROR_SAMPLES: usize = 16;

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize)]
pub struct StatePermissionHardeningReport {
    pub scanned_dirs: usize,
    pub scanned_files: usize,
    pub tightened_dirs: usize,
    pub tightened_files: usize,
    pub skipped_symlinks: usize,
    pub skipped_foreign_owner: usize,
    pub errors: usize,
    pub error_samples: Vec<String>,
    pub stale_tdata_backup_dirs: Vec<String>,
}

fn record_perm_error(report: &mut StatePermissionHardeningReport, path: &Path, err: &io::Error) {
    report.errors = report.errors.saturating_add(1);
    if report.error_samples.len() < MAX_PERM_ERROR_SAMPLES {
        report.error_samples.push(format!("{}: {}", path.display(), err));
    }
}

/// Tighten permissions on a directory or regular file using an `O_NOFOLLOW` descriptor
/// (`fchmod`) to eliminate `symlink_metadata -> chmod(2)` TOCTOU races, and strip
/// any group/other or special (setuid/setgid/sticky) mode bits.
#[cfg(unix)]
fn tighten_entry_mode_nofollow(
    path: &Path,
    expect_dir: bool,
    target_mode: u32,
    current_uid: u32,
    dry_run: bool,
) -> io::Result<Option<bool>> {
    use std::os::unix::fs::{MetadataExt, OpenOptionsExt, PermissionsExt};

    let mut opts = OpenOptions::new();
    opts.read(true);
    #[cfg(unix)]
    {
        let mut flags = libc::O_NOFOLLOW | libc::O_CLOEXEC | libc::O_NONBLOCK;
        if expect_dir {
            flags |= libc::O_DIRECTORY;
        }
        opts.custom_flags(flags);
    }

    let file = match opts.open(path) {
        Ok(file) => file,
        Err(err) if err.raw_os_error() == Some(libc::ELOOP) => {
            // Entry was replaced with a symlink concurrently; skip safely.
            return Ok(None);
        },
        Err(err) => return Err(err),
    };
    let meta = file.metadata()?;
    if expect_dir {
        if !meta.is_dir() {
            return Ok(None);
        }
    } else if !meta.is_file() {
        return Ok(None);
    }
    if meta.uid() != current_uid {
        return Ok(None);
    }
    if (meta.mode() & 0o7777) == target_mode {
        return Ok(Some(false));
    }
    if !dry_run {
        file.set_permissions(fs::Permissions::from_mode(target_mode))?;
    }
    Ok(Some(true))
}

/// Tighten permissions recursively across the Telegram MCP state / recovery / session tree:
/// - Regular directories owned by the current user -> `0700` (strips group/other + special bits)
/// - Regular files owned by the current user -> `0600` (strips group/other + special bits)
/// - Symlinks are NEVER followed (`symlink_metadata` + `O_NOFOLLOW` `fchmod` everywhere).
/// - Flags legacy TData / backup dirs (`tdata-source-*`, `cutover-backup-*`, `gen-backup-*`)
///   so operators have clear visibility without destructive deletion.
#[cfg(unix)]
pub fn harden_state_tree_permissions(
    root: &Path,
    dry_run: bool,
) -> Result<StatePermissionHardeningReport> {
    use std::os::unix::fs::MetadataExt;

    let mut report = StatePermissionHardeningReport::default();
    let root_meta = match fs::symlink_metadata(root) {
        Ok(meta) => meta,
        Err(err) if err.kind() == io::ErrorKind::NotFound => return Ok(report),
        Err(err) => {
            return Err(err)
                .with_context(|| format!("failed to stat state tree root {}", root.display()));
        },
    };
    if root_meta.file_type().is_symlink() {
        report.skipped_symlinks = report.skipped_symlinks.saturating_add(1);
        return Ok(report);
    }
    if !root_meta.is_dir() {
        return Ok(report);
    }

    let current_uid = {
        unsafe extern "C" {
            fn geteuid() -> u32;
        }
        // SAFETY: `geteuid()` is a standard POSIX query with no preconditions or memory side effects.
        unsafe { geteuid() }
    };

    let mut stack = vec![root.to_path_buf()];
    while let Some(dir_path) = stack.pop() {
        let dir_meta = match fs::symlink_metadata(&dir_path) {
            Ok(meta) => meta,
            Err(err) => {
                record_perm_error(&mut report, &dir_path, &err);
                continue;
            },
        };
        if dir_meta.file_type().is_symlink() {
            report.skipped_symlinks = report.skipped_symlinks.saturating_add(1);
            continue;
        }
        if !dir_meta.is_dir() {
            continue;
        }
        report.scanned_dirs = report.scanned_dirs.saturating_add(1);
        if let Some(name) = dir_path.file_name().and_then(|n| n.to_str())
            && (name.starts_with("tdata-source-")
                || name.starts_with("cutover-backup-")
                || name.starts_with("gen-backup-"))
        {
            report.stale_tdata_backup_dirs.push(dir_path.display().to_string());
        }
        if dir_meta.uid() != current_uid {
            report.skipped_foreign_owner = report.skipped_foreign_owner.saturating_add(1);
        } else if (dir_meta.mode() & 0o7777) != 0o700 {
            match tighten_entry_mode_nofollow(&dir_path, true, 0o700, current_uid, dry_run) {
                Ok(Some(true)) => {
                    report.tightened_dirs = report.tightened_dirs.saturating_add(1);
                },
                Ok(Some(false)) => {},
                Ok(None) => {
                    report.skipped_symlinks = report.skipped_symlinks.saturating_add(1);
                    continue;
                },
                Err(err) => {
                    record_perm_error(&mut report, &dir_path, &err);
                },
            }
        }

        let read_dir = match fs::read_dir(&dir_path) {
            Ok(rd) => rd,
            Err(err) => {
                record_perm_error(&mut report, &dir_path, &err);
                continue;
            },
        };
        for entry_res in read_dir {
            let entry = match entry_res {
                Ok(entry) => entry,
                Err(err) => {
                    record_perm_error(&mut report, &dir_path, &err);
                    continue;
                },
            };
            let entry_path = entry.path();
            let meta = match fs::symlink_metadata(&entry_path) {
                Ok(m) => m,
                Err(err) => {
                    record_perm_error(&mut report, &entry_path, &err);
                    continue;
                },
            };
            if meta.file_type().is_symlink() {
                report.skipped_symlinks = report.skipped_symlinks.saturating_add(1);
                continue;
            }
            if meta.is_dir() {
                stack.push(entry_path);
            } else if meta.is_file() {
                report.scanned_files = report.scanned_files.saturating_add(1);
                if meta.uid() != current_uid {
                    report.skipped_foreign_owner = report.skipped_foreign_owner.saturating_add(1);
                } else if (meta.mode() & 0o7777) != 0o600 {
                    match tighten_entry_mode_nofollow(
                        &entry_path,
                        false,
                        0o600,
                        current_uid,
                        dry_run,
                    ) {
                        Ok(Some(true)) => {
                            report.tightened_files = report.tightened_files.saturating_add(1);
                        },
                        Ok(Some(false)) => {},
                        Ok(None) => {
                            report.skipped_symlinks = report.skipped_symlinks.saturating_add(1);
                        },
                        Err(err) => {
                            record_perm_error(&mut report, &entry_path, &err);
                        },
                    }
                }
            }
        }
    }

    report.stale_tdata_backup_dirs.sort();
    Ok(report)
}

#[cfg(not(unix))]
pub fn harden_state_tree_permissions(
    _root: &Path,
    _dry_run: bool,
) -> Result<StatePermissionHardeningReport> {
    Ok(StatePermissionHardeningReport::default())
}

/// Safely rotate stale `archive/*.sqlite` backup files (plus matching `-wal`/`-shm`
/// sidecars) older than `max_age_days`. Never deletes non-`.sqlite` files, symlinks,
/// directories, or anything outside `<state_dir>/archive`.
pub fn prune_stale_archive_sqlite(
    state_dir: &Path,
    max_age_days: u64,
    now_unix: i64,
    dry_run: bool,
) -> Result<ArchiveSqlitePruneReport> {
    let archive_dir = state_dir.join("archive");
    let mut report = ArchiveSqlitePruneReport {
        archive_dir: archive_dir.display().to_string(),
        ..ArchiveSqlitePruneReport::default()
    };
    if max_age_days == 0 || !archive_dir.exists() {
        return Ok(report);
    }
    let root_meta = fs::symlink_metadata(&archive_dir)
        .with_context(|| format!("failed to stat archive dir {}", archive_dir.display()))?;
    if root_meta.file_type().is_symlink() || !root_meta.is_dir() {
        return Ok(report);
    }

    let read_dir = fs::read_dir(&archive_dir)
        .with_context(|| format!("failed to read archive dir {}", archive_dir.display()))?;
    let mut raw_entries: Vec<(String, PathBuf, fs::Metadata)> = Vec::new();
    let mut sqlite_names: HashSet<String> = HashSet::new();
    for entry_res in read_dir {
        let Ok(entry) = entry_res else {
            continue;
        };
        let name = entry.file_name().to_string_lossy().into_owned();
        let path = entry.path();
        let Ok(meta) = fs::symlink_metadata(&path) else {
            continue;
        };
        if !meta.file_type().is_symlink() && meta.is_file() && name.ends_with(".sqlite") {
            sqlite_names.insert(name.clone());
        }
        raw_entries.push((name, path, meta));
    }

    let mut candidates: Vec<ArchiveSqliteCandidate> = Vec::new();
    for (name, path, meta) in raw_entries {
        // Sidecars belonging to a `.sqlite` file in this directory are accounted for with their parent.
        if let Some(stem) = name.strip_suffix("-wal").or_else(|| name.strip_suffix("-shm"))
            && sqlite_names.contains(stem)
        {
            continue;
        }
        report.scanned_entries += 1;
        let is_symlink = meta.file_type().is_symlink();
        let is_file = !is_symlink && meta.is_file();
        let mut size_bytes = if is_file { meta.len() } else { 0 };
        let mut effective_mtime_unix =
            meta.modified().map(system_time_to_unix).unwrap_or(now_unix);
        let mut sidecar_paths = Vec::new();

        if is_file && name.ends_with(".sqlite") {
            for suffix in ["-wal", "-shm"] {
                let mut sidecar_os = path.as_os_str().to_os_string();
                sidecar_os.push(suffix);
                let sidecar_path = PathBuf::from(sidecar_os);
                if let Ok(sc_meta) = fs::symlink_metadata(&sidecar_path)
                    && !sc_meta.file_type().is_symlink()
                    && sc_meta.is_file()
                {
                    size_bytes = size_bytes.saturating_add(sc_meta.len());
                    if let Ok(sc_mtime) = sc_meta.modified() {
                        let ts = system_time_to_unix(sc_mtime);
                        if ts > effective_mtime_unix {
                            effective_mtime_unix = ts;
                        }
                    }
                    sidecar_paths.push(sidecar_path);
                }
            }
        }

        candidates.push(ArchiveSqliteCandidate {
            name,
            path,
            sidecar_paths,
            size_bytes,
            effective_mtime_unix,
            is_symlink,
            is_file,
        });
    }

    let age_secs = i64::try_from(max_age_days.saturating_mul(86_400)).unwrap_or(i64::MAX);
    let cutoff_unix = now_unix.saturating_sub(age_secs);
    let plan = plan_archive_sqlite_evictions(&candidates, cutoff_unix);
    report.skipped_non_sqlite = plan.skipped_non_sqlite;
    report.skipped_recent = plan.skipped_recent;

    for target in plan.to_remove {
        if dry_run {
            report.removed_files += 1;
            report.removed_sidecars += target.sidecar_paths.len();
            report.bytes_reclaimed = report.bytes_reclaimed.saturating_add(target.size_bytes);
            report.removed_names.push(target.name);
        } else {
            let mut removed_main = false;
            match fs::remove_file(&target.path) {
                Ok(()) => removed_main = true,
                Err(err) if err.kind() == io::ErrorKind::NotFound => {},
                Err(err) => {
                    tracing::warn!(
                        path = %target.path.display(),
                        error = %err,
                        "failed to remove stale archive sqlite file"
                    );
                },
            }
            if removed_main {
                let mut sidecars_removed = 0_usize;
                for sc in &target.sidecar_paths {
                    if fs::remove_file(sc).is_ok() {
                        sidecars_removed += 1;
                    }
                }
                report.removed_files += 1;
                report.removed_sidecars += sidecars_removed;
                report.bytes_reclaimed = report.bytes_reclaimed.saturating_add(target.size_bytes);
                report.removed_names.push(target.name);
            }
        }
    }

    Ok(report)
}

/// Safely rotate stale `build/*` directories and regular files older than `max_age_days`.
/// Never follows or deletes symlinks.
pub fn prune_stale_build_entries(
    state_dir: &Path,
    max_age_days: u64,
    now_unix: i64,
    dry_run: bool,
) -> Result<BuildDirPruneReport> {
    let build_dir = state_dir.join("build");
    let mut report = BuildDirPruneReport {
        build_dir: build_dir.display().to_string(),
        ..BuildDirPruneReport::default()
    };
    if max_age_days == 0 || !build_dir.exists() {
        return Ok(report);
    }
    let root_meta = fs::symlink_metadata(&build_dir)
        .with_context(|| format!("failed to stat build dir {}", build_dir.display()))?;
    if root_meta.file_type().is_symlink() || !root_meta.is_dir() {
        return Ok(report);
    }

    let read_dir = fs::read_dir(&build_dir)
        .with_context(|| format!("failed to read build dir {}", build_dir.display()))?;
    let mut candidates: Vec<BuildEntryCandidate> = Vec::new();
    for entry_res in read_dir {
        let Ok(entry) = entry_res else {
            continue;
        };
        let name = entry.file_name().to_string_lossy().into_owned();
        let path = entry.path();
        let Ok(meta) = fs::symlink_metadata(&path) else {
            continue;
        };
        let is_symlink = meta.file_type().is_symlink();
        let is_dir = !is_symlink && meta.is_dir();
        let is_file = !is_symlink && meta.is_file();
        let (newest_mtime_unix, size_bytes) = if is_symlink {
            (now_unix, 0)
        } else if is_dir {
            let (mtime, bytes, _) = dir_stats_and_sockets(&path, now_unix);
            (mtime, bytes)
        } else if is_file {
            (meta.modified().map(system_time_to_unix).unwrap_or(now_unix), meta.len())
        } else {
            (now_unix, 0)
        };
        candidates.push(BuildEntryCandidate {
            name,
            path,
            size_bytes,
            newest_mtime_unix,
            is_symlink,
            is_dir,
            is_file,
        });
    }
    report.scanned_entries = candidates.len();

    let age_secs = i64::try_from(max_age_days.saturating_mul(86_400)).unwrap_or(i64::MAX);
    let cutoff_unix = now_unix.saturating_sub(age_secs);
    let plan = plan_build_dir_evictions(&candidates, cutoff_unix);
    report.skipped_symlinks = plan.skipped_symlinks;
    report.skipped_recent = plan.skipped_recent;

    for target in plan.to_remove {
        if dry_run {
            report.removed_entries += 1;
            report.bytes_reclaimed = report.bytes_reclaimed.saturating_add(target.size_bytes);
            report.removed_names.push(target.name);
        } else {
            let res = if target.is_dir {
                fs::remove_dir_all(&target.path)
            } else {
                fs::remove_file(&target.path)
            };
            match res {
                Ok(()) => {
                    report.removed_entries += 1;
                    report.bytes_reclaimed =
                        report.bytes_reclaimed.saturating_add(target.size_bytes);
                    report.removed_names.push(target.name);
                },
                Err(err) if err.kind() == io::ErrorKind::NotFound => {},
                Err(err) => {
                    tracing::warn!(
                        path = %target.path.display(),
                        error = %err,
                        "failed to remove stale build entry"
                    );
                },
            }
        }
    }

    Ok(report)
}

pub fn prune_storage(
    attachment_cache_dir: &Path,
    state_db_path: &Path,
    policy: &StoragePrunePolicy,
    now_unix: i64,
    dry_run: bool,
    protected_paths: &HashSet<PathBuf>,
) -> Result<StoragePruneReport> {
    let state_dir = state_db_path.parent().unwrap_or_else(|| Path::new("."));
    // Run outbox pruning first so any fail-closed `state.sqlite` validation error
    // surfaces before attachments or orphan broker dirs are mutated.
    let outbox =
        prune_orphan_outbox_dirs(state_db_path, policy.max_outbox_age_hours, now_unix, dry_run)?;
    let attachments =
        prune_attachment_cache(attachment_cache_dir, policy, now_unix, dry_run, protected_paths)?;
    let broker_dirs =
        prune_orphan_broker_dirs(state_dir, policy.max_broker_age_days, now_unix, dry_run)?;
    let archive_sqlite = prune_stale_archive_sqlite(
        state_dir,
        policy.max_archive_sqlite_age_days,
        now_unix,
        dry_run,
    )?;
    let build_entries =
        prune_stale_build_entries(state_dir, policy.max_build_age_days, now_unix, dry_run)?;
    Ok(StoragePruneReport {
        dry_run,
        policy: *policy,
        attachment_cache_dir: attachment_cache_dir.display().to_string(),
        state_dir: state_dir.display().to_string(),
        attachments,
        broker_dirs,
        outbox,
        archive_sqlite,
        build_entries,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Write;
    use tempfile::TempDir;

    struct Lcg(u64);
    impl Lcg {
        fn next_u64(&mut self) -> u64 {
            self.0 = self.0.wrapping_mul(6364136223846793005).wrapping_add(1442695040888963407);
            self.0
        }
        fn range(&mut self, max: u64) -> u64 {
            if max == 0 { 0 } else { self.next_u64() % max }
        }
    }

    #[test]
    fn pbt_plan_attachment_evictions_invariants_across_250_random_cases() {
        let mut rng = Lcg(0x5EED_CAFE_1234_5678);
        for case in 0..250 {
            let count = (rng.range(40) + 1) as usize;
            let now: i64 = 1_750_000_000;
            let cutoff =
                if rng.range(3) == 0 { None } else { Some(now - (rng.range(30) as i64) * 86_400) };
            let max_bytes = rng.range(50_000);

            let mut entries = Vec::with_capacity(count);
            for i in 0..count {
                let size_bytes = rng.range(10_000) + 1;
                let age_days = rng.range(45) as i64;
                let mtime_unix = now - age_days * 86_400 - (rng.range(1000) as i64);
                let protected = rng.range(5) == 0;
                entries.push(AttachmentEntry {
                    path: PathBuf::from(format!("/cache/acc/f_{case}_{i}.bin")),
                    size_bytes,
                    mtime_unix,
                    protected,
                });
            }

            let plan = plan_attachment_evictions(&entries, max_bytes, cutoff);
            let removed_set: HashSet<&PathBuf> = plan.to_remove.iter().map(|e| &e.path).collect();

            // 1. Protected files are NEVER evicted.
            for e in &entries {
                if e.protected {
                    assert!(!removed_set.contains(&e.path), "case {case}: protected file evicted");
                }
            }

            // 2. All expired unprotected files are evicted.
            if let Some(c) = cutoff {
                for e in &entries {
                    if !e.protected && e.mtime_unix < c {
                        assert!(removed_set.contains(&e.path), "case {case}: expired file missed");
                    }
                }
            }

            // 3. Budget conservation: if protected bytes <= max_bytes (and max_bytes > 0),
            //    remaining bytes MUST be <= max_bytes.
            let protected_sum: u64 =
                entries.iter().filter(|e| e.protected).map(|e| e.size_bytes).sum();
            if max_bytes > 0 && protected_sum <= max_bytes {
                assert!(
                    plan.bytes_remaining <= max_bytes,
                    "case {case}: remaining {} > max_bytes {}",
                    plan.bytes_remaining,
                    max_bytes
                );
            }

            // 4. Oldest-first monotonicity among non-expired unprotected entries.
            let max_evicted_mtime = plan
                .to_remove
                .iter()
                .filter(|e| cutoff.is_none_or(|c| e.mtime_unix >= c))
                .map(|e| e.mtime_unix)
                .max();
            let min_kept_mtime = entries
                .iter()
                .filter(|e| !e.protected && !removed_set.contains(&e.path))
                .map(|e| e.mtime_unix)
                .min();
            if let (Some(ev), Some(kept)) = (max_evicted_mtime, min_kept_mtime) {
                assert!(ev <= kept, "case {case}: newer file ({ev}) evicted before older ({kept})");
            }

            // 5. Idempotence: re-planning on surviving entries removes nothing.
            let survivors: Vec<AttachmentEntry> =
                entries.into_iter().filter(|e| !removed_set.contains(&e.path)).collect();
            let second = plan_attachment_evictions(&survivors, max_bytes, cutoff);
            assert!(second.to_remove.is_empty(), "case {case}: second plan not idempotent");
        }
    }

    #[test]
    fn prune_attachment_cache_enforces_byte_budget_and_preserves_protected_paths() {
        let tmp = TempDir::new().unwrap();
        let acc = tmp.path().join("acc1");
        let recovery = acc.join("delete-recovery-abc");
        fs::create_dir_all(&recovery).unwrap();

        let f_old = acc.join("old.bin");
        let f_new = acc.join("new.bin");
        let f_part = acc.join(".inflight.part");
        let f_rec = recovery.join("saved.bin");
        let f_pinned = acc.join("pinned.bin");

        fs::write(&f_old, vec![1u8; 4096]).unwrap();
        fs::write(&f_new, vec![2u8; 4096]).unwrap();
        fs::write(&f_part, vec![3u8; 4096]).unwrap();
        fs::write(&f_rec, vec![4u8; 4096]).unwrap();
        fs::write(&f_pinned, vec![5u8; 4096]).unwrap();

        let now = now_unix_secs();
        let old_time =
            SystemTime::UNIX_EPOCH + std::time::Duration::from_secs((now - 10 * 86_400) as u64);
        let mid_time =
            SystemTime::UNIX_EPOCH + std::time::Duration::from_secs((now - 2 * 86_400) as u64);
        fs::File::options().write(true).open(&f_old).unwrap().set_modified(old_time).unwrap();
        fs::File::options().write(true).open(&f_pinned).unwrap().set_modified(old_time).unwrap();
        fs::File::options().write(true).open(&f_new).unwrap().set_modified(mid_time).unwrap();

        let mut protected = HashSet::new();
        protected.insert(f_pinned.clone());

        let policy = StoragePrunePolicy {
            max_attachment_bytes: 16_384, // fits 4 files, so 1 unprotected oldest (`f_old`) must go
            max_attachment_age_days: 30,
            max_broker_age_days: 7,
            max_outbox_age_hours: 72,
            ..StoragePrunePolicy::default()
        };

        let dry = prune_attachment_cache(tmp.path(), &policy, now, true, &protected).unwrap();
        assert_eq!(dry.files_removed, 1);
        assert!(f_old.exists(), "dry-run must not delete files");

        let real = prune_attachment_cache(tmp.path(), &policy, now, false, &protected).unwrap();
        assert_eq!(real.files_removed, 1);
        assert!(!f_old.exists(), "oldest unprotected file must be evicted");
        assert!(f_new.exists(), "newer file within budget must stay");
        assert!(f_part.exists(), "fresh .part file must stay");
        assert!(f_rec.exists(), "delete-recovery-* file must stay");
        assert!(f_pinned.exists(), "explicitly protected file must stay");
    }

    #[test]
    fn prune_orphan_broker_dirs_skips_canonical_recent_and_locked_and_removes_stale_orphan() {
        let tmp = TempDir::new().unwrap();
        let canonical = tmp.path().join("broker");
        let stale_orphan = tmp.path().join("broker-old-orphan-123");
        let recent_broker = tmp.path().join("broker-recent-456");
        let locked_broker = tmp.path().join("broker-locked-789");

        for d in [&canonical, &stale_orphan, &recent_broker, &locked_broker] {
            fs::create_dir_all(d).unwrap();
            let mut f = fs::File::create(d.join("daemon.lock")).unwrap();
            let _ = f.write_all(b"");
        }

        let now = now_unix_secs();
        let stale_time =
            SystemTime::UNIX_EPOCH + std::time::Duration::from_secs((now - 15 * 86_400) as u64);
        for d in [&canonical, &stale_orphan, &locked_broker] {
            fs::File::options()
                .write(true)
                .open(d.join("daemon.lock"))
                .unwrap()
                .set_modified(stale_time)
                .unwrap();
            let _ = filetime_set_dir_mtime(d, stale_time);
        }

        // Hold an exclusive lock on `locked_broker/daemon.lock` to simulate a live daemon.
        let held_lock = OpenOptions::new()
            .read(true)
            .write(true)
            .open(locked_broker.join("daemon.lock"))
            .unwrap();
        held_lock.try_lock_exclusive().unwrap();

        let report = prune_orphan_broker_dirs(tmp.path(), 7, now, false).unwrap();
        assert_eq!(report.scanned_dirs, 3, "canonical `broker` must not even be scanned");
        assert_eq!(report.removed_dirs, 1);
        assert_eq!(report.skipped_recent, 1);
        assert_eq!(report.skipped_active_lock, 1);
        assert_eq!(report.removed_names, vec!["broker-old-orphan-123".to_string()]);

        assert!(canonical.exists(), "canonical `broker` must never be deleted");
        assert!(recent_broker.exists(), "recent `broker-*` must stay");
        assert!(locked_broker.exists(), "locked `broker-*` must stay");
        assert!(!stale_orphan.exists(), "stale unlocked orphan `broker-*` must be deleted");

        drop(held_lock);
    }

    fn filetime_set_dir_mtime(dir: &Path, time: SystemTime) -> io::Result<()> {
        let f = OpenOptions::new().read(true).open(dir)?;
        f.set_modified(time)
    }

    fn setup_state_db_for_outbox_tests(state_db: &Path) -> Connection {
        let conn = Connection::open(state_db).unwrap();
        conn.execute_batch(
            "CREATE TABLE prepared_mutations (
                 mutation_id TEXT PRIMARY KEY,
                 action_json TEXT NOT NULL,
                 state TEXT NOT NULL
             );
             CREATE TABLE mutation_approvals (
                 approval_id TEXT PRIMARY KEY,
                 mutation_id TEXT NOT NULL,
                 state TEXT NOT NULL
             );
             CREATE TABLE mutation_batch_approvals (
                 batch_approval_id TEXT PRIMARY KEY,
                 state TEXT NOT NULL
             );
             CREATE TABLE mutation_batch_approval_items (
                 batch_approval_id TEXT NOT NULL,
                 item_index INTEGER NOT NULL,
                 approval_id TEXT NOT NULL,
                 mutation_id TEXT NOT NULL
             );",
        )
        .unwrap();
        conn
    }

    fn create_outbox_entry(
        outbox_dir: &Path,
        name: &str,
        size: usize,
        mtime: SystemTime,
    ) -> PathBuf {
        let dir = outbox_dir.join(name);
        fs::create_dir_all(&dir).unwrap();
        let file_path = dir.join("payload.bin");
        fs::write(&file_path, vec![0xAB; size]).unwrap();
        fs::File::options().write(true).open(&file_path).unwrap().set_modified(mtime).unwrap();
        // Match production `restrict_immutable_file` (0o400) on outbox snapshots.
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            fs::set_permissions(&file_path, fs::Permissions::from_mode(0o400)).unwrap();
        }
        let _ = filetime_set_dir_mtime(&dir, mtime);
        dir
    }

    #[test]
    fn prune_orphan_outbox_dirs_preserves_active_recent_non_uuid_and_removes_stale_orphans_with_0400_files()
     {
        let tmp = TempDir::new().unwrap();
        let state_db = tmp.path().join("state.sqlite");
        let outbox = state_db.with_extension("outbox");
        fs::create_dir_all(&outbox).unwrap();

        let conn = setup_state_db_for_outbox_tests(&state_db);
        let id_orphan_stale = Uuid::new_v4().to_string();
        let id_applied_stale = Uuid::new_v4().to_string();
        let id_active_prepared = Uuid::new_v4().to_string();
        let id_active_approval = Uuid::new_v4().to_string();
        let id_active_batch = Uuid::new_v4().to_string();
        let id_orphan_recent = Uuid::new_v4().to_string();

        conn.execute(
            "INSERT INTO prepared_mutations VALUES (?1, ?2, 'applied')",
            rusqlite::params![
                "mut-applied",
                format!(
                    r#"{{"kind":"send_file","artifact":{{"artifact_id":"{id_applied_stale}"}}}}"#
                )
            ],
        )
        .unwrap();
        conn.execute(
            "INSERT INTO prepared_mutations VALUES (?1, ?2, 'prepared')",
            rusqlite::params![
                "mut-active",
                format!(
                    r#"{{"kind":"send_file","artifact":{{"artifact_id":"{id_active_prepared}"}}}}"#
                )
            ],
        )
        .unwrap();
        conn.execute(
            "INSERT INTO prepared_mutations VALUES (?1, ?2, 'applied')",
            rusqlite::params![
                "mut-appr",
                format!(r#"{{"kind":"send_album","items":[{{"artifact":{{"artifact_id":"{id_active_approval}"}}}}]}}"#)
            ],
        )
        .unwrap();
        conn.execute(
            "INSERT INTO mutation_approvals VALUES ('appr-1', 'mut-appr', 'outcome_unknown')",
            [],
        )
        .unwrap();
        conn.execute(
            "INSERT INTO prepared_mutations VALUES (?1, ?2, 'applied')",
            rusqlite::params![
                "mut-batch",
                format!(
                    r#"{{"kind":"send_file","artifact":{{"artifact_id":"{id_active_batch}"}}}}"#
                )
            ],
        )
        .unwrap();
        conn.execute(
            "INSERT INTO mutation_batch_approvals VALUES ('batch-1', 'partially_applied')",
            [],
        )
        .unwrap();
        conn.execute(
            "INSERT INTO mutation_batch_approval_items VALUES ('batch-1', 0, 'appr-b1', 'mut-batch')",
            [],
        )
        .unwrap();
        drop(conn);

        let now = now_unix_secs();
        let stale_time =
            SystemTime::UNIX_EPOCH + std::time::Duration::from_secs((now - 96 * 3600) as u64);
        let recent_time =
            SystemTime::UNIX_EPOCH + std::time::Duration::from_secs((now - 12 * 3600) as u64);

        let d_orphan_stale = create_outbox_entry(&outbox, &id_orphan_stale, 8192, stale_time);
        let d_applied_stale = create_outbox_entry(&outbox, &id_applied_stale, 4096, stale_time);
        let d_active_prepared = create_outbox_entry(&outbox, &id_active_prepared, 4096, stale_time);
        let d_active_approval = create_outbox_entry(&outbox, &id_active_approval, 4096, stale_time);
        let d_active_batch = create_outbox_entry(&outbox, &id_active_batch, 4096, stale_time);
        let d_orphan_recent = create_outbox_entry(&outbox, &id_orphan_recent, 4096, recent_time);
        let d_non_uuid = create_outbox_entry(&outbox, "not-a-uuid-keep-me", 4096, stale_time);

        // Dry run deletes nothing.
        let dry = prune_orphan_outbox_dirs(&state_db, 72, now, true).unwrap();
        assert_eq!(dry.removed_dirs, 2);
        assert_eq!(dry.skipped_active, 3);
        assert_eq!(dry.skipped_recent, 1);
        assert_eq!(dry.skipped_non_uuid, 1);
        assert_eq!(dry.bytes_reclaimed, 8192 + 4096);
        assert!(d_orphan_stale.exists());
        assert!(d_applied_stale.exists());

        // Live run deletes ONLY stale orphan + stale applied dirs (even with 0o400 immutable files).
        let live = prune_orphan_outbox_dirs(&state_db, 72, now, false).unwrap();
        assert_eq!(live.removed_dirs, 2);
        assert_eq!(live.skipped_active, 3);
        assert_eq!(live.skipped_recent, 1);
        assert_eq!(live.skipped_non_uuid, 1);
        assert_eq!(live.bytes_reclaimed, 8192 + 4096);
        assert!(!d_orphan_stale.exists(), "stale orphan outbox dir must be removed");
        assert!(!d_applied_stale.exists(), "stale applied outbox dir must be removed");
        assert!(d_active_prepared.exists(), "active prepared_mutations artifact must survive");
        assert!(d_active_approval.exists(), "active mutation_approvals artifact must survive");
        assert!(d_active_batch.exists(), "active mutation_batch_approvals artifact must survive");
        assert!(d_orphan_recent.exists(), "recent (<72h) outbox dir must survive");
        assert!(d_non_uuid.exists(), "non-UUID directory must never be deleted");

        // Second pass is idempotent.
        let second = prune_orphan_outbox_dirs(&state_db, 72, now, false).unwrap();
        assert_eq!(second.removed_dirs, 0);
        assert_eq!(second.bytes_reclaimed, 0);
    }

    #[test]
    fn prune_orphan_outbox_dirs_fails_closed_when_state_db_missing_or_corrupt() {
        let tmp = TempDir::new().unwrap();
        let state_db = tmp.path().join("state.sqlite");
        let outbox = state_db.with_extension("outbox");
        fs::create_dir_all(&outbox).unwrap();

        let now = now_unix_secs();
        let stale_time =
            SystemTime::UNIX_EPOCH + std::time::Duration::from_secs((now - 120 * 3600) as u64);
        let id = Uuid::new_v4().to_string();
        let dir = create_outbox_entry(&outbox, &id, 2048, stale_time);

        // 1. Missing state.sqlite -> must fail closed and delete nothing.
        assert!(prune_orphan_outbox_dirs(&state_db, 72, now, false).is_err());
        assert!(dir.exists(), "missing state.sqlite must never allow outbox deletion");

        // 2. Corrupt state.sqlite -> must fail closed and delete nothing.
        fs::write(&state_db, b"not a sqlite database at all").unwrap();
        assert!(prune_orphan_outbox_dirs(&state_db, 72, now, false).is_err());
        assert!(dir.exists(), "corrupt state.sqlite must never allow outbox deletion");

        // 3. Valid SQLite DB missing prepared_mutations table -> must fail closed.
        let _ = fs::remove_file(&state_db);
        {
            let empty_conn = Connection::open(&state_db).unwrap();
            empty_conn.execute_batch("CREATE TABLE unrelated (id INTEGER PRIMARY KEY);").unwrap();
        }
        assert!(prune_orphan_outbox_dirs(&state_db, 72, now, false).is_err());
        assert!(dir.exists(), "state.sqlite without prepared_mutations must fail closed");

        // 4. Malformed action_json in prepared_mutations (even applied) -> must fail closed.
        let _ = fs::remove_file(&state_db);
        {
            let conn = setup_state_db_for_outbox_tests(&state_db);
            conn.execute(
                "INSERT INTO prepared_mutations VALUES ('mut-bad', '{not-valid-json', 'applied')",
                [],
            )
            .unwrap();
        }
        assert!(prune_orphan_outbox_dirs(&state_db, 72, now, false).is_err());
        assert!(dir.exists(), "malformed action_json must fail closed and delete nothing");
    }

    #[test]
    fn prune_orphan_outbox_dirs_preserves_applied_delete_messages_restore_snapshots() {
        let tmp = TempDir::new().unwrap();
        let state_db = tmp.path().join("state.sqlite");
        let outbox = state_db.with_extension("outbox");
        fs::create_dir_all(&outbox).unwrap();

        let conn = setup_state_db_for_outbox_tests(&state_db);
        let id_restore_file = Uuid::new_v4().to_string();
        let id_restore_voice = Uuid::new_v4().to_string();
        let id_restore_video_note = Uuid::new_v4().to_string();
        let id_applied_send = Uuid::new_v4().to_string();

        conn.execute(
            "INSERT INTO prepared_mutations VALUES (?1, ?2, 'applied')",
            rusqlite::params![
                "mut-delete-applied",
                format!(
                    r#"{{"kind":"delete_messages","chat_id":"-100123","revoke":true,"messages":[
                        {{"message_id":1,"restore":{{"body_html":"a","media":{{"kind":"file","artifact":{{"artifact_id":"{id_restore_file}","file_name":"a.jpg","size_bytes":10}}}}}}}},
                        {{"message_id":2,"restore":{{"body_html":"b","media":{{"kind":"voice","artifact":{{"artifact_id":"{id_restore_voice}","file_name":"b.ogg","size_bytes":10}}}}}}}},
                        {{"message_id":3,"restore":{{"body_html":"c","media":{{"kind":"video_note","artifact":{{"artifact_id":"{id_restore_video_note}","file_name":"c.mp4","size_bytes":10}}}}}}}}
                    ]}}"#
                )
            ],
        )
        .unwrap();
        conn.execute(
            "INSERT INTO mutation_approvals VALUES ('appr-del', 'mut-delete-applied', 'applied')",
            [],
        )
        .unwrap();
        conn.execute(
            "INSERT INTO prepared_mutations VALUES (?1, ?2, 'applied')",
            rusqlite::params![
                "mut-send-applied",
                format!(
                    r#"{{"kind":"send_file","artifact":{{"artifact_id":"{id_applied_send}"}}}}"#
                )
            ],
        )
        .unwrap();
        drop(conn);

        let now = now_unix_secs();
        let very_old =
            SystemTime::UNIX_EPOCH + std::time::Duration::from_secs((now - 240 * 3600) as u64);
        let d_file = create_outbox_entry(&outbox, &id_restore_file, 4096, very_old);
        let d_voice = create_outbox_entry(&outbox, &id_restore_voice, 2048, very_old);
        let d_vnote = create_outbox_entry(&outbox, &id_restore_video_note, 1024, very_old);
        let d_send = create_outbox_entry(&outbox, &id_applied_send, 8192, very_old);

        let report = prune_orphan_outbox_dirs(&state_db, 72, now, false).unwrap();
        assert_eq!(report.removed_dirs, 1);
        assert_eq!(report.skipped_active, 3);
        assert_eq!(report.removed_names, vec![id_applied_send]);
        assert!(d_file.exists(), "applied DeleteMessages file restore snapshot must survive");
        assert!(d_voice.exists(), "applied DeleteMessages voice restore snapshot must survive");
        assert!(
            d_vnote.exists(),
            "applied DeleteMessages video_note restore snapshot must survive"
        );
        assert!(!d_send.exists(), "stale applied send_file artifact must be reclaimed");
    }

    #[test]
    fn is_canonical_uuid_str_rejects_non_canonical_variants() {
        let lower = Uuid::new_v4().to_string();
        assert!(is_canonical_uuid_str(&lower));
        assert!(!is_canonical_uuid_str(&lower.to_uppercase()));
        assert!(!is_canonical_uuid_str(&lower.replace('-', "")));
        assert!(!is_canonical_uuid_str(&format!("{{{lower}}}")));
        assert!(!is_canonical_uuid_str(&format!("../{lower}")));
        assert!(!is_canonical_uuid_str(&format!(" {lower} ")));
        assert!(!is_canonical_uuid_str(""));
        assert!(!is_canonical_uuid_str("not-a-uuid"));
    }

    #[test]
    fn prune_orphan_outbox_dirs_zero_age_disables_gc_without_opening_state_db() {
        let tmp = TempDir::new().unwrap();
        let state_db = tmp.path().join("missing-state.sqlite");
        let outbox = state_db.with_extension("outbox");
        fs::create_dir_all(&outbox).unwrap();

        let now = now_unix_secs();
        let stale =
            SystemTime::UNIX_EPOCH + std::time::Duration::from_secs((now - 200 * 3600) as u64);
        let id = Uuid::new_v4().to_string();
        let dir = create_outbox_entry(&outbox, &id, 1024, stale);

        let report = prune_orphan_outbox_dirs(&state_db, 0, now, false).unwrap();
        assert_eq!(report.removed_dirs, 0);
        assert_eq!(report.scanned_entries, 0);
        assert!(dir.exists());
    }

    #[cfg(unix)]
    #[test]
    fn prune_orphan_outbox_dirs_never_follows_root_entry_or_nested_symlinks_and_tracks_remove_failures()
     {
        use std::os::unix::fs::{PermissionsExt, symlink};

        let tmp = TempDir::new().unwrap();
        let now = now_unix_secs();
        let stale =
            SystemTime::UNIX_EPOCH + std::time::Duration::from_secs((now - 120 * 3600) as u64);

        // Case A: outbox root itself is a symlink -> untouched.
        {
            let target_dir = tmp.path().join("real-target-root");
            let state_db = tmp.path().join("root-sym.sqlite");
            let conn = setup_state_db_for_outbox_tests(&state_db);
            drop(conn);
            let id = Uuid::new_v4().to_string();
            let victim = create_outbox_entry(&target_dir, &id, 1024, stale);
            symlink(&target_dir, state_db.with_extension("outbox")).unwrap();

            let report = prune_orphan_outbox_dirs(&state_db, 72, now, false).unwrap();
            assert_eq!(report.removed_dirs, 0);
            assert!(victim.exists(), "symlinked outbox root target must never be modified");
        }

        // Case B: entry symlink, nested symlink, and non-removable 0o500 directory.
        {
            let state_db = tmp.path().join("entries.sqlite");
            let conn = setup_state_db_for_outbox_tests(&state_db);
            drop(conn);
            let outbox = state_db.with_extension("outbox");
            fs::create_dir_all(&outbox).unwrap();

            let external = tmp.path().join("external-dir");
            fs::create_dir_all(&external).unwrap();
            fs::write(external.join("keep.txt"), b"keep").unwrap();

            // Entry symlink with canonical UUID name.
            let id_entry_sym = Uuid::new_v4().to_string();
            symlink(&external, outbox.join(&id_entry_sym)).unwrap();

            // Nested symlink inside a stale canonical UUID directory.
            let id_nested_sym = Uuid::new_v4().to_string();
            let d_nested = create_outbox_entry(&outbox, &id_nested_sym, 512, stale);
            symlink(&external, d_nested.join("escape-link")).unwrap();
            let _ = filetime_set_dir_mtime(&d_nested, stale);

            // Unremovable directory (0o500 with file inside -> EACCES on unlink).
            let id_unremovable = Uuid::new_v4().to_string();
            let d_unremovable = create_outbox_entry(&outbox, &id_unremovable, 512, stale);
            fs::set_permissions(&d_unremovable, fs::Permissions::from_mode(0o500)).unwrap();

            let report = prune_orphan_outbox_dirs(&state_db, 72, now, false).unwrap();
            // Restore permissions immediately so TempDir cleanup always succeeds.
            let _ = fs::set_permissions(&d_unremovable, fs::Permissions::from_mode(0o700));

            assert_eq!(report.removed_dirs, 0);
            assert_eq!(
                report.skipped_non_uuid, 1,
                "entry symlink must be skipped as non-dir/symlink"
            );
            assert_eq!(report.skipped_recent, 1, "nested symlink must fail closed as recent");
            assert_eq!(report.failed_dirs, 1, "EACCES failure must be counted in failed_dirs");
            assert!(external.join("keep.txt").exists());
            assert!(d_nested.exists());
            assert!(d_unremovable.exists());
        }
    }

    mod outbox_proptests {
        use super::*;
        use proptest::prelude::*;

        proptest! {
            #![proptest_config(ProptestConfig::with_cases(120))]

            #[test]
            fn pbt_plan_outbox_evictions_enforces_safety_monotonicity_boundaries_and_idempotence(
                specs in proptest::collection::vec(
                    (
                        0u8..6,                 // name flavor (canonical, upper, compact, traversal, plain, duplicate-pool)
                        any::<bool>(),          // active in ledger?
                        any::<bool>(),          // symlink?
                        any::<bool>(),          // is_dir?
                        0u8..5,                 // timestamp flavor (cutoff-1, cutoff, cutoff+1, older, newer)
                        1u64..100_000,          // size_bytes
                    ),
                    1..40,
                )
            ) {
                let now: i64 = 1_800_000_000;
                let cutoff = now - 72 * 3600;
                let mut active = HashSet::new();
                let mut candidates = Vec::with_capacity(specs.len());

                let shared_dup_uuid =
                    Uuid::from_u128(0x2000_0000_0000_4000_8000_0000_0000_0001u128).to_string();

                for (idx, (name_kind, is_active, is_symlink, is_dir, ts_kind, size_bytes)) in
                    specs.into_iter().enumerate()
                {
                    let base_uuid =
                        Uuid::from_u128(0x1000_0000_0000_4000_8000_0000_0000_0000u128 + idx as u128)
                            .to_string();
                    let name = match name_kind {
                        0 => base_uuid,
                        1 => base_uuid.to_uppercase(),
                        2 => base_uuid.replace('-', ""),
                        3 => format!("../{base_uuid}"),
                        4 => format!("stray-entry-{idx}"),
                        _ => shared_dup_uuid.clone(),
                    };
                    let newest_mtime_unix = match ts_kind {
                        0 => cutoff - 1,
                        1 => cutoff,
                        2 => cutoff + 1,
                        3 => cutoff - (3600 * ((idx as i64) + 2)),
                        _ => cutoff + (3600 * ((idx as i64) + 2)),
                    };
                    if is_active {
                        active.insert(name.clone());
                    }
                    candidates.push(OutboxDirCandidate {
                        path: PathBuf::from(format!("/outbox/{idx}/{name}")),
                        is_canonical_uuid: is_canonical_uuid_str(&name),
                        name,
                        size_bytes,
                        newest_mtime_unix,
                        is_symlink,
                        is_dir,
                    });
                }

                let plan = plan_outbox_evictions(&candidates, &active, cutoff);

                // 1. Output is deterministically sorted by name ascending.
                for pair in plan.to_remove.windows(2) {
                    prop_assert!(pair[0].name <= pair[1].name);
                }

                // 2. Independent safety oracle on every evicted candidate:
                //    must be a valid 36-char lowercase hyphenated UUID, non-symlink dir,
                //    strictly absent from `active`, and strictly older than `cutoff`.
                for evicted in &plan.to_remove {
                    let parsed = Uuid::parse_str(&evicted.name).expect("evicted name must parse as UUID");
                    let canonical = parsed.to_string();
                    prop_assert_eq!(evicted.name.len(), 36);
                    prop_assert_eq!(canonical.as_str(), evicted.name.as_str());
                    prop_assert!(!evicted.is_symlink && evicted.is_dir);
                    prop_assert!(!active.contains(&evicted.name));
                    prop_assert!(evicted.newest_mtime_unix < cutoff);
                }

                // 3. Exact byte conservation & partition accounting.
                let sum_bytes: u64 = plan
                    .to_remove
                    .iter()
                    .map(|c| c.size_bytes)
                    .fold(0u64, u64::saturating_add);
                prop_assert_eq!(plan.bytes_to_reclaim, sum_bytes);
                prop_assert_eq!(
                    plan.to_remove.len() + plan.skipped_non_uuid + plan.skipped_active + plan.skipped_recent,
                    candidates.len()
                );

                // 4. Exact boundary safety: no candidate with mtime == cutoff is evicted.
                for evicted in &plan.to_remove {
                    prop_assert_ne!(evicted.newest_mtime_unix, cutoff);
                }

                // 5. Monotonicity in active protection: adding an evicted name to `active`
                //    strictly removes it from the eviction plan without adding new victims.
                if let Some(first_victim) = plan.to_remove.first() {
                    let mut expanded_active = active.clone();
                    expanded_active.insert(first_victim.name.clone());
                    let stricter_plan = plan_outbox_evictions(&candidates, &expanded_active, cutoff);
                    prop_assert!(stricter_plan.to_remove.len() < plan.to_remove.len());
                    prop_assert!(stricter_plan.to_remove.iter().all(|c| c.name != first_victim.name));
                }

                // 6. Monotonicity in cutoff: an older cutoff never evicts more paths.
                let stricter_cutoff_plan = plan_outbox_evictions(&candidates, &active, cutoff - 3600);
                let base_paths: HashSet<&PathBuf> = plan.to_remove.iter().map(|c| &c.path).collect();
                for evicted in &stricter_cutoff_plan.to_remove {
                    prop_assert!(base_paths.contains(&evicted.path));
                }

                // 7. Idempotence on surviving candidates (filtered by unique path so duplicates work).
                let survivors: Vec<OutboxDirCandidate> = candidates
                    .iter()
                    .filter(|c| !base_paths.contains(&c.path))
                    .cloned()
                    .collect();
                let second = plan_outbox_evictions(&survivors, &active, cutoff);
                prop_assert!(second.to_remove.is_empty());
                prop_assert_eq!(second.bytes_to_reclaim, 0);
            }

            #[test]
            fn pbt_plan_outbox_evictions_with_policy_enforces_active_safety_ttl_lru_and_idempotence(
                specs in proptest::collection::vec(
                    (
                        0u8..5,                 // role: 0=active, 1=applied_restore(old), 2=applied_restore(fresh), 3=orphan(old), 4=orphan(fresh)
                        any::<bool>(),          // has ledger created_at?
                        0u8..4,                 // entry flavor: 0..2=valid uuid dir, 2=non-uuid, 3=symlink
                        1024u64..100_000,       // size_bytes
                        0i64..20,               // age jitter days
                    ),
                    1..40,
                ),
                max_outbox_bytes in prop_oneof![Just(0u64), 1u64..350_000u64],
            ) {
                let now: i64 = 1_800_000_000;
                let orphan_cutoff = now - 72 * 3600;
                let restore_cutoff = now - 14 * 86_400;

                let mut active = HashSet::new();
                let mut applied_restores: HashMap<String, Option<i64>> = HashMap::new();
                let mut candidates = Vec::with_capacity(specs.len());

                for (idx, (role, has_created_at, flavor, size_bytes, jitter_days)) in
                    specs.into_iter().enumerate()
                {
                    let base_uuid =
                        Uuid::from_u128(0x3000_0000_0000_4000_8000_0000_0000_0000u128 + idx as u128)
                            .to_string();
                    let (name, is_symlink, is_dir) = match flavor {
                        0 | 1 => (base_uuid, false, true),
                        2 => (format!("non-uuid-{idx}"), false, true),
                        _ => (base_uuid, true, false),
                    };
                    let (mtime, created_at) = match role {
                        0 => (now - (20 + jitter_days) * 86_400, Some(now - (20 + jitter_days) * 86_400)),
                        1 => {
                            let ts = restore_cutoff - (1 + jitter_days) * 86_400;
                            (ts, if has_created_at { Some(ts - 3600) } else { None })
                        },
                        2 => {
                            let ts = restore_cutoff + (1 + (jitter_days % 12)) * 86_400;
                            (ts, if has_created_at { Some(ts) } else { None })
                        },
                        3 => (orphan_cutoff - (1 + jitter_days) * 3600, None),
                        _ => (orphan_cutoff + (1 + jitter_days) * 3600, None),
                    };
                    if role == 0 {
                        active.insert(name.clone());
                    } else if role == 1 || role == 2 {
                        applied_restores.insert(name.clone(), created_at);
                    }
                    candidates.push(OutboxDirCandidate {
                        path: PathBuf::from(format!("/outbox/{idx}/{name}")),
                        is_canonical_uuid: is_canonical_uuid_str(&name),
                        name,
                        size_bytes,
                        newest_mtime_unix: mtime,
                        is_symlink,
                        is_dir,
                    });
                }

                let plan = plan_outbox_evictions_with_policy(
                    &candidates,
                    &active,
                    &applied_restores,
                    Some(orphan_cutoff),
                    Some(restore_cutoff),
                    max_outbox_bytes,
                );

                // 1. Active IDs, symlinks, non-dirs, and non-UUID entries are NEVER evicted.
                for evicted in &plan.to_remove {
                    prop_assert!(!evicted.is_symlink && evicted.is_dir && evicted.is_canonical_uuid);
                    prop_assert!(!active.contains(&evicted.name));
                }

                // 2. Partition accounting and exact byte conservation across valid UUID dirs.
                prop_assert_eq!(
                    plan.to_remove.len() + plan.skipped_non_uuid + plan.skipped_active + plan.skipped_recent,
                    candidates.len()
                );
                let total_uuid_bytes: u64 = candidates
                    .iter()
                    .filter(|c| !c.is_symlink && c.is_dir && c.is_canonical_uuid)
                    .map(|c| c.size_bytes)
                    .fold(0u64, u64::saturating_add);
                prop_assert_eq!(
                    plan.bytes_to_reclaim.saturating_add(plan.bytes_remaining),
                    total_uuid_bytes
                );

                // 3. When max_outbox_bytes > 0, either bytes_remaining <= max_outbox_bytes
                //    OR zero applied restore snapshots survived.
                if max_outbox_bytes > 0 {
                    prop_assert!(
                        plan.bytes_remaining <= max_outbox_bytes || plan.skipped_restore_fresh == 0
                    );
                }

                // 4. LRU order: no over-budget evicted restore snapshot is strictly newer than
                //    any surviving fresh restore snapshot.
                let removed_names: HashSet<&str> =
                    plan.to_remove.iter().map(|c| c.name.as_str()).collect();
                let effective_ts = |c: &OutboxDirCandidate| -> i64 {
                    match applied_restores.get(&c.name).copied().flatten() {
                        Some(ts) => ts.max(c.newest_mtime_unix),
                        None => c.newest_mtime_unix,
                    }
                };
                let max_evicted_fresh_ts = plan
                    .to_remove
                    .iter()
                    .filter(|c| {
                        applied_restores.contains_key(&c.name) && effective_ts(c) >= restore_cutoff
                    })
                    .map(&effective_ts)
                    .max();
                let min_surviving_restore_ts = candidates
                    .iter()
                    .filter(|c| {
                        !c.is_symlink
                            && c.is_dir
                            && c.is_canonical_uuid
                            && !active.contains(&c.name)
                            && applied_restores.contains_key(&c.name)
                            && !removed_names.contains(c.name.as_str())
                    })
                    .map(&effective_ts)
                    .min();
                if let (Some(max_evicted), Some(min_kept)) =
                    (max_evicted_fresh_ts, min_surviving_restore_ts)
                {
                    prop_assert!(max_evicted <= min_kept);
                }

                // 5. Idempotence on surviving candidates.
                let removed_paths: HashSet<&PathBuf> = plan.to_remove.iter().map(|c| &c.path).collect();
                let survivors: Vec<OutboxDirCandidate> = candidates
                    .iter()
                    .filter(|c| !removed_paths.contains(&c.path))
                    .cloned()
                    .collect();
                let second = plan_outbox_evictions_with_policy(
                    &survivors,
                    &active,
                    &applied_restores,
                    Some(orphan_cutoff),
                    Some(restore_cutoff),
                    max_outbox_bytes,
                );
                prop_assert!(second.to_remove.is_empty());
                prop_assert_eq!(second.bytes_to_reclaim, 0);
            }
        }
    }

    #[test]
    fn prune_orphan_outbox_dirs_with_policy_evicts_expired_and_over_budget_applied_restores_while_protecting_pending()
     {
        let tmp = TempDir::new().unwrap();
        let state_db = tmp.path().join("state.sqlite");
        let outbox = state_db.with_extension("outbox");
        fs::create_dir_all(&outbox).unwrap();

        let conn = Connection::open(&state_db).unwrap();
        conn.execute_batch(
            "CREATE TABLE prepared_mutations (
                mutation_id TEXT PRIMARY KEY,
                action_json TEXT NOT NULL,
                state TEXT NOT NULL,
                created_at INTEGER NOT NULL
             );
             CREATE TABLE mutation_approvals (
                approval_id TEXT PRIMARY KEY,
                mutation_id TEXT NOT NULL,
                state TEXT NOT NULL
             );",
        )
        .unwrap();

        let now = now_unix_secs();
        let id_pending_old = Uuid::new_v4().to_string();
        let id_restore_expired = Uuid::new_v4().to_string();
        let id_restore_lru_victim = Uuid::new_v4().to_string();
        let id_restore_newest = Uuid::new_v4().to_string();

        let del_json = |artifact_id: &str| {
            format!(
                r#"{{"kind":"delete_messages","chat_id":"-100123","revoke":true,"messages":[
                    {{"message_id":1,"restore":{{"body_html":"a","media":{{"kind":"file","artifact":{{"artifact_id":"{artifact_id}","file_name":"a.jpg","size_bytes":10}}}}}}}}
                ]}}"#
            )
        };

        // Pending mutation (20 days old): MUST survive both 14d TTL and tight byte cap!
        conn.execute(
            "INSERT INTO prepared_mutations VALUES (?1, ?2, 'prepared', ?3)",
            rusqlite::params!["mut-pending", del_json(&id_pending_old), now - 20 * 86_400],
        )
        .unwrap();
        // Applied delete_messages #1 (16 days old): MUST be evicted by 14d TTL.
        conn.execute(
            "INSERT INTO prepared_mutations VALUES (?1, ?2, 'applied', ?3)",
            rusqlite::params!["mut-expired", del_json(&id_restore_expired), now - 16 * 86_400],
        )
        .unwrap();
        // Applied delete_messages #2 (5 days old, 60 KiB): fresh, but oldest -> LRU victim under 90 KiB cap.
        conn.execute(
            "INSERT INTO prepared_mutations VALUES (?1, ?2, 'applied', ?3)",
            rusqlite::params!["mut-lru-old", del_json(&id_restore_lru_victim), now - 5 * 86_400],
        )
        .unwrap();
        // Applied delete_messages #3 (2 days old, 30 KiB): fresh and newest -> MUST survive.
        conn.execute(
            "INSERT INTO prepared_mutations VALUES (?1, ?2, 'applied', ?3)",
            rusqlite::params!["mut-newest", del_json(&id_restore_newest), now - 2 * 86_400],
        )
        .unwrap();
        drop(conn);

        let ts_20d =
            SystemTime::UNIX_EPOCH + std::time::Duration::from_secs((now - 20 * 86_400) as u64);
        let ts_16d =
            SystemTime::UNIX_EPOCH + std::time::Duration::from_secs((now - 16 * 86_400) as u64);
        let ts_5d =
            SystemTime::UNIX_EPOCH + std::time::Duration::from_secs((now - 5 * 86_400) as u64);
        let ts_2d =
            SystemTime::UNIX_EPOCH + std::time::Duration::from_secs((now - 2 * 86_400) as u64);

        let d_pending = create_outbox_entry(&outbox, &id_pending_old, 50 * 1024, ts_20d);
        let d_expired = create_outbox_entry(&outbox, &id_restore_expired, 40 * 1024, ts_16d);
        let d_lru_victim = create_outbox_entry(&outbox, &id_restore_lru_victim, 60 * 1024, ts_5d);
        let d_newest = create_outbox_entry(&outbox, &id_restore_newest, 30 * 1024, ts_2d);

        let policy = StoragePrunePolicy {
            max_outbox_age_hours: 72,
            max_restore_snapshot_age_days: 14,
            max_outbox_bytes: 90 * 1024,
            ..StoragePrunePolicy::default()
        };

        // Dry run reports exact plan without deleting anything.
        let dry = prune_orphan_outbox_dirs_with_policy(&state_db, &policy, now, true).unwrap();
        assert_eq!(dry.removed_dirs, 2);
        assert_eq!(dry.expired_restore_dirs, 1);
        assert_eq!(dry.over_budget_restore_dirs, 1);
        assert_eq!(dry.skipped_restore_fresh, 1);
        assert_eq!(dry.bytes_reclaimed, 100 * 1024);
        assert_eq!(dry.bytes_remaining, 80 * 1024);
        assert!(d_expired.exists() && d_lru_victim.exists());

        // Live run deletes expired + LRU victim while preserving pending + newest.
        let live = prune_orphan_outbox_dirs_with_policy(&state_db, &policy, now, false).unwrap();
        assert_eq!(live.removed_dirs, 2);
        assert_eq!(live.expired_restore_dirs, 1);
        assert_eq!(live.over_budget_restore_dirs, 1);
        assert_eq!(live.bytes_reclaimed, 100 * 1024);
        assert_eq!(live.bytes_remaining, 80 * 1024);
        assert!(d_pending.exists(), "pending mutation snapshot must never be evicted");
        assert!(d_newest.exists(), "newest fresh restore snapshot within budget must survive");
        assert!(!d_expired.exists(), "applied restore snapshot older than 14d must be evicted");
        assert!(
            !d_lru_victim.exists(),
            "oldest fresh restore snapshot over byte cap must be LRU-evicted"
        );

        // Corrupt state.sqlite fails closed without touching surviving snapshots.
        fs::write(&state_db, b"not-a-valid-sqlite-file").unwrap();
        assert!(prune_orphan_outbox_dirs_with_policy(&state_db, &policy, now, false).is_err());
        assert!(d_pending.exists());
        assert!(d_newest.exists());
    }

    #[cfg(unix)]
    #[test]
    fn harden_state_tree_permissions_tightens_tdata_and_ignores_symlinks() {
        use std::os::unix::fs::{MetadataExt, PermissionsExt, symlink};

        let tmp = TempDir::new().unwrap();
        let state = tmp.path().join("state");
        let tdata = state.join("recovery").join("tdata-source-telegramdesktop-20260909");
        let backup = state.join("cutover-backup-20260909");
        fs::create_dir_all(&tdata).unwrap();
        fs::create_dir_all(&backup).unwrap();

        let key_datas = tdata.join("key_datas");
        let lock_file = state.join("owner-grant.lock");
        let outside = tmp.path().join("outside-public.txt");
        fs::write(&key_datas, b"secret-tdata").unwrap();
        fs::write(&lock_file, b"lock").unwrap();
        fs::write(&outside, b"untouched").unwrap();

        fs::set_permissions(&state, fs::Permissions::from_mode(0o755)).unwrap();
        fs::set_permissions(&tdata, fs::Permissions::from_mode(0o1755)).unwrap();
        fs::set_permissions(&backup, fs::Permissions::from_mode(0o755)).unwrap();
        fs::set_permissions(&key_datas, fs::Permissions::from_mode(0o644)).unwrap();
        fs::set_permissions(&lock_file, fs::Permissions::from_mode(0o644)).unwrap();
        fs::set_permissions(&outside, fs::Permissions::from_mode(0o644)).unwrap();
        symlink(&outside, state.join("link-outside")).unwrap();

        let dry = harden_state_tree_permissions(&state, true).unwrap();
        assert!(dry.tightened_dirs >= 3);
        assert_eq!(dry.tightened_files, 2);
        assert_eq!(dry.skipped_symlinks, 1);
        assert_eq!(dry.stale_tdata_backup_dirs.len(), 2);
        assert_eq!(fs::symlink_metadata(&key_datas).unwrap().mode() & 0o7777, 0o644);

        let applied = harden_state_tree_permissions(&state, false).unwrap();
        assert!(applied.tightened_dirs >= 3);
        assert_eq!(applied.tightened_files, 2);
        assert_eq!(applied.skipped_symlinks, 1);
        assert_eq!(applied.errors, 0);
        assert!(applied.error_samples.is_empty());
        assert_eq!(fs::symlink_metadata(&state).unwrap().mode() & 0o7777, 0o700);
        assert_eq!(fs::symlink_metadata(&tdata).unwrap().mode() & 0o7777, 0o700);
        assert_eq!(fs::symlink_metadata(&backup).unwrap().mode() & 0o7777, 0o700);
        assert_eq!(fs::symlink_metadata(&key_datas).unwrap().mode() & 0o7777, 0o600);
        assert_eq!(fs::symlink_metadata(&lock_file).unwrap().mode() & 0o7777, 0o600);
        // Symlink target outside tree MUST remain untouched
        assert_eq!(fs::symlink_metadata(&outside).unwrap().mode() & 0o7777, 0o644);

        // Idempotence: second pass tightens 0 entries
        let second = harden_state_tree_permissions(&state, false).unwrap();
        assert_eq!(second.tightened_dirs, 0);
        assert_eq!(second.tightened_files, 0);
    }

    #[cfg(unix)]
    #[test]
    fn prune_stale_archive_sqlite_and_build_entries_respects_ttl_non_sqlite_and_symlinks() {
        use std::os::unix::fs::symlink;

        let tmp = TempDir::new().unwrap();
        let state = tmp.path().join("state");
        let archive = state.join("archive");
        let build = state.join("build");
        let recovery = state.join("recovery").join("tdata-source-telegramdesktop-20260909");
        let outside = tmp.path().join("outside-target");
        fs::create_dir_all(&archive).unwrap();
        fs::create_dir_all(&build).unwrap();
        fs::create_dir_all(&recovery).unwrap();
        fs::create_dir_all(&outside).unwrap();

        let now = now_unix_secs();
        let old_time =
            SystemTime::UNIX_EPOCH + std::time::Duration::from_secs((now - 10 * 86_400) as u64);
        let fresh_time =
            SystemTime::UNIX_EPOCH + std::time::Duration::from_secs((now - 2 * 86_400) as u64);

        let write_with_mtime = |path: &Path, bytes: &[u8], mtime: SystemTime| {
            let mut f = fs::File::create(path).unwrap();
            f.write_all(bytes).unwrap();
            f.set_modified(mtime).unwrap();
        };

        // Archive files: old sqlite (+wal/shm), fresh sqlite, old json (non-sqlite), symlink sqlite.
        let old_db = archive.join("old-backup.sqlite");
        let old_db_wal = archive.join("old-backup.sqlite-wal");
        let old_db_shm = archive.join("old-backup.sqlite-shm");
        let fresh_db = archive.join("fresh-backup.sqlite");
        let old_json = archive.join("prepared-20260919.json");
        let outside_db = outside.join("keep.sqlite");
        write_with_mtime(&old_db, &[1u8; 4096], old_time);
        write_with_mtime(&old_db_wal, &[2u8; 512], old_time);
        write_with_mtime(&old_db_shm, &[3u8; 256], old_time);
        write_with_mtime(&fresh_db, &[4u8; 2048], fresh_time);
        write_with_mtime(&old_json, b"{}", old_time);
        write_with_mtime(&outside_db, &[5u8; 1024], old_time);
        symlink(&outside_db, archive.join("link.sqlite")).unwrap();

        // Build entries: old dir, old log, fresh dir, symlink dir.
        let old_build_dir = build.join("old-build-dir");
        fs::create_dir_all(&old_build_dir).unwrap();
        let old_build_file = old_build_dir.join("artifact.bin");
        write_with_mtime(&old_build_file, &[7u8; 8192], old_time);
        fs::File::open(&old_build_dir).unwrap().set_modified(old_time).unwrap();

        let old_log = build.join("old.log");
        write_with_mtime(&old_log, &[8u8; 1024], old_time);

        let fresh_build_dir = build.join("fresh-build-dir");
        fs::create_dir_all(&fresh_build_dir).unwrap();
        write_with_mtime(&fresh_build_dir.join("recent.bin"), &[9u8; 512], fresh_time);

        let outside_marker = outside.join("do-not-delete.txt");
        write_with_mtime(&outside_marker, b"keep", old_time);
        symlink(&outside, build.join("hermes-symlink")).unwrap();

        // Recovery must never be touched.
        let recovery_file = recovery.join("key_datas");
        write_with_mtime(&recovery_file, b"tdata", old_time);

        // Dry run reports exact planned evictions without mutating disk.
        let dry_arch = prune_stale_archive_sqlite(&state, 7, now, true).unwrap();
        assert_eq!(dry_arch.removed_files, 1);
        assert_eq!(dry_arch.removed_sidecars, 2);
        assert_eq!(dry_arch.bytes_reclaimed, 4096 + 512 + 256);
        assert_eq!(dry_arch.skipped_recent, 1);
        assert_eq!(dry_arch.skipped_non_sqlite, 2); // old_json + link.sqlite
        assert!(old_db.exists() && old_db_wal.exists() && old_db_shm.exists());

        let dry_build = prune_stale_build_entries(&state, 7, now, true).unwrap();
        assert_eq!(dry_build.removed_entries, 2);
        assert_eq!(dry_build.bytes_reclaimed, 8192 + 1024);
        assert_eq!(dry_build.skipped_symlinks, 1);
        assert_eq!(dry_build.skipped_recent, 1);
        assert!(old_build_dir.exists() && old_log.exists());

        // Live run deletes only stale eligible targets.
        let live_arch = prune_stale_archive_sqlite(&state, 7, now, false).unwrap();
        assert_eq!(live_arch.removed_files, 1);
        assert_eq!(live_arch.removed_sidecars, 2);
        assert!(!old_db.exists() && !old_db_wal.exists() && !old_db_shm.exists());
        assert!(fresh_db.exists());
        assert!(old_json.exists(), "non-.sqlite archive files must survive");
        assert!(outside_db.exists(), "symlink target must survive");

        let live_build = prune_stale_build_entries(&state, 7, now, false).unwrap();
        assert_eq!(live_build.removed_entries, 2);
        assert!(!old_build_dir.exists() && !old_log.exists());
        assert!(fresh_build_dir.exists());
        assert!(build.join("hermes-symlink").symlink_metadata().is_ok());
        assert!(outside_marker.exists(), "symlink target must never be deleted");
        assert!(recovery_file.exists(), "recovery/ must never be touched");
    }

    #[test]
    fn pbt_plan_archive_sqlite_and_build_evictions_invariants() {
        let mut rng = Lcg(0xA11C_E550_B01D_2026);
        for case in 0..200 {
            let now: i64 = 1_800_000_000;
            let cutoff = now - ((rng.range(14) + 1) as i64) * 86_400;
            let n = (rng.range(25) + 1) as usize;

            let mut arch = Vec::with_capacity(n);
            let mut bld = Vec::with_capacity(n);
            for i in 0..n {
                let is_symlink = rng.range(5) == 0;
                let is_sqlite = rng.range(3) != 0;
                let name = if is_sqlite {
                    format!("snap_{case}_{i}.sqlite")
                } else {
                    format!("meta_{case}_{i}.json")
                };
                let age_days = rng.range(20) as i64;
                let mtime = now - age_days * 86_400;
                let size_bytes = rng.range(100_000) + 1;
                arch.push(ArchiveSqliteCandidate {
                    name: name.clone(),
                    path: PathBuf::from(format!("/state/archive/{name}")),
                    sidecar_paths: vec![],
                    size_bytes,
                    effective_mtime_unix: mtime,
                    is_symlink,
                    is_file: !is_symlink && rng.range(6) != 0,
                });
                let is_dir = !is_symlink && rng.range(2) == 0;
                let is_file = !is_symlink && !is_dir;
                bld.push(BuildEntryCandidate {
                    name: format!("entry_{case}_{i}"),
                    path: PathBuf::from(format!("/state/build/entry_{case}_{i}")),
                    size_bytes,
                    newest_mtime_unix: mtime,
                    is_symlink,
                    is_dir,
                    is_file,
                });
            }

            let arch_plan = plan_archive_sqlite_evictions(&arch, cutoff);
            for item in &arch_plan.to_remove {
                assert!(!item.is_symlink && item.is_file && item.name.ends_with(".sqlite"));
                assert!(item.effective_mtime_unix < cutoff);
            }
            let arch_removed: HashSet<&PathBuf> =
                arch_plan.to_remove.iter().map(|c| &c.path).collect();
            let arch_survivors: Vec<_> =
                arch.iter().filter(|c| !arch_removed.contains(&c.path)).cloned().collect();
            let arch_second = plan_archive_sqlite_evictions(&arch_survivors, cutoff);
            assert!(arch_second.to_remove.is_empty());

            let bld_plan = plan_build_dir_evictions(&bld, cutoff);
            for item in &bld_plan.to_remove {
                assert!(!item.is_symlink && (item.is_dir || item.is_file));
                assert!(item.newest_mtime_unix < cutoff);
            }
            let bld_removed: HashSet<&PathBuf> =
                bld_plan.to_remove.iter().map(|c| &c.path).collect();
            let bld_survivors: Vec<_> =
                bld.iter().filter(|c| !bld_removed.contains(&c.path)).cloned().collect();
            let bld_second = plan_build_dir_evictions(&bld_survivors, cutoff);
            assert!(bld_second.to_remove.is_empty());
        }
    }
}
