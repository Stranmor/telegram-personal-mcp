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

use std::collections::HashSet;
use std::fs::{self, OpenOptions};
use std::io;
use std::path::{Path, PathBuf};
use std::time::{SystemTime, UNIX_EPOCH};

use anyhow::{Context, Result};
use fs2::FileExt;
use serde::Serialize;

/// Default maximum total size of the attachment cache (256 MiB).
pub const DEFAULT_ATTACHMENT_CACHE_MAX_BYTES: u64 = 256 * 1024 * 1024;
/// Default maximum age of cached attachments in days.
pub const DEFAULT_ATTACHMENT_CACHE_MAX_AGE_DAYS: u64 = 14;
/// Default maximum age of orphan `broker-*` directories in days.
pub const DEFAULT_BROKER_DIR_MAX_AGE_DAYS: u64 = 7;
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
}

impl Default for StoragePrunePolicy {
    fn default() -> Self {
        Self {
            max_attachment_bytes: DEFAULT_ATTACHMENT_CACHE_MAX_BYTES,
            max_attachment_age_days: DEFAULT_ATTACHMENT_CACHE_MAX_AGE_DAYS,
            max_broker_age_days: DEFAULT_BROKER_DIR_MAX_AGE_DAYS,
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
    let total_bytes_before: u64 = entries.iter().map(|e| e.size_bytes).fold(0u64, u64::saturating_add);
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

    let mut remaining_bytes: u64 = candidates
        .iter()
        .map(|e| e.size_bytes)
        .fold(protected_bytes, u64::saturating_add);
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

    let bytes_to_reclaim: u64 = to_remove
        .iter()
        .map(|e| e.size_bytes)
        .fold(0u64, u64::saturating_add);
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

#[derive(Debug, Clone, Serialize)]
pub struct StoragePruneReport {
    pub dry_run: bool,
    pub policy: StoragePrunePolicy,
    pub attachment_cache_dir: String,
    pub state_dir: String,
    pub attachments: AttachmentPruneReport,
    pub broker_dirs: BrokerDirPruneReport,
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
            let dir_protected = in_protected_subtree
                || dir_name.to_str().is_some_and(is_protected_dir_name);
            let _ = collect_attachment_entries(&path, dir_protected, now_unix, protected_paths, out);
        } else if meta.is_file() {
            let mtime_unix = meta.modified().map(system_time_to_unix).unwrap_or(now_unix);
            let protected = in_protected_subtree
                || protected_paths.contains(&path)
                || is_in_flight_part_file(&path, mtime_unix, now_unix);
            out.push(AttachmentEntry {
                path,
                size_bytes: meta.len(),
                mtime_unix,
                protected,
            });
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

    let empty_dirs_removed = if dry_run {
        0
    } else {
        remove_empty_subdirs(root, true)
    };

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
        if dry_run {
            report.removed_dirs += 1;
            report.bytes_reclaimed = report.bytes_reclaimed.saturating_add(dir_bytes);
            report.removed_names.push(name);
        } else if fs::remove_dir_all(&path).is_ok() {
            report.removed_dirs += 1;
            report.bytes_reclaimed = report.bytes_reclaimed.saturating_add(dir_bytes);
            report.removed_names.push(name);
        }
    }

    Ok(report)
}

pub fn prune_storage(
    attachment_cache_dir: &Path,
    state_dir: &Path,
    policy: &StoragePrunePolicy,
    now_unix: i64,
    dry_run: bool,
    protected_paths: &HashSet<PathBuf>,
) -> Result<StoragePruneReport> {
    let attachments =
        prune_attachment_cache(attachment_cache_dir, policy, now_unix, dry_run, protected_paths)?;
    let broker_dirs =
        prune_orphan_broker_dirs(state_dir, policy.max_broker_age_days, now_unix, dry_run)?;
    Ok(StoragePruneReport {
        dry_run,
        policy: *policy,
        attachment_cache_dir: attachment_cache_dir.display().to_string(),
        state_dir: state_dir.display().to_string(),
        attachments,
        broker_dirs,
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
            let cutoff = if rng.range(3) == 0 {
                None
            } else {
                Some(now - (rng.range(30) as i64) * 86_400)
            };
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
            let protected_sum: u64 = entries
                .iter()
                .filter(|e| e.protected)
                .map(|e| e.size_bytes)
                .sum();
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
            let survivors: Vec<AttachmentEntry> = entries
                .into_iter()
                .filter(|e| !removed_set.contains(&e.path))
                .collect();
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
        let old_time = SystemTime::UNIX_EPOCH + std::time::Duration::from_secs((now - 10 * 86_400) as u64);
        let mid_time = SystemTime::UNIX_EPOCH + std::time::Duration::from_secs((now - 2 * 86_400) as u64);
        fs::File::options().write(true).open(&f_old).unwrap().set_modified(old_time).unwrap();
        fs::File::options().write(true).open(&f_pinned).unwrap().set_modified(old_time).unwrap();
        fs::File::options().write(true).open(&f_new).unwrap().set_modified(mid_time).unwrap();

        let mut protected = HashSet::new();
        protected.insert(f_pinned.clone());

        let policy = StoragePrunePolicy {
            max_attachment_bytes: 16_384, // fits 4 files, so 1 unprotected oldest (`f_old`) must go
            max_attachment_age_days: 30,
            max_broker_age_days: 7,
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
}
