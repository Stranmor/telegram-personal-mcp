use crate::fs_security::{restrict_private_directory, restrict_private_file};
use rusqlite::{Connection, OpenFlags};
use std::collections::{HashMap, HashSet};
use std::fs::OpenOptions;
use std::ops::{Deref, DerefMut};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Condvar, Mutex, OnceLock};
use std::time::Duration;

#[cfg(unix)]
use std::os::unix::fs::{MetadataExt, OpenOptionsExt};

/// Default upper bound on cached concurrent reader connections per database pool.
pub const DEFAULT_MAX_READERS: usize = 4;

/// Default rusqlite prepared-statement cache capacity per pooled connection.
pub const PREPARED_STATEMENT_CACHE_CAPACITY: usize = 64;

/// Durability mode for a private WAL-backed SQLite state database.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum SynchronousMode {
    Full,
    Normal,
}

impl SynchronousMode {
    const fn sqlite_value(self) -> i32 {
        match self {
            Self::Full => 2,
            Self::Normal => 1,
        }
    }
}

/// Pool open profile distinguishing private WAL read-write databases from read-only fanout DBs.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum PoolProfile {
    PrivateWal(SynchronousMode),
    ReadOnly,
}

/// Configuration for a [`SqlitePool`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SqlitePoolConfig {
    pub max_readers: usize,
    pub statement_cache_capacity: usize,
}

impl Default for SqlitePoolConfig {
    fn default() -> Self {
        Self {
            max_readers: DEFAULT_MAX_READERS,
            statement_cache_capacity: PREPARED_STATEMENT_CACHE_CAPACITY,
        }
    }
}

/// Point-in-time snapshot of pool accounting and invariant telemetry.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PoolStats {
    pub max_readers: usize,
    pub active_readers: usize,
    pub idle_readers: usize,
    pub writer_in_use: bool,
    pub writer_cached: bool,
    pub total_open_connections: usize,
    pub open_count: u64,
    pub reuse_count: u64,
    pub inode_rotations: u64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct FileIdentity {
    #[cfg(unix)]
    dev: u64,
    #[cfg(unix)]
    ino: u64,
    #[cfg(not(unix))]
    len: u64,
}

impl FileIdentity {
    fn from_metadata(meta: &std::fs::Metadata) -> Self {
        #[cfg(unix)]
        {
            Self { dev: meta.dev(), ino: meta.ino() }
        }
        #[cfg(not(unix))]
        {
            Self { len: meta.len() }
        }
    }
}

fn read_file_identity(path: &Path) -> Option<FileIdentity> {
    let meta = std::fs::metadata(path).ok()?;
    Some(FileIdentity::from_metadata(&meta))
}

struct PooledEntry {
    connection: Connection,
    identity: Option<FileIdentity>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum LeaseRole {
    Writer,
    Reader,
}

struct PoolState {
    writer: Option<PooledEntry>,
    writer_in_use: bool,
    idle_readers: Vec<PooledEntry>,
    active_readers: usize,
    waiting_writers: usize,
    waiting_readers: usize,
    identity: Option<FileIdentity>,
    initialized_scopes: HashSet<&'static str>,
    restricted_main: Option<FileIdentity>,
    restricted_sidecars: [Option<FileIdentity>; 2],
    #[cfg(test)]
    sidecar_chmod_calls: u64,
    open_count: u64,
    reuse_count: u64,
    inode_rotations: u64,
}

impl PoolState {
    fn new() -> Self {
        Self {
            writer: None,
            writer_in_use: false,
            idle_readers: Vec::new(),
            active_readers: 0,
            waiting_writers: 0,
            waiting_readers: 0,
            identity: None,
            initialized_scopes: HashSet::new(),
            restricted_main: None,
            restricted_sidecars: [None, None],
            #[cfg(test)]
            sidecar_chmod_calls: 0,
            open_count: 0,
            reuse_count: 0,
            inode_rotations: 0,
        }
    }

    fn total_open_connections(&self) -> usize {
        self.active_readers
            + self.idle_readers.len()
            + usize::from(self.writer_in_use)
            + usize::from(self.writer.is_some())
    }

    fn invalidate_if_rotated(&mut self, current: Option<FileIdentity>) -> bool {
        if let Some(prev) = self.identity
            && current != Some(prev)
        {
            self.writer = None;
            self.idle_readers.clear();
            self.initialized_scopes.clear();
            self.restricted_main = None;
            self.restricted_sidecars = [None, None];
            self.identity = current;
            self.inode_rotations += 1;
            return true;
        }
        if self.identity.is_none() && current.is_some() {
            self.identity = current;
        }
        false
    }
}

/// Thread-safe SQLite connection pool with a dedicated writer slot, bounded
/// concurrent reader slots, one-time PRAGMA/schema initialization per file
/// identity, prepared-statement caching, and automatic inode-rotation recovery.
pub struct SqlitePool {
    path: PathBuf,
    profile: PoolProfile,
    config: SqlitePoolConfig,
    state: Mutex<PoolState>,
    writer_available: Condvar,
    reader_available: Condvar,
}

impl std::fmt::Debug for SqlitePool {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SqlitePool")
            .field("path", &self.path)
            .field("profile", &self.profile)
            .field("config", &self.config)
            .finish()
    }
}

/// RAII lease for a pooled SQLite [`Connection`].
///
/// Always returns its slot to the pool on drop (including early error returns
/// and panic unwinds). Dirty or tainted connections are dropped instead of
/// returned to the idle list while still releasing the slot cleanly.
pub struct PooledConnection {
    pool: Arc<SqlitePool>,
    role: LeaseRole,
    entry: Option<PooledEntry>,
    tainted: bool,
}

impl PooledConnection {
    /// Mark this connection as tainted so it will be closed rather than reused
    /// when the lease is dropped. The pool slot is still released cleanly.
    pub fn discard(&mut self) {
        self.tainted = true;
    }
}

impl Deref for PooledConnection {
    type Target = Connection;

    fn deref(&self) -> &Self::Target {
        &self
            .entry
            .as_ref()
            .expect("pooled connection is present for the lifetime of the lease")
            .connection
    }
}

impl DerefMut for PooledConnection {
    fn deref_mut(&mut self) -> &mut Self::Target {
        &mut self
            .entry
            .as_mut()
            .expect("pooled connection is present for the lifetime of the lease")
            .connection
    }
}

impl Drop for PooledConnection {
    fn drop(&mut self) {
        let mut entry = self.entry.take();
        let should_discard = self.tainted || std::thread::panicking();

        if !should_discard
            && let Some(ref mut e) = entry
            && !e.connection.is_autocommit()
            && e.connection.execute_batch("ROLLBACK").is_err()
        {
            // Never return a connection with an open transaction to the pool.
            entry = None;
        }

        let mut guard = self.pool.state.lock().unwrap_or_else(|e| e.into_inner());
        match self.role {
            LeaseRole::Writer => {
                guard.writer_in_use = false;
                if !should_discard
                    && let Some(e) = entry
                    && (guard.identity.is_none() || e.identity == guard.identity)
                {
                    guard.writer = Some(e);
                }
                drop(guard);
                self.pool.writer_available.notify_one();
            }
            LeaseRole::Reader => {
                guard.active_readers = guard.active_readers.saturating_sub(1);
                if !should_discard
                    && let Some(e) = entry
                    && (guard.identity.is_none() || e.identity == guard.identity)
                    && guard.active_readers + guard.idle_readers.len() < self.pool.config.max_readers
                {
                    guard.idle_readers.push(e);
                }
                drop(guard);
                self.pool.reader_available.notify_one();
            }
        }
    }
}

impl SqlitePool {
    pub fn new(path: PathBuf, profile: PoolProfile, config: SqlitePoolConfig) -> Arc<Self> {
        Arc::new(Self {
            path,
            profile,
            config,
            state: Mutex::new(PoolState::new()),
            writer_available: Condvar::new(),
            reader_available: Condvar::new(),
        })
    }

    pub fn path(&self) -> &Path {
        &self.path
    }

    pub fn stats(&self) -> PoolStats {
        let guard = self.state.lock().unwrap_or_else(|e| e.into_inner());
        PoolStats {
            max_readers: self.config.max_readers,
            active_readers: guard.active_readers,
            idle_readers: guard.idle_readers.len(),
            writer_in_use: guard.writer_in_use,
            writer_cached: guard.writer.is_some(),
            total_open_connections: guard.total_open_connections(),
            open_count: guard.open_count,
            reuse_count: guard.reuse_count,
            inode_rotations: guard.inode_rotations,
        }
    }

    /// Acquire the dedicated writer connection without running a custom schema initializer.
    pub fn acquire_writer(self: &Arc<Self>) -> rusqlite::Result<PooledConnection> {
        self.acquire_writer_slot()
    }

    /// Acquire the dedicated writer connection and ensure `scope` has been
    /// initialized once for the current file identity.
    pub fn acquire_writer_with_init<E, F>(
        self: &Arc<Self>,
        scope: &'static str,
        init: F,
    ) -> Result<PooledConnection, E>
    where
        E: From<rusqlite::Error>,
        F: FnOnce(&mut Connection) -> Result<(), E>,
    {
        let mut lease = self.acquire_writer_slot()?;
        let needs_init = {
            let guard = self.state.lock().unwrap_or_else(|e| e.into_inner());
            !guard.initialized_scopes.contains(scope)
        };
        if needs_init {
            if let Err(err) = init(&mut lease) {
                lease.discard();
                return Err(err);
            }
            let current_identity = read_file_identity(&self.path);
            if let Some(ref mut entry) = lease.entry
                && entry.identity.is_none()
            {
                entry.identity = current_identity;
            }
            let mut guard = self.state.lock().unwrap_or_else(|e| e.into_inner());
            if guard.identity.is_none() {
                guard.identity = current_identity;
            }
            if lease.entry.as_ref().and_then(|e| e.identity) == guard.identity {
                guard.initialized_scopes.insert(scope);
            }
        }
        Ok(lease)
    }

    /// Acquire a bounded reader connection (falling back to the writer slot if `max_readers == 0`).
    pub fn acquire_reader(self: &Arc<Self>) -> rusqlite::Result<PooledConnection> {
        if self.config.max_readers == 0 {
            return self.acquire_writer_slot();
        }
        self.acquire_reader_slot()
    }

    /// Acquire a bounded reader connection after ensuring `scope` has been
    /// initialized once for the current file identity.
    pub fn acquire_reader_with_init<E, F>(
        self: &Arc<Self>,
        scope: &'static str,
        init: F,
    ) -> Result<PooledConnection, E>
    where
        E: From<rusqlite::Error>,
        F: FnOnce(&mut Connection) -> Result<(), E>,
    {
        let current_identity = read_file_identity(&self.path);
        let already_initialized = {
            let mut guard = self.state.lock().unwrap_or_else(|e| e.into_inner());
            guard.invalidate_if_rotated(current_identity);
            guard.identity.is_some() && guard.initialized_scopes.contains(scope)
        };

        if !already_initialized {
            match self.profile {
                PoolProfile::PrivateWal(_) => {
                    let writer = self.acquire_writer_with_init(scope, init)?;
                    if self.config.max_readers == 0 {
                        return Ok(writer);
                    }
                    drop(writer);
                }
                PoolProfile::ReadOnly => {
                    let mut lease = if self.config.max_readers == 0 {
                        self.acquire_writer_slot()?
                    } else {
                        self.acquire_reader_slot()?
                    };
                    if let Err(err) = init(&mut lease) {
                        lease.discard();
                        return Err(err);
                    }
                    let mut guard = self.state.lock().unwrap_or_else(|e| e.into_inner());
                    if lease.entry.as_ref().and_then(|e| e.identity) == guard.identity {
                        guard.initialized_scopes.insert(scope);
                    }
                    return Ok(lease);
                }
            }
        }

        if self.config.max_readers == 0 {
            Ok(self.acquire_writer_slot()?)
        } else {
            Ok(self.acquire_reader_slot()?)
        }
    }

    /// Flush WAL (best-effort on read-write pools) and close all idle connections.
    pub fn flush_and_close(&self) {
        let (writer, readers) = {
            let mut guard = self.state.lock().unwrap_or_else(|e| e.into_inner());
            let writer = guard.writer.take();
            let readers = std::mem::take(&mut guard.idle_readers);
            guard.restricted_main = None;
            guard.restricted_sidecars = [None, None];
            (writer, readers)
        };
        drop(readers);
        if let Some(entry) = writer {
            if matches!(self.profile, PoolProfile::PrivateWal(_)) {
                let _ = entry
                    .connection
                    .execute_batch("PRAGMA wal_checkpoint(PASSIVE);");
            }
            drop(entry);
        }
    }

    /// Close all idle connections and forget cached file identity/init scopes.
    ///
    /// Used before quarantining and rebuilding a corrupted SQLite file so the
    /// next checkout opens a fresh connection on the newly created inode and
    /// re-runs schema initialization.
    pub fn invalidate_and_close(&self) {
        let (writer, readers) = {
            let mut guard = self.state.lock().unwrap_or_else(|e| e.into_inner());
            let writer = guard.writer.take();
            let readers = std::mem::take(&mut guard.idle_readers);
            guard.initialized_scopes.clear();
            guard.restricted_main = None;
            guard.restricted_sidecars = [None, None];
            guard.identity = None;
            guard.inode_rotations += 1;
            (writer, readers)
        };
        drop(readers);
        drop(writer);
    }

    /// Ensure SQLite main and WAL/SHM sidecar files have owner-only (`0o600`)
    /// permissions, avoiding redundant `chmod` syscalls on every write by
    /// tracking each file's verified `(dev, ino)` identity and current mode.
    ///
    /// Sidecar recreation (new inode) or permission drift is caught immediately
    /// even when the main DB file's inode has not changed, and symlinks are
    /// rejected via `symlink_metadata`.
    pub fn ensure_sidecars_restricted(&self) -> rusqlite::Result<()> {
        let (cached_main, cached_sidecars, observed_gen) = {
            let guard = self.state.lock().unwrap_or_else(|e| e.into_inner());
            (
                guard.restricted_main,
                guard.restricted_sidecars,
                guard.inode_rotations,
            )
        };

        let (new_main, main_chmod) =
            ensure_single_private_file(&self.path, cached_main, false)?;
        let sidecars = sqlite_sidecars(&self.path);
        let (new_wal, wal_chmod) =
            ensure_single_private_file(&sidecars[0], cached_sidecars[0], true)?;
        let (new_shm, shm_chmod) =
            ensure_single_private_file(&sidecars[1], cached_sidecars[1], true)?;

        #[cfg(test)]
        let chmod_delta =
            u64::from(main_chmod) + u64::from(wal_chmod) + u64::from(shm_chmod);
        #[cfg(not(test))]
        let _ = (main_chmod, wal_chmod, shm_chmod);

        let mut guard = self.state.lock().unwrap_or_else(|e| e.into_inner());
        #[cfg(test)]
        {
            guard.sidecar_chmod_calls += chmod_delta;
        }
        if guard.inode_rotations == observed_gen {
            guard.restricted_main = new_main;
            guard.restricted_sidecars = [new_wal, new_shm];
        }
        Ok(())
    }

    #[cfg(test)]
    pub(crate) fn sidecar_cache_state_for_test(&self) -> ([bool; 2], u64) {
        let guard = self.state.lock().unwrap_or_else(|e| e.into_inner());
        (
            [
                guard.restricted_sidecars[0].is_some(),
                guard.restricted_sidecars[1].is_some(),
            ],
            guard.sidecar_chmod_calls,
        )
    }

    #[cfg(test)]
    fn waiting_counts(&self) -> (usize, usize) {
        let guard = self.state.lock().unwrap_or_else(|e| e.into_inner());
        (guard.waiting_writers, guard.waiting_readers)
    }

    fn acquire_writer_slot(self: &Arc<Self>) -> rusqlite::Result<PooledConnection> {
        let cached = {
            let mut guard = self.state.lock().unwrap_or_else(|e| e.into_inner());
            while guard.writer_in_use {
                guard.waiting_writers += 1;
                guard = self
                    .writer_available
                    .wait(guard)
                    .unwrap_or_else(|e| e.into_inner());
                guard.waiting_writers = guard.waiting_writers.saturating_sub(1);
            }
            let current_identity = read_file_identity(&self.path);
            guard.invalidate_if_rotated(current_identity);
            guard.writer_in_use = true;
            let entry = guard.writer.take();
            if entry.is_some() {
                guard.reuse_count += 1;
            }
            entry
        };

        let entry = match cached {
            Some(entry) => entry,
            None => match self.open_fresh_connection() {
                Ok(entry) => {
                    let mut guard = self.state.lock().unwrap_or_else(|e| e.into_inner());
                    guard.open_count += 1;
                    if guard.identity.is_none() {
                        guard.identity = entry.identity;
                    }
                    entry
                }
                Err(err) => {
                    let mut guard = self.state.lock().unwrap_or_else(|e| e.into_inner());
                    guard.writer_in_use = false;
                    drop(guard);
                    self.writer_available.notify_one();
                    return Err(err);
                }
            },
        };

        Ok(PooledConnection {
            pool: Arc::clone(self),
            role: LeaseRole::Writer,
            entry: Some(entry),
            tainted: false,
        })
    }

    fn acquire_reader_slot(self: &Arc<Self>) -> rusqlite::Result<PooledConnection> {
        let cached = {
            let mut guard = self.state.lock().unwrap_or_else(|e| e.into_inner());
            loop {
                let current_identity = read_file_identity(&self.path);
                guard.invalidate_if_rotated(current_identity);

                if let Some(entry) = guard.idle_readers.pop() {
                    guard.active_readers += 1;
                    guard.reuse_count += 1;
                    break Some(entry);
                }
                if guard.active_readers < self.config.max_readers {
                    guard.active_readers += 1;
                    break None;
                }
                guard.waiting_readers += 1;
                guard = self
                    .reader_available
                    .wait(guard)
                    .unwrap_or_else(|e| e.into_inner());
                guard.waiting_readers = guard.waiting_readers.saturating_sub(1);
            }
        };

        let entry = match cached {
            Some(entry) => entry,
            None => match self.open_fresh_connection() {
                Ok(entry) => {
                    let mut guard = self.state.lock().unwrap_or_else(|e| e.into_inner());
                    guard.open_count += 1;
                    if guard.identity.is_none() {
                        guard.identity = entry.identity;
                    }
                    entry
                }
                Err(err) => {
                    let mut guard = self.state.lock().unwrap_or_else(|e| e.into_inner());
                    guard.active_readers = guard.active_readers.saturating_sub(1);
                    drop(guard);
                    self.reader_available.notify_one();
                    return Err(err);
                }
            },
        };

        Ok(PooledConnection {
            pool: Arc::clone(self),
            role: LeaseRole::Reader,
            entry: Some(entry),
            tainted: false,
        })
    }

    fn open_fresh_connection(&self) -> rusqlite::Result<PooledEntry> {
        let connection = match self.profile {
            PoolProfile::PrivateWal(synchronous) => open_private_wal(&self.path, synchronous)?,
            PoolProfile::ReadOnly => {
                let conn = Connection::open_with_flags(&self.path, OpenFlags::SQLITE_OPEN_READ_ONLY)?;
                conn.busy_timeout(Duration::from_secs(5))?;
                conn
            }
        };
        connection.set_prepared_statement_cache_capacity(self.config.statement_cache_capacity);
        let identity = read_file_identity(&self.path);
        Ok(PooledEntry { connection, identity })
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
struct RegistryKey {
    canonical_path: PathBuf,
    profile: PoolProfile,
}

static POOL_REGISTRY: OnceLock<Mutex<HashMap<RegistryKey, Arc<SqlitePool>>>> = OnceLock::new();

fn registry() -> &'static Mutex<HashMap<RegistryKey, Arc<SqlitePool>>> {
    POOL_REGISTRY.get_or_init(|| Mutex::new(HashMap::new()))
}

fn canonical_pool_path(path: &Path) -> PathBuf {
    if let Ok(canon) = std::fs::canonicalize(path) {
        return canon;
    }
    if let (Some(parent), Some(file_name)) = (path.parent(), path.file_name())
        && !parent.as_os_str().is_empty()
        && let Ok(canon_parent) = std::fs::canonicalize(parent)
    {
        return canon_parent.join(file_name);
    }
    path.to_path_buf()
}

/// Return the shared [`SqlitePool`] for `(canonical_path, profile)`.
pub fn shared_pool(path: impl AsRef<Path>, profile: PoolProfile) -> Arc<SqlitePool> {
    let path = path.as_ref();
    let canonical_path = canonical_pool_path(path);
    let key = RegistryKey { canonical_path: canonical_path.clone(), profile };
    let mut map = registry().lock().unwrap_or_else(|e| e.into_inner());
    Arc::clone(map.entry(key).or_insert_with(|| {
        SqlitePool::new(canonical_path, profile, SqlitePoolConfig::default())
    }))
}

/// Flush WAL and close all idle pooled connections for `path`.
pub fn evict_pool_for_path(path: impl AsRef<Path>) {
    let target = canonical_pool_path(path.as_ref());
    let pools: Vec<Arc<SqlitePool>> = {
        let mut map = registry().lock().unwrap_or_else(|e| e.into_inner());
        let matching_keys: Vec<RegistryKey> = map
            .keys()
            .filter(|k| k.canonical_path == target)
            .cloned()
            .collect();
        matching_keys
            .into_iter()
            .filter_map(|k| map.remove(&k))
            .collect()
    };
    for pool in pools {
        pool.flush_and_close();
    }
}

/// Flush WAL and close all idle pooled connections across the process (e.g., on daemon shutdown).
pub fn flush_and_close_all_pools() {
    let pools: Vec<Arc<SqlitePool>> = {
        let mut map = registry().lock().unwrap_or_else(|e| e.into_inner());
        map.drain().map(|(_, pool)| pool).collect()
    };
    for pool in pools {
        pool.flush_and_close();
    }
}

/// Opens a private SQLite database with the state-store invariants used by this crate.
///
/// The caller selects only the durability trade-off. Journal mode, foreign-key
/// enforcement, timeout, and filesystem permissions are not caller-controlled.
pub fn open_private_wal(
    path: impl AsRef<Path>,
    synchronous: SynchronousMode,
) -> rusqlite::Result<Connection> {
    let path = path.as_ref();
    prepare_private_path(path).map_err(io_to_sql)?;

    let connection = Connection::open(path)?;
    connection.busy_timeout(Duration::from_secs(5))?;
    connection.set_prepared_statement_cache_capacity(PREPARED_STATEMENT_CACHE_CAPACITY);
    connection.pragma_update(None, "foreign_keys", true)?;
    let current_journal_mode: String =
        connection.pragma_query_value(None, "journal_mode", |row| row.get(0))?;
    if !current_journal_mode.eq_ignore_ascii_case("wal") {
        connection.pragma_update(None, "journal_mode", "WAL")?;
    }
    connection.pragma_update(None, "synchronous", synchronous.sqlite_value())?;

    restrict_private_sqlite_files(path)?;
    Ok(connection)
}

fn ensure_single_private_file(
    path: &Path,
    cached: Option<FileIdentity>,
    allow_missing: bool,
) -> rusqlite::Result<(Option<FileIdentity>, bool)> {
    let meta = match std::fs::symlink_metadata(path) {
        Ok(meta) => meta,
        Err(err) if allow_missing && err.kind() == std::io::ErrorKind::NotFound => {
            return Ok((None, false));
        }
        Err(err) => return Err(io_to_sql(err)),
    };
    if meta.file_type().is_symlink() {
        return Err(io_to_sql(std::io::Error::new(
            std::io::ErrorKind::InvalidInput,
            format!("refusing to restrict symlink sqlite file: {}", path.display()),
        )));
    }
    let observed_id = FileIdentity::from_metadata(&meta);
    #[cfg(unix)]
    let mode_ok = {
        use std::os::unix::fs::PermissionsExt;
        (meta.permissions().mode() & 0o777) == 0o600
    };
    #[cfg(not(unix))]
    let mode_ok = true;

    if cached == Some(observed_id) && mode_ok {
        return Ok((Some(observed_id), false));
    }

    restrict_private_file(path).map_err(io_to_sql)?;
    let post_meta = std::fs::symlink_metadata(path).map_err(io_to_sql)?;
    if post_meta.file_type().is_symlink() {
        return Err(io_to_sql(std::io::Error::new(
            std::io::ErrorKind::InvalidInput,
            format!("sqlite file became a symlink during restrict: {}", path.display()),
        )));
    }
    let post_id = FileIdentity::from_metadata(&post_meta);
    Ok((Some(post_id), true))
}

pub(crate) fn restrict_private_sqlite_files(path: &Path) -> rusqlite::Result<()> {
    let _ = ensure_single_private_file(path, None, false)?;
    for sidecar in sqlite_sidecars(path) {
        let _ = ensure_single_private_file(&sidecar, None, true)?;
    }
    Ok(())
}

fn prepare_private_path(path: &Path) -> std::io::Result<()> {
    if let Some(parent) = path.parent().filter(|parent| !parent.as_os_str().is_empty()) {
        std::fs::create_dir_all(parent)?;
        restrict_private_directory(parent)?;
    }

    let mut options = OpenOptions::new();
    options.read(true).write(true).create(true);
    #[cfg(unix)]
    options.mode(0o600);
    drop(options.open(path)?);
    restrict_private_file(path)
}

fn sqlite_sidecars(path: &Path) -> [PathBuf; 2] {
    let mut wal = path.as_os_str().to_os_string();
    wal.push("-wal");
    let mut shared_memory = path.as_os_str().to_os_string();
    shared_memory.push("-shm");
    [PathBuf::from(wal), PathBuf::from(shared_memory)]
}

pub(crate) async fn spawn_blocking_sql<T, F>(op: F) -> rusqlite::Result<T>
where
    T: Send + 'static,
    F: FnOnce() -> rusqlite::Result<T> + Send + 'static,
{
    tokio::task::spawn_blocking(op)
        .await
        .map_err(|err| io_to_sql(std::io::Error::other(format!("sqlite worker task failed: {err}"))))?
}

fn io_to_sql(error: std::io::Error) -> rusqlite::Error {
    rusqlite::Error::ToSqlConversionFailure(Box::new(error))
}

#[cfg(test)]
mod tests {
    use super::*;
    use proptest::prelude::*;
    use std::panic::{AssertUnwindSafe, catch_unwind};
    use std::time::Instant;

    #[test]
    fn opener_applies_wal_foreign_keys_timeout_and_typed_synchronous_modes() {
        let temp = tempfile::tempdir().expect("tempdir");
        let path = temp.path().join("private").join("state.sqlite");

        let connection = open_private_wal(&path, SynchronousMode::Full).expect("open full");
        let journal: String = connection
            .pragma_query_value(None, "journal_mode", |row| row.get(0))
            .expect("journal mode");
        let foreign_keys: i64 = connection
            .pragma_query_value(None, "foreign_keys", |row| row.get(0))
            .expect("foreign keys");
        let synchronous: i64 = connection
            .pragma_query_value(None, "synchronous", |row| row.get(0))
            .expect("synchronous");
        let busy_timeout: i64 = connection
            .pragma_query_value(None, "busy_timeout", |row| row.get(0))
            .expect("busy timeout");
        assert_eq!(journal.to_ascii_lowercase(), "wal");
        assert_eq!(foreign_keys, 1);
        assert_eq!(synchronous, 2);
        assert_eq!(busy_timeout, 5_000);
        drop(connection);

        let connection = open_private_wal(&path, SynchronousMode::Normal).expect("open normal");
        let synchronous: i64 = connection
            .pragma_query_value(None, "synchronous", |row| row.get(0))
            .expect("synchronous");
        assert_eq!(synchronous, 1);
    }

    #[cfg(unix)]
    #[test]
    fn database_directory_and_existing_wal_sidecars_are_owner_only() {
        use std::os::unix::fs::PermissionsExt;

        let temp = tempfile::tempdir().expect("tempdir");
        let directory = temp.path().join("private");
        let path = directory.join("state.sqlite");
        let connection = open_private_wal(&path, SynchronousMode::Normal).expect("open");
        connection
            .execute_batch(
                "CREATE TABLE sample (id INTEGER PRIMARY KEY, value TEXT NOT NULL);
                 INSERT INTO sample (value) VALUES ('one');",
            )
            .expect("write WAL state");
        restrict_private_sqlite_files(&path).expect("restrict sidecars");

        assert_eq!(
            std::fs::metadata(&directory).expect("directory metadata").permissions().mode() & 0o777,
            0o700
        );
        assert_eq!(
            std::fs::metadata(&path).expect("database metadata").permissions().mode() & 0o777,
            0o600
        );
        for sidecar in sqlite_sidecars(&path) {
            if sidecar.exists() {
                assert_eq!(
                    std::fs::metadata(sidecar).expect("sidecar metadata").permissions().mode()
                        & 0o777,
                    0o600
                );
            }
        }
    }

    #[derive(Debug, Clone)]
    enum PoolOp {
        AcquireReader,
        AcquireWriter,
        DropReaderNormal,
        DropReaderDiscarded,
        DropReaderOnPanic,
        DropWriterNormal,
        DropWriterDiscarded,
        DropWriterOnPanic,
        DropWriterUncommittedTx,
        FlushAndClose,
    }

    fn pool_op_strategy() -> impl Strategy<Value = PoolOp> {
        prop_oneof![
            4 => Just(PoolOp::AcquireReader),
            2 => Just(PoolOp::AcquireWriter),
            3 => Just(PoolOp::DropReaderNormal),
            1 => Just(PoolOp::DropReaderDiscarded),
            1 => Just(PoolOp::DropReaderOnPanic),
            2 => Just(PoolOp::DropWriterNormal),
            1 => Just(PoolOp::DropWriterDiscarded),
            1 => Just(PoolOp::DropWriterOnPanic),
            1 => Just(PoolOp::DropWriterUncommittedTx),
            1 => Just(PoolOp::FlushAndClose),
        ]
    }

    proptest! {
        #![proptest_config(ProptestConfig::with_cases(24))]

        #[test]
        fn prop_pool_connection_cap_and_zero_slot_leak(
            max_readers in 0usize..=6,
            ops in prop::collection::vec(pool_op_strategy(), 1..=32),
        ) {
            let temp = tempfile::tempdir().expect("tempdir");
            let path = temp.path().join("prop_pool.sqlite");
            let pool = SqlitePool::new(
                path,
                PoolProfile::PrivateWal(SynchronousMode::Normal),
                SqlitePoolConfig { max_readers, statement_cache_capacity: 32 },
            );
            {
                let conn = pool.acquire_writer().expect("init writer");
                conn.execute_batch("CREATE TABLE IF NOT EXISTS kv (k INTEGER PRIMARY KEY, v TEXT);")
                    .expect("create table");
            }

            let mut held_readers: Vec<PooledConnection> = Vec::new();
            let mut held_writer: Option<PooledConnection> = None;

            for op in ops {
                match op {
                    PoolOp::AcquireReader => {
                        if max_readers == 0 {
                            if held_writer.is_none() {
                                held_writer = Some(pool.acquire_reader().expect("reader via writer"));
                            }
                        } else if held_readers.len() < max_readers {
                            held_readers.push(pool.acquire_reader().expect("acquire reader"));
                        }
                    }
                    PoolOp::AcquireWriter => {
                        if held_writer.is_none() {
                            held_writer = Some(pool.acquire_writer().expect("acquire writer"));
                        }
                    }
                    PoolOp::DropReaderNormal => {
                        held_readers.pop();
                    }
                    PoolOp::DropReaderDiscarded => {
                        if let Some(mut conn) = held_readers.pop() {
                            conn.discard();
                        }
                    }
                    PoolOp::DropReaderOnPanic => {
                        if let Some(conn) = held_readers.pop() {
                            let _ = catch_unwind(AssertUnwindSafe(move || {
                                let _held = conn;
                                panic!("simulated reader failure");
                            }));
                        }
                    }
                    PoolOp::DropWriterNormal => {
                        held_writer.take();
                    }
                    PoolOp::DropWriterDiscarded => {
                        if let Some(mut conn) = held_writer.take() {
                            conn.discard();
                        }
                    }
                    PoolOp::DropWriterOnPanic => {
                        if let Some(conn) = held_writer.take() {
                            let _ = catch_unwind(AssertUnwindSafe(move || {
                                let _held = conn;
                                panic!("simulated writer failure");
                            }));
                        }
                    }
                    PoolOp::DropWriterUncommittedTx => {
                        if let Some(conn) = held_writer.take() {
                            let _ = conn.execute_batch("BEGIN IMMEDIATE; INSERT OR REPLACE INTO kv(k, v) VALUES (1, 'dirty');");
                            drop(conn);
                            // Next writer must see clean autocommit state.
                            let check = pool.acquire_writer().expect("reacquire after dirty tx");
                            prop_assert!(check.is_autocommit());
                            held_writer = Some(check);
                        }
                    }
                    PoolOp::FlushAndClose => {
                        pool.flush_and_close();
                    }
                }

                let s = pool.stats();
                prop_assert!(
                    s.total_open_connections <= max_readers + 1,
                    "open connections {} exceeded max_readers + 1 ({})",
                    s.total_open_connections,
                    max_readers + 1
                );
                prop_assert!(
                    s.active_readers + s.idle_readers <= max_readers,
                    "reader count {} + {} exceeded max_readers {}",
                    s.active_readers,
                    s.idle_readers,
                    max_readers
                );
            }

            held_readers.clear();
            held_writer.take();

            let final_stats = pool.stats();
            prop_assert_eq!(final_stats.active_readers, 0);
            prop_assert!(!final_stats.writer_in_use);
            prop_assert!(final_stats.total_open_connections <= max_readers + 1);

            pool.flush_and_close();
            let closed_stats = pool.stats();
            prop_assert_eq!(closed_stats.idle_readers, 0);
            prop_assert!(!closed_stats.writer_cached);
            prop_assert_eq!(closed_stats.total_open_connections, 0);
        }

        #[test]
        fn prop_inode_rotation_invalidates_stale_connections(
            max_readers in 1usize..=4,
            generations in prop::collection::vec(1i64..=10_000, 2..=6),
        ) {
            let temp = tempfile::tempdir().expect("tempdir");
            let path = temp.path().join("rotated.sqlite");
            let pool = SqlitePool::new(
                path.clone(),
                PoolProfile::PrivateWal(SynchronousMode::Normal),
                SqlitePoolConfig { max_readers, statement_cache_capacity: 16 },
            );

            for (idx, gen_val) in generations.iter().enumerate() {
                if idx > 0 {
                    // Atomically replace the SQLite file with a brand-new inode.
                    let replacement = temp.path().join(format!("replacement_{idx}.sqlite"));
                    {
                        let fresh = open_private_wal(&replacement, SynchronousMode::Normal)
                            .expect("create replacement db");
                        fresh
                            .execute_batch(&format!(
                                "CREATE TABLE gen_marker (val INTEGER NOT NULL);
                                 INSERT INTO gen_marker(val) VALUES ({gen_val});"
                            ))
                            .expect("seed replacement");
                    }
                    // Remove old WAL/SHM sidecars before swapping so SQLite doesn't replay old WAL.
                    for sidecar in sqlite_sidecars(&path) {
                        let _ = std::fs::remove_file(sidecar);
                    }
                    std::fs::rename(&replacement, &path).expect("atomic rename");
                } else {
                    let conn = pool.acquire_writer().expect("initial writer");
                    conn.execute_batch(&format!(
                        "CREATE TABLE gen_marker (val INTEGER NOT NULL);
                         INSERT INTO gen_marker(val) VALUES ({gen_val});"
                    ))
                    .expect("seed initial");
                }

                // Both reader and writer must immediately observe the new inode's generation.
                let r = pool.acquire_reader().expect("reader after generation");
                let observed_r: i64 = r
                    .prepare_cached("SELECT val FROM gen_marker LIMIT 1")
                    .expect("prepare cached reader")
                    .query_row([], |row| row.get(0))
                    .expect("query reader");
                prop_assert_eq!(observed_r, *gen_val);
                drop(r);

                let w = pool.acquire_writer().expect("writer after generation");
                let observed_w: i64 = w
                    .prepare_cached("SELECT val FROM gen_marker LIMIT 1")
                    .expect("prepare cached writer")
                    .query_row([], |row| row.get(0))
                    .expect("query writer");
                prop_assert_eq!(observed_w, *gen_val);
                drop(w);

                let s = pool.stats();
                prop_assert!(s.total_open_connections <= max_readers + 1);
                if idx > 0 {
                    prop_assert!(s.inode_rotations >= idx as u64);
                }
            }
        }

        #[test]
        fn prop_concurrent_readers_and_writers_never_exceed_cap_or_leak(
            max_readers in 1usize..=4,
            threads in 2usize..=6,
            iters_per_thread in 4usize..=12,
        ) {
            let temp = tempfile::tempdir().expect("tempdir");
            let path = temp.path().join("concurrent.sqlite");
            let pool = SqlitePool::new(
                path,
                PoolProfile::PrivateWal(SynchronousMode::Normal),
                SqlitePoolConfig { max_readers, statement_cache_capacity: 16 },
            );
            {
                let conn = pool.acquire_writer().expect("init");
                conn.execute_batch(
                    "CREATE TABLE counter (id INTEGER PRIMARY KEY, n INTEGER NOT NULL);
                     INSERT INTO counter(id, n) VALUES (1, 0);",
                )
                .expect("seed");
            }

            let mut handles = Vec::with_capacity(threads);
            for t in 0..threads {
                let p = Arc::clone(&pool);
                handles.push(std::thread::spawn(move || {
                    for i in 0..iters_per_thread {
                        if (t + i) % 3 == 0 {
                            let w = p.acquire_writer().expect("concurrent writer");
                            let s = p.stats();
                            assert!(s.total_open_connections <= max_readers + 1);
                            w.prepare_cached("UPDATE counter SET n = n + 1 WHERE id = 1")
                                .expect("prep update")
                                .execute([])
                                .expect("exec update");
                        } else {
                            let mut r = p.acquire_reader().expect("concurrent reader");
                            let s = p.stats();
                            assert!(s.total_open_connections <= max_readers + 1);
                            let _n: i64 = r
                                .prepare_cached("SELECT n FROM counter WHERE id = 1")
                                .expect("prep select")
                                .query_row([], |row| row.get(0))
                                .expect("exec select");
                            if (t + i) % 7 == 0 {
                                r.discard();
                            }
                        }
                    }
                }));
            }
            for h in handles {
                h.join().expect("worker thread joined");
            }
            let s = pool.stats();
            prop_assert_eq!(s.active_readers, 0);
            prop_assert!(!s.writer_in_use);
            prop_assert!(s.total_open_connections <= max_readers + 1);
            prop_assert!(s.reuse_count > 0);
        }
    }

    #[test]
    fn pooled_hot_reads_significantly_outperform_per_call_open_and_prepare() {
        let temp = tempfile::tempdir().expect("tempdir");
        let path = temp.path().join("bench_state.sqlite");
        {
            let conn = open_private_wal(&path, SynchronousMode::Normal).expect("seed");
            conn.execute_batch(
                "CREATE TABLE hot_rows (id INTEGER PRIMARY KEY, payload TEXT NOT NULL);
                 INSERT INTO hot_rows (id, payload) VALUES (1, 'hello-pulselead-hot-read');",
            )
            .expect("seed table");
        }

        // Baseline: open_private_wal + prepare on every read (100 iterations).
        let unpooled_start = Instant::now();
        for _ in 0..100 {
            let conn = open_private_wal(&path, SynchronousMode::Normal).expect("unpooled open");
            let mut stmt = conn.prepare("SELECT payload FROM hot_rows WHERE id = ?1").expect("prep");
            let val: String = stmt.query_row([1], |row| row.get(0)).expect("row");
            assert_eq!(val, "hello-pulselead-hot-read");
        }
        let unpooled_elapsed = unpooled_start.elapsed();

        // Pooled: acquire_reader + prepare_cached (100 iterations, after 1 warm-up).
        let pool = SqlitePool::new(
            path,
            PoolProfile::PrivateWal(SynchronousMode::Normal),
            SqlitePoolConfig::default(),
        );
        {
            let conn = pool.acquire_reader().expect("warmup");
            let mut stmt = conn
                .prepare_cached("SELECT payload FROM hot_rows WHERE id = ?1")
                .expect("warmup prep");
            let _: String = stmt.query_row([1], |row| row.get(0)).expect("warmup row");
        }
        let pooled_start = Instant::now();
        for _ in 0..100 {
            let conn = pool.acquire_reader().expect("pooled open");
            let mut stmt = conn
                .prepare_cached("SELECT payload FROM hot_rows WHERE id = ?1")
                .expect("cached prep");
            let val: String = stmt.query_row([1], |row| row.get(0)).expect("row");
            assert_eq!(val, "hello-pulselead-hot-read");
        }
        let pooled_elapsed = pooled_start.elapsed();

        let stats = pool.stats();
        let speedup = unpooled_elapsed.as_secs_f64() / pooled_elapsed.as_secs_f64().max(1e-9);
        eprintln!(
            "state_db 100-read bench: unpooled={:.2}ms pooled={:.2}ms speedup={:.1}x (opens={}, reuses={})",
            unpooled_elapsed.as_secs_f64() * 1000.0,
            pooled_elapsed.as_secs_f64() * 1000.0,
            speedup,
            stats.open_count,
            stats.reuse_count
        );
        assert_eq!(stats.open_count, 1, "all 100 hot reads must reuse the single cached reader");
        assert!(stats.reuse_count >= 100);
        assert!(
            unpooled_elapsed > pooled_elapsed * 5,
            "expected >=5x speedup on 100 hot reads: unpooled={unpooled_elapsed:?}, pooled={pooled_elapsed:?}"
        );
    }

    fn wait_until_waiter_counts(
        pool: &SqlitePool,
        expected_writers: usize,
        expected_readers: usize,
    ) {
        let deadline = Instant::now() + Duration::from_secs(2);
        while pool.waiting_counts() != (expected_writers, expected_readers) {
            assert!(
                Instant::now() < deadline,
                "timed out waiting for pool waiter counts ({expected_writers}, {expected_readers}); actual={:?}",
                pool.waiting_counts()
            );
            std::thread::yield_now();
        }
    }

    /// Regression for lost wakeup between writer and reader wait queues:
    /// With a single shared Condvar + notify_one(), releasing the writer while
    /// reader slots stay saturated wakes a queued reader (which re-sleeps),
    /// permanently stranding the waiting writer — and symmetrically when
    /// releasing a reader while the writer slot stays held.
    /// Separate `writer_available` and `reader_available` condvars must wake
    /// the matching waiter immediately without releasing the opposite slot.
    #[test]
    fn separate_condvars_prevent_cross_role_lost_wakeup_both_directions() {
        let temp = tempfile::tempdir().expect("tempdir");
        let path = temp.path().join("lost_wakeup.sqlite");
        let pool = SqlitePool::new(
            path,
            PoolProfile::PrivateWal(SynchronousMode::Normal),
            SqlitePoolConfig { max_readers: 1, statement_cache_capacity: 16 },
        );
        {
            let w = pool.acquire_writer().expect("seed writer");
            w.execute_batch("CREATE TABLE probe (id INTEGER PRIMARY KEY);")
                .expect("create probe");
        }

        // Direction 1: reader slot saturated + 4 waiting readers queued AHEAD of 1 waiting writer.
        // Dropping the held writer MUST wake the waiting writer even though the reader slot stays held.
        {
            let held_writer = pool.acquire_writer().expect("hold writer");
            let held_reader = pool.acquire_reader().expect("hold reader");

            let (readers_done_tx, readers_done_rx) = std::sync::mpsc::channel();
            let mut reader_handles = Vec::new();
            for _ in 0..4 {
                let p = Arc::clone(&pool);
                let tx = readers_done_tx.clone();
                reader_handles.push(std::thread::spawn(move || {
                    let _r = p.acquire_reader().expect("queued reader");
                    let _ = tx.send(());
                }));
            }
            wait_until_waiter_counts(&pool, 0, 4);

            let (writer_acquired_tx, writer_acquired_rx) = std::sync::mpsc::channel();
            let p_w = Arc::clone(&pool);
            let writer_handle = std::thread::spawn(move || {
                let _w = p_w.acquire_writer().expect("queued writer");
                let _ = writer_acquired_tx.send(());
            });
            wait_until_waiter_counts(&pool, 1, 4);

            // Release ONLY the writer; keep `held_reader` occupied!
            drop(held_writer);
            writer_acquired_rx
                .recv_timeout(Duration::from_secs(2))
                .expect("waiting writer must wake immediately even while reader slot stays saturated");
            writer_handle.join().expect("writer thread joined");

            // Now release the reader so queued readers drain cleanly.
            drop(held_reader);
            for _ in 0..4 {
                readers_done_rx
                    .recv_timeout(Duration::from_secs(2))
                    .expect("queued reader must drain after reader release");
            }
            for h in reader_handles {
                h.join().expect("reader thread joined");
            }
        }

        // Direction 2: writer slot saturated + 4 waiting writers queued AHEAD of 1 waiting reader.
        // Dropping the held reader MUST wake the waiting reader even though the writer slot stays held.
        {
            let held_writer = pool.acquire_writer().expect("hold writer 2");
            let held_reader = pool.acquire_reader().expect("hold reader 2");

            let (writers_done_tx, writers_done_rx) = std::sync::mpsc::channel();
            let mut writer_handles = Vec::new();
            for _ in 0..4 {
                let p = Arc::clone(&pool);
                let tx = writers_done_tx.clone();
                writer_handles.push(std::thread::spawn(move || {
                    let _w = p.acquire_writer().expect("queued writer 2");
                    let _ = tx.send(());
                }));
            }
            wait_until_waiter_counts(&pool, 4, 0);

            let (reader_acquired_tx, reader_acquired_rx) = std::sync::mpsc::channel();
            let p_r = Arc::clone(&pool);
            let reader_handle = std::thread::spawn(move || {
                let _r = p_r.acquire_reader().expect("queued reader 2");
                let _ = reader_acquired_tx.send(());
            });
            wait_until_waiter_counts(&pool, 4, 1);

            // Release ONLY the reader; keep `held_writer` occupied!
            drop(held_reader);
            reader_acquired_rx
                .recv_timeout(Duration::from_secs(2))
                .expect("waiting reader must wake immediately even while writer slot stays saturated");
            reader_handle.join().expect("reader thread joined");

            // Now release the writer so queued writers drain cleanly.
            drop(held_writer);
            for _ in 0..4 {
                writers_done_rx
                    .recv_timeout(Duration::from_secs(2))
                    .expect("queued writer must drain after writer release");
            }
            for h in writer_handles {
                h.join().expect("writer thread joined");
            }
        }

        let stats = pool.stats();
        assert_eq!(stats.active_readers, 0);
        assert!(!stats.writer_in_use);
        assert!(stats.total_open_connections <= 2);
        assert_eq!(pool.waiting_counts(), (0, 0));
    }

    #[cfg(unix)]
    #[test]
    fn ensure_sidecars_restricted_is_one_shot_and_resets_on_flush_or_rotation() {
        use std::os::unix::fs::PermissionsExt;

        let temp = tempfile::tempdir().expect("tempdir");
        let path = temp.path().join("sidecar_once.sqlite");
        // Seed main DB file without WAL/SHM sidecars yet.
        std::fs::write(&path, b"").expect("seed empty main file");
        std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o644))
            .expect("widen main perms");
        let pool = SqlitePool::new(
            path.clone(),
            PoolProfile::PrivateWal(SynchronousMode::Normal),
            SqlitePoolConfig::default(),
        );
        // 1. Before sidecars exist: main file is restricted, sidecars remain uncached (not falsely true).
        pool.ensure_sidecars_restricted().expect("restrict before sidecars");
        let (cached_before, chmods_before) = pool.sidecar_cache_state_for_test();
        assert_eq!(cached_before, [false, false], "absent sidecars must not be cached");
        assert!(chmods_before >= 1);

        // 2. Open WAL connection and write so -wal and -shm sidecars appear.
        {
            let conn = pool.acquire_writer().expect("acquire writer");
            conn.execute_batch(
                "CREATE TABLE t (id INTEGER PRIMARY KEY, v TEXT NOT NULL);
                 INSERT INTO t (v) VALUES ('x');",
            )
            .expect("seed wal");
        }
        // Explicitly widen sidecar perms to verify ensure_sidecars_restricted fixes them to 0o600.
        for sidecar in sqlite_sidecars(&path) {
            std::fs::set_permissions(&sidecar, std::fs::Permissions::from_mode(0o644))
                .expect("widen sidecar perms");
        }
        pool.ensure_sidecars_restricted().expect("first sidecar restrict");
        let (cached_after, chmods_after_first) = pool.sidecar_cache_state_for_test();
        assert_eq!(cached_after, [true, true], "both WAL/SHM sidecar inodes cached");
        for sidecar in sqlite_sidecars(&path) {
            assert_eq!(
                std::fs::symlink_metadata(&sidecar)
                    .expect("sidecar meta")
                    .permissions()
                    .mode()
                    & 0o777,
                0o600
            );
        }

        // 3. Repeated calls must perform ZERO additional chmod syscalls while inodes+modes match.
        pool.ensure_sidecars_restricted().expect("cached restrict 1");
        pool.ensure_sidecars_restricted().expect("cached restrict 2");
        let (_, chmods_after_noop) = pool.sidecar_cache_state_for_test();
        assert_eq!(
            chmods_after_noop, chmods_after_first,
            "repeated ensure_sidecars_restricted must skip redundant chmods"
        );

        // 4. Sidecar deletion + recreation with 0o644 (main DB inode unchanged!) MUST be caught.
        let wal_path = sqlite_sidecars(&path)[0].clone();
        let wal_bytes = std::fs::read(&wal_path).expect("read wal");
        std::fs::remove_file(&wal_path).expect("remove wal");
        std::fs::write(&wal_path, &wal_bytes).expect("recreate wal");
        std::fs::set_permissions(&wal_path, std::fs::Permissions::from_mode(0o644))
            .expect("widen recreated wal");
        pool.ensure_sidecars_restricted().expect("restrict recreated wal");
        let (_, chmods_after_recreate) = pool.sidecar_cache_state_for_test();
        assert!(
            chmods_after_recreate > chmods_after_noop,
            "recreated sidecar must trigger chmod"
        );
        assert_eq!(
            std::fs::symlink_metadata(&wal_path)
                .expect("recreated wal meta")
                .permissions()
                .mode()
                & 0o777,
            0o600
        );

        // 5. flush_and_close resets cached sidecar state.
        pool.flush_and_close();
        assert_eq!(pool.sidecar_cache_state_for_test().0, [false, false]);

        // 6. Re-populate then verify invalidate_and_close resets cached sidecar state.
        {
            let conn = pool.acquire_writer().expect("reopen writer");
            conn.execute("INSERT INTO t (v) VALUES ('y')", []).expect("write y");
        }
        pool.ensure_sidecars_restricted().expect("re-restrict");
        assert_eq!(pool.sidecar_cache_state_for_test().0, [true, true]);
        pool.invalidate_and_close();
        assert_eq!(pool.sidecar_cache_state_for_test().0, [false, false]);

        // 7. Main DB inode rotation (remove + new file) resets cached sidecar state on next acquire.
        {
            let conn = pool.acquire_writer().expect("writer before rotate");
            conn.execute("INSERT INTO t (v) VALUES ('z')", []).expect("write z");
        }
        pool.ensure_sidecars_restricted().expect("restrict before rotate");
        assert_eq!(pool.sidecar_cache_state_for_test().0, [true, true]);
        std::fs::remove_file(&path).expect("unlink main db");
        let _rotated = pool.acquire_writer().expect("writer after rotate");
        assert_eq!(
            pool.sidecar_cache_state_for_test().0,
            [false, false],
            "inode rotation must clear cached sidecar identities"
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn async_concurrent_ledgers_and_cache_reuse_pool_without_blocking_tokio() {
        use crate::domain::{
            MutationAction, PreparedNonTelegramSource, PreparedOutboundSource, PreparedSendTarget,
            TypingAction,
        };
        use crate::ledger::AsyncSendLedger;
        use crate::message_cache::MessageCache;
        use crate::mutation_ledger::AsyncMutationLedger;
        use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

        let temp = tempfile::tempdir().expect("tempdir");
        let state_path = temp.path().join("concurrent_async_state.sqlite");
        let cache_path = temp.path().join("concurrent_async_cache.sqlite");
        let send_ledger = AsyncSendLedger::new(state_path.clone());
        let mutation_ledger = AsyncMutationLedger::new(state_path.clone());
        let message_cache = MessageCache::open(&cache_path).expect("open cache");
        message_cache.initialize().expect("init cache");

        // Concurrent Tokio heartbeat runs while SQLite work is active and records overlap ticks.
        let sql_done = Arc::new(AtomicBool::new(false));
        let overlap_ticks = Arc::new(AtomicUsize::new(0));
        let sql_done_hb = Arc::clone(&sql_done);
        let overlap_ticks_hb = Arc::clone(&overlap_ticks);
        let heartbeat = tokio::spawn(async move {
            let mut ticks = 0usize;
            while !sql_done_hb.load(Ordering::Relaxed) || ticks < 4 {
                tokio::time::sleep(Duration::from_millis(2)).await;
                ticks += 1;
                if !sql_done_hb.load(Ordering::Relaxed) {
                    overlap_ticks_hb.fetch_add(1, Ordering::Relaxed);
                }
                if ticks >= 500 {
                    break;
                }
            }
            ticks
        });

        let mut tasks = Vec::new();
        for idx in 0..16usize {
            let s = send_ledger.clone();
            let m = mutation_ledger.clone();
            let c = message_cache.clone();
            tasks.push(tokio::spawn(async move {
                let prepared_send = s
                    .prepare(
                        7,
                        format!("chat_{idx}"),
                        PreparedSendTarget {
                            display_name: format!("User {idx}"),
                            username: None,
                            kind: "user".to_string(),
                        },
                        PreparedOutboundSource::NonTelegram(
                            PreparedNonTelegramSource::SelfOriginated,
                        ),
                        format!("hello #{idx}"),
                        None,
                        format!("{idx:064x}"),
                    )
                    .await
                    .expect("async prepare send");
                let fetched_send = s
                    .get(&prepared_send.public.draft_id)
                    .await
                    .expect("async get send")
                    .expect("send present");
                assert_eq!(fetched_send.public.draft_id, prepared_send.public.draft_id);

                let prepared_mut = m
                    .prepare(
                        7,
                        MutationAction::SendTypingAction {
                            chat_id: format!("chat_{idx}"),
                            action: TypingAction::Typing,
                        },
                        format!("{:064x}", idx + 1000),
                    )
                    .await
                    .expect("async prepare mutation");
                let fetched_mut = m
                    .get(&prepared_mut.public.mutation_id)
                    .await
                    .expect("async get mutation")
                    .expect("mutation present");
                assert_eq!(fetched_mut.public.mutation_id, prepared_mut.public.mutation_id);

                let cache_ok = tokio::task::spawn_blocking(move || {
                    let _ = c.account_generation(7)?;
                    c.bound_account_generations()
                })
                .await
                .expect("cache join")
                .expect("cache read");
                assert!(cache_ok.is_empty());
            }));
        }

        for task in tasks {
            task.await.expect("ledger+cache task completed");
        }
        sql_done.store(true, Ordering::Relaxed);
        let total_ticks = heartbeat.await.expect("heartbeat");
        assert!(total_ticks >= 4);
        assert!(
            overlap_ticks.load(Ordering::Relaxed) >= 1,
            "Tokio heartbeat must tick while concurrent SQLite tasks run on blocking pool"
        );

        let pool = shared_pool(&state_path, PoolProfile::PrivateWal(SynchronousMode::Full));
        let stats = pool.stats();
        assert_eq!(stats.active_readers, 0);
        assert!(!stats.writer_in_use);
        assert!(
            stats.total_open_connections <= DEFAULT_MAX_READERS + 1,
            "open connections exceeded pool cap: {stats:?}"
        );
        assert!(
            stats.open_count <= (DEFAULT_MAX_READERS + 1) as u64,
            "pool must reuse connections instead of opening per call: {stats:?}"
        );
        assert!(
            stats.reuse_count >= 40,
            "expected heavy connection reuse across 64 concurrent ledger ops: {stats:?}"
        );

        let cache_pool = shared_pool(&cache_path, PoolProfile::PrivateWal(SynchronousMode::Normal));
        let cache_stats = cache_pool.stats();
        assert_eq!(cache_stats.active_readers, 0);
        assert!(!cache_stats.writer_in_use);
        assert!(
            cache_stats.open_count <= (DEFAULT_MAX_READERS + 1) as u64,
            "message cache pool must reuse connections: {cache_stats:?}"
        );
        assert!(
            cache_stats.reuse_count >= 16,
            "expected connection reuse across 32 concurrent cache reads: {cache_stats:?}"
        );

        evict_pool_for_path(&state_path);
        evict_pool_for_path(&cache_path);
    }
}
