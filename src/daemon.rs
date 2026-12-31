#![cfg_attr(not(unix), allow(dead_code))]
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

#[cfg(not(unix))]
compile_error!("the telegram-personal-mcp daemon transport is supported only on Unix");

use fs2::FileExt;
use rmcp::ServiceExt;
use std::ffi::OsString;
use std::fs::{self, File, OpenOptions};
use std::io::{self, Read, Seek, SeekFrom, Write};
use std::ops::Deref;
use std::os::unix::fs::{FileTypeExt, MetadataExt, OpenOptionsExt, PermissionsExt};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tokio::net::{UnixListener, UnixStream};
use tokio::sync::{OwnedSemaphorePermit, Semaphore, watch};
use tokio::task::JoinSet;
use tokio::time::Instant;

pub const DEFAULT_MAX_CONCURRENT_CONNECTIONS: usize = 64;
pub const MAX_CONCURRENT_CONNECTIONS_LIMIT: usize = 4096;
pub const DEFAULT_INIT_HANDSHAKE_TIMEOUT: Duration = Duration::from_secs(15);
pub const MAX_INIT_HANDSHAKE_TIMEOUT_SECS: u64 = 300;
/// Maximum size of a single daemon log file before rotation (5 MiB).
pub const DEFAULT_LOG_MAX_BYTES: u64 = 5 * 1024 * 1024;
/// Total daemon log files retained (active `daemon.log` + 1 rotated backup `daemon.log.1`).
pub const DEFAULT_LOG_MAX_FILES: usize = 2;

const SHUTDOWN_GRACE_PERIOD: Duration = Duration::from_secs(20);
const APP_DIR_NAME: &str = "telegram-personal-mcp";
const SOCKET_FILE_NAME: &str = "daemon.sock";
pub const READ_ONLY_SOCKET_FILE_NAME: &str = "daemon-ro.sock";
const LOCK_FILE_NAME: &str = "daemon.lock";
const LOG_FILE_NAME: &str = "daemon.log";
const IDENTITY_FILE_NAME: &str = "daemon.identity";
const IDENTITY_FORMAT: &str = "telegram-personal-mcp-daemon-identity-v1";
const SOCKET_POLL_INTERVAL: Duration = Duration::from_millis(100);

unsafe extern "C" {
    fn geteuid() -> u32;
}

/// Canonical filesystem locations used by one daemon and all of its stdio proxies.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct DaemonPaths {
    pub base_dir: PathBuf,
    pub socket_path: PathBuf,
    pub read_only_socket_path: Option<PathBuf>,
    pub lock_path: PathBuf,
    pub log_path: PathBuf,
    pub identity_path: PathBuf,
}

impl DaemonPaths {
    /// Derive every daemon path from an explicitly selected private directory.
    pub fn new(base_dir: impl Into<PathBuf>) -> Self {
        let base_dir = base_dir.into();
        Self {
            socket_path: base_dir.join(SOCKET_FILE_NAME),
            read_only_socket_path: Some(base_dir.join(READ_ONLY_SOCKET_FILE_NAME)),
            lock_path: base_dir.join(LOCK_FILE_NAME),
            log_path: base_dir.join(LOG_FILE_NAME),
            identity_path: base_dir.join(IDENTITY_FILE_NAME),
            base_dir,
        }
    }

    /// Override or disable (`None`) the secondary read-only Unix socket path.
    #[must_use]
    pub fn with_read_only_socket_path(mut self, path: Option<PathBuf>) -> Self {
        self.read_only_socket_path = path;
        self
    }

    /// Resolve the daemon directory without reading any credential-bearing state.
    ///
    /// The order is an explicit override, the per-user runtime directory, the
    /// per-user state directory, the conventional state directory below HOME,
    /// and finally a UID-scoped temporary directory.
    pub fn resolve_default() -> Self {
        resolve_with_env(|name| std::env::var_os(name), std::env::temp_dir(), effective_user_id())
    }

    /// Create or repair the daemon directory to owner-only permissions.
    pub fn ensure_private_base_dir(&self) -> io::Result<()> {
        ensure_private_directory(&self.base_dir)
    }

    /// Open the daemon log for append with owner-only permissions, rotating
    /// any pre-existing log file that has reached the default size ceiling.
    ///
    /// The caller owns log routing and must not write MCP protocol bytes here.
    pub fn open_log(&self) -> io::Result<File> {
        self.open_log_with_rotation(DEFAULT_LOG_MAX_BYTES, DEFAULT_LOG_MAX_FILES)
    }

    /// Open the daemon log for append after enforcing an explicit rotation cap.
    pub fn open_log_with_rotation(&self, max_bytes: u64, max_files: usize) -> io::Result<File> {
        self.ensure_private_base_dir()?;
        let _ = rotate_log_file(&self.log_path, max_bytes, max_files)?;
        open_private_append_file(&self.log_path)
    }

    /// Open a size-bounded rotating log writer for the daemon process.
    pub fn open_rotating_log_writer(
        &self,
        max_bytes: u64,
        max_files: usize,
    ) -> io::Result<RotatingLogWriter> {
        self.ensure_private_base_dir()?;
        RotatingLogWriter::open(self.log_path.clone(), max_bytes, max_files)
    }
}

/// Derive the rotated backup path (`<log>.1`, `<log>.2`, ...) for `index >= 1`.
#[must_use]
pub fn rotated_log_path(log_path: &Path, index: usize) -> PathBuf {
    let mut os = log_path.as_os_str().to_os_string();
    os.push(format!(".{index}"));
    PathBuf::from(os)
}

/// Rotate `log_path` when its current size is at least `max_bytes`, keeping at
/// most `max_files` files total (the active file plus `max_files - 1` backups).
///
/// Returns `Ok(true)` if a rotation or truncation occurred, `Ok(false)` when
/// the file does not exist or is still below `max_bytes`.
pub fn rotate_log_file(log_path: &Path, max_bytes: u64, max_files: usize) -> io::Result<bool> {
    if max_bytes == 0 || max_files == 0 {
        return Ok(false);
    }
    let metadata = match fs::symlink_metadata(log_path) {
        Ok(meta) => meta,
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(false),
        Err(error) => return Err(error),
    };
    if !metadata.file_type().is_file() {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "daemon log path is not a regular file",
        ));
    }
    if metadata.len() < max_bytes {
        return Ok(false);
    }

    if max_files == 1 {
        let file = OpenOptions::new().write(true).truncate(true).mode(0o600).open(log_path)?;
        enforce_private_regular_file(&file)?;
        return Ok(true);
    }

    let max_backups = max_files.saturating_sub(1);
    // Remove the oldest backup slot first if present, then shift down.
    let oldest = rotated_log_path(log_path, max_backups);
    match fs::remove_file(&oldest) {
        Ok(()) => {},
        Err(error) if error.kind() == io::ErrorKind::NotFound => {},
        Err(error) => return Err(error),
    }

    let mut idx = max_backups.saturating_sub(1);
    while idx >= 1 {
        let src = rotated_log_path(log_path, idx);
        let dst = rotated_log_path(log_path, idx.saturating_add(1));
        if src.exists() {
            fs::rename(&src, &dst)?;
            let _ = fs::set_permissions(&dst, fs::Permissions::from_mode(0o600));
        }
        idx = idx.saturating_sub(1);
    }

    let first_backup = rotated_log_path(log_path, 1);
    fs::rename(log_path, &first_backup)?;
    let _ = fs::set_permissions(&first_backup, fs::Permissions::from_mode(0o600));
    Ok(true)
}

#[derive(Debug)]
struct RotatingLogState {
    log_path: PathBuf,
    max_bytes: u64,
    max_files: usize,
    file: File,
    current_bytes: u64,
}

impl RotatingLogState {
    fn open(log_path: PathBuf, max_bytes: u64, max_files: usize) -> io::Result<Self> {
        let effective_max_bytes = max_bytes.max(1);
        let effective_max_files = max_files.max(1);
        let _ = rotate_log_file(&log_path, effective_max_bytes, effective_max_files)?;
        let file = open_private_append_file(&log_path)?;
        let current_bytes = file.metadata()?.len();
        Ok(Self {
            log_path,
            max_bytes: effective_max_bytes,
            max_files: effective_max_files,
            file,
            current_bytes,
        })
    }

    fn rotate_now(&mut self) -> io::Result<()> {
        let _ = self.file.flush();
        if self.max_files == 1 {
            self.file.set_len(0)?;
            self.file.seek(SeekFrom::Start(0))?;
            self.current_bytes = 0;
            return Ok(());
        }
        // Force rotation by ensuring the active file is moved to `.1` even if
        // current_bytes < max_bytes (when the incoming chunk would overflow).
        let max_backups = self.max_files.saturating_sub(1);
        let oldest = rotated_log_path(&self.log_path, max_backups);
        match fs::remove_file(&oldest) {
            Ok(()) => {},
            Err(error) if error.kind() == io::ErrorKind::NotFound => {},
            Err(error) => return Err(error),
        }
        let mut idx = max_backups.saturating_sub(1);
        while idx >= 1 {
            let src = rotated_log_path(&self.log_path, idx);
            let dst = rotated_log_path(&self.log_path, idx.saturating_add(1));
            if src.exists() {
                fs::rename(&src, &dst)?;
                let _ = fs::set_permissions(&dst, fs::Permissions::from_mode(0o600));
            }
            idx = idx.saturating_sub(1);
        }
        let first_backup = rotated_log_path(&self.log_path, 1);
        fs::rename(&self.log_path, &first_backup)?;
        let _ = fs::set_permissions(&first_backup, fs::Permissions::from_mode(0o600));
        self.file = open_private_append_file(&self.log_path)?;
        self.current_bytes = 0;
        Ok(())
    }

    fn write_bounded(&mut self, buf: &[u8]) -> io::Result<usize> {
        if buf.is_empty() {
            return Ok(0);
        }
        let incoming = u64::try_from(buf.len()).unwrap_or(u64::MAX);
        if self.current_bytes > 0 && self.current_bytes.saturating_add(incoming) > self.max_bytes {
            self.rotate_now()?;
        }
        if incoming > self.max_bytes {
            let cap = usize::try_from(self.max_bytes).unwrap_or(buf.len());
            let slice = buf.get(..cap).unwrap_or(buf);
            self.file.write_all(slice)?;
            self.current_bytes =
                self.current_bytes.saturating_add(u64::try_from(slice.len()).unwrap_or(0));
            return Ok(buf.len());
        }
        self.file.write_all(buf)?;
        self.current_bytes = self.current_bytes.saturating_add(incoming);
        Ok(buf.len())
    }
}

/// Thread-safe size-bounded rotating log writer for the persistent daemon.
///
/// Guarantees that the active `daemon.log` plus its rotated backups never
/// exceed `max_bytes * max_files` bytes on disk (including RAM-backed tmpfs).
#[derive(Clone, Debug)]
pub struct RotatingLogWriter {
    state: Arc<Mutex<RotatingLogState>>,
}

impl RotatingLogWriter {
    pub fn open(log_path: PathBuf, max_bytes: u64, max_files: usize) -> io::Result<Self> {
        let state = RotatingLogState::open(log_path, max_bytes, max_files)?;
        Ok(Self { state: Arc::new(Mutex::new(state)) })
    }

    /// Return the combined on-disk byte size of the active log and all backups.
    pub fn total_log_bytes(&self) -> io::Result<u64> {
        let guard = self.state.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        let mut total = match fs::symlink_metadata(&guard.log_path) {
            Ok(meta) => meta.len(),
            Err(error) if error.kind() == io::ErrorKind::NotFound => 0,
            Err(error) => return Err(error),
        };
        for idx in 1..guard.max_files {
            let backup = rotated_log_path(&guard.log_path, idx);
            match fs::symlink_metadata(&backup) {
                Ok(meta) => total = total.saturating_add(meta.len()),
                Err(error) if error.kind() == io::ErrorKind::NotFound => {},
                Err(error) => return Err(error),
            }
        }
        Ok(total)
    }
}

impl Write for RotatingLogWriter {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        let mut guard = self.state.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        guard.write_bounded(buf)
    }

    fn flush(&mut self) -> io::Result<()> {
        let mut guard = self.state.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        guard.file.flush()
    }
}

impl<'a> tracing_subscriber::fmt::MakeWriter<'a> for RotatingLogWriter {
    type Writer = RotatingLogWriter;

    fn make_writer(&'a self) -> Self::Writer {
        self.clone()
    }
}

/// Secret-free digest of every setting that changes daemon runtime behavior.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct DaemonConfigIdentity {
    sha256: String,
}

impl DaemonConfigIdentity {
    pub fn from_sha256(sha256: String) -> io::Result<Self> {
        if sha256.len() != 64
            || !sha256.bytes().all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
        {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "daemon configuration identity must be a lowercase SHA-256",
            ));
        }
        Ok(Self { sha256 })
    }

    pub fn sha256(&self) -> &str {
        &self.sha256
    }
}

impl Default for DaemonPaths {
    fn default() -> Self {
        Self::resolve_default()
    }
}

/// Result of a nonblocking singleton-lock attempt.
#[derive(Debug)]
#[allow(clippy::large_enum_variant)]
pub enum AcquireOutcome {
    Acquired(DaemonLease),
    AlreadyRunning,
}

/// Exclusive ownership of the daemon paths for one process lifetime.
#[derive(Debug)]
pub struct DaemonLease {
    paths: DaemonPaths,
    lock_file: File,
    bound_socket: Option<FileIdentity>,
    bound_read_only_socket: Option<(PathBuf, FileIdentity)>,
    bound_identity: Option<FileIdentity>,
    active: bool,
}

impl DaemonLease {
    /// Try to acquire the singleton lease without waiting.
    ///
    /// The PID is replaced only after the exclusive lock has been acquired.
    pub fn try_acquire(paths: DaemonPaths) -> io::Result<AcquireOutcome> {
        paths.ensure_private_base_dir()?;
        drop(paths.open_log()?);

        let mut lock_file = open_private_lock_file(&paths.lock_path)?;
        match FileExt::try_lock_exclusive(&lock_file) {
            Ok(()) => {},
            Err(error) if error.kind() == io::ErrorKind::WouldBlock => {
                return Ok(AcquireOutcome::AlreadyRunning);
            },
            Err(error) => return Err(error),
        }

        if let Err(error) = write_current_pid(&mut lock_file) {
            let _ = FileExt::unlock(&lock_file);
            return Err(error);
        }

        Ok(AcquireOutcome::Acquired(Self {
            paths,
            lock_file,
            bound_socket: None,
            bound_read_only_socket: None,
            bound_identity: None,
            active: true,
        }))
    }

    pub fn paths(&self) -> &DaemonPaths {
        &self.paths
    }

    fn remove_stale_socket_at(&mut self, path: &Path) -> io::Result<()> {
        if !self.active {
            return Err(io::Error::new(
                io::ErrorKind::NotConnected,
                "daemon lease is no longer active",
            ));
        }

        let metadata = match fs::symlink_metadata(path) {
            Ok(metadata) => metadata,
            Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(()),
            Err(error) => return Err(error),
        };
        if !metadata.file_type().is_socket() {
            return Err(io::Error::new(
                io::ErrorKind::AlreadyExists,
                "daemon socket path is occupied by a non-socket entry",
            ));
        }
        if metadata.uid() != effective_user_id() {
            return Err(io::Error::new(
                io::ErrorKind::PermissionDenied,
                "daemon socket is not owned by the current user",
            ));
        }

        fs::remove_file(path)
    }

    fn write_identity(&mut self, identity: &DaemonConfigIdentity) -> io::Result<()> {
        if !self.active {
            return Err(io::Error::new(
                io::ErrorKind::NotConnected,
                "daemon lease is no longer active",
            ));
        }
        let mut file = OpenOptions::new()
            .write(true)
            .create(true)
            .truncate(true)
            .mode(0o600)
            .open(&self.paths.identity_path)?;
        enforce_private_regular_file(&file)?;
        write!(
            file,
            "{IDENTITY_FORMAT}\npid={}\nconfig_sha256={}\n",
            std::process::id(),
            identity.sha256()
        )?;
        file.flush()?;
        file.sync_data()?;
        self.bound_identity = Some(FileIdentity::from_metadata(&file.metadata()?));
        Ok(())
    }
}

impl Drop for DaemonLease {
    fn drop(&mut self) {
        if !self.active {
            return;
        }

        if let Some(identity) = self.bound_socket.take() {
            remove_socket_if_same(&self.paths.socket_path, identity);
        }
        if let Some((path, identity)) = self.bound_read_only_socket.take() {
            remove_socket_if_same(&path, identity);
        }
        if let Some(identity) = self.bound_identity.take() {
            remove_regular_file_if_same(&self.paths.identity_path, identity);
        }

        let _ = self.lock_file.set_len(0);
        let _ = self.lock_file.sync_data();
        let _ = FileExt::unlock(&self.lock_file);
        self.active = false;
    }
}

/// A listener whose lifetime is statically tied to its singleton lease.
#[derive(Debug)]
pub struct PrivateListener<'lease> {
    listener: UnixListener,
    _lease: &'lease mut DaemonLease,
}

impl Deref for PrivateListener<'_> {
    type Target = UnixListener;

    fn deref(&self) -> &Self::Target {
        &self.listener
    }
}

/// Primary (read-write) and optional read-only listeners statically tied to one singleton lease.
#[derive(Debug)]
pub struct PrivateListeners<'lease> {
    primary: UnixListener,
    read_only: Option<UnixListener>,
    _lease: &'lease mut DaemonLease,
}

impl PrivateListeners<'_> {
    pub fn primary(&self) -> &UnixListener {
        &self.primary
    }

    pub fn read_only(&self) -> Option<&UnixListener> {
        self.read_only.as_ref()
    }
}

fn canonicalize_or_normalize_path(path: &Path) -> PathBuf {
    let resolved_parent = path.parent().and_then(|parent| {
        if parent.as_os_str().is_empty() { None } else { fs::canonicalize(parent).ok() }
    });
    if let (Some(canon_parent), Some(file_name)) = (resolved_parent, path.file_name()) {
        return canon_parent.join(file_name);
    }
    let mut normalized = PathBuf::new();
    for component in path.components() {
        match component {
            std::path::Component::CurDir => {},
            std::path::Component::ParentDir => {
                normalized.pop();
            },
            other => normalized.push(other.as_os_str()),
        }
    }
    let mut tail = Vec::new();
    let mut cursor = normalized.as_path();
    while let Some(parent) = cursor.parent() {
        let Some(name) = cursor.file_name() else {
            break;
        };
        tail.push(name.to_os_string());
        if parent.as_os_str().is_empty() {
            break;
        }
        if let Ok(canon_parent) = fs::canonicalize(parent) {
            let mut resolved = canon_parent;
            for part in tail.into_iter().rev() {
                resolved.push(part);
            }
            return resolved;
        }
        cursor = parent;
    }
    normalized
}

fn validate_private_directory(path: &Path) -> io::Result<()> {
    let metadata = fs::symlink_metadata(path)?;
    if !metadata.file_type().is_dir() || metadata.file_type().is_symlink() {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "daemon socket parent path is not a directory",
        ));
    }
    if metadata.uid() != effective_user_id() {
        return Err(io::Error::new(
            io::ErrorKind::PermissionDenied,
            "daemon socket parent directory is not owned by the current user",
        ));
    }
    if metadata.mode() & 0o7777 != 0o700 {
        return Err(io::Error::new(
            io::ErrorKind::PermissionDenied,
            "custom read-only daemon socket parent directory must already have 0700 owner-only permissions",
        ));
    }
    Ok(())
}

fn bind_private_socket_at(
    lease: &mut DaemonLease,
    path: &Path,
    ensure_parent_dir: bool,
) -> io::Result<(UnixListener, FileIdentity)> {
    if let Some(parent) = path.parent()
        && !parent.as_os_str().is_empty()
    {
        if ensure_parent_dir {
            ensure_private_directory(parent)?;
        } else {
            validate_private_directory(parent)?;
        }
    }
    lease.remove_stale_socket_at(path)?;
    let listener = UnixListener::bind(path)?;

    let initial_metadata = fs::symlink_metadata(path)?;
    if !initial_metadata.file_type().is_socket() || initial_metadata.uid() != effective_user_id() {
        return Err(io::Error::new(
            io::ErrorKind::PermissionDenied,
            "bound daemon socket ownership changed unexpectedly",
        ));
    }
    let identity = FileIdentity::from_metadata(&initial_metadata);

    if let Err(error) = fs::set_permissions(path, fs::Permissions::from_mode(0o600)) {
        remove_socket_if_same(path, identity);
        return Err(error);
    }

    let metadata = match fs::symlink_metadata(path) {
        Ok(metadata) => metadata,
        Err(error) => {
            remove_socket_if_same(path, identity);
            return Err(error);
        },
    };
    if !metadata.file_type().is_socket()
        || metadata.uid() != effective_user_id()
        || metadata.mode() & 0o777 != 0o600
        || FileIdentity::from_metadata(&metadata) != identity
    {
        remove_socket_if_same(path, identity);
        return Err(io::Error::new(
            io::ErrorKind::PermissionDenied,
            "daemon socket did not satisfy owner-only invariants",
        ));
    }

    Ok((listener, identity))
}

/// Bind an owner-only Unix listener after proving singleton ownership.
///
/// A leftover socket is removed only through the held lease. Regular files,
/// directories, and foreign-owned sockets are never removed.
pub fn bind_private_listener<'lease>(
    lease: &'lease mut DaemonLease,
) -> io::Result<PrivateListener<'lease>> {
    let socket_path = lease.paths.socket_path.clone();
    let (listener, identity) = bind_private_socket_at(lease, &socket_path, true)?;
    lease.bound_socket = Some(identity);
    Ok(PrivateListener { listener, _lease: lease })
}

/// Bind the primary owner-only Unix listener and, when configured, the dedicated
/// read-only Unix listener (`daemon-ro.sock`) under the same singleton lease.
pub fn bind_private_listeners<'lease>(
    lease: &'lease mut DaemonLease,
) -> io::Result<PrivateListeners<'lease>> {
    let socket_path = lease.paths.socket_path.clone();
    let ro_path = lease.paths.read_only_socket_path.clone();
    let canon_primary = canonicalize_or_normalize_path(&socket_path);
    if let Some(ref candidate) = ro_path
        && (candidate == &socket_path || canonicalize_or_normalize_path(candidate) == canon_primary)
    {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "read-only daemon socket path must differ from primary daemon socket path",
        ));
    }

    let (primary, primary_identity) = bind_private_socket_at(lease, &socket_path, true)?;
    lease.bound_socket = Some(primary_identity);

    let read_only = match ro_path {
        Some(path) => {
            // Re-check canonical path and on-disk inode after primary bind so no symlink
            // or non-canonical alias can ever unlink the live primary socket.
            let same_inode = fs::symlink_metadata(&path)
                .ok()
                .is_some_and(|meta| FileIdentity::from_metadata(&meta) == primary_identity);
            if same_inode
                || canonicalize_or_normalize_path(&path)
                    == canonicalize_or_normalize_path(&socket_path)
            {
                if let Some(identity) = lease.bound_socket.take() {
                    remove_socket_if_same(&socket_path, identity);
                }
                return Err(io::Error::new(
                    io::ErrorKind::InvalidInput,
                    "read-only daemon socket path resolves to primary daemon socket",
                ));
            }
            let same_base_dir = path
                .parent()
                .and_then(|parent| fs::canonicalize(parent).ok())
                .zip(fs::canonicalize(&lease.paths.base_dir).ok())
                .is_some_and(|(ro_parent, base_dir)| ro_parent == base_dir);
            match bind_private_socket_at(lease, &path, same_base_dir) {
                Ok((listener, ro_identity)) => {
                    lease.bound_read_only_socket = Some((path, ro_identity));
                    Some(listener)
                },
                Err(error) => {
                    if let Some(identity) = lease.bound_socket.take() {
                        remove_socket_if_same(&socket_path, identity);
                    }
                    return Err(error);
                },
            }
        },
        None => None,
    };

    Ok(PrivateListeners { primary, read_only, _lease: lease })
}

/// Validate that the connecting Unix socket peer belongs to the expected effective UID.
pub fn check_peer_uid(peer_uid: u32, expected_uid: u32) -> io::Result<()> {
    if peer_uid == expected_uid {
        Ok(())
    } else {
        Err(io::Error::new(
            io::ErrorKind::PermissionDenied,
            format!(
                "unix socket peer UID {peer_uid} does not match daemon effective UID {expected_uid}"
            ),
        ))
    }
}

/// Enforce kernel-verified `SO_PEERCRED` UID ownership on an accepted Unix socket connection.
pub fn verify_peer_credentials(
    stream: &UnixStream,
    expected_uid: u32,
) -> io::Result<tokio::net::unix::UCred> {
    let cred = stream.peer_cred()?;
    check_peer_uid(cred.uid(), expected_uid)?;
    Ok(cred)
}

/// Connect to the currently bound private daemon socket.
pub async fn connect_existing(paths: &DaemonPaths) -> io::Result<UnixStream> {
    validate_private_socket(paths)?;
    UnixStream::connect(&paths.socket_path).await
}

/// Connect to the currently bound private read-only daemon socket.
pub async fn connect_existing_read_only(paths: &DaemonPaths) -> io::Result<UnixStream> {
    let ro_path = paths.read_only_socket_path.as_deref().ok_or_else(|| {
        io::Error::new(io::ErrorKind::NotFound, "read-only daemon socket is disabled")
    })?;
    validate_private_socket_at(ro_path)?;
    UnixStream::connect(ro_path).await
}

/// Connect only when the live daemon proves it was started from the same
/// effective configuration as the requesting stdio proxy.
pub async fn connect_existing_matching(
    paths: &DaemonPaths,
    expected: &DaemonConfigIdentity,
) -> io::Result<UnixStream> {
    let stream = connect_existing(paths).await?;
    let before = read_runtime_identity(paths).map_err(|error| {
        io::Error::new(
            io::ErrorKind::InvalidData,
            format!(
                "connected daemon has no trustworthy configuration identity: {error}; stop and restart that daemon"
            ),
        )
    })?;
    validate_runtime_identity(paths, &before, expected)?;
    let after = read_runtime_identity(paths).map_err(|error| {
        io::Error::new(
            io::ErrorKind::InvalidData,
            format!("daemon configuration identity became unreadable: {error}"),
        )
    })?;
    if before != after {
        return Err(io::Error::new(
            io::ErrorKind::ConnectionAborted,
            "daemon identity changed while the proxy connected; retry the request",
        ));
    }
    Ok(stream)
}

/// Wait up to `timeout` for a daemon socket to become connectable.
///
/// Missing and not-yet-listening sockets are polled at most every 100 ms.
pub async fn wait_for_socket(paths: &DaemonPaths, timeout: Duration) -> io::Result<UnixStream> {
    let deadline = Instant::now().checked_add(timeout).ok_or_else(|| {
        io::Error::new(io::ErrorKind::InvalidInput, "daemon socket timeout is too large")
    })?;
    loop {
        match connect_existing(paths).await {
            Ok(stream) => return Ok(stream),
            Err(error) if is_socket_startup_error(&error) => {},
            Err(error) => return Err(error),
        }

        let now = Instant::now();
        if now >= deadline {
            return Err(io::Error::new(
                io::ErrorKind::TimedOut,
                "daemon socket did not become ready before the timeout",
            ));
        }
        tokio::time::sleep(SOCKET_POLL_INTERVAL.min(deadline.saturating_duration_since(now))).await;
    }
}

/// Wait for a daemon that is both connectable and configuration-compatible.
pub async fn wait_for_matching_socket(
    paths: &DaemonPaths,
    expected: &DaemonConfigIdentity,
    timeout: Duration,
) -> io::Result<UnixStream> {
    let deadline = Instant::now().checked_add(timeout).ok_or_else(|| {
        io::Error::new(io::ErrorKind::InvalidInput, "matching socket timeout is too large")
    })?;
    loop {
        match connect_existing_matching(paths, expected).await {
            Ok(stream) => return Ok(stream),
            Err(error) if is_socket_startup_error(&error) => {},
            Err(error) => return Err(error),
        }

        let now = Instant::now();
        if now >= deadline {
            return Err(io::Error::new(
                io::ErrorKind::TimedOut,
                "matching daemon socket did not become ready before the timeout",
            ));
        }
        tokio::time::sleep(SOCKET_POLL_INTERVAL.min(deadline.saturating_duration_since(now))).await;
    }
}

/// Relay a stdio MCP transport byte-for-byte through a daemon connection.
pub async fn proxy_stdio(stream: UnixStream) -> io::Result<()> {
    proxy_io(tokio::io::stdin(), tokio::io::stdout(), stream).await
}

/// Ignore terminal hangup and interrupt signals in a stdio proxy.
///
/// SIGTERM is deliberately not registered and retains its existing behavior.
pub fn install_proxy_signal_ignores() -> io::Result<()> {
    let runtime = tokio::runtime::Handle::try_current()
        .map_err(|_| io::Error::other("proxy signal handling requires an active Tokio runtime"))?;
    let mut hangup = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::hangup())?;
    let mut interrupt = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::interrupt())?;

    runtime.spawn(async move {
        loop {
            tokio::select! {
                signal = hangup.recv() => {
                    if signal.is_none() {
                        break;
                    }
                }
                signal = interrupt.recv() => {
                    if signal.is_none() {
                        break;
                    }
                }
            }
        }
    });
    Ok(())
}

/// Errors that prevent the daemon itself from running.
#[derive(Debug, thiserror::Error)]
pub enum DaemonError {
    #[error("daemon is already running")]
    AlreadyRunning,
    #[error("daemon I/O operation failed")]
    Io(#[from] io::Error),
}

/// Exclusive daemon ownership acquired before any backend or worker may start.
#[derive(Debug)]
pub struct PreparedDaemon {
    lease: DaemonLease,
}

/// Acquire singleton ownership and publish the effective configuration
/// identity before constructing side-effecting runtime components.
pub fn prepare_mcp_daemon(
    paths: DaemonPaths,
    identity: DaemonConfigIdentity,
) -> Result<PreparedDaemon, DaemonError> {
    let mut lease = match DaemonLease::try_acquire(paths)? {
        AcquireOutcome::Acquired(lease) => lease,
        AcquireOutcome::AlreadyRunning => return Err(DaemonError::AlreadyRunning),
    };
    lease.write_identity(&identity)?;
    Ok(PreparedDaemon { lease })
}

/// Bounded concurrency and handshake limits for the persistent MCP daemon.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct DaemonConnectionLimits {
    pub max_connections: usize,
    pub init_timeout: Duration,
}

impl DaemonConnectionLimits {
    pub fn new(max_connections: usize, init_timeout: Duration) -> Self {
        Self {
            max_connections: max_connections.clamp(1, MAX_CONCURRENT_CONNECTIONS_LIMIT),
            init_timeout: if init_timeout.is_zero() {
                Duration::from_millis(1)
            } else {
                init_timeout
            },
        }
    }
}

impl Default for DaemonConnectionLimits {
    fn default() -> Self {
        Self {
            max_connections: DEFAULT_MAX_CONCURRENT_CONNECTIONS,
            init_timeout: DEFAULT_INIT_HANDSHAKE_TIMEOUT,
        }
    }
}

/// Bounded semaphore-backed concurrency gate for daemon client connections.
#[derive(Clone, Debug)]
pub struct ConnectionLimiter {
    semaphore: Arc<Semaphore>,
    max_connections: usize,
}

impl ConnectionLimiter {
    pub fn new(max_connections: usize) -> Self {
        let bounded = max_connections.clamp(1, MAX_CONCURRENT_CONNECTIONS_LIMIT);
        Self { semaphore: Arc::new(Semaphore::new(bounded)), max_connections: bounded }
    }

    pub fn max_connections(&self) -> usize {
        self.max_connections
    }

    pub fn available_slots(&self) -> usize {
        self.semaphore.available_permits()
    }

    pub fn active_connections(&self) -> usize {
        self.max_connections.saturating_sub(self.semaphore.available_permits())
    }

    pub fn try_acquire(&self) -> Option<OwnedSemaphorePermit> {
        Arc::clone(&self.semaphore).try_acquire_owned().ok()
    }
}

/// Run one shared MCP server/backend over a prepared private singleton lease
/// with default connection limits.
pub async fn run_mcp_daemon(
    server: crate::mcp::McpServer,
    prepared: PreparedDaemon,
) -> Result<(), DaemonError> {
    run_mcp_daemon_with_limits(server, prepared, DaemonConnectionLimits::default()).await
}

/// Partition `max_connections` into dedicated `(primary_cap, read_only_cap)` pools
/// so saturation on the secondary read-only socket can never starve primary `daemon.sock`.
#[must_use]
pub fn partition_connection_limits(max_connections: usize) -> (usize, usize) {
    let bounded = max_connections.clamp(1, MAX_CONCURRENT_CONNECTIONS_LIMIT);
    if bounded <= 1 {
        return (1, 1);
    }
    let ro_cap = (bounded / 2).max(1);
    let primary_cap = bounded.saturating_sub(ro_cap).max(1);
    (primary_cap, ro_cap)
}

/// Run one shared MCP server/backend over a prepared private singleton lease
/// with explicit concurrency and initialization timeout limits.
pub async fn run_mcp_daemon_with_limits(
    server: crate::mcp::McpServer,
    prepared: PreparedDaemon,
    limits: DaemonConnectionLimits,
) -> Result<(), DaemonError> {
    run_mcp_daemon_with_limits_and_http(server, prepared, limits, None).await
}

/// Run one shared MCP server/backend over a prepared private singleton lease
/// with explicit concurrency/timeout limits and an optional direct loopback
/// HTTP/JSON-RPC listener (`127.0.0.1` / `[::1]`).
pub async fn run_mcp_daemon_with_limits_and_http(
    server: crate::mcp::McpServer,
    mut prepared: PreparedDaemon,
    limits: DaemonConnectionLimits,
    http_config: Option<crate::http_transport::HttpListenConfig>,
) -> Result<(), DaemonError> {
    let http_listener = match &http_config {
        Some(cfg) => Some(crate::http_transport::bind_loopback_http_listener(cfg).await?),
        None => None,
    };
    let listeners = bind_private_listeners(&mut prepared.lease)?;
    let mut terminate = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())?;
    let mut interrupt = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::interrupt())?;
    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let signal_tx = shutdown_tx.clone();
    let signal_watcher = tokio::spawn(async move {
        tokio::select! {
            _ = terminate.recv() => {}
            _ = interrupt.recv() => {}
        }
        let _ = signal_tx.send(true);
    });

    let (primary_limiter, ro_limiter) = if listeners.read_only().is_some() {
        let (primary_cap, ro_cap) = partition_connection_limits(limits.max_connections);
        (ConnectionLimiter::new(primary_cap), Some(ConnectionLimiter::new(ro_cap)))
    } else {
        (ConnectionLimiter::new(limits.max_connections), None)
    };

    let http_task = match (http_listener, http_config) {
        (Some(listener), Some(cfg)) => {
            if let Ok(local_addr) = listener.local_addr() {
                tracing::info!(
                    http_addr = %local_addr,
                    auth_enabled = cfg.auth_token.is_some(),
                    "direct loopback HTTP/JSON-RPC listener active"
                );
            }
            let http_server = server.clone();
            let http_shutdown_rx = shutdown_rx.clone();
            let http_shutdown_tx = shutdown_tx.clone();
            Some(tokio::spawn(async move {
                let err = crate::http_transport::run_http_accept_loop(
                    http_server,
                    listener,
                    http_shutdown_rx,
                    cfg,
                )
                .await;
                if err.is_some() {
                    let _ = http_shutdown_tx.send(true);
                }
                err
            }))
        },
        _ => None,
    };

    let accept_error = run_accept_loop_with_listeners(
        server,
        listeners.primary(),
        listeners.read_only(),
        shutdown_rx,
        limits,
        primary_limiter,
        ro_limiter,
    )
    .await;
    let _ = shutdown_tx.send(true);
    let http_error = match http_task {
        Some(handle) => match handle.await {
            Ok(err) => err,
            Err(_) => Some(io::Error::other("HTTP listener task terminated unexpectedly")),
        },
        None => None,
    };
    drop(listeners);
    signal_watcher.abort();
    crate::state_db::flush_and_close_all_pools();

    match accept_error.or(http_error) {
        Some(error) => Err(DaemonError::Io(error)),
        None => Ok(()),
    }
}

#[allow(clippy::too_many_arguments)]
fn accept_one_connection(
    stream: UnixStream,
    is_read_only: bool,
    server: &crate::mcp::McpServer,
    expected_uid: u32,
    limiter: &ConnectionLimiter,
    connections: &mut JoinSet<()>,
    shutdown_rx: &watch::Receiver<bool>,
    init_timeout: Duration,
) {
    if let Err(error) = verify_peer_credentials(&stream, expected_uid) {
        tracing::warn!(
            error = %error,
            read_only = is_read_only,
            "rejecting daemon MCP connection with unauthorized peer credentials"
        );
        drop(stream);
        return;
    }
    match limiter.try_acquire() {
        Some(permit) => {
            connections.spawn(serve_connection(
                server.clone(),
                stream,
                shutdown_rx.clone(),
                init_timeout,
                permit,
            ));
        },
        None => {
            tracing::warn!(
                max_connections = limiter.max_connections(),
                active_connections = limiter.active_connections(),
                read_only = is_read_only,
                "daemon MCP connection limit reached; rejecting excess client connection"
            );
            drop(stream);
        },
    }
}

fn is_transient_accept_error(error: &io::Error) -> bool {
    matches!(
        error.kind(),
        io::ErrorKind::Interrupted
            | io::ErrorKind::WouldBlock
            | io::ErrorKind::ConnectionAborted
            | io::ErrorKind::ConnectionReset
    )
}

/// Accept loop serving one primary Unix listener (full toolset) and an optional
/// secondary Unix listener bound to `server.with_read_only_mode(true)`.
///
/// The primary and read-only listeners use isolated `ConnectionLimiter` pools so
/// read-only traffic saturation can never starve primary `daemon.sock`.
pub async fn run_accept_loop_with_listeners(
    server: crate::mcp::McpServer,
    listener: &UnixListener,
    read_only_listener: Option<&UnixListener>,
    mut shutdown_rx: watch::Receiver<bool>,
    limits: DaemonConnectionLimits,
    primary_limiter: ConnectionLimiter,
    read_only_limiter: Option<ConnectionLimiter>,
) -> Option<io::Error> {
    let mut connections = JoinSet::new();
    let effective_limits = DaemonConnectionLimits::new(limits.max_connections, limits.init_timeout);
    let ro_server = server.clone().with_read_only_mode(true);
    let ro_limiter = read_only_limiter.unwrap_or_else(|| {
        let (_, ro_cap) = partition_connection_limits(effective_limits.max_connections);
        ConnectionLimiter::new(ro_cap)
    });
    let expected_uid = effective_user_id();
    let mut ro_active = read_only_listener.is_some();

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
                    tracing::warn!("daemon MCP connection task ended unexpectedly");
                }
            }
            accepted = listener.accept() => {
                match accepted {
                    Ok((stream, _address)) => accept_one_connection(
                        stream,
                        false,
                        &server,
                        expected_uid,
                        &primary_limiter,
                        &mut connections,
                        &shutdown_rx,
                        effective_limits.init_timeout,
                    ),
                    Err(error) => break Some(error),
                }
            }
            accepted = async {
                match read_only_listener {
                    Some(ro) => ro.accept().await,
                    None => std::future::pending().await,
                }
            }, if ro_active => {
                match accepted {
                    Ok((stream, _address)) => accept_one_connection(
                        stream,
                        true,
                        &ro_server,
                        expected_uid,
                        &ro_limiter,
                        &mut connections,
                        &shutdown_rx,
                        effective_limits.init_timeout,
                    ),
                    Err(error) => {
                        tracing::warn!(
                            error = %error,
                            "read-only daemon socket accept failed; keeping primary socket active"
                        );
                        if !is_transient_accept_error(&error) {
                            ro_active = false;
                        }
                    },
                }
            }
        }
    };
    let forced_connections = drain_connections(&mut connections, SHUTDOWN_GRACE_PERIOD).await;
    if forced_connections > 0 {
        tracing::warn!(
            forced_connections,
            "daemon forcibly terminated MCP connections after graceful shutdown deadline"
        );
    }

    accept_error
}

#[cfg(test)]
async fn run_accept_loop(
    server: crate::mcp::McpServer,
    listener: &UnixListener,
    shutdown_rx: watch::Receiver<bool>,
    limits: DaemonConnectionLimits,
    limiter: ConnectionLimiter,
) -> Option<io::Error> {
    run_accept_loop_with_listeners(server, listener, None, shutdown_rx, limits, limiter, None).await
}

async fn serve_connection(
    server: crate::mcp::McpServer,
    stream: UnixStream,
    mut shutdown: watch::Receiver<bool>,
    init_timeout: Duration,
    _permit: OwnedSemaphorePermit,
) {
    if *shutdown.borrow() {
        return;
    }

    let initializing = tokio::time::timeout(init_timeout, server.serve(stream));
    tokio::pin!(initializing);
    let running = tokio::select! {
        result = &mut initializing => {
            match result {
                Ok(Ok(running)) => running,
                Ok(Err(_)) => {
                    tracing::warn!("daemon MCP connection initialization failed");
                    return;
                }
                Err(_) => {
                    tracing::warn!(
                        init_timeout_ms = init_timeout.as_millis(),
                        "daemon MCP connection initialization timed out before handshake completed"
                    );
                    return;
                }
            }
        }
        _ = shutdown.changed() => return,
    };

    let cancellation = running.cancellation_token();
    let waiting = running.waiting();
    tokio::pin!(waiting);
    tokio::select! {
        result = &mut waiting => {
            if result.is_err() {
                tracing::warn!("daemon MCP connection ended unexpectedly");
            }
        }
        _ = shutdown.changed() => {
            cancellation.cancel();
            if waiting.await.is_err() {
                tracing::warn!("daemon MCP connection cleanup failed");
            }
        }
    }
}

async fn drain_connections(connections: &mut JoinSet<()>, grace_period: Duration) -> usize {
    let drained = tokio::time::timeout(grace_period, async {
        while let Some(result) = connections.join_next().await {
            if result.is_err() {
                tracing::warn!("daemon MCP connection task ended unexpectedly during shutdown");
            }
        }
    })
    .await;

    if drained.is_ok() {
        return 0;
    }

    let forced_connections = connections.len();
    connections.abort_all();
    while connections.join_next().await.is_some() {}
    forced_connections
}

async fn proxy_io<R, W>(input: R, output: W, stream: UnixStream) -> io::Result<()>
where
    R: AsyncRead + Unpin,
    W: AsyncWrite + Unpin,
{
    let (mut socket_read, mut socket_write) = stream.into_split();
    let upstream = async move {
        let mut input = input;
        tokio::io::copy(&mut input, &mut socket_write).await?;
        socket_write.shutdown().await
    };
    let downstream = async move {
        let mut output = output;
        let mut buffer = [0_u8; 16 * 1024];
        loop {
            let read = socket_read.read(&mut buffer).await?;
            if read == 0 {
                break;
            }
            let chunk = buffer.get(..read).ok_or_else(|| {
                io::Error::new(io::ErrorKind::InvalidData, "socket read exceeded relay buffer")
            })?;
            output.write_all(chunk).await?;
            output.flush().await?;
        }
        Ok(())
    };
    tokio::pin!(upstream);
    tokio::pin!(downstream);

    tokio::select! {
        result = &mut upstream => {
            result?;
            downstream.await
        }
        result = &mut downstream => result,
    }
}

fn resolve_with_env<F>(mut env: F, temp_dir: PathBuf, effective_uid: u32) -> DaemonPaths
where
    F: FnMut(&str) -> Option<OsString>,
{
    if let Some(path) = nonempty_env_path(env("TELEGRAM_MCP_DAEMON_DIR")) {
        return DaemonPaths::new(path);
    }
    if let Some(path) = nonempty_env_path(env("XDG_RUNTIME_DIR")) {
        return DaemonPaths::new(path.join(APP_DIR_NAME));
    }
    if let Some(path) = nonempty_env_path(env("XDG_STATE_HOME")) {
        return DaemonPaths::new(path.join(APP_DIR_NAME).join("daemon"));
    }
    if let Some(path) = nonempty_env_path(env("HOME")) {
        return DaemonPaths::new(
            path.join(".local").join("state").join(APP_DIR_NAME).join("daemon"),
        );
    }
    DaemonPaths::new(temp_dir.join(format!("{APP_DIR_NAME}-{effective_uid}")))
}

fn nonempty_env_path(value: Option<OsString>) -> Option<PathBuf> {
    value.filter(|value| !value.is_empty()).map(PathBuf::from)
}

fn ensure_private_directory(path: &Path) -> io::Result<()> {
    fs::create_dir_all(path)?;
    let metadata = fs::symlink_metadata(path)?;
    if !metadata.file_type().is_dir() || metadata.file_type().is_symlink() {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "daemon base path is not a directory",
        ));
    }
    if metadata.uid() != effective_user_id() {
        return Err(io::Error::new(
            io::ErrorKind::PermissionDenied,
            "daemon base directory is not owned by the current user",
        ));
    }
    fs::set_permissions(path, fs::Permissions::from_mode(0o700))?;
    Ok(())
}

fn open_private_lock_file(path: &Path) -> io::Result<File> {
    let file = OpenOptions::new()
        .read(true)
        .write(true)
        .create(true)
        .truncate(false)
        .mode(0o600)
        .open(path)?;
    enforce_private_regular_file(&file)?;
    Ok(file)
}

fn open_private_append_file(path: &Path) -> io::Result<File> {
    let file = OpenOptions::new().append(true).create(true).mode(0o600).open(path)?;
    enforce_private_regular_file(&file)?;
    Ok(file)
}

fn enforce_private_regular_file(file: &File) -> io::Result<()> {
    let metadata = file.metadata()?;
    if !metadata.file_type().is_file() {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "daemon path is not a regular file",
        ));
    }
    if metadata.uid() != effective_user_id() {
        return Err(io::Error::new(
            io::ErrorKind::PermissionDenied,
            "daemon file is not owned by the current user",
        ));
    }
    file.set_permissions(fs::Permissions::from_mode(0o600))?;
    Ok(())
}

fn write_current_pid(file: &mut File) -> io::Result<()> {
    file.set_len(0)?;
    file.seek(SeekFrom::Start(0))?;
    writeln!(file, "{}", std::process::id())?;
    file.flush()
}

fn validate_private_socket(paths: &DaemonPaths) -> io::Result<()> {
    validate_private_socket_at(&paths.socket_path)
}

fn validate_private_socket_at(socket_path: &Path) -> io::Result<()> {
    let parent = socket_path.parent().ok_or_else(|| {
        io::Error::new(io::ErrorKind::InvalidInput, "daemon socket path has no parent directory")
    })?;
    let directory = fs::symlink_metadata(parent)?;
    if !directory.file_type().is_dir()
        || directory.file_type().is_symlink()
        || directory.uid() != effective_user_id()
        || directory.mode() & 0o777 != 0o700
    {
        return Err(io::Error::new(
            io::ErrorKind::PermissionDenied,
            "daemon base directory is not private",
        ));
    }

    let socket = fs::symlink_metadata(socket_path)?;
    if !socket.file_type().is_socket()
        || socket.uid() != effective_user_id()
        || socket.mode() & 0o777 != 0o600
    {
        return Err(io::Error::new(
            io::ErrorKind::PermissionDenied,
            "daemon socket is not private",
        ));
    }
    Ok(())
}

#[derive(Clone, Debug, Eq, PartialEq)]
struct RuntimeIdentity {
    pid: u32,
    config_sha256: String,
    file_identity: FileIdentity,
}

fn read_runtime_identity(paths: &DaemonPaths) -> io::Result<RuntimeIdentity> {
    let (contents, file_identity) = read_private_regular_file(&paths.identity_path)?;
    let mut lines = contents.lines();
    if lines.next() != Some(IDENTITY_FORMAT) {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "daemon identity format is unsupported",
        ));
    }
    let pid = lines
        .next()
        .and_then(|line| line.strip_prefix("pid="))
        .ok_or_else(|| {
            io::Error::new(io::ErrorKind::InvalidData, "daemon identity PID is missing")
        })?
        .parse::<u32>()
        .map_err(|_| {
            io::Error::new(io::ErrorKind::InvalidData, "daemon identity PID is invalid")
        })?;
    let config_sha256 = lines
        .next()
        .and_then(|line| line.strip_prefix("config_sha256="))
        .ok_or_else(|| {
            io::Error::new(io::ErrorKind::InvalidData, "daemon configuration digest is missing")
        })?
        .to_string();
    DaemonConfigIdentity::from_sha256(config_sha256.clone())?;
    if lines.next().is_some() {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "daemon identity contains unexpected fields",
        ));
    }
    Ok(RuntimeIdentity { pid, config_sha256, file_identity })
}

fn validate_runtime_identity(
    paths: &DaemonPaths,
    actual: &RuntimeIdentity,
    expected: &DaemonConfigIdentity,
) -> io::Result<()> {
    let (lock_contents, _) = read_private_regular_file(&paths.lock_path)?;
    let lock_pid = lock_contents.trim().parse::<u32>().map_err(|_| {
        io::Error::new(io::ErrorKind::InvalidData, "daemon singleton lock has no valid PID")
    })?;
    if actual.pid != lock_pid {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "daemon identity PID does not match its singleton lock",
        ));
    }
    if actual.config_sha256 != expected.sha256() {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            format!(
                "running daemon configuration differs from this proxy (expected {}, found {}); stop it or use a separate TELEGRAM_MCP_DAEMON_DIR",
                expected.sha256(),
                actual.config_sha256
            ),
        ));
    }
    Ok(())
}

fn read_private_regular_file(path: &Path) -> io::Result<(String, FileIdentity)> {
    let before = fs::symlink_metadata(path)?;
    if !before.file_type().is_file()
        || before.file_type().is_symlink()
        || before.uid() != effective_user_id()
        || before.mode() & 0o777 != 0o600
    {
        return Err(io::Error::new(
            io::ErrorKind::PermissionDenied,
            "daemon metadata file is not an owner-only regular file",
        ));
    }
    let expected = FileIdentity::from_metadata(&before);
    let mut file = File::open(path)?;
    let opened = file.metadata()?;
    if !opened.file_type().is_file()
        || opened.uid() != effective_user_id()
        || opened.mode() & 0o777 != 0o600
        || FileIdentity::from_metadata(&opened) != expected
    {
        return Err(io::Error::new(
            io::ErrorKind::PermissionDenied,
            "daemon metadata file changed while opening",
        ));
    }
    let mut contents = String::new();
    file.read_to_string(&mut contents)?;
    Ok((contents, expected))
}

fn is_socket_startup_error(error: &io::Error) -> bool {
    matches!(
        error.kind(),
        io::ErrorKind::NotFound
            | io::ErrorKind::ConnectionRefused
            | io::ErrorKind::ConnectionReset
            | io::ErrorKind::AddrNotAvailable
            | io::ErrorKind::WouldBlock
    )
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
struct FileIdentity {
    device: u64,
    inode: u64,
}

impl FileIdentity {
    fn from_metadata(metadata: &fs::Metadata) -> Self {
        Self { device: metadata.dev(), inode: metadata.ino() }
    }
}

fn remove_socket_if_same(path: &Path, expected: FileIdentity) {
    let Ok(metadata) = fs::symlink_metadata(path) else {
        return;
    };
    if metadata.file_type().is_socket()
        && FileIdentity::from_metadata(&metadata) == expected
        && metadata.uid() == effective_user_id()
    {
        let _ = fs::remove_file(path);
    }
}

fn remove_regular_file_if_same(path: &Path, expected: FileIdentity) {
    let Ok(metadata) = fs::symlink_metadata(path) else {
        return;
    };
    if metadata.file_type().is_file()
        && !metadata.file_type().is_symlink()
        && FileIdentity::from_metadata(&metadata) == expected
        && metadata.uid() == effective_user_id()
    {
        let _ = fs::remove_file(path);
    }
}

fn effective_user_id() -> u32 {
    // SAFETY: geteuid has no arguments, does not dereference memory, and is
    // available on the Unix targets supported by this module.
    unsafe { geteuid() }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::HashMap;
    use std::io::Read;
    use std::os::unix::net::UnixListener as StdUnixListener;
    use tempfile::tempdir;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    fn acquired(paths: DaemonPaths) -> DaemonLease {
        match DaemonLease::try_acquire(paths).expect("lease acquisition should not fail") {
            AcquireOutcome::Acquired(lease) => lease,
            AcquireOutcome::AlreadyRunning => panic!("unexpected existing daemon"),
        }
    }

    fn identity(byte: char) -> DaemonConfigIdentity {
        DaemonConfigIdentity::from_sha256(byte.to_string().repeat(64)).expect("test identity")
    }

    #[test]
    fn derives_exact_paths_and_resolver_precedence() {
        let paths = DaemonPaths::new("/run/user/1000/custom");
        assert_eq!(paths.base_dir, Path::new("/run/user/1000/custom"));
        assert_eq!(paths.socket_path, Path::new("/run/user/1000/custom/daemon.sock"));
        assert_eq!(
            paths.read_only_socket_path,
            Some(PathBuf::from("/run/user/1000/custom/daemon-ro.sock"))
        );
        assert_eq!(paths.lock_path, Path::new("/run/user/1000/custom/daemon.lock"));
        assert_eq!(paths.log_path, Path::new("/run/user/1000/custom/daemon.log"));
        assert_eq!(paths.identity_path, Path::new("/run/user/1000/custom/daemon.identity"));

        let mut values = HashMap::from([
            ("TELEGRAM_MCP_DAEMON_DIR", OsString::from("/explicit")),
            ("XDG_RUNTIME_DIR", OsString::from("/runtime")),
            ("XDG_STATE_HOME", OsString::from("/state")),
            ("HOME", OsString::from("/home/example")),
        ]);
        let resolved = resolve_with_env(|name| values.get(name).cloned(), "/tmp".into(), 1234);
        assert_eq!(resolved.base_dir, Path::new("/explicit"));

        values.remove("TELEGRAM_MCP_DAEMON_DIR");
        let resolved = resolve_with_env(|name| values.get(name).cloned(), "/tmp".into(), 1234);
        assert_eq!(resolved.base_dir, Path::new("/runtime/telegram-personal-mcp"));

        values.remove("XDG_RUNTIME_DIR");
        let resolved = resolve_with_env(|name| values.get(name).cloned(), "/tmp".into(), 1234);
        assert_eq!(resolved.base_dir, Path::new("/state/telegram-personal-mcp/daemon"));

        values.remove("XDG_STATE_HOME");
        let resolved = resolve_with_env(|name| values.get(name).cloned(), "/tmp".into(), 1234);
        assert_eq!(
            resolved.base_dir,
            Path::new("/home/example/.local/state/telegram-personal-mcp/daemon")
        );

        values.clear();
        let resolved = resolve_with_env(|name| values.get(name).cloned(), "/tmp".into(), 1234);
        assert_eq!(resolved.base_dir, Path::new("/tmp/telegram-personal-mcp-1234"));
    }

    #[test]
    fn first_lock_succeeds_and_second_reports_running() {
        let temporary = tempdir().unwrap();
        let paths = DaemonPaths::new(temporary.path().join("daemon"));
        let first = acquired(paths.clone());

        assert!(matches!(
            DaemonLease::try_acquire(paths.clone()).unwrap(),
            AcquireOutcome::AlreadyRunning
        ));

        drop(first);
        assert!(matches!(DaemonLease::try_acquire(paths).unwrap(), AcquireOutcome::Acquired(_)));
    }

    #[tokio::test]
    async fn stale_socket_is_removed_only_by_lock_owner() {
        let temporary = tempdir().unwrap();
        let paths = DaemonPaths::new(temporary.path().join("daemon"));
        paths.ensure_private_base_dir().unwrap();
        let stale = StdUnixListener::bind(&paths.socket_path).unwrap();
        drop(stale);
        let stale_identity = FileIdentity::from_metadata(
            &fs::symlink_metadata(&paths.socket_path).expect("stale socket should exist"),
        );

        let mut owner = acquired(paths.clone());
        assert!(matches!(
            DaemonLease::try_acquire(paths.clone()).unwrap(),
            AcquireOutcome::AlreadyRunning
        ));
        assert_eq!(
            FileIdentity::from_metadata(&fs::symlink_metadata(&paths.socket_path).unwrap()),
            stale_identity
        );

        let listener = bind_private_listener(&mut owner).unwrap();
        assert!(StdUnixListener::bind(&paths.socket_path).is_err());
        drop(listener);
        drop(owner);
        assert!(!paths.socket_path.exists());
    }

    #[tokio::test]
    async fn directory_lock_log_and_socket_are_owner_only() {
        let temporary = tempdir().unwrap();
        let paths = DaemonPaths::new(temporary.path().join("daemon"));
        let mut lease = acquired(paths.clone());
        lease.write_identity(&identity('a')).unwrap();
        assert_eq!(fs::metadata(&paths.base_dir).unwrap().mode() & 0o777, 0o700);
        assert_eq!(fs::metadata(&paths.lock_path).unwrap().mode() & 0o777, 0o600);
        assert_eq!(fs::metadata(&paths.log_path).unwrap().mode() & 0o777, 0o600);
        assert_eq!(fs::metadata(&paths.identity_path).unwrap().mode() & 0o777, 0o600);

        let listener = bind_private_listener(&mut lease).unwrap();
        assert_eq!(fs::metadata(&paths.socket_path).unwrap().mode() & 0o777, 0o600);
        drop(listener);
    }

    #[tokio::test]
    async fn wait_for_socket_succeeds_and_times_out() {
        let temporary = tempdir().unwrap();
        let live_paths = DaemonPaths::new(temporary.path().join("live"));
        let mut lease = acquired(live_paths.clone());
        let listener = bind_private_listener(&mut lease).unwrap();
        let stream = wait_for_socket(&live_paths, Duration::from_millis(50)).await.unwrap();
        drop(stream);
        drop(listener);
        drop(lease);

        let missing_paths = DaemonPaths::new(temporary.path().join("missing"));
        let started = Instant::now();
        let error = wait_for_socket(&missing_paths, Duration::from_millis(30)).await.unwrap_err();
        assert_eq!(error.kind(), io::ErrorKind::TimedOut);
        assert!(started.elapsed() >= Duration::from_millis(25));
    }

    #[tokio::test]
    async fn matching_connect_rejects_a_live_daemon_with_different_configuration() {
        let temporary = tempdir().unwrap();
        let paths = DaemonPaths::new(temporary.path().join("daemon"));
        let expected = identity('a');
        let mut lease = acquired(paths.clone());
        lease.write_identity(&expected).unwrap();
        let listener = bind_private_listener(&mut lease).unwrap();

        let stream = connect_existing_matching(&paths, &expected).await.unwrap();
        drop(stream);
        let error = connect_existing_matching(&paths, &identity('b')).await.unwrap_err();
        assert_eq!(error.kind(), io::ErrorKind::InvalidInput);
        assert!(error.to_string().contains("configuration differs"));

        drop(listener);
        drop(lease);
    }

    #[tokio::test]
    async fn proxy_relay_roundtrip_does_not_touch_log_file() {
        let temporary = tempdir().unwrap();
        let log_path = temporary.path().join("daemon.log");
        fs::write(&log_path, b"sentinel").unwrap();
        let (proxy_socket, mut daemon_socket) = UnixStream::pair().unwrap();
        let (mut input_writer, input_reader) = tokio::io::duplex(1024);
        let (output_writer, mut output_reader) = tokio::io::duplex(1024);
        let request = b"{\"jsonrpc\":\"2.0\",\"id\":1,\"method\":\"ping\"}\n";
        let response = b"{\"jsonrpc\":\"2.0\",\"id\":1,\"result\":{}}\n";

        let relay = tokio::spawn(proxy_io(input_reader, output_writer, proxy_socket));
        let daemon = tokio::spawn(async move {
            let mut received = Vec::new();
            daemon_socket.read_to_end(&mut received).await.unwrap();
            assert_eq!(received, request);
            daemon_socket.write_all(response).await.unwrap();
            daemon_socket.shutdown().await.unwrap();
        });

        input_writer.write_all(request).await.unwrap();
        input_writer.shutdown().await.unwrap();
        let mut relayed = Vec::new();
        output_reader.read_to_end(&mut relayed).await.unwrap();

        daemon.await.unwrap();
        relay.await.unwrap().unwrap();
        assert_eq!(relayed, response);
        assert_eq!(fs::read(log_path).unwrap(), b"sentinel");
    }

    #[tokio::test]
    async fn shutdown_drain_aborts_stalled_connection_before_deadline_overrun() {
        let mut connections = JoinSet::new();
        connections.spawn(std::future::pending::<()>());

        let started = Instant::now();
        let forced = tokio::time::timeout(
            Duration::from_millis(250),
            drain_connections(&mut connections, Duration::from_millis(20)),
        )
        .await
        .expect("shutdown drain must finish within its bounded deadline");

        assert_eq!(forced, 1);
        assert!(connections.is_empty());
        assert!(started.elapsed() >= Duration::from_millis(20));
    }

    #[tokio::test]
    async fn lease_cleanup_removes_only_its_live_socket_and_clears_pid() {
        let temporary = tempdir().unwrap();
        let paths = DaemonPaths::new(temporary.path().join("daemon"));
        let mut lease = acquired(paths.clone());
        lease.write_identity(&identity('a')).unwrap();
        let listener = bind_private_listener(&mut lease).unwrap();
        assert!(paths.socket_path.exists());
        assert!(paths.identity_path.exists());
        drop(listener);
        drop(lease);

        assert!(!paths.socket_path.exists());
        assert!(!paths.identity_path.exists());
        let mut lock_contents = String::new();
        File::open(&paths.lock_path).unwrap().read_to_string(&mut lock_contents).unwrap();
        assert!(lock_contents.is_empty());
    }

    #[tokio::test]
    async fn lease_cleanup_preserves_a_replacement_socket() {
        let temporary = tempdir().unwrap();
        let paths = DaemonPaths::new(temporary.path().join("daemon"));
        let mut lease = acquired(paths.clone());
        let listener = bind_private_listener(&mut lease).unwrap();
        fs::remove_file(&paths.socket_path).unwrap();
        let replacement = StdUnixListener::bind(&paths.socket_path).unwrap();
        drop(listener);
        drop(lease);

        assert!(paths.socket_path.exists());
        drop(replacement);
        fs::remove_file(&paths.socket_path).unwrap();
    }

    fn demo_server() -> crate::McpServer {
        let backend: Arc<dyn crate::TelegramBackend> =
            Arc::new(crate::FakeTelegramBackend::fixture());
        crate::McpServer::with_settings(backend, crate::McpServerSettings::default())
    }

    #[tokio::test]
    async fn half_open_client_times_out_and_releases_permit() {
        let server = demo_server();
        let limiter = ConnectionLimiter::new(2);
        let permit = limiter.try_acquire().expect("first slot available");
        assert_eq!(limiter.active_connections(), 1);
        assert_eq!(limiter.available_slots(), 1);

        let (mut client_stream, server_stream) = UnixStream::pair().unwrap();
        let (_shutdown_tx, shutdown_rx) = watch::channel(false);

        let started = Instant::now();
        let finished = tokio::time::timeout(
            Duration::from_millis(400),
            serve_connection(server, server_stream, shutdown_rx, Duration::from_millis(60), permit),
        )
        .await;
        assert!(
            finished.is_ok(),
            "half-open client without MCP initialize must time out instead of hanging forever"
        );
        assert!(started.elapsed() >= Duration::from_millis(50));
        assert_eq!(limiter.active_connections(), 0);
        assert_eq!(limiter.available_slots(), 2);

        let mut buf = [0_u8; 16];
        let read_bytes =
            tokio::time::timeout(Duration::from_millis(100), client_stream.read(&mut buf))
                .await
                .expect("client must observe peer EOF promptly")
                .unwrap();
        assert_eq!(read_bytes, 0);
    }

    #[tokio::test]
    async fn unix_socket_daemon_enforces_conn_cap_timeouts_and_recovers() {
        let temporary = tempdir().unwrap();
        let paths = DaemonPaths::new(temporary.path().join("daemon"));
        paths.ensure_private_base_dir().unwrap();
        let listener = UnixListener::bind(&paths.socket_path).unwrap();
        let (shutdown_tx, shutdown_rx) = watch::channel(false);
        let limits = DaemonConnectionLimits::new(2, Duration::from_millis(120));
        let limiter = ConnectionLimiter::new(limits.max_connections);
        let observed_limiter = limiter.clone();

        let daemon_task = tokio::spawn(async move {
            let err = run_accept_loop(demo_server(), &listener, shutdown_rx, limits, limiter).await;
            drop(listener);
            err
        });

        // Fill all 2 slots with stalled half-open clients that never send initialize.
        let mut stalled_1 = UnixStream::connect(&paths.socket_path).await.unwrap();
        let mut stalled_2 = UnixStream::connect(&paths.socket_path).await.unwrap();
        tokio::time::timeout(Duration::from_millis(200), async {
            while observed_limiter.active_connections() < 2 {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .expect("both stalled connections must occupy slots");
        assert_eq!(observed_limiter.available_slots(), 0);

        // 3rd client connects while saturated -> fast-rejected before init_timeout elapses.
        let mut rejected = UnixStream::connect(&paths.socket_path).await.unwrap();
        let mut probe = [0_u8; 16];
        let reject_started = Instant::now();
        let rejected_read =
            tokio::time::timeout(Duration::from_millis(80), rejected.read(&mut probe))
                .await
                .expect("excess client must be rejected immediately without stalling accept loop")
                .unwrap();
        assert_eq!(rejected_read, 0, "excess client must receive immediate EOF");
        assert!(reject_started.elapsed() < Duration::from_millis(80));

        // Wait for stalled clients to hit init_timeout and release their slots.
        let mut buf1 = [0_u8; 16];
        let mut buf2 = [0_u8; 16];
        assert_eq!(
            tokio::time::timeout(Duration::from_millis(400), stalled_1.read(&mut buf1))
                .await
                .expect("stalled client 1 must time out")
                .unwrap(),
            0
        );
        assert_eq!(
            tokio::time::timeout(Duration::from_millis(400), stalled_2.read(&mut buf2))
                .await
                .expect("stalled client 2 must time out")
                .unwrap(),
            0
        );
        tokio::time::timeout(Duration::from_millis(200), async {
            while observed_limiter.available_slots() < 2 {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .expect("all slots must be released after stalled clients time out");
        assert_eq!(observed_limiter.active_connections(), 0);

        // Daemon must remain responsive and serve a real MCP initialize handshake.
        let mut healthy = UnixStream::connect(&paths.socket_path).await.unwrap();
        let init_req = concat!(
            "{\"jsonrpc\":\"2.0\",\"id\":1,\"method\":\"initialize\",\"params\":{",
            "\"protocolVersion\":\"2025-11-25\",\"capabilities\":{},",
            "\"clientInfo\":{\"name\":\"daemon-test\",\"version\":\"0.1.0\"}}}\n"
        );
        healthy.write_all(init_req.as_bytes()).await.unwrap();
        healthy.flush().await.unwrap();

        let mut response_buf = vec![0_u8; 4096];
        let n = tokio::time::timeout(Duration::from_millis(500), healthy.read(&mut response_buf))
            .await
            .expect("healthy client must receive initialize response")
            .unwrap();
        assert!(n > 0);
        let response_text = String::from_utf8_lossy(&response_buf[..n]);
        assert!(
            response_text.contains("\"protocolVersion\"") && response_text.contains("\"id\":1"),
            "unexpected initialize response: {response_text}"
        );
        drop(healthy);

        let _ = shutdown_tx.send(true);
        let accept_err = tokio::time::timeout(Duration::from_millis(500), daemon_task)
            .await
            .expect("daemon accept loop must shut down cleanly")
            .unwrap();
        assert!(accept_err.is_none());
        assert_eq!(observed_limiter.active_connections(), 0);
        assert_eq!(observed_limiter.available_slots(), 2);
    }

    mod proptest_limits {
        use super::*;
        use proptest::prelude::*;

        #[derive(Clone, Debug)]
        enum ConnOp {
            Connect,
            Disconnect(usize),
            Timeout(usize),
            PanicDrop(usize),
        }

        fn op_strategy() -> impl Strategy<Value = ConnOp> {
            prop_oneof![
                4 => Just(ConnOp::Connect),
                2 => (0usize..64).prop_map(ConnOp::Disconnect),
                2 => (0usize..64).prop_map(ConnOp::Timeout),
                1 => (0usize..64).prop_map(ConnOp::PanicDrop),
            ]
        }

        proptest! {
            #[test]
            fn connection_limiter_invariants_hold_for_arbitrary_event_sequences(
                max_conns in 1usize..=64,
                ops in prop::collection::vec(op_strategy(), 0..160),
            ) {
                let limiter = ConnectionLimiter::new(max_conns);
                let mut held: Vec<OwnedSemaphorePermit> = Vec::new();

                prop_assert_eq!(limiter.max_connections(), max_conns);
                prop_assert_eq!(limiter.active_connections(), 0);
                prop_assert_eq!(limiter.available_slots(), max_conns);

                for op in ops {
                    match op {
                        ConnOp::Connect => {
                            let at_capacity = held.len() == max_conns;
                            match limiter.try_acquire() {
                                Some(permit) => {
                                    prop_assert!(!at_capacity, "must not acquire past max_conns");
                                    held.push(permit);
                                }
                                None => {
                                    prop_assert!(at_capacity, "must acquire when below max_conns");
                                }
                            }
                        }
                        ConnOp::Disconnect(idx) | ConnOp::Timeout(idx) => {
                            if !held.is_empty() {
                                let pos = idx % held.len();
                                let permit = held.swap_remove(pos);
                                drop(permit);
                            }
                        }
                        ConnOp::PanicDrop(idx) => {
                            if !held.is_empty() {
                                let pos = idx % held.len();
                                let permit = held.swap_remove(pos);
                                let _ = std::panic::catch_unwind(std::panic::AssertUnwindSafe(move || {
                                    let _held_in_task = permit;
                                    panic!("simulated handler panic");
                                }));
                            }
                        }
                    }

                    let active = limiter.active_connections();
                    let available = limiter.available_slots();
                    prop_assert!(active <= max_conns);
                    prop_assert_eq!(active, held.len());
                    prop_assert_eq!(active + available, max_conns);
                }

                drop(held);
                prop_assert_eq!(limiter.active_connections(), 0);
                prop_assert_eq!(limiter.available_slots(), max_conns);
            }

            #[test]
            fn daemon_connection_limits_always_clamp_to_safe_positive_bounds(
                raw_max in any::<usize>(),
                raw_timeout_ms in any::<u64>(),
            ) {
                let limits = DaemonConnectionLimits::new(raw_max, Duration::from_millis(raw_timeout_ms));
                prop_assert!(limits.max_connections >= 1);
                prop_assert!(limits.max_connections <= MAX_CONCURRENT_CONNECTIONS_LIMIT);
                prop_assert!(!limits.init_timeout.is_zero());
            }

            #[test]
            fn rotating_log_writer_never_exceeds_hard_byte_ceiling(
                max_bytes in 32_u64..=256_u64,
                max_files in 1_usize..=4_usize,
                chunk_lens in proptest::collection::vec(1_usize..=180_usize, 1..48),
            ) {
                let dir = tempdir().unwrap();
                let paths = DaemonPaths::new(dir.path().join("daemon"));
                let mut writer = paths.open_rotating_log_writer(max_bytes, max_files).unwrap();

                for (idx, len) in chunk_lens.into_iter().enumerate() {
                    let byte = b'a' + u8::try_from(idx % 26).unwrap();
                    let payload = vec![byte; len];
                    writer.write_all(&payload).unwrap();
                    writer.flush().unwrap();

                    let total = writer.total_log_bytes().unwrap();
                    let ceiling = max_bytes * u64::try_from(max_files).unwrap();
                    prop_assert!(
                        total <= ceiling,
                        "total_log_bytes={} exceeded ceiling={} (max_bytes={}, max_files={})",
                        total,
                        ceiling,
                        max_bytes,
                        max_files
                    );
                    let active_len = fs::symlink_metadata(&paths.log_path).unwrap().len();
                    prop_assert!(
                        active_len <= max_bytes,
                        "active log len={} exceeded max_bytes={}",
                        active_len,
                        max_bytes
                    );
                    let overflow_backup = rotated_log_path(&paths.log_path, max_files);
                    prop_assert!(!overflow_backup.exists());
                }
            }
            #[test]
            fn check_peer_uid_accepts_only_exact_expected_uid(
                peer_uid in any::<u32>(),
                expected_uid in any::<u32>(),
            ) {
                let res = check_peer_uid(peer_uid, expected_uid);
                if peer_uid == expected_uid {
                    prop_assert!(res.is_ok());
                } else {
                    let err = res.expect_err("foreign peer UID must be denied");
                    prop_assert_eq!(err.kind(), io::ErrorKind::PermissionDenied);
                }
            }
        }
    }

    #[tokio::test]
    async fn bind_private_listeners_enforces_0600_and_cleans_up_both_sockets() {
        let temporary = tempdir().unwrap();
        let paths = DaemonPaths::new(temporary.path().join("daemon"));
        let ro_path = paths.read_only_socket_path.clone().expect("default ro socket path");
        let mut lease = acquired(paths.clone());
        let listeners = bind_private_listeners(&mut lease).unwrap();
        assert!(listeners.read_only().is_some());
        assert_eq!(fs::symlink_metadata(&paths.socket_path).unwrap().mode() & 0o777, 0o600);
        assert_eq!(fs::symlink_metadata(&ro_path).unwrap().mode() & 0o777, 0o600);

        let stream = connect_existing_read_only(&paths).await.unwrap();
        verify_peer_credentials(&stream, effective_user_id()).unwrap();
        drop(stream);

        drop(listeners);
        drop(lease);
        assert!(!paths.socket_path.exists());
        assert!(!ro_path.exists());
    }

    #[tokio::test]
    async fn bind_private_listeners_rejects_colliding_primary_and_ro_paths() {
        let temporary = tempdir().unwrap();
        // 1. Direct collision
        let mut paths = DaemonPaths::new(temporary.path().join("daemon"));
        paths.read_only_socket_path = Some(paths.socket_path.clone());
        let mut lease = acquired(paths);
        let err = bind_private_listeners(&mut lease).unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::InvalidInput);
        drop(lease);

        // 2. Non-canonical dot-segment collision (`<dir>/./daemon.sock`)
        let mut dot_paths = DaemonPaths::new(temporary.path().join("daemon-dot"));
        dot_paths.read_only_socket_path = Some(dot_paths.base_dir.join(".").join("daemon.sock"));
        let mut dot_lease = acquired(dot_paths);
        let dot_err = bind_private_listeners(&mut dot_lease).unwrap_err();
        assert_eq!(dot_err.kind(), io::ErrorKind::InvalidInput);
        drop(dot_lease);

        // 3. Symlinked parent directory collision (`link-dir/daemon.sock` -> `daemon-sym/daemon.sock`)
        let sym_base = temporary.path().join("daemon-sym");
        let sym_link = temporary.path().join("link-dir");
        fs::create_dir_all(&sym_base).unwrap();
        std::os::unix::fs::symlink(&sym_base, &sym_link).unwrap();
        let mut sym_paths = DaemonPaths::new(&sym_base);
        sym_paths.read_only_socket_path = Some(sym_link.join("daemon.sock"));
        let mut sym_lease = acquired(sym_paths.clone());
        let sym_err = bind_private_listeners(&mut sym_lease).unwrap_err();
        assert_eq!(sym_err.kind(), io::ErrorKind::InvalidInput);
        assert!(!sym_paths.socket_path.exists());
        drop(sym_lease);

        // 4. Custom RO socket inside non-0700 external parent MUST fail closed without chmodding parent
        let shared_parent = temporary.path().join("shared-parent");
        fs::create_dir_all(&shared_parent).unwrap();
        fs::set_permissions(&shared_parent, fs::Permissions::from_mode(0o755)).unwrap();
        let mut ext_paths = DaemonPaths::new(temporary.path().join("daemon-ext"));
        ext_paths.read_only_socket_path = Some(shared_parent.join("ro.sock"));
        let mut ext_lease = acquired(ext_paths);
        let ext_err = bind_private_listeners(&mut ext_lease).unwrap_err();
        assert_eq!(ext_err.kind(), io::ErrorKind::PermissionDenied);
        assert_eq!(
            fs::symlink_metadata(&shared_parent).unwrap().mode() & 0o777,
            0o755,
            "unrelated parent directory permissions must never be silently mutated"
        );
    }

    #[test]
    fn open_log_rotates_oversized_existing_log_with_owner_only_permissions() {
        let dir = tempdir().unwrap();
        let paths = DaemonPaths::new(dir.path().join("daemon"));
        paths.ensure_private_base_dir().unwrap();
        fs::write(&paths.log_path, vec![b'x'; 256]).unwrap();
        fs::set_permissions(&paths.log_path, fs::Permissions::from_mode(0o600)).unwrap();

        let mut fresh = paths.open_log_with_rotation(128, 2).unwrap();
        fresh.write_all(b"fresh-line\n").unwrap();
        fresh.flush().unwrap();
        drop(fresh);

        let backup = rotated_log_path(&paths.log_path, 1);
        assert!(backup.exists(), "oversized daemon.log must rotate to daemon.log.1");
        assert_eq!(fs::symlink_metadata(&backup).unwrap().len(), 256);
        assert_eq!(fs::symlink_metadata(&backup).unwrap().mode() & 0o777, 0o600);
        assert_eq!(fs::symlink_metadata(&paths.log_path).unwrap().len(), 11);
        assert_eq!(fs::symlink_metadata(&paths.log_path).unwrap().mode() & 0o777, 0o600);
        assert!(!rotated_log_path(&paths.log_path, 2).exists());
    }
}
