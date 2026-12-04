//! One shared connection per database file.
//!
//! Every handle opened on the same file in this process goes through the same
//! [`Db`], so writers queue on an in-process mutex instead of contending for
//! SQLite's file lock (which would surface as `SQLITE_BUSY`). Calls run on the
//! tokio blocking pool when a runtime is present, so a slow statement never
//! stalls a runtime worker, and inline otherwise.
//!
//! Another process opening the same file is still safe: WAL mode plus a busy
//! timeout make SQLite serialize writers, and lock contention past the timeout
//! is reported as retryable.

use std::collections::HashMap;
use std::fmt;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, OnceLock, Weak};
use std::time::Duration;

use rusqlite::Connection;
use tinystoragedrivers_types::{Result, StorageError};

use super::error::during;

/// How long a statement waits for another process's write lock.
const BUSY_TIMEOUT: Duration = Duration::from_secs(5);

/// An open database file.
pub(crate) struct Db {
    path: PathBuf,
    #[cfg(unix)]
    identity: FileIdentity,
    conn: Mutex<Option<Connection>>,
}

#[cfg(unix)]
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
struct FileIdentity {
    device: u64,
    inode: u64,
}

#[cfg(unix)]
fn file_identity(path: &Path) -> Option<FileIdentity> {
    use std::os::unix::fs::MetadataExt;

    let metadata = std::fs::metadata(path).ok()?;
    Some(FileIdentity {
        device: metadata.dev(),
        inode: metadata.ino(),
    })
}

impl fmt::Debug for Db {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Db")
            .field("path", &self.path)
            .finish_non_exhaustive()
    }
}

fn registry() -> &'static Mutex<HashMap<PathBuf, Weak<Db>>> {
    static OPEN: OnceLock<Mutex<HashMap<PathBuf, Weak<Db>>>> = OnceLock::new();
    OPEN.get_or_init(Mutex::default)
}

/// The absolute, symlink-resolved form of `path`, creating its directory.
fn normalize(path: &Path) -> Result<PathBuf> {
    let parent = match path.parent() {
        Some(parent) if !parent.as_os_str().is_empty() => parent,
        _ => Path::new("."),
    };
    std::fs::create_dir_all(parent)
        .map_err(io_error("cannot create the sqlite database directory"))?;
    let parent = parent
        .canonicalize()
        .map_err(io_error("cannot resolve the sqlite database directory"))?;
    let name = path
        .file_name()
        .ok_or_else(|| StorageError::invalid_input("sqlite database path has no file name"))?;
    let joined = parent.join(name);
    // An existing file may be a symlink; key it by its target so every alias
    // shares one connection. A new file is created at the joined path.
    Ok(joined.canonicalize().unwrap_or(joined))
}

/// Create the database file owner-only and remove other users' access from an
/// existing database file and its WAL sidecars.
#[cfg(unix)]
fn restrict_to_owner(path: &Path) -> Result<()> {
    use std::os::unix::fs::{OpenOptionsExt, PermissionsExt};

    let created = std::fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .mode(0o600)
        .open(path);
    match created {
        Err(error) if error.kind() != std::io::ErrorKind::AlreadyExists => {
            return Err(io_error("cannot create the sqlite database")(error));
        }
        _ => {}
    }
    for suffix in ["", "-wal", "-shm"] {
        let mut file = path.as_os_str().to_owned();
        file.push(suffix);
        let mode = match std::fs::symlink_metadata(&file) {
            Ok(metadata) if metadata.is_file() => metadata.permissions().mode(),
            Ok(_) => continue,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => continue,
            Err(error) => return Err(io_error("cannot inspect the sqlite database")(error)),
        };
        if mode & 0o007 != 0 {
            std::fs::set_permissions(&file, std::fs::Permissions::from_mode(mode & 0o700))
                .map_err(io_error("cannot restrict the sqlite database permissions"))?;
        }
    }
    Ok(())
}

/// Map a filesystem failure while preparing the database location.
fn io_error(what: &'static str) -> impl FnOnce(std::io::Error) -> StorageError {
    move |error| StorageError::backend(what).with_source(error)
}

/// Map a blocking task that panicked or was cancelled.
fn join_error(error: tokio::task::JoinError) -> StorageError {
    StorageError::backend("sqlite call did not complete").with_source(error)
}

impl Db {
    /// Open (or share the already-open) database at `path`, creating it.
    pub(crate) fn open(path: &Path) -> Result<Arc<Self>> {
        let path = normalize(path)?;
        // The retry path below is Unix-only because only Unix compares file
        // identities. On other platforms this loop intentionally makes one
        // pass, which Clippy otherwise flags as never_loop.
        #[cfg_attr(not(unix), allow(clippy::never_loop))]
        loop {
            #[cfg(unix)]
            let requested_identity = file_identity(&path);
            let mut open = registry()
                .lock()
                .map_err(|_| StorageError::backend("sqlite connection registry lock poisoned"))?;
            if let Some(db) = open.get(&path).and_then(Weak::upgrade) {
                #[cfg(unix)]
                if requested_identity == Some(db.identity)
                    || (requested_identity.is_none() && file_identity(&path) == Some(db.identity))
                {
                    drop(open);
                    restrict_to_owner(&path)?;
                    return Ok(db);
                }
                #[cfg(unix)]
                {
                    // A caller-supplied operation can itself open a database.
                    // Do not keep the global registry locked while waiting for
                    // that operation to release this connection. Competing
                    // openers recheck the registry after retirement, so only
                    // one of them creates the replacement connection.
                    drop(open);
                    db.retire()?;
                    let mut open = registry().lock().map_err(|_| {
                        StorageError::backend("sqlite connection registry lock poisoned")
                    })?;
                    if open
                        .get(&path)
                        .and_then(Weak::upgrade)
                        .is_some_and(|current| Arc::ptr_eq(&current, &db))
                    {
                        open.remove(&path);
                    }
                    continue;
                }
                #[cfg(not(unix))]
                return Ok(db);
            }

            #[cfg(unix)]
            restrict_to_owner(&path)?;
            let conn = Connection::open(&path).map_err(during("open"))?;
            conn.busy_timeout(BUSY_TIMEOUT).map_err(during("open"))?;
            // Must come before anything else touches a new file: the setting is
            // fixed by the first table (and WAL mode writes the header). It is
            // inert on a file that already has tables; `maintenance::maintain`
            // converts those.
            conn.pragma_update(None, "auto_vacuum", "INCREMENTAL")
                .map_err(during("open"))?;
            conn.pragma_update(None, "journal_mode", "WAL")
                .map_err(during("open"))?;
            conn.pragma_update(None, "synchronous", "NORMAL")
                .map_err(during("open"))?;
            #[cfg(unix)]
            let identity = file_identity(&path)
                .filter(|identity| requested_identity.is_none_or(|before| before == *identity))
                .ok_or_else(|| {
                    StorageError::backend("cannot identify the opened sqlite database")
                })?;
            let db = Arc::new(Self {
                path: path.clone(),
                #[cfg(unix)]
                identity,
                conn: Mutex::new(Some(conn)),
            });
            open.retain(|_, weak| weak.strong_count() > 0);
            open.insert(path, Arc::downgrade(&db));
            return Ok(db);
        }
    }

    /// The file this database lives in.
    pub(crate) fn path(&self) -> &Path {
        &self.path
    }

    /// Close this connection before another database generation reuses its
    /// SQLite sidecar paths.
    #[cfg(unix)]
    fn retire(&self) -> Result<()> {
        let mut connection = self
            .conn
            .lock()
            .map_err(|_| StorageError::backend("sqlite connection lock poisoned"))?;
        connection.take();
        Ok(())
    }

    /// Run `f` with exclusive use of the connection.
    pub(crate) async fn run<T, F>(self: &Arc<Self>, f: F) -> Result<T>
    where
        T: Send + 'static,
        F: FnOnce(&mut Connection) -> Result<T> + Send + 'static,
    {
        let db = Arc::clone(self);
        match tokio::runtime::Handle::try_current() {
            Ok(handle) => handle
                .spawn_blocking(move || db.run_now(f))
                .await
                .map_err(join_error)?,
            // Without a runtime the call runs here; catch a panic the same
            // way the blocking pool would, so callers see one contract.
            Err(_) => std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| db.run_now(f)))
                .map_err(|_| StorageError::backend("sqlite call did not complete"))?,
        }
    }

    pub(crate) fn run_now<T>(&self, f: impl FnOnce(&mut Connection) -> Result<T>) -> Result<T> {
        let mut conn = self
            .conn
            .lock()
            .map_err(|_| StorageError::backend("sqlite connection lock poisoned"))?;
        let conn = conn.as_mut().ok_or_else(|| {
            StorageError::backend(
                "sqlite connection was retired after its database file was replaced",
            )
        })?;
        f(conn)
    }
}

#[cfg(test)]
#[path = "connection_tests.rs"]
mod tests;
