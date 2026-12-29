use crate::{acp::Worker, sandbox};
use anyhow::{Context, Result, bail, ensure};
use rusqlite::{Connection, ErrorCode, OpenFlags, config::DbConfig};
use std::{
    fs::{self, DirBuilder, File},
    io::{self, Read, Seek, SeekFrom},
    os::unix::fs::{DirBuilderExt, MetadataExt},
    path::{Path, PathBuf},
    time::Duration,
};
use uuid::Uuid;

pub fn private_dir(path: &Path) -> Result<()> {
    ensure!(
        path.is_absolute(),
        "Expected an absolute directory path: {}",
        path.display()
    );
    DirBuilder::new().recursive(true).mode(0o700).create(path)?;
    ensure!(
        path.symlink_metadata()?.is_dir(),
        "Not a directory: {}",
        path.display()
    );
    Ok(())
}

#[derive(Clone)]
pub struct Source {
    pub root: PathBuf,
    pub session: Uuid,
    pub sandboxed: bool,
}

impl Source {
    pub fn of(worker: &Worker) -> Option<Self> {
        Some(Self {
            root: worker.profile.clone()?,
            session: Uuid::parse_str(&worker.session).ok()?,
            sandboxed: worker.sandboxed,
        })
    }

    pub fn db_path(&self) -> PathBuf {
        Path::new("antigravity-cli/conversations").join(format!("{}.db", self.session))
    }

    fn copy_once(
        &self,
        relative: &Path,
        dest: &Path,
        max: u64,
        out: &mut Option<File>,
        after_copy: &mut impl FnMut(),
    ) -> Result<u64> {
        let file = sandbox::open_profile_file(&self.root, relative, self.sandboxed)
            .context("Missing regular agy profile file")?;
        let before = file.metadata()?;
        let size = before.len();
        ensure!(size <= max, "agy file exceeds storage limit");
        let sink = match out {
            Some(sink) => {
                sink.set_len(0)?;
                sink.seek(SeekFrom::Start(0))?;
                sink
            }
            None => out.insert(File::create_new(dest)?),
        };
        let copied = io::copy(&mut (&file).take(size), sink)?;
        after_copy();
        let after = file.metadata()?;
        let changed = copied != size
            || after.len() != size
            || after.mtime() != before.mtime()
            || after.mtime_nsec() != before.mtime_nsec();
        ensure!(!changed, "agy file changed while copying");
        Ok(copied)
    }

    fn copy_with(
        &self,
        relative: &Path,
        dest: &Path,
        max: u64,
        mut after_copy: impl FnMut(usize),
    ) -> Result<u64> {
        let mut out: Option<File> = None;
        let result = (|| -> Result<u64> {
            for attempt in 0..=RETRY_DELAYS_MS.len() {
                if attempt > 0 {
                    std::thread::sleep(Duration::from_millis(RETRY_DELAYS_MS[attempt - 1]));
                }
                let mut hook = || after_copy(attempt);
                match self.copy_once(relative, dest, max, &mut out, &mut hook) {
                    Ok(copied) => return Ok(copied),
                    Err(err)
                        if attempt < RETRY_DELAYS_MS.len()
                            && err.to_string().contains("agy file changed while copying") => {}
                    Err(err) => return Err(err),
                }
            }
            bail!("agy file changed while copying")
        })();
        if result.is_err() && out.take().is_some() {
            let _ = fs::remove_file(dest);
        }
        result
    }

    pub fn copy(&self, relative: &Path, dest: &Path, max: u64) -> Result<u64> {
        self.copy_with(relative, dest, max, |_| {})
    }

    fn open_db_once(&self, relative: &Path) -> Result<(Option<tempfile::TempDir>, Connection)> {
        let mut scratch = None;
        let path = if self.sandboxed {
            // SQLite opens sidecar files by name. Never point it at a directory
            // writable by the sandbox. Copy only the DB and WAL through openat2;
            // SQLite rebuilds its own index and ignores incomplete WAL commits.
            let dir = tempfile::tempdir()?;
            let dest = dir.path().join("session.db");
            let limit = 256 * 1024 * 1024;
            let mut db_out = None;
            let size = self.copy_once(relative, &dest, limit, &mut db_out, &mut || {})?;
            let wal = relative.with_extension("db-wal");
            if let Ok(meta) = fs::symlink_metadata(self.root.join(&wal)) {
                let mut wal_out = None;
                if let Err(err) = self.copy_once(
                    &wal,
                    &dest.with_extension("db-wal"),
                    limit - size,
                    &mut wal_out,
                    &mut || {},
                ) {
                    if meta.is_file() && fs::symlink_metadata(self.root.join(&wal)).is_err() {
                        bail!("agy file changed while copying");
                    }
                    return Err(err);
                }
            }
            scratch = Some(dir);
            dest
        } else {
            self.root.join(relative)
        };
        let db = Connection::open_with_flags(
            path,
            OpenFlags::SQLITE_OPEN_READ_ONLY | OpenFlags::SQLITE_OPEN_NOFOLLOW,
        )?;
        db.busy_timeout(Duration::from_millis(50))?;
        db.set_db_config(DbConfig::SQLITE_DBCONFIG_TRUSTED_SCHEMA, false)?;
        // Pin the same read view for identity validation and any later backup.
        db.execute_batch("BEGIN")?;
        let id: String = db.query_row(
            "SELECT cascade_id FROM trajectory_meta LIMIT 1",
            [],
            |row| row.get(0),
        )?;
        ensure!(
            id == self.session.to_string(),
            "Mismatched agy conversation"
        );
        Ok((scratch, db))
    }

    pub fn open(&self) -> Result<Connection> {
        let relative = self.db_path();
        for attempt in 0..=RETRY_DELAYS_MS.len() {
            if attempt > 0 {
                std::thread::sleep(Duration::from_millis(RETRY_DELAYS_MS[attempt - 1]));
            }
            match self.open_db_once(&relative) {
                Ok((_scratch, db)) => {
                    // The transaction owns the open DB and WAL descriptors. Unlink
                    // sandbox copies now so even an abrupt Bun exit releases the data.
                    return Ok(db);
                }
                Err(err) if attempt < RETRY_DELAYS_MS.len() && is_transient_error(&err) => continue,
                Err(err) => return Err(err),
            }
        }
        unreachable!("retry loop always returns on final attempt")
    }

    pub fn read_once<T>(&self, operation: impl FnOnce(&Connection) -> Result<T>) -> Result<T> {
        let (_scratch, db) = self.open_db_once(&self.db_path())?;
        operation(&db)
    }

    pub fn read<T>(&self, mut operation: impl FnMut(&Connection) -> Result<T>) -> Result<T> {
        let relative = self.db_path();
        for attempt in 0..=RETRY_DELAYS_MS.len() {
            if attempt > 0 {
                std::thread::sleep(Duration::from_millis(RETRY_DELAYS_MS[attempt - 1]));
            }
            let result = self
                .open_db_once(&relative)
                .and_then(|(_scratch, db)| operation(&db));
            match result {
                Ok(value) => return Ok(value),
                Err(err) if attempt < RETRY_DELAYS_MS.len() && is_transient_error(&err) => continue,
                Err(err) => return Err(err),
            }
        }
        unreachable!("retry loop always returns on final attempt")
    }
}

pub const RETRY_DELAYS_MS: [u64; 5] = [5, 10, 20, 30, 35];

pub fn is_transient_error(err: &anyhow::Error) -> bool {
    for cause in err.chain() {
        if let Some(sqlite) = cause.downcast_ref::<rusqlite::Error>()
            && let rusqlite::Error::SqliteFailure(e, _) = sqlite
            && matches!(
                e.code,
                ErrorCode::DatabaseBusy
                    | ErrorCode::DatabaseLocked
                    | ErrorCode::SystemIoFailure
                    | ErrorCode::DatabaseCorrupt
                    | ErrorCode::NotADatabase
            )
        {
            return true;
        }
        if cause.to_string().contains("agy file changed while copying") {
            return true;
        }
    }
    false
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Write;

    #[test]
    fn source_copy_retries_on_concurrent_modification_and_succeeds() -> Result<()> {
        let root = tempfile::tempdir()?;
        let dest_dir = tempfile::tempdir()?;
        let rel = Path::new("session.db-wal");
        let src_path = root.path().join(rel);
        fs::write(&src_path, b"v0-initial")?;

        let source = Source {
            root: root.path().to_path_buf(),
            session: Uuid::new_v4(),
            sandboxed: cfg!(target_os = "linux"),
        };
        let dest = dest_dir.path().join("copied.wal");
        let mut attempts = 0usize;
        let copied = source.copy_with(rel, &dest, 1024, |attempt| {
            attempts += 1;
            // Simulate concurrent WAL appends during the first two copy attempts.
            if attempt < 2 {
                let mut f = fs::OpenOptions::new().append(true).open(&src_path).unwrap();
                writeln!(f, "-append-{attempt}").unwrap();
            }
        })?;
        let expected = fs::read(&src_path)?;
        assert_eq!(attempts, 3, "expected 2 retries after concurrent appends");
        assert_eq!(copied, expected.len() as u64);
        assert_eq!(fs::read(&dest)?, expected);
        Ok(())
    }

    #[test]
    fn source_copy_cleans_up_destination_after_exhausting_retries() -> Result<()> {
        let root = tempfile::tempdir()?;
        let dest_dir = tempfile::tempdir()?;
        let rel = Path::new("session.db-wal");
        let src_path = root.path().join(rel);
        fs::write(&src_path, b"initial")?;

        let source = Source {
            root: root.path().to_path_buf(),
            session: Uuid::new_v4(),
            sandboxed: cfg!(target_os = "linux"),
        };
        let dest = dest_dir.path().join("copied.wal");
        let mut attempts = 0usize;
        let err = source
            .copy_with(rel, &dest, 1024, |attempt| {
                attempts += 1;
                let mut f = fs::OpenOptions::new().append(true).open(&src_path).unwrap();
                writeln!(f, "-change-{attempt}").unwrap();
            })
            .unwrap_err();
        assert_eq!(attempts, RETRY_DELAYS_MS.len() + 1);
        assert!(err.to_string().contains("agy file changed while copying"));
        assert!(!dest.exists(), "partial copy must be removed on failure");
        Ok(())
    }
}
