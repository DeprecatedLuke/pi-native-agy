use crate::{acp::Worker, sandbox};
use anyhow::{Context, Result, ensure};
use rusqlite::{Connection, OpenFlags, config::DbConfig};
use std::{
    fs::{self, DirBuilder, File},
    io::{self, Read},
    os::unix::fs::DirBuilderExt,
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

    pub fn copy(&self, relative: &Path, dest: &Path, max: u64) -> Result<u64> {
        let file = sandbox::open_profile_file(&self.root, relative, self.sandboxed)
            .context("Missing regular agy profile file")?;
        let size = file.metadata()?.len();
        ensure!(size <= max, "agy file exceeds storage limit");
        let mut out = File::create_new(dest)?;
        let copied = io::copy(&mut file.take(size), &mut out)?;
        ensure!(copied == size, "agy file changed while copying");
        Ok(copied)
    }

    pub fn read<T>(&self, operation: impl FnOnce(&Connection) -> Result<T>) -> Result<T> {
        operation(&self.open()?)
    }

    pub fn open(&self) -> Result<Connection> {
        let relative = self.db_path();
        let scratch;
        let path = if self.sandboxed {
            // SQLite opens sidecar files by name. Never point it at a directory
            // writable by the sandbox. Copy only the DB and WAL through openat2;
            // SQLite rebuilds its own index and ignores incomplete WAL commits.
            scratch = tempfile::tempdir()?;
            let dest = scratch.path().join("session.db");
            let limit = 256 * 1024 * 1024;
            let size = self.copy(&relative, &dest, limit)?;
            let wal = relative.with_extension("db-wal");
            if fs::symlink_metadata(self.root.join(&wal)).is_ok() {
                self.copy(&wal, &dest.with_extension("db-wal"), limit - size)?;
            }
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
        // The transaction owns the open DB and WAL descriptors. Unlink
        // sandbox copies now so even an abrupt Bun exit releases the data.
        Ok(db)
    }
}
