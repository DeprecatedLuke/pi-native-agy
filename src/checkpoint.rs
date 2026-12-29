use crate::{
    acp::Scratch,
    attempts,
    conversation::{Source, private_dir},
    prompt::{Fingerprint, MediaShape, digest},
};
use anyhow::{Context, Result, ensure};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::{
    collections::HashMap,
    fs::{self, File},
    io::{self, Read},
    os::unix::fs::PermissionsExt,
    path::{Path, PathBuf},
    sync::Arc,
    time::Duration,
};
use uuid::Uuid;

#[derive(Clone, Debug, PartialEq, Eq, Hash, clap::Args)]
pub struct Options {
    /// Persist completed conversation tips in this private directory. Off by default.
    #[arg(long)]
    state_dir: Option<PathBuf>,
    #[arg(long, default_value_t = 86400)]
    state_ttl_secs: u64,
    #[arg(long, default_value_t = 536870912)]
    state_max_bytes: u64,
}

#[derive(Clone)]
pub struct Store {
    root: PathBuf,
    ttl: Duration,
    limit: u64,
    sandboxed: bool,
    fixture: bool,
    profile: Option<PathBuf>,
}

pub struct Lease {
    store: Store,
    dir: PathBuf,
    _lock: File,
}

const CLONE_MAX_BYTES: u64 = 256 * 1024 * 1024;

#[derive(Clone, Serialize, Deserialize)]
pub struct Tip {
    pub session: String,
    pub prefix: Vec<Fingerprint>,
    pub results: Vec<Fingerprint>,
    #[serde(default)]
    pub turn_media: HashMap<usize, MediaShape>,
    #[serde(default)]
    pub result_media: HashMap<usize, MediaShape>,
    pub confirmed_step: u64,
}

pub struct StopSnapshot {
    pub fork_key: Fingerprint,
    pub tip: Tip,
    dir: Scratch,
    session: Uuid,
}

impl StopSnapshot {
    pub fn capture(fork_key: Fingerprint, source: &Source, tip: Tip) -> Result<Self> {
        let session = Uuid::parse_str(&tip.session)?;
        let dir = copy_to_scratch(source, &tip)?;
        Ok(Self {
            fork_key,
            tip,
            dir,
            session,
        })
    }

    pub fn source(&self) -> Source {
        Source {
            root: self.dir.path().to_owned(),
            session: self.session,
            sandboxed: false,
        }
    }
}

enum CloneGuard {
    Live { _dir: Arc<Scratch> },
    Snapshot { _snapshot: Arc<StopSnapshot> },
}

pub struct CloneSource {
    pub source: Source,
    pub tip: Tip,
    guard: CloneGuard,
}

impl CloneSource {
    pub fn live(source: Source, tip: Tip, dir: Arc<Scratch>) -> Self {
        Self {
            source,
            tip,
            guard: CloneGuard::Live { _dir: dir },
        }
    }

    pub fn snapshot(snapshot: Arc<StopSnapshot>) -> Self {
        Self {
            source: snapshot.source(),
            tip: snapshot.tip.clone(),
            guard: CloneGuard::Snapshot {
                _snapshot: snapshot,
            },
        }
    }

    pub fn is_live(&self) -> bool {
        matches!(self.guard, CloneGuard::Live { .. })
    }
}

fn quote_identifier(name: &str) -> String {
    format!("\"{}\"", name.replace('"', "\"\""))
}

// Agy embeds trajectory IDs in protobuf cells; equal-length UUID replacement preserves lengths.
fn replace_bytes(data: &[u8], old: &[u8], new: &[u8]) -> Vec<u8> {
    let mut out = Vec::with_capacity(data.len());
    let mut rest = data;
    while let Some(at) = rest.windows(old.len()).position(|window| window == old) {
        out.extend_from_slice(&rest[..at]);
        out.extend_from_slice(new);
        rest = &rest[at + old.len()..];
    }
    out.extend_from_slice(rest);
    out
}

fn fork_trajectory(db_path: &Path) -> Result<(String, String)> {
    let mut db = rusqlite::Connection::open(db_path)?;
    let old_id: String = db.query_row(
        "SELECT trajectory_id FROM trajectory_meta LIMIT 1",
        [],
        |row| row.get(0),
    )?;
    let new_id = Uuid::new_v4().to_string();
    ensure!(
        old_id.len() == new_id.len() && old_id != new_id,
        "Invalid fork trajectory ID"
    );
    let tx = db.transaction()?;
    let tables = {
        let mut stmt = tx.prepare(
            "SELECT name FROM sqlite_master WHERE type='table' AND name NOT LIKE 'sqlite_%'",
        )?;
        stmt.query_map([], |row| row.get::<_, String>(0))?
            .collect::<rusqlite::Result<Vec<_>>>()?
    };
    let old_bytes = old_id.as_bytes();
    let new_bytes = new_id.as_bytes();
    let mut rewritten = 0usize;
    for table in tables {
        let quoted_table = quote_identifier(&table);
        let columns = {
            let mut stmt = tx.prepare(&format!("PRAGMA table_info({quoted_table})"))?;
            stmt.query_map([], |row| row.get::<_, String>(1))?
                .collect::<rusqlite::Result<Vec<_>>>()?
        };
        for column in columns {
            if table == "trajectory_meta" && column == "cascade_id" {
                continue;
            }
            let quoted_column = quote_identifier(&column);
            let select = format!(
                "SELECT rowid, {quoted_column} FROM {quoted_table} \
                 WHERE instr(CAST({quoted_column} AS BLOB), ?1) > 0"
            );
            let matches = {
                let mut stmt = tx.prepare(&select)?;
                stmt.query_map([old_bytes], |row| {
                    let rowid: i64 = row.get(0)?;
                    let value = row.get_ref(1)?;
                    let (bytes, is_text) = match value {
                        rusqlite::types::ValueRef::Text(bytes) => (bytes.to_vec(), true),
                        rusqlite::types::ValueRef::Blob(bytes) => (bytes.to_vec(), false),
                        _ => return Ok(None),
                    };
                    Ok(Some((rowid, bytes, is_text)))
                })?
                .collect::<rusqlite::Result<Vec<_>>>()?
                .into_iter()
                .flatten()
                .collect::<Vec<_>>()
            };
            for (rowid, bytes, is_text) in matches {
                let replaced = replace_bytes(&bytes, old_bytes, new_bytes);
                let value = if is_text {
                    rusqlite::types::Value::Text(String::from_utf8(replaced)?)
                } else {
                    rusqlite::types::Value::Blob(replaced)
                };
                tx.execute(
                    &format!("UPDATE {quoted_table} SET {quoted_column}=?1 WHERE rowid=?2"),
                    rusqlite::params![value, rowid],
                )?;
                rewritten += 1;
            }
        }
    }
    ensure!(
        rewritten > 0,
        "Trajectory ID was not present in the clone DB"
    );
    let actual: String = tx.query_row(
        "SELECT trajectory_id FROM trajectory_meta LIMIT 1",
        [],
        |row| row.get(0),
    )?;
    ensure!(actual == new_id, "Fork trajectory ID was not updated");
    tx.commit()?;
    Ok((old_id, new_id))
}

// agy numbers its request IDs per trajectory. A parallel copy of a conversation
// needs its own trajectory, or its next request repeats one of the original's.
fn rewrite_clone_files(db_path: &Path, transcript_path: &Path) -> Result<()> {
    let (old_id, new_id) = fork_trajectory(db_path)?;
    let transcript = fs::read(transcript_path)?;
    let updated = replace_bytes(&transcript, old_id.as_bytes(), new_id.as_bytes());
    if updated != transcript {
        fs::write(transcript_path, updated)?;
    }
    Ok(())
}

pub fn clone_to_scratch(source: &Source, tip: &Tip) -> Result<Scratch> {
    let dir = copy_to_scratch(source, tip)?;
    rewrite_clone_files(
        &dir.path().join(source.db_path()),
        &dir.path().join(attempts::path(&tip.session)?),
    )?;
    Ok(dir)
}

fn copy_to_scratch(source: &Source, tip: &Tip) -> Result<Scratch> {
    let session = Uuid::parse_str(&tip.session)?;
    ensure!(
        session == source.session && session.to_string() == tip.session && !tip.prefix.is_empty(),
        "Invalid clone tip"
    );
    let dir = Scratch::new()?;
    let db_dest = dir.path().join(source.db_path());
    let log_rel = attempts::path(&tip.session)?;
    let log_dest = dir.path().join(&log_rel);
    fs::create_dir_all(db_dest.parent().unwrap())?;
    fs::create_dir_all(log_dest.parent().unwrap())?;
    source.read(|db| {
        native_tip(db, tip.confirmed_step)?;
        db.backup(rusqlite::MAIN_DB, &db_dest, None)?;
        Ok(())
    })?;
    let remaining = CLONE_MAX_BYTES.saturating_sub(db_dest.metadata()?.len());
    source.copy(&log_rel, &log_dest, remaining)?;
    Ok(dir)
}

#[derive(Serialize, Deserialize)]
struct Manifest {
    owner: String,
    #[serde(default)]
    cwd_tag: Option<Fingerprint>,
    #[serde(default)]
    fork_key: Option<Fingerprint>,
    tip: Tip,
    native: Fingerprint,
    files: Option<(Fingerprint, Fingerprint)>,
}

fn checksum(path: &Path) -> Result<Fingerprint> {
    ensure!(
        path.symlink_metadata()?.is_file(),
        "Invalid checkpoint file"
    );
    let mut hash = Sha256::new();
    io::copy(&mut File::open(path)?, &mut hash)?;
    Ok(hash.finalize().into())
}

// A native direct profile may have advanced independently after our last
// completed turn. Never overwrite it with a snapshot, or resume an aborted tail.
fn native_tip(db: &rusqlite::Connection, expected: u64) -> Result<Fingerprint> {
    let (idx, kind, status, payload): (u32, u32, u32, Vec<u8>) = db.query_row(
        "SELECT idx, step_type, status, step_payload FROM steps ORDER BY idx DESC LIMIT 1",
        [],
        |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?)),
    )?;
    ensure!(
        u64::from(idx) == expected && kind == 15 && status == 3,
        "Not a completed planner tip"
    );
    let generations: u32 =
        db.query_row("SELECT coalesce(max(idx)+1,0) FROM gen_metadata", [], |r| {
            r.get(0)
        })?;
    digest(&(idx, generations, Sha256::digest(payload).as_slice()))
}

impl Store {
    pub fn new(
        opts: Options,
        sandboxed: bool,
        fixture: bool,
        profile: Option<PathBuf>,
    ) -> Result<Option<Self>> {
        let Some(root) = opts.state_dir else {
            return Ok(None);
        };
        private_dir(&root)?;
        let root = root.join("pi-native-agy-v1");
        private_dir(&root)?;
        ensure!(
            root.metadata()?.permissions().mode() & 0o077 == 0,
            "State directory must be private"
        );
        let store = Self {
            root,
            ttl: Duration::from_secs(opts.state_ttl_secs),
            limit: opts.state_max_bytes,
            sandboxed,
            fixture,
            profile,
        };
        store.prune(None)?;
        Ok(Some(store))
    }

    fn global_lock(&self) -> Result<File> {
        let dir = File::open(&self.root)?;
        dir.lock()?;
        Ok(dir)
    }

    fn global_lock_shared(&self) -> Result<File> {
        let dir = File::open(&self.root)?;
        dir.lock_shared()?;
        Ok(dir)
    }

    pub fn is_isolated(&self) -> bool {
        self.sandboxed || self.fixture
    }

    fn expired(&self, path: &Path) -> bool {
        path.symlink_metadata()
            .and_then(|m| m.modified())
            .ok()
            .and_then(|ts| ts.elapsed().ok())
            .is_none_or(|age| age >= self.ttl)
    }

    // Only sweep this version's opaque keys, never neighboring files. Locked
    // workers own their directory until the child and its last save are gone.
    fn prune(&self, current: Option<&Path>) -> Result<()> {
        let _gate = self.global_lock()?;
        self.prune_locked(current)
    }

    fn prune_locked(&self, current: Option<&Path>) -> Result<()> {
        let mut entries = Vec::new();
        let mut total = 0u64;
        for entry in fs::read_dir(&self.root)? {
            let entry = entry?;
            let name = entry.file_name();
            if !entry.file_type()?.is_dir()
                || name.len() != 64
                || !name.as_encoded_bytes().iter().all(u8::is_ascii_hexdigit)
            {
                continue;
            }
            let dir = entry.path();
            let record = dir.join("tip/manifest.json");
            let own = Some(dir.as_path()) == current;
            let lock = File::open(&dir)?;
            let free = !own && lock.try_lock().is_ok();
            if free && self.expired(&record) {
                fs::remove_dir_all(dir)?;
                continue;
            }
            let size = ["manifest.json", "conversation.db", "transcript.jsonl"]
                .iter()
                .filter_map(|name| dir.join("tip").join(name).symlink_metadata().ok())
                .map(|m| m.len())
                .sum::<u64>();
            total = total.saturating_add(size);
            if free || own {
                entries.push((
                    own,
                    record.metadata().and_then(|m| m.modified()).ok(),
                    size,
                    dir,
                ));
            }
        }
        entries.sort_unstable();
        for (own, _, size, dir) in entries {
            if total <= self.limit {
                break;
            }
            fs::remove_dir_all(if own { dir.join("tip") } else { dir })?;
            total = total.saturating_sub(size);
        }
        Ok(())
    }

    fn key_dir(&self, key: Fingerprint) -> Option<PathBuf> {
        let identity = digest(&(key, self.sandboxed, self.fixture)).ok()?;
        Some(
            self.root.join(
                identity
                    .iter()
                    .map(|b| format!("{b:02x}"))
                    .collect::<String>(),
            ),
        )
    }

    pub async fn acquire(&self, key: Fingerprint) -> Option<Arc<Lease>> {
        let store = self.clone();
        tokio::task::spawn_blocking(move || {
            let dir = store.key_dir(key)?;
            let _gate = store.global_lock().ok()?;
            private_dir(&dir).ok()?;
            let lock = File::open(&dir).ok()?;
            lock.try_lock().ok()?;
            Some(Arc::new(Lease {
                store,
                dir,
                _lock: lock,
            }))
        })
        .await
        .ok()
        .flatten()
    }

    // Read-only tip inspection for an exact checkpoint key without creating
    // directories, staging DB files, or taking a per-session write lock.
    pub async fn peek_key(&self, key: Fingerprint) -> Option<Tip> {
        let store = self.clone();
        tokio::task::spawn_blocking(move || {
            let dir = store.key_dir(key)?;
            let owner = dir.file_name()?.to_string_lossy().into_owned();
            let _gate = store.global_lock_shared().ok()?;
            let record = dir.join("tip/manifest.json");
            if store.expired(&record) || !record.symlink_metadata().is_ok_and(|m| m.is_file()) {
                return None;
            }
            let file = File::open(&record).ok()?;
            let manifest: Manifest = serde_json::from_reader(file.take(16 * 1024 * 1024)).ok()?;
            if manifest.owner != owner || manifest.tip.prefix.is_empty() {
                return None;
            }
            Some(manifest.tip)
        })
        .await
        .ok()
        .flatten()
    }

    // Restore an exact checkpoint key for a full-menu text-only handoff.
    // In isolated mode (sandboxed or fixture), restores read-only into a fresh
    // scratch copy without retaining a write lease so the saved tip stays
    // intact. In real unsandboxed host-profile mode, acquires and returns the
    // exclusive session lease for the worker's lifetime so no concurrent engine
    // can race on the shared host profile DB.
    pub async fn restore_key(
        &self,
        key: Fingerprint,
    ) -> Option<(Scratch, Tip, Option<Arc<Lease>>)> {
        let store = self.clone();
        tokio::task::spawn_blocking(move || {
            let dir = store.key_dir(key)?;
            let (scratch, source, manifest, lease) = if store.is_isolated() {
                let _gate = store.global_lock_shared().ok()?;
                let (scratch, source, manifest) = store.stage_dir(&dir, None).ok()?;
                (scratch, source, manifest, None)
            } else {
                let _gate = store.global_lock().ok()?;
                let lock = File::open(&dir).ok()?;
                lock.try_lock().ok()?;
                let (scratch, source, manifest) = store.stage_dir(&dir, None).ok()?;
                let lease = Arc::new(Lease {
                    store: store.clone(),
                    dir,
                    _lock: lock,
                });
                (scratch, source, manifest, Some(lease))
            };
            if source
                .read(|db| native_tip(db, manifest.tip.confirmed_step))
                .ok()?
                != manifest.native
            {
                return None;
            }
            // Without the lease the saved conversation can resume alongside this copy.
            if lease.is_none() {
                rewrite_clone_files(
                    &source.root.join(source.db_path()),
                    &source
                        .root
                        .join(attempts::path(&manifest.tip.session).ok()?),
                )
                .ok()?;
            }
            Some((scratch, manifest.tip, lease))
        })
        .await
        .ok()
        .flatten()
    }

    fn stage_dir(
        &self,
        dir: &Path,
        expected_fork_key: Option<Fingerprint>,
    ) -> Result<(Scratch, Source, Manifest)> {
        let owner = dir
            .file_name()
            .context("Missing checkpoint owner")?
            .to_string_lossy()
            .into_owned();
        let saved = dir.join("tip");
        let record = saved.join("manifest.json");
        ensure!(
            !self.expired(&record) && record.symlink_metadata()?.is_file(),
            "Expired state"
        );
        let manifest: Manifest =
            serde_json::from_reader(File::open(record)?.take(16 * 1024 * 1024))?;
        ensure!(manifest.owner == owner, "Wrong checkpoint owner");
        if let Some(expected) = expected_fork_key {
            ensure!(
                self.sandboxed,
                "Refusing to clone an unsandboxed checkpoint"
            );
            ensure!(
                manifest.fork_key == Some(expected),
                "Checkpoint fork key changed"
            );
        }
        let session = Uuid::parse_str(&manifest.tip.session)?;
        ensure!(
            session.to_string() == manifest.tip.session && !manifest.tip.prefix.is_empty(),
            "Invalid checkpoint"
        );
        // Outside the sandbox, restore into the directory the session was created in.
        let scratch = if self.sandboxed {
            Scratch::new()?
        } else {
            Scratch::stable(manifest.cwd_tag.unwrap_or_else(|| cwd_tag(dir)))?
        };
        let private = self.is_isolated();
        let root = if private {
            scratch.path().to_owned()
        } else {
            self.profile.clone().context("Missing agy home")?
        };
        let source = Source {
            root,
            session,
            sandboxed: false,
        };
        if private {
            let (db, log) = manifest.files.context("Missing private conversation")?;
            for (name, target, expected) in [
                ("conversation.db", source.db_path(), db),
                (
                    "transcript.jsonl",
                    attempts::path(&manifest.tip.session)?,
                    log,
                ),
            ] {
                let path = saved.join(name);
                ensure!(checksum(&path)? == expected, "Corrupt checkpoint");
                let dest = scratch.path().join(target);
                fs::create_dir_all(dest.parent().unwrap())?;
                fs::copy(path, dest)?;
            }
        }
        Ok((scratch, source, manifest))
    }

    // Read-only fork discovery across persisted tips without taking any
    // per-session exclusive lease lock, so live/parked parents stay unblocked.
    pub async fn list_forks(&self, fork_key: Fingerprint) -> Vec<(PathBuf, Tip)> {
        if !self.sandboxed {
            return Vec::new();
        }
        let store = self.clone();
        tokio::task::spawn_blocking(move || {
            let Ok(_gate) = store.global_lock_shared() else {
                return Vec::new();
            };
            let Ok(entries) = fs::read_dir(&store.root) else {
                return Vec::new();
            };
            let mut found = Vec::new();
            for entry in entries.flatten() {
                let name = entry.file_name();
                if !entry.file_type().is_ok_and(|ty| ty.is_dir())
                    || name.len() != 64
                    || !name.as_encoded_bytes().iter().all(u8::is_ascii_hexdigit)
                {
                    continue;
                }
                let dir = entry.path();
                let record = dir.join("tip/manifest.json");
                if store.expired(&record) || !record.symlink_metadata().is_ok_and(|m| m.is_file()) {
                    continue;
                }
                let Ok(file) = File::open(&record) else {
                    continue;
                };
                let Ok(manifest) =
                    serde_json::from_reader::<_, Manifest>(file.take(16 * 1024 * 1024))
                else {
                    continue;
                };
                if manifest.fork_key == Some(fork_key)
                    && manifest.files.is_some()
                    && !manifest.tip.prefix.is_empty()
                {
                    let modified = record.metadata().and_then(|m| m.modified()).ok();
                    found.push((modified, dir, manifest.tip));
                }
            }
            found
                .sort_by_key(|(modified, _, tip)| std::cmp::Reverse((tip.prefix.len(), *modified)));
            found.into_iter().map(|(_, dir, tip)| (dir, tip)).collect()
        })
        .await
        .unwrap_or_default()
    }

    pub async fn restore_fork(
        &self,
        dir: PathBuf,
        fork_key: Fingerprint,
    ) -> Option<(Scratch, Tip)> {
        if !self.sandboxed {
            return None;
        }
        let store = self.clone();
        tokio::task::spawn_blocking(move || {
            let (scratch, source, manifest) = {
                let _gate = store.global_lock_shared()?;
                store.stage_dir(&dir, Some(fork_key))?
            };
            ensure!(
                source.read(|db| native_tip(db, manifest.tip.confirmed_step))? == manifest.native,
                "Checkpoint no longer matches the CLI tip"
            );
            rewrite_clone_files(
                &source.root.join(source.db_path()),
                &source.root.join(attempts::path(&manifest.tip.session)?),
            )?;
            Ok::<_, anyhow::Error>((scratch, manifest.tip))
        })
        .await
        .ok()?
        .ok()
    }
}

fn cwd_tag(dir: &Path) -> Fingerprint {
    Sha256::digest(dir.as_os_str().as_encoded_bytes()).into()
}

impl Lease {
    pub fn cwd_tag(&self) -> Fingerprint {
        cwd_tag(&self.dir)
    }

    fn owner(&self) -> String {
        self.dir.file_name().unwrap().to_string_lossy().into_owned()
    }

    pub async fn load(self: &Arc<Self>) -> Option<(Scratch, Tip)> {
        let lease = self.clone();
        tokio::task::spawn_blocking(move || lease.restore())
            .await
            .ok()?
            .ok()
    }

    fn restore(&self) -> Result<(Scratch, Tip)> {
        let (dir, source, manifest) = self.store.stage_dir(&self.dir, None)?;
        ensure!(
            source.read(|db| native_tip(db, manifest.tip.confirmed_step))? == manifest.native,
            "Checkpoint no longer matches the CLI tip"
        );
        Ok((dir, manifest.tip))
    }

    pub async fn save(
        self: &Arc<Self>,
        source: Source,
        fork_key: Fingerprint,
        tip: Tip,
        cwd_tag: Option<Fingerprint>,
    ) {
        let lease = self.clone();
        let result =
            tokio::task::spawn_blocking(move || lease.snapshot(source, fork_key, tip, cwd_tag))
                .await;
        if let Ok(Err(err)) = result {
            eprintln!("pi-native-agy: could not save conversation: {err}");
        }
    }

    fn snapshot(
        &self,
        source: Source,
        fork_key: Fingerprint,
        tip: Tip,
        cwd_tag: Option<Fingerprint>,
    ) -> Result<()> {
        let tmp = tempfile::Builder::new()
            .prefix("saving-")
            .tempdir_in(&self.dir)?;
        let db_path = tmp.path().join("conversation.db");
        let log_path = tmp.path().join("transcript.jsonl");
        let private = self.store.is_isolated();
        // A transient fork lives outside the direct profile. Never opt a
        // metadata-only store into saving conversation contents implicitly.
        if !private && self.store.profile.as_ref() != Some(&source.root) {
            return Ok(());
        }
        let native = source.read(|db| {
            let stamp = native_tip(db, tip.confirmed_step)?;
            if private {
                db.backup(rusqlite::MAIN_DB, &db_path, None)?;
            }
            Ok(stamp)
        })?;
        let files = if private {
            let remaining = self.store.limit.saturating_sub(db_path.metadata()?.len());
            source.copy(&attempts::path(&tip.session)?, &log_path, remaining)?;
            Some((checksum(&db_path)?, checksum(&log_path)?))
        } else {
            None
        };
        let manifest = Manifest {
            owner: self.owner(),
            cwd_tag,
            fork_key: Some(fork_key),
            tip,
            native,
            files,
        };
        fs::write(
            tmp.path().join("manifest.json"),
            serde_json::to_vec(&manifest)?,
        )?;
        let _gate = self.store.global_lock()?;
        let dest = self.dir.join("tip");
        if dest.exists() {
            fs::remove_dir_all(&dest)?;
        }
        fs::rename(tmp.path(), &dest)?;
        self.store.prune_locked(Some(&self.dir))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rusqlite::Connection;

    fn fixture_source(
        step_idx: u32,
        step_type: u32,
        status: u32,
    ) -> Result<(tempfile::TempDir, Source, Tip)> {
        let root = tempfile::tempdir()?;
        let session = Uuid::new_v4();
        let source = Source {
            root: root.path().to_owned(),
            session,
            sandboxed: false,
        };
        let db_path = root.path().join(source.db_path());
        fs::create_dir_all(db_path.parent().unwrap())?;
        let db = Connection::open(&db_path)?;
        let trajectory = Uuid::new_v4().to_string();
        db.execute_batch(
            "CREATE TABLE trajectory_meta (trajectory_id TEXT, cascade_id TEXT);
             CREATE TABLE steps (idx INTEGER, step_type INTEGER, status INTEGER, step_payload BLOB);
             CREATE TABLE gen_metadata (idx INTEGER, data BLOB);",
        )?;
        db.execute(
            "INSERT INTO trajectory_meta (trajectory_id, cascade_id) VALUES (?1, ?2)",
            rusqlite::params![trajectory, session.to_string()],
        )?;
        db.execute(
            "INSERT INTO steps (idx, step_type, status, step_payload) VALUES (?1, ?2, ?3, ?4)",
            rusqlite::params![step_idx, step_type, status, b"planner-response".as_slice()],
        )?;
        drop(db);
        let log_path = root.path().join(attempts::path(&session.to_string())?);
        fs::create_dir_all(log_path.parent().unwrap())?;
        fs::write(
            &log_path,
            "{\"type\":\"PLANNER_RESPONSE\",\"step_index\":2}\n",
        )?;
        let tip = Tip {
            session: session.to_string(),
            prefix: vec![[7u8; 32]],
            results: Vec::new(),
            turn_media: HashMap::new(),
            result_media: HashMap::new(),
            confirmed_step: u64::from(step_idx),
        };
        Ok((root, source, tip))
    }

    #[tokio::test]
    async fn peek_and_restore_key_preserve_checkpoint_and_respect_sandbox_locks() -> Result<()> {
        for (sandboxed, fixture) in [(true, true), (false, true), (false, false)] {
            let state_root = tempfile::tempdir()?;
            let opts = Options {
                state_dir: Some(state_root.path().to_owned()),
                state_ttl_secs: 3600,
                state_max_bytes: 64 * 1024 * 1024,
            };
            let (src_dir, source, tip) = fixture_source(3, 15, 3)?;
            let profile = (!sandboxed && !fixture).then(|| src_dir.path().to_owned());
            let store = Store::new(opts, sandboxed, fixture, profile)?.expect("store enabled");
            let key = [0x42u8; 32];

            // Missing key returns None without creating any directory on disk.
            assert!(store.peek_key(key).await.is_none());
            assert!(store.restore_key(key).await.is_none());
            assert!(!store.key_dir(key).unwrap().exists());

            // Persist a valid tip while holding the lease.
            let lease = store.acquire(key).await.expect("acquire lease");
            lease.save(source, key, tip.clone(), None).await;

            // peek_key succeeds even while the lease is held.
            let peeked = store.peek_key(key).await.expect("peek saved tip");
            assert_eq!(peeked.session, tip.session);
            assert_eq!(peeked.confirmed_step, tip.confirmed_step);

            // While the exclusive lease is held: isolated restore_key succeeds
            // read-only; real unsandboxed host-profile restore_key declines to
            // race the active owner.
            let while_locked = store.restore_key(key).await;
            if store.is_isolated() {
                let (_scratch, restored, held) = while_locked.expect("isolated read-only restore");
                assert_eq!(restored.session, tip.session);
                assert!(held.is_none());
            } else {
                assert!(while_locked.is_none());
            }

            // After eviction (lease dropped), restore_key succeeds in all modes.
            // Isolated mode returns no lease; host-profile mode retains the
            // exclusive lease until dropped so concurrent engines cannot race.
            drop(lease);
            let (_scratch, restored, held) = store.restore_key(key).await.expect("evicted restore");
            assert_eq!(restored.session, tip.session);
            if store.is_isolated() {
                assert!(held.is_none());
                let reacquired = store
                    .acquire(key)
                    .await
                    .expect("isolated restore_key must not retain the lease lock");
                let (_scratch2, reloaded) = reacquired.load().await.expect("durable tip intact");
                assert_eq!(reloaded.session, tip.session);
            } else {
                let held = held.expect("host-profile restore_key must retain exclusive lease");
                assert!(
                    store.acquire(key).await.is_none(),
                    "concurrent acquire must be blocked while host-profile restore lease is held"
                );
                drop(held);
                let reacquired = store
                    .acquire(key)
                    .await
                    .expect("lease must be acquirable once host-profile restore drops");
                let (_scratch2, reloaded) = reacquired.load().await.expect("durable tip intact");
                assert_eq!(reloaded.session, tip.session);
            }
        }
        Ok(())
    }

    #[tokio::test]
    async fn unsandboxed_checkpoint_restore_uses_deterministic_cwd() -> Result<()> {
        let state_dir = tempfile::tempdir()?;
        let (_root, source, tip) = fixture_source(3, 15, 3)?;
        let store = Store::new(
            Options {
                state_dir: Some(state_dir.path().to_owned()),
                state_ttl_secs: 3600,
                state_max_bytes: 64 * 1024 * 1024,
            },
            false,
            true,
            None,
        )?
        .expect("store enabled");
        let key = [0x99u8; 32];
        let filtered_key = [0x77u8; 32];
        let filtered_lease = store.acquire(filtered_key).await.expect("filtered lease");
        let filtered_tag = filtered_lease.cwd_tag();
        let expected_path = {
            let initial = Scratch::stable(filtered_tag)?;
            assert_eq!(initial.stable_tag(), Some(filtered_tag));
            initial.path().to_owned()
        };
        drop(filtered_lease);

        // Simulate cold forced toolChoice expanding to full_key before save:
        // the persisted cwd_tag keeps restore on the original session/new cwd.
        let lease = store.acquire(key).await.expect("expanded full lease");
        assert_ne!(lease.cwd_tag(), filtered_tag);
        lease.save(source, key, tip, Some(filtered_tag)).await;
        drop(lease);

        let lease1 = store.acquire(key).await.expect("first restore lease");
        let (scratch1, _tip1) = lease1.load().await.expect("first restore");
        assert_eq!(scratch1.path(), expected_path);
        drop(scratch1);
        drop(lease1);

        let lease2 = store.acquire(key).await.expect("second restore lease");
        let (scratch2, _tip2) = lease2.load().await.expect("second restore");
        assert_eq!(scratch2.path(), expected_path);
        drop(scratch2);
        drop(lease2);
        Ok(())
    }

    #[test]
    fn clone_to_scratch_copies_db_and_transcript_and_rejects_errors() -> Result<()> {
        let (_root, source, tip) = fixture_source(2, 15, 3)?;
        let cloned = clone_to_scratch(&source, &tip)?;
        let cloned_source = Source {
            root: cloned.path().to_owned(),
            session: source.session,
            sandboxed: false,
        };
        let expected = source.read(|db| native_tip(db, tip.confirmed_step))?;
        let actual = cloned_source.read(|db| native_tip(db, tip.confirmed_step))?;
        assert_eq!(actual, expected);
        assert_eq!(
            fs::read_to_string(cloned.path().join(attempts::path(&tip.session)?))?,
            "{\"type\":\"PLANNER_RESPONSE\",\"step_index\":2}\n"
        );

        // Wrong confirmed_step is rejected.
        let mut wrong_step = tip.clone();
        wrong_step.confirmed_step = 99;
        assert!(clone_to_scratch(&source, &wrong_step).is_err());

        // Mismatched session ID is rejected.
        let mut wrong_session = tip.clone();
        wrong_session.session = Uuid::new_v4().to_string();
        assert!(clone_to_scratch(&source, &wrong_session).is_err());

        // Missing transcript_full.jsonl is rejected.
        fs::remove_file(source.root.join(attempts::path(&tip.session)?))?;
        assert!(clone_to_scratch(&source, &tip).is_err());

        // Non-completed planner step (status != 3) is rejected.
        let (_root2, incomplete_source, incomplete_tip) = fixture_source(2, 15, 2)?;
        assert!(clone_to_scratch(&incomplete_source, &incomplete_tip).is_err());
        Ok(())
    }

    #[test]
    fn stop_snapshot_allows_multiple_independent_clones() -> Result<()> {
        let (_root, source, tip) = fixture_source(4, 15, 3)?;
        let snap = Arc::new(StopSnapshot::capture([3u8; 32], &source, tip.clone())?);
        // Even after the original source directory is removed, the snapshot remains readable.
        drop(_root);
        let clone_a = clone_to_scratch(&snap.source(), &snap.tip)?;
        let clone_b = clone_to_scratch(&snap.source(), &snap.tip)?;
        assert_ne!(clone_a.path(), clone_b.path());
        for cloned in [&clone_a, &clone_b] {
            let s = Source {
                root: cloned.path().to_owned(),
                session: source.session,
                sandboxed: false,
            };
            assert!(s.read(|db| native_tip(db, tip.confirmed_step)).is_ok());
        }
        Ok(())
    }
}
