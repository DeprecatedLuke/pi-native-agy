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

#[derive(clap::Args)]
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
        let dir = clone_to_scratch(source, &tip)?;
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

pub fn clone_to_scratch(source: &Source, tip: &Tip) -> Result<Scratch> {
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

    pub async fn acquire(&self, key: Fingerprint) -> Option<Arc<Lease>> {
        let store = self.clone();
        tokio::task::spawn_blocking(move || {
            let identity = digest(&(key, store.sandboxed, store.fixture)).ok()?;
            let dir = store.root.join(
                identity
                    .iter()
                    .map(|b| format!("{b:02x}"))
                    .collect::<String>(),
            );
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
        let scratch = Scratch::new()?;
        let private = self.sandboxed || self.fixture;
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
            Ok::<_, anyhow::Error>((scratch, manifest.tip))
        })
        .await
        .ok()?
        .ok()
    }
}

impl Lease {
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

    pub async fn save(self: &Arc<Self>, source: Source, fork_key: Fingerprint, tip: Tip) {
        let lease = self.clone();
        let result =
            tokio::task::spawn_blocking(move || lease.snapshot(source, fork_key, tip)).await;
        if let Ok(Err(err)) = result {
            eprintln!("pi-native-agy: could not save conversation: {err}");
        }
    }

    fn snapshot(&self, source: Source, fork_key: Fingerprint, tip: Tip) -> Result<()> {
        let tmp = tempfile::Builder::new()
            .prefix("saving-")
            .tempdir_in(&self.dir)?;
        let db_path = tmp.path().join("conversation.db");
        let log_path = tmp.path().join("transcript.jsonl");
        let private = self.store.sandboxed || self.store.fixture;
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
        db.execute_batch(
            "CREATE TABLE trajectory_meta (cascade_id TEXT);
             CREATE TABLE steps (idx INTEGER, step_type INTEGER, status INTEGER, step_payload BLOB);
             CREATE TABLE gen_metadata (idx INTEGER, data BLOB);",
        )?;
        db.execute(
            "INSERT INTO trajectory_meta (cascade_id) VALUES (?1)",
            [session.to_string()],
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
