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

#[derive(Serialize, Deserialize)]
struct Manifest {
    owner: String,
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
        let saved = self.dir.join("tip");
        let record = saved.join("manifest.json");
        ensure!(
            !self.store.expired(&record) && record.symlink_metadata()?.is_file(),
            "Expired state"
        );
        let manifest: Manifest =
            serde_json::from_reader(File::open(record)?.take(16 * 1024 * 1024))?;
        ensure!(manifest.owner == self.owner(), "Wrong checkpoint owner");
        let session = Uuid::parse_str(&manifest.tip.session)?;
        ensure!(
            session.to_string() == manifest.tip.session && !manifest.tip.prefix.is_empty(),
            "Invalid checkpoint"
        );
        let dir = Scratch::new()?;
        let private = self.store.sandboxed || self.store.fixture;
        let root = if private {
            dir.path().to_owned()
        } else {
            self.store.profile.clone().context("Missing agy home")?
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
                let dest = dir.path().join(target);
                fs::create_dir_all(dest.parent().unwrap())?;
                fs::copy(path, dest)?;
            }
        }
        ensure!(
            source.read(|db| native_tip(db, manifest.tip.confirmed_step))? == manifest.native,
            "Checkpoint no longer matches the CLI tip"
        );
        Ok((dir, manifest.tip))
    }

    pub async fn save(self: &Arc<Self>, source: Source, tip: Tip) {
        let lease = self.clone();
        let result = tokio::task::spawn_blocking(move || lease.snapshot(source, tip)).await;
        if let Ok(Err(err)) = result {
            eprintln!("pi-native-agy: could not save conversation: {err}");
        }
    }

    fn snapshot(&self, source: Source, tip: Tip) -> Result<()> {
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
            tip,
            native,
            files,
        };
        fs::write(
            tmp.path().join("manifest.json"),
            serde_json::to_vec(&manifest)?,
        )?;
        let dest = self.dir.join("tip");
        if dest.exists() {
            fs::remove_dir_all(&dest)?;
        }
        fs::rename(tmp.path(), &dest)?;
        self.store.prune(Some(&self.dir))
    }
}
