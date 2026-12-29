//! Pin the last completed planner or held permission, before the next prompt.
//! Keep the read view independent of the worker: an aborted request drops
//! the child immediately, and a side request never takes its MCP permission.
use crate::{
    acp::{Pool, Scratch, Worker},
    checkpoint::Tip,
    conversation::Source,
    prompt::Fingerprint,
    tools::Tool,
};
use anyhow::{Context, Result, ensure};
use rusqlite::Connection;
use std::{
    collections::VecDeque,
    fs,
    sync::{Arc, Mutex},
    time::Duration,
};
use tokio::time::Instant;

const BUDGET: u64 = 512 * 1024 * 1024;

pub struct Point {
    key: Fingerprint,
    pub tip: Tip,
    pub parked: bool,
    db: Mutex<Connection>,
    bytes: u64,
    until: Instant,
}

fn boundary(db: &Connection) -> Result<(u64, u32, u32)> {
    Ok(db.query_row(
        "SELECT idx, step_type, status FROM steps ORDER BY idx DESC LIMIT 1",
        [],
        |r| Ok((u64::from(r.get::<_, u32>(0)?), r.get(1)?, r.get(2)?)),
    )?)
}

impl Point {
    fn pin(
        key: Fingerprint,
        source: Source,
        mut tip: Tip,
        parked: bool,
        until: Instant,
    ) -> Result<Self> {
        let db = source.open()?;
        // Never retain a reader that would block the CLI's next commit.
        let mode: String = db.query_row("PRAGMA journal_mode", [], |r| r.get(0))?;
        ensure!(mode == "wal" || source.sandboxed, "Not a WAL conversation");
        let bytes: i64 = db.query_row(
            "SELECT page_count * page_size FROM pragma_page_count, pragma_page_size",
            [],
            |r| r.get(0),
        )?;
        let bytes = u64::try_from(bytes)?;
        ensure!(bytes <= BUDGET, "Conversation too large to fork");
        let (step, kind, status) = boundary(&db)?;
        if parked {
            // A tool-only planner need not have streamed any text. The held
            // permission, not the preceding text's step, is the fork boundary.
            ensure!(
                kind == 132 && status == 9 && step > tip.confirmed_step,
                "Not a held tool"
            );
            tip.confirmed_step = step;
        } else {
            ensure!(
                kind == 15 && status == 3 && step == tip.confirmed_step,
                "Not the completed planner"
            );
        }
        Ok(Self {
            key,
            tip,
            parked,
            db: Mutex::new(db),
            bytes,
            until,
        })
    }

    async fn materialize(self: Arc<Self>) -> Result<Scratch> {
        tokio::task::spawn_blocking(move || {
            let dir = Scratch::new()?;
            let source = Source {
                root: dir.path().to_owned(),
                session: self.tip.session.parse()?,
                sandboxed: false,
            };
            let path = source.root.join(source.db_path());
            fs::create_dir_all(path.parent().unwrap())?;
            self.db
                .lock()
                .ok()
                .context("Unavailable fork point")?
                .backup(rusqlite::MAIN_DB, &path, None)?;
            Ok(dir)
        })
        .await?
    }

    pub async fn fork(
        self: &Arc<Self>,
        pool: &Pool,
        menu: &[Tool],
        instructions: &str,
        model: &str,
        effort: &str,
        explicit_effort: bool,
    ) -> Result<Worker> {
        let dir = self.clone().materialize().await?;
        let mut worker = Worker::spawn(
            pool,
            Some(menu),
            instructions.to_owned(),
            dir,
            Some(self.tip.session.clone()),
        )?;
        tokio::time::timeout(
            Duration::from_secs(60),
            worker.configure(model, effort, explicit_effort),
        )
        .await??;
        // A session ID alone is not proof that history was cloned. agy
        // cancels the fork's copy of any outstanding permission (status 6).
        // Check before sending a suffix, while cold fallback is still safe.
        let child = Source::of(&worker).context("Missing forked conversation")?;
        let (step, kind, status) =
            tokio::task::spawn_blocking(move || child.read(boundary)).await??;
        let expected = if self.parked { (132, 6) } else { (15, 3) };
        ensure!(
            step == self.tip.confirmed_step && (kind, status) == expected,
            "Incomplete ACP fork"
        );
        Ok(worker)
    }
}

#[derive(Default)]
pub struct Cache(Mutex<VecDeque<Arc<Point>>>);

impl Cache {
    pub fn prune(&self) {
        let now = Instant::now();
        self.0.lock().unwrap().retain(|p| p.until > now);
    }

    pub fn has_live(&self) -> bool {
        let now = Instant::now();
        let mut points = self.0.lock().unwrap();
        points.retain(|p| p.until > now);
        !points.is_empty()
    }

    pub fn get(&self, key: Fingerprint) -> Option<Arc<Point>> {
        let now = Instant::now();
        self.0
            .lock()
            .unwrap()
            .iter()
            .rev()
            .find(|p| p.key == key && p.until > now)
            .cloned()
    }

    pub async fn remember(
        &self,
        key: Fingerprint,
        source: Source,
        tip: Tip,
        parked: bool,
        ttl: Duration,
    ) {
        let until = Instant::now() + ttl;
        let point = if ttl.is_zero() {
            None
        } else {
            tokio::task::spawn_blocking(move || Point::pin(key, source, tip, parked, until))
                .await
                .ok()
                .and_then(Result::ok)
        };
        let mut points = self.0.lock().unwrap();
        let now = Instant::now();
        points.retain(|p| p.key != key && p.until > now);
        if let Some(point) = point {
            let mut bytes = point.bytes + points.iter().map(|p| p.bytes).sum::<u64>();
            while points.len() >= crate::acp::IDLE_LIMIT || bytes > BUDGET {
                bytes -= points.pop_front().unwrap().bytes;
            }
            points.push_back(Arc::new(point));
        }
    }
}
