use crate::{
    conversation::{RETRY_DELAYS_MS, Source, is_transient_error},
    usage::Tokens,
};
use anyhow::{Context, Result, ensure};
use prost::Message;
use serde_json::{Value, json};
use std::{
    collections::{HashMap, HashSet},
    fs::{File, OpenOptions},
    io::Write,
    os::unix::fs::OpenOptionsExt,
    path::{Path, PathBuf},
    time::Duration,
};

// Only the common 1.5.25/1.6.2 fields. agy rewrites earlier blobs in
// place, but their index and the request labels survive that compaction.
#[derive(Message)]
struct Record {
    #[prost(message, optional, tag = "1")]
    generation: Option<Generation>,
}

#[derive(Message)]
struct Generation {
    #[prost(message, optional, tag = "4")]
    counters: Option<Counters>,
    #[prost(map = "string, string", tag = "20")]
    labels: HashMap<String, String>,
}

#[derive(Message)]
struct Counters {
    #[prost(uint64, tag = "2")]
    input: u64,
    #[prost(uint64, tag = "3")]
    output: u64,
    #[prost(uint64, tag = "4")]
    written: u64,
    #[prost(uint64, tag = "5")]
    cached: u64,
    #[prost(map = "string, string", tag = "8")]
    metadata: HashMap<String, String>,
    #[prost(uint64, tag = "9")]
    thoughts: u64,
}

struct Wave {
    index: u32,
    request: String,
    session: Option<String>,
    tokens: Tokens,
}

fn read_since_once(source: &Source, next: u32) -> Result<Vec<Wave>> {
    source.read_once(|db| {
        let mut stmt =
            db.prepare("SELECT idx, data FROM gen_metadata WHERE idx >= ? ORDER BY idx LIMIT 256")?;
        let mut rows = stmt.query([next])?;
        let mut waves = Vec::new();
        while let Some(row) = rows.next()? {
            let index = row.get(0)?;
            let blob = row.get_ref(1)?.as_blob()?;
            let mut item = Record::decode(blob)?
                .generation
                .context("Missing generation")?;
            let c = item.counters.context("Missing token counters")?;
            let request = item
                .labels
                .remove("request_id")
                .context("Missing request ID")?;
            ensure!(
                item.labels.get("cascade_id") == Some(&source.session.to_string())
                    && !request.is_empty()
                    && request.len() <= 128
                    && request
                        .bytes()
                        .all(|b| b.is_ascii_alphanumeric() || b"-_.".contains(&b)),
                "Invalid generation identity"
            );
            let tokens = Tokens {
                input: c.input,
                output: c.output,
                cache_read: c.cached,
                cache_write: c.written,
                reasoning_tokens: c.thoughts,
            };
            ensure!(
                tokens.reasoning_tokens <= tokens.output && tokens.total() <= 100_000_000,
                "Unknown agy usage schema"
            );
            let session = c
                .metadata
                .get("sessionID")
                .filter(|s| s.parse::<i64>().is_ok())
                .cloned();
            waves.push(Wave {
                index,
                request,
                session,
                tokens,
            });
        }
        Ok(waves)
    })
}

fn read_since_with_retry(
    source: &Source,
    next: u32,
    retry_empty: bool,
) -> std::result::Result<(Vec<Wave>, u32), (anyhow::Error, u32)> {
    for attempt in 0..=RETRY_DELAYS_MS.len() {
        if attempt > 0 {
            std::thread::sleep(Duration::from_millis(RETRY_DELAYS_MS[attempt - 1]));
        }
        let attempts = attempt as u32 + 1;
        match read_since_once(source, next) {
            Ok(waves) => {
                if !waves.is_empty() || !retry_empty || attempt == RETRY_DELAYS_MS.len() {
                    return Ok((waves, attempts));
                }
            }
            Err(err) => {
                if attempt == RETRY_DELAYS_MS.len() || !is_transient_error(&err) {
                    return Err((err, attempts));
                }
            }
        }
    }
    unreachable!()
}

fn read_next_with_retry(source: &Source) -> std::result::Result<u32, (anyhow::Error, u32)> {
    for attempt in 0..=RETRY_DELAYS_MS.len() {
        if attempt > 0 {
            std::thread::sleep(Duration::from_millis(RETRY_DELAYS_MS[attempt - 1]));
        }
        let attempts = attempt as u32 + 1;
        match source.read_once(|db| {
            Ok(
                db.query_row("SELECT coalesce(max(idx)+1,0) FROM gen_metadata", [], |r| {
                    r.get::<_, u32>(0)
                })?,
            )
        }) {
            Ok(next) => return Ok(next),
            Err(err) => {
                if attempt == RETRY_DELAYS_MS.len() || !is_transient_error(&err) {
                    return Err((err, attempts));
                }
            }
        }
    }
    unreachable!()
}

fn open_diag(dir: &Path, source: &Source) -> Result<File> {
    let file = dir.join(format!("{}.jsonl", source.session));
    let out = OpenOptions::new()
        .create(true)
        .append(true)
        .mode(0o600)
        .custom_flags((rustix::fs::OFlags::NOFOLLOW | rustix::fs::OFlags::NONBLOCK).bits() as i32)
        .open(file)?;
    ensure!(
        out.metadata()?.is_file(),
        "Expected regular diagnostic file"
    );
    Ok(out)
}

fn write_diag(out: &mut File, record: &Value) -> Result<()> {
    let mut line = serde_json::to_vec(record)?;
    line.push(b'\n');
    out.write_all(&line)?;
    Ok(())
}

fn usage_json(tokens: Tokens) -> Result<Value> {
    let mut usage = serde_json::to_value(tokens)?;
    usage["totalTokens"] = json!(tokens.total());
    Ok(usage)
}

fn sanitize_error(err: &str) -> String {
    let cleaned: String = err
        .chars()
        .map(|c| if c == '\n' || c == '\r' { ' ' } else { c })
        .take(256)
        .collect();
    cleaned.trim().to_owned()
}

fn export_waves(
    dir: &Path,
    source: &Source,
    waves: &[Wave],
    rejected: bool,
    seed: bool,
    boundary: &str,
) -> Result<()> {
    let mut out = open_diag(dir, source)?;
    for w in waves {
        write_diag(
            &mut out,
            &json!({
                "cascade_id": source.session.to_string(),
                "request_id": w.request,
                "sessionID": w.session,
                "generation": w.index,
                "usage": usage_json(w.tokens)?,
                "discardedAttempt": rejected,
                "boundary": boundary,
                "seed": seed,
                "sibling": false,
            }),
        )?;
    }
    Ok(())
}

fn export_sibling(
    dir: &Path,
    source: &Source,
    parent_generation: u32,
    rejected: bool,
    seed: bool,
    boundary: &str,
) -> Result<()> {
    let mut out = open_diag(dir, source)?;
    write_diag(
        &mut out,
        &json!({
            "cascade_id": source.session.to_string(),
            "generation": parent_generation,
            "sibling_of_generation": parent_generation,
            "usage": usage_json(Tokens::default())?,
            "discardedAttempt": rejected,
            "boundary": boundary,
            "seed": seed,
            "sibling": true,
        }),
    )
}

fn export_error(
    dir: &Path,
    source: &Source,
    boundary: &str,
    rejected: bool,
    seed: bool,
    attempts: u32,
    error: &str,
) -> Result<()> {
    let mut out = open_diag(dir, source)?;
    write_diag(
        &mut out,
        &json!({
            "cascade_id": source.session.to_string(),
            "usage": usage_json(Tokens::default())?,
            "discardedAttempt": rejected,
            "boundary": boundary,
            "seed": seed,
            "sibling": false,
            "attempts": attempts,
            "error": sanitize_error(error),
        }),
    )
}

#[derive(Default)]
pub struct Meter {
    source: Option<Source>,
    next: Option<u32>,
    started: bool,
    seen: HashSet<String>,
    charged: Tokens,
    diagnostics: Option<PathBuf>,
    pub rejected: bool,
    pub seed: bool,
    last_generation: Option<u32>,
}

impl Meter {
    pub fn new(diagnostics: Option<PathBuf>) -> Self {
        Self {
            diagnostics,
            ..Self::default()
        }
    }

    async fn query_next(&self, source: Option<Source>, boundary: &'static str) -> Option<u32> {
        let src = source?;
        let src_for_read = src.clone();
        match tokio::task::spawn_blocking(move || read_next_with_retry(&src_for_read)).await {
            Ok(Ok(next)) => Some(next),
            Ok(Err((err, attempts))) => {
                if let Some(dir) = &self.diagnostics {
                    let _ = export_error(
                        dir,
                        &src,
                        boundary,
                        false,
                        false,
                        attempts,
                        &format!("{err:#}"),
                    );
                }
                None
            }
            Err(err) => {
                if let Some(dir) = &self.diagnostics {
                    let _ = export_error(dir, &src, boundary, false, false, 1, &err.to_string());
                }
                None
            }
        }
    }

    pub async fn begin(&mut self, source: Option<Source>, fresh: bool) {
        self.source = source.clone();
        self.seen.clear();
        self.rejected = false;
        self.seed = false;
        self.charged = Tokens::default();
        self.last_generation = None;
        self.next = if fresh && !self.started {
            Some(0)
        } else {
            self.query_next(source, "begin").await
        };
        self.started = true;
    }

    /// Capture the pre-steer generation cursor before sending a steered prompt,
    /// while the parked prompt is idle on MCP and no steered generation is in flight.
    /// Flushes any uncollected diagnostic waves for the outgoing prompt first and
    /// enforces a monotonic floor so a stale DB snapshot cannot regress `next`.
    pub async fn prepare_steer(&mut self, source: Option<Source>) -> Option<u32> {
        if self.diagnostics.is_some() {
            self.collect_inner("steered", false).await;
        }
        let prior = self.next;
        let queried = self.query_next(source, "steered").await;
        match (prior, queried) {
            (Some(a), Some(b)) => Some(a.max(b)),
            (a, b) => a.or(b),
        }
    }

    pub fn begin_steered(&mut self, source: Option<Source>, cursor: Option<u32>) {
        let prior = self.next;
        self.source = source;
        self.seen.clear();
        self.rejected = false;
        self.seed = false;
        self.charged = Tokens::default();
        self.last_generation = None;
        self.next = match (prior, cursor) {
            (Some(a), Some(b)) => Some(a.max(b)),
            (a, b) => a.or(b),
        };
        self.started = true;
    }

    pub async fn collect(&mut self, boundary: &'static str) -> Tokens {
        self.collect_inner(boundary, true).await
    }

    async fn collect_inner(&mut self, boundary: &'static str, charge: bool) -> Tokens {
        let (Some(source), Some(next)) = (self.source.clone(), self.next) else {
            return Tokens::default();
        };
        let retry_empty = matches!(boundary, "toolUse" | "end" | "seed");
        let source_for_read = source.clone();
        let waves = tokio::task::spawn_blocking(move || {
            // The last transaction can land just after the tool announcement or
            // race with concurrent SQLite WAL writes.
            read_since_with_retry(&source_for_read, next, retry_empty)
        })
        .await;
        let (mut waves, attempts) = match waves {
            Ok(Ok(found)) => found,
            Ok(Err((err, attempts))) => {
                if let Some(dir) = &self.diagnostics {
                    let _ = export_error(
                        dir,
                        &source,
                        boundary,
                        self.rejected,
                        self.seed,
                        attempts,
                        &format!("{err:#}"),
                    );
                }
                return Tokens::default();
            }
            Err(err) => {
                if let Some(dir) = &self.diagnostics {
                    let _ = export_error(
                        dir,
                        &source,
                        boundary,
                        self.rejected,
                        self.seed,
                        1,
                        &err.to_string(),
                    );
                }
                return Tokens::default();
            }
        };
        if let Some(last) = waves.last() {
            self.next = last.index.checked_add(1);
        }
        waves.retain(|w| self.seen.insert(w.request.clone()));
        let mut tokens = Tokens::default();
        for wave in &waves {
            tokens.charge(wave.tokens);
        }
        if !waves.is_empty() {
            self.last_generation = waves.last().map(|w| w.index);
            if let Some(dir) = &self.diagnostics {
                let _ = export_waves(dir, &source, &waves, self.rejected, self.seed, boundary);
            }
        } else if boundary == "toolUse"
            && let Some(dir) = &self.diagnostics
        {
            if let Some(parent) = self.last_generation {
                let _ = export_sibling(dir, &source, parent, self.rejected, self.seed, boundary);
            } else {
                let _ = export_error(
                    dir,
                    &source,
                    boundary,
                    self.rejected,
                    self.seed,
                    attempts,
                    "no new generation metadata",
                );
            }
        }
        self.rejected = false;
        if charge {
            self.charged.charge(tokens);
        }
        tokens
    }

    pub fn remaining(&mut self, usage: &Value) -> Tokens {
        std::mem::take(&mut self.charged).remaining(usage)
    }

    pub async fn finish(&mut self) {
        let boundary = if self.seed { "seed" } else { "end" };
        self.finish_boundary(boundary).await;
    }

    pub async fn finish_boundary(&mut self, boundary: &'static str) {
        if self.diagnostics.is_some() && boundary != "steered" {
            self.collect_inner(boundary, false).await;
        }
        self.source = None;
    }

    pub fn abort(&self) {
        if let (Some(dir), Some(source), Some(next)) = (&self.diagnostics, &self.source, self.next)
        {
            match read_since_once(source, next) {
                Ok(mut waves) => {
                    waves.retain(|w| !self.seen.contains(&w.request));
                    if !waves.is_empty() {
                        let _ =
                            export_waves(dir, source, &waves, self.rejected, self.seed, "aborted");
                    }
                }
                Err(err) => {
                    let _ = export_error(
                        dir,
                        source,
                        "aborted",
                        self.rejected,
                        self.seed,
                        1,
                        &format!("{err:#}"),
                    );
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rusqlite::Connection;
    use std::fs;
    use uuid::Uuid;

    fn setup_db(root: &Path, session: Uuid) -> Result<PathBuf> {
        let rel = Path::new("antigravity-cli/conversations").join(format!("{session}.db"));
        let path = root.join(rel);
        fs::create_dir_all(path.parent().unwrap())?;
        let db = Connection::open(&path)?;
        db.execute_batch(
            "PRAGMA journal_mode=WAL;
             CREATE TABLE trajectory_meta (cascade_id TEXT NOT NULL);
             CREATE TABLE gen_metadata (idx INTEGER PRIMARY KEY, data BLOB NOT NULL);",
        )?;
        db.execute(
            "INSERT INTO trajectory_meta (cascade_id) VALUES (?1)",
            [session.to_string()],
        )?;
        Ok(path)
    }

    fn insert_generation(
        path: &Path,
        session: Uuid,
        idx: u32,
        request_id: &str,
        input: u64,
        cached: u64,
        output: u64,
    ) -> Result<()> {
        let db = Connection::open(path)?;
        let mut labels = HashMap::new();
        labels.insert("cascade_id".to_owned(), session.to_string());
        labels.insert("request_id".to_owned(), request_id.to_owned());
        let mut metadata = HashMap::new();
        metadata.insert("sessionID".to_owned(), "42".to_owned());
        let rec = Record {
            generation: Some(Generation {
                counters: Some(Counters {
                    input,
                    output,
                    written: 0,
                    cached,
                    metadata,
                    thoughts: 0,
                }),
                labels,
            }),
        };
        let mut blob = Vec::new();
        rec.encode(&mut blob)?;
        db.execute(
            "INSERT INTO gen_metadata (idx, data) VALUES (?1, ?2)",
            rusqlite::params![idx, blob],
        )?;
        Ok(())
    }

    fn read_diag_rows(dir: &Path, session: Uuid) -> Result<Vec<Value>> {
        let raw = fs::read_to_string(dir.join(format!("{session}.jsonl")))?;
        raw.lines()
            .map(|line| Ok(serde_json::from_str::<Value>(line)?))
            .collect()
    }

    #[tokio::test]
    async fn collect_retries_delayed_gen_metadata_and_marks_sibling_turns() -> Result<()> {
        let root = tempfile::tempdir()?;
        let diag = tempfile::tempdir()?;
        let session = Uuid::new_v4();
        let db_path = setup_db(root.path(), session)?;
        let source = Source {
            root: root.path().to_path_buf(),
            session,
            sandboxed: cfg!(target_os = "linux"),
        };
        let mut meter = Meter::new(Some(diag.path().to_path_buf()));
        meter.begin(Some(source), true).await;

        // Delay the WAL commit past the old single 5 ms retry window (~20 ms).
        let writer_path = db_path.clone();
        let writer = std::thread::spawn(move || {
            std::thread::sleep(Duration::from_millis(20));
            insert_generation(&writer_path, session, 0, "req-0", 20, 80, 10).unwrap();
        });
        let first = meter.collect("toolUse").await;
        writer.join().unwrap();
        assert_eq!(
            [first.input, first.cache_read, first.output, first.total()],
            [20, 80, 10, 110]
        );

        // Sibling turn 2 of the same generation sees no new gen_metadata row.
        let sibling = meter.collect("toolUse").await;
        assert_eq!(sibling.total(), 0);

        let rows = read_diag_rows(diag.path(), session)?;
        assert_eq!(rows.len(), 2);
        assert_eq!(rows[0]["request_id"], "req-0");
        assert_eq!(rows[0]["sibling"], false);
        assert_eq!(rows[0]["seed"], false);
        assert_eq!(rows[1]["sibling"], true);
        assert_eq!(rows[1]["sibling_of_generation"], 0);
        assert_eq!(rows[1]["boundary"], "toolUse");
        assert_eq!(rows[1]["usage"]["totalTokens"], 0);
        Ok(())
    }

    #[tokio::test]
    async fn collect_logs_residual_read_error_to_diagnostics() -> Result<()> {
        let root = tempfile::tempdir()?;
        let diag = tempfile::tempdir()?;
        let session = Uuid::new_v4();
        // Intentionally do not create the SQLite DB so read_since fails.
        let source = Source {
            root: root.path().to_path_buf(),
            session,
            sandboxed: cfg!(target_os = "linux"),
        };
        let mut meter = Meter::new(Some(diag.path().to_path_buf()));
        meter.begin(Some(source), true).await;

        let tokens = meter.collect("toolUse").await;
        assert_eq!(tokens.total(), 0);

        let rows = read_diag_rows(diag.path(), session)?;
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0]["cascade_id"], session.to_string());
        assert_eq!(rows[0]["boundary"], "toolUse");
        assert!(
            rows[0]["error"].as_str().is_some_and(|e| !e.is_empty()),
            "expected diagnostic error message: {:?}",
            rows[0]
        );
        assert_eq!(rows[0]["usage"]["totalTokens"], 0);
        Ok(())
    }

    #[tokio::test]
    async fn begin_steered_isolates_generation_cursor_and_charged_deltas() -> Result<()> {
        let root = tempfile::tempdir()?;
        let diag = tempfile::tempdir()?;
        let session = Uuid::new_v4();
        let db_path = setup_db(root.path(), session)?;
        let source = Source {
            root: root.path().to_path_buf(),
            session,
            sandboxed: cfg!(target_os = "linux"),
        };
        let mut meter = Meter::new(Some(diag.path().to_path_buf()));
        meter.begin(Some(source.clone()), true).await;

        // Prompt 1 wrote gen 0 and was collected on a toolUse boundary.
        insert_generation(&db_path, session, 0, "req-p1", 20, 80, 10)?;
        let p1_tool = meter.collect("toolUse").await;
        assert_eq!(p1_tool.total(), 110);

        // Snapshot cursor before dispatching steered Prompt 2.
        let cursor = meter.prepare_steer(Some(source.clone())).await;
        assert_eq!(cursor, Some(1));

        // Steered Prompt 2 commits gen 1 *before* drain() + begin_steered() finish.
        insert_generation(&db_path, session, 1, "req-p2-tool", 200, 4800, 13)?;

        // Outgoing Prompt 1 settles in drain().
        let p1_remainder = meter.remaining(&json!({
            "inputTokens": 20,
            "cachedReadTokens": 80,
            "outputTokens": 10
        }));
        assert_eq!(p1_remainder.total(), 0);
        meter.finish_boundary("steered").await;

        // Reset meter for steered Prompt 2 using the pre-dispatch cursor.
        meter.begin_steered(Some(source.clone()), cursor);
        let p2_tool = meter.collect("toolUse").await;
        assert_eq!(
            [
                p2_tool.input,
                p2_tool.cache_read,
                p2_tool.output,
                p2_tool.total()
            ],
            [200, 4800, 13, 5013],
            "steered prompt must collect gen 1 committed before begin_steered without double-counting Prompt 1"
        );
        // Prompt 2 finishes with gen 1 + gen 2 total usage.
        let p2_end = meter.remaining(&json!({
            "inputTokens": 250,
            "cachedReadTokens": 9800,
            "outputTokens": 33
        }));
        assert_eq!(
            [
                p2_end.input,
                p2_end.cache_read,
                p2_end.output,
                p2_end.total()
            ],
            [50, 5000, 20, 5070],
            "steered prompt remainder must subtract only Prompt 2's charged tokens"
        );

        // Verify begin_steered clears last_generation (no stale sibling attribution)
        // and enforces a monotonic floor even if a stale cursor is supplied.
        meter.begin_steered(Some(source), Some(0));
        assert_eq!(meter.next, Some(2));
        let empty_tool = meter.collect("toolUse").await;
        assert_eq!(empty_tool.total(), 0);
        let rows = read_diag_rows(diag.path(), session)?;
        let last = rows.last().expect("expected missing-metadata error row");
        assert_eq!(last["sibling"], false);
        assert!(last.get("sibling_of_generation").is_none());
        assert_eq!(last["error"], "no new generation metadata");
        Ok(())
    }

    #[tokio::test]
    async fn prepare_steer_diagnostics_flush_does_not_drop_remaining_usage() -> Result<()> {
        let root = tempfile::tempdir()?;
        let diag = tempfile::tempdir()?;
        let session = Uuid::new_v4();
        let db_path = setup_db(root.path(), session)?;
        let source = Source {
            root: root.path().to_path_buf(),
            session,
            sandboxed: cfg!(target_os = "linux"),
        };
        let mut meter = Meter::new(Some(diag.path().to_path_buf()));
        meter.begin(Some(source.clone()), true).await;

        // Uncollected wave lands in gen_metadata before prepare_steer (e.g. multi-chunk
        // steering or a late flush after park's collect window).
        insert_generation(&db_path, session, 0, "req-uncollected", 40, 160, 15)?;
        let cursor = meter.prepare_steer(Some(source)).await;
        assert_eq!(cursor, Some(1));

        // Outgoing prompt settles in drain(); remaining() must still account for the
        // unbilled wave even though prepare_steer exported it to diagnostics.
        let remainder = meter.remaining(&json!({
            "inputTokens": 40,
            "cachedReadTokens": 160,
            "outputTokens": 15
        }));
        assert_eq!(
            [
                remainder.input,
                remainder.cache_read,
                remainder.output,
                remainder.total()
            ],
            [40, 160, 15, 215],
            "prepare_steer diagnostics flush must not deduct unbilled tokens from remaining()"
        );
        let rows = read_diag_rows(diag.path(), session)?;
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0]["boundary"], "steered");
        assert_eq!(rows[0]["request_id"], "req-uncollected");
        Ok(())
    }

    #[tokio::test]
    async fn collect_retries_sqlite_busy_and_recovers() -> Result<()> {
        let root = tempfile::tempdir()?;
        let diag = tempfile::tempdir()?;
        let session = Uuid::new_v4();
        let db_path = setup_db(root.path(), session)?;
        // Use rollback journal (DELETE) so BEGIN EXCLUSIVE genuinely blocks read-only
        // readers and triggers SQLITE_BUSY rather than WAL snapshot reads.
        {
            let db = Connection::open(&db_path)?;
            db.execute_batch("PRAGMA journal_mode=DELETE;")?;
        }
        let source = Source {
            root: root.path().to_path_buf(),
            session,
            sandboxed: false,
        };
        let mut meter = Meter::new(Some(diag.path().to_path_buf()));
        meter.begin(Some(source.clone()), true).await;

        let (locked_tx, locked_rx) = std::sync::mpsc::channel();
        let (probed_tx, probed_rx) = std::sync::mpsc::channel();
        let writer_path = db_path.clone();
        let writer = std::thread::spawn(move || {
            let db = Connection::open(&writer_path).unwrap();
            db.execute_batch("BEGIN EXCLUSIVE;").unwrap();
            locked_tx.send(()).unwrap();
            // Wait until the direct probe confirms SQLITE_BUSY, then hold the lock
            // past the first collect() attempt's 50 ms busy_timeout so retry recovers.
            probed_rx.recv().unwrap();
            std::thread::sleep(Duration::from_millis(65));
            let mut labels = HashMap::new();
            labels.insert("cascade_id".to_owned(), session.to_string());
            labels.insert("request_id".to_owned(), "req-busy".to_owned());
            let mut metadata = HashMap::new();
            metadata.insert("sessionID".to_owned(), "42".to_owned());
            let rec = Record {
                generation: Some(Generation {
                    counters: Some(Counters {
                        input: 30,
                        output: 12,
                        written: 0,
                        cached: 90,
                        metadata,
                        thoughts: 0,
                    }),
                    labels,
                }),
            };
            let mut blob = Vec::new();
            rec.encode(&mut blob).unwrap();
            db.execute(
                "INSERT INTO gen_metadata (idx, data) VALUES (?1, ?2)",
                rusqlite::params![0u32, blob],
            )
            .unwrap();
            db.execute_batch("COMMIT;").unwrap();
        });
        locked_rx.recv().unwrap();
        // Prove the lock actually surfaces a transient SQLITE_BUSY error to readers.
        let Err(busy_err) = read_since_once(&source, 0) else {
            panic!("exclusive rollback lock must cause SQLITE_BUSY");
        };
        assert!(
            is_transient_error(&busy_err),
            "expected transient SQLITE_BUSY error, got: {busy_err:#}"
        );
        probed_tx.send(()).unwrap();
        let collected = meter.collect("toolUse").await;
        writer.join().unwrap();

        assert_eq!(
            [
                collected.input,
                collected.cache_read,
                collected.output,
                collected.total()
            ],
            [30, 90, 12, 132]
        );
        let rows = read_diag_rows(diag.path(), session)?;
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0]["request_id"], "req-busy");
        assert!(rows[0].get("error").is_none());
        Ok(())
    }

    #[tokio::test]
    async fn finish_exports_seed_true_boundary_for_cold_replay_chunks() -> Result<()> {
        let root = tempfile::tempdir()?;
        let diag = tempfile::tempdir()?;
        let session = Uuid::new_v4();
        let db_path = setup_db(root.path(), session)?;
        let source = Source {
            root: root.path().to_path_buf(),
            session,
            sandboxed: cfg!(target_os = "linux"),
        };
        let mut meter = Meter::new(Some(diag.path().to_path_buf()));
        meter.begin(Some(source), true).await;
        meter.seed = true;
        insert_generation(&db_path, session, 0, "req-seed", 500, 1000, 5)?;
        meter.finish().await;

        let rows = read_diag_rows(diag.path(), session)?;
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0]["request_id"], "req-seed");
        assert_eq!(rows[0]["boundary"], "seed");
        assert_eq!(rows[0]["seed"], true);
        assert_eq!(rows[0]["sibling"], false);
        Ok(())
    }
}
