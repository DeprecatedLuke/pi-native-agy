use crate::{conversation::Source, usage::Tokens};
use anyhow::{Context, Result, ensure};
use prost::Message;
use serde_json::{Value, json};
use std::{
    collections::{HashMap, HashSet},
    fs::OpenOptions,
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

fn read_since(source: &Source, next: u32) -> Result<Vec<Wave>> {
    source.read(|db| {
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

fn export(
    dir: &Path,
    source: &Source,
    waves: &[Wave],
    rejected: bool,
    boundary: &str,
) -> Result<()> {
    let file = dir.join(format!("{}.jsonl", source.session));
    let mut out = OpenOptions::new()
        .create(true)
        .append(true)
        .mode(0o600)
        .custom_flags((rustix::fs::OFlags::NOFOLLOW | rustix::fs::OFlags::NONBLOCK).bits() as i32)
        .open(file)?;
    ensure!(
        out.metadata()?.is_file(),
        "Expected regular diagnostic file"
    );
    for w in waves {
        let mut usage = serde_json::to_value(w.tokens)?;
        usage["totalTokens"] = json!(w.tokens.total());
        let mut line = serde_json::to_vec(&json!({
            "cascade_id": source.session.to_string(), "request_id": w.request, "sessionID": w.session,
            "generation": w.index, "usage": usage, "discardedAttempt": rejected, "boundary": boundary
        }))?;
        line.push(b'\n');
        out.write_all(&line)?;
    }
    Ok(())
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
}

impl Meter {
    pub fn new(diagnostics: Option<PathBuf>) -> Self {
        Self {
            diagnostics,
            ..Self::default()
        }
    }
    pub async fn begin(&mut self, source: Option<Source>, fresh: bool) {
        self.source = source.clone();
        self.seen.clear();
        self.rejected = false;
        self.charged = Tokens::default();
        self.next = if fresh && !self.started {
            Some(0)
        } else {
            tokio::task::spawn_blocking(move || {
                source?
                    .read(|db| {
                        Ok(db.query_row(
                            "SELECT coalesce(max(idx)+1,0) FROM gen_metadata",
                            [],
                            |r| r.get(0),
                        )?)
                    })
                    .ok()
            })
            .await
            .ok()
            .flatten()
        };
        self.started = true;
    }

    pub async fn collect(&mut self, boundary: &'static str) -> Tokens {
        let (Some(source), Some(next)) = (self.source.clone(), self.next) else {
            return Tokens::default();
        };
        let waves = tokio::task::spawn_blocking(move || {
            // The last transaction can land just after the tool announcement.
            let mut result = read_since(&source, next);
            if result.as_ref().is_ok_and(Vec::is_empty) {
                std::thread::sleep(Duration::from_millis(5));
                result = read_since(&source, next);
            }
            result
        })
        .await;
        let Ok(Ok(mut waves)) = waves else {
            return Tokens::default();
        };
        if let Some(last) = waves.last() {
            self.next = last.index.checked_add(1);
        }
        waves.retain(|w| self.seen.insert(w.request.clone()));
        let mut tokens = Tokens::default();
        for wave in &waves {
            tokens.charge(wave.tokens);
        }
        if let (Some(dir), Some(source)) = (&self.diagnostics, &self.source)
            && !waves.is_empty()
        {
            let _ = export(dir, source, &waves, self.rejected, boundary);
        }
        self.rejected = false;
        self.charged.charge(tokens);
        tokens
    }

    pub fn remaining(&mut self, usage: &Value) -> Tokens {
        std::mem::take(&mut self.charged).remaining(usage)
    }

    pub async fn finish(&mut self) {
        if self.diagnostics.is_some() {
            self.collect("end").await;
        }
        self.source = None;
    }

    pub fn abort(&self) {
        if let (Some(dir), Some(source), Some(next)) = (&self.diagnostics, &self.source, self.next)
            && let Ok(mut waves) = read_since(source, next)
        {
            waves.retain(|w| !self.seen.contains(&w.request));
            if !waves.is_empty() {
                let _ = export(dir, source, &waves, self.rejected, "aborted");
            }
        }
    }
}
