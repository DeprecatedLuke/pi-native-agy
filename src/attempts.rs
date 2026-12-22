use crate::{acp::Worker, sandbox};
use anyhow::{Context, Result, bail, ensure};
use serde_json::Value;
use std::{
    io::{Read, Seek, SeekFrom},
    ops::Range,
    path::{Path, PathBuf},
    time::Duration,
};
use uuid::Uuid;

pub fn path(session: &str) -> Result<PathBuf> {
    Ok(Path::new("antigravity-cli/brain")
        .join(Uuid::parse_str(session)?.to_string())
        .join(".system_generated/logs/transcript_full.jsonl"))
}

// ACP 1.5 has no message IDs. Both versions can send multiple attempts with
// no reset, and a usage update can precede or follow the bytes it accounts for.
// Match from the end: the last planner response must have actually committed.
#[derive(Default)]
struct Track {
    raw: String,
    keep: Vec<Range<usize>>,
    cursor: usize,
}

impl Track {
    fn consume(&mut self, recorded: &Value, accepted: bool, separator: &str) -> Option<()> {
        let Some(text) = recorded.as_str().filter(|s| !s.is_empty()) else {
            return Some(());
        };
        let end = self.raw.len();
        let prefix = self.raw.strip_suffix(text)?;
        if accepted {
            self.keep.push(prefix.len()..end);
        }
        // Only the message track gets a synthetic separator, including across
        // a parked call. Trailing newlines on the thought track are real.
        let remaining = prefix.strip_suffix(separator).unwrap_or(prefix).len();
        self.raw.truncate(remaining);
        Some(())
    }

    fn filter(&mut self, value: &mut Value) -> bool {
        let text = value.as_str().unwrap();
        let start = self.cursor;
        self.cursor += text.len();
        let mut kept = String::new();
        while let Some(span) = self.keep.last() {
            if span.start >= self.cursor {
                break;
            }
            kept.push_str(
                &text[span.start.saturating_sub(start)..span.end.min(self.cursor) - start],
            );
            if span.end > self.cursor {
                break;
            }
            self.keep.pop();
        }
        *value = Value::String(kept);
        value != ""
    }
}

#[derive(Default)]
struct Evidence {
    text: Track,
    thoughts: Track,
    rejected: bool,
    latest: Option<u64>,
}

impl Evidence {
    fn match_steps(
        blocks: &[Value],
        tail: &[u8],
        after: Option<u64>,
        hidden: bool,
    ) -> Option<Self> {
        let mut evidence = Self::default();
        for block in blocks {
            if let Some(text) = block["text"].as_str() {
                evidence.text.raw.push_str(text);
            }
            if let Some(text) = block["thinking"].as_str() {
                evidence.thoughts.raw.push_str(text);
            }
        }
        for line in tail.rsplit(|b| *b == b'\n').filter(|s| !s.is_empty()) {
            let entry: Value = serde_json::from_slice(line).ok()?;
            if entry["type"] == "USER_INPUT" {
                break;
            }
            if entry["type"] != "PLANNER_RESPONSE" {
                continue;
            }
            let step = entry["step_index"].as_u64()?;
            if after.is_some_and(|previous| step <= previous) {
                break;
            }
            let accepted = match entry["status"].as_str()? {
                "DONE" => true,
                "ERROR" if evidence.latest.is_some() => false,
                _ => return None,
            };
            evidence.latest.get_or_insert(step);
            evidence.rejected |= !accepted;
            evidence.text.consume(&entry["content"], accepted, "\n\n")?;
            if !hidden {
                evidence
                    .thoughts
                    .consume(&entry["thinking"], accepted, "")?;
            }
            if evidence.text.raw.is_empty() && evidence.thoughts.raw.is_empty() {
                return Some(evidence);
            }
        }
        None
    }

    fn apply(mut self, blocks: &mut Vec<Value>) -> Result<u64> {
        // Never synthesize client-visible bytes from a log. Keep only slices
        // of the original stream, in order, including alternating thoughts.
        if self.rejected {
            ensure!(
                blocks.iter().all(|b| b["type"] != "image"),
                "Cannot identify the accepted agy image after a retry"
            );
        }
        blocks.retain_mut(|block| match block["type"].as_str() {
            Some("text") => self.text.filter(&mut block["text"]),
            Some("thinking") => self.thoughts.filter(&mut block["thinking"]),
            _ => true,
        });
        self.latest.context("Missing committed agy step")
    }
}

pub async fn confirm(
    worker: &Worker,
    after: Option<u64>,
    hidden: bool,
    mut blocks: Vec<Value>,
) -> Result<(u64, Vec<Value>, bool)> {
    let root = worker.profile.clone().context("Missing agy profile")?;
    let file = path(&worker.session)?;
    let sandboxed = worker.sandboxed;
    // Read only the tail needed for this delivery, not the whole conversation.
    // Allow JSON escaping, large tool arguments and the recovery diagnostics.
    let bytes: usize = blocks
        .iter()
        .map(|b| {
            b["text"]
                .as_str()
                .or_else(|| b["thinking"].as_str())
                .map_or(0, str::len)
        })
        .sum();
    const MAX_WINDOW: u64 = 32 * 1024 * 1024;
    let mut window = (bytes as u64).saturating_add(256 * 1024).min(MAX_WINDOW);
    tokio::task::spawn_blocking(move || {
        // The CLI can deliver the final ACP frame just before its log writer.
        for delay in [0, 5, 15, 40, 100, 250, 500] {
            if delay > 0 {
                std::thread::sleep(Duration::from_millis(delay));
            }
            let Some(mut f) = sandbox::open_profile_file(&root, &file, sandboxed) else {
                continue;
            };
            let start = f.metadata()?.len().saturating_sub(window);
            f.seek(SeekFrom::Start(start))?;
            let mut tail = Vec::new();
            f.take(window).read_to_end(&mut tail)?;
            if let Some(proof) = Evidence::match_steps(&blocks, &tail, after, hidden) {
                let rejected = proof.rejected;
                return Ok((proof.apply(&mut blocks)?, blocks, rejected));
            }
            // Hidden reasoning and tool arguments need not be represented in
            // the staged bytes. Grow on a short read, never past the cap.
            if start > 0 {
                window = (window * 4).min(MAX_WINDOW);
            }
        }
        bail!("Cannot verify the accepted agy response in transcript_full.jsonl")
    })
    .await?
}
