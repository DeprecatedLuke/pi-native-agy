use crate::{acp::Worker, conversation::Source, sandbox};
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

const STEP_USER_INPUT: u32 = 14;
const STEP_PLANNER_RESPONSE: u32 = 15;
const STEP_ERROR_MESSAGE: u32 = 17;
const STATUS_DONE: u32 = 3;
const STATUS_ERROR: u32 = 5;
const STATUS_CANCELED: u32 = 6;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SalvageOutcome {
    /// No steps were committed after `pre_max_step`: agy matches the exact pre-turn state.
    PreTurn,
    /// Only the turn's input (a single `USER_INPUT`, or the resumed tool's `GENERIC`
    /// completion) plus optional non-committed `CANCELED`/`ERROR` planner or `ERROR_MESSAGE`
    /// steps exist. Zero committed `PLANNER_RESPONSE` (`DONE`) or divergent steps exist.
    UnansweredInput,
    /// Divergent or partially-committed state detected, or verification could not prove safety.
    Divergent,
}

pub async fn max_step(source: Source) -> Option<u64> {
    tokio::task::spawn_blocking(move || {
        source.read(|db| {
            let max: Option<u32> = db.query_row("SELECT max(idx) FROM steps", [], |r| r.get(0))?;
            Ok(max.map(u64::from))
        })
    })
    .await
    .ok()?
    .ok()?
}

fn is_generic_step(kind: u32) -> bool {
    !matches!(
        kind,
        STEP_USER_INPUT | STEP_PLANNER_RESPONSE | STEP_ERROR_MESSAGE
    )
}

fn is_uncommitted_tail_step(kind: u32, status: u32) -> bool {
    kind == STEP_ERROR_MESSAGE
        || (kind == STEP_PLANNER_RESPONSE && matches!(status, STATUS_ERROR | STATUS_CANCELED))
}

fn verify_salvage_sync(
    source: &Source,
    pre_max_step: u64,
    resumed: bool,
) -> Result<SalvageOutcome> {
    let pre_max_sql = i64::try_from(pre_max_step)?;
    let rows: Vec<(u64, u32, u32)> = source.read(|db| {
        let mut stmt = db
            .prepare("SELECT idx, step_type, status FROM steps WHERE idx >= ?1 ORDER BY idx ASC")?;
        let mut q = stmt.query([pre_max_sql])?;
        let mut out = Vec::new();
        while let Some(row) = q.next()? {
            let idx: u32 = row.get(0)?;
            let kind: u32 = row.get(1)?;
            let status: u32 = row.get(2)?;
            out.push((u64::from(idx), kind, status));
        }
        Ok(out)
    })?;
    let Some(&(first_idx, first_kind, first_status)) = rows.first() else {
        return Ok(SalvageOutcome::Divergent);
    };
    if first_idx != pre_max_step {
        return Ok(SalvageOutcome::Divergent);
    }
    let tail_rows = &rows[1..];
    let (candidate, allowed_user_idx, allowed_tool_idx) = if resumed {
        let (rest, tool_idx) = if is_generic_step(first_kind) {
            if first_status != STATUS_DONE {
                return Ok(SalvageOutcome::Divergent);
            }
            (tail_rows, None)
        } else if first_kind == STEP_PLANNER_RESPONSE && first_status == STATUS_DONE {
            let Some(&(tool_idx, tool_kind, tool_status)) = tail_rows.first() else {
                return Ok(SalvageOutcome::Divergent);
            };
            if !is_generic_step(tool_kind) || tool_status != STATUS_DONE {
                return Ok(SalvageOutcome::Divergent);
            }
            (&tail_rows[1..], Some(tool_idx))
        } else {
            return Ok(SalvageOutcome::Divergent);
        };
        if !rest
            .iter()
            .all(|&(_, kind, status)| is_uncommitted_tail_step(kind, status))
        {
            return Ok(SalvageOutcome::Divergent);
        }
        (SalvageOutcome::UnansweredInput, None, tool_idx)
    } else if tail_rows.is_empty() {
        (SalvageOutcome::PreTurn, None, None)
    } else {
        let (user_idx, user_kind, user_status) = tail_rows[0];
        if user_kind != STEP_USER_INPUT || user_status != STATUS_DONE {
            return Ok(SalvageOutcome::Divergent);
        }
        if !tail_rows[1..]
            .iter()
            .all(|&(_, kind, status)| is_uncommitted_tail_step(kind, status))
        {
            return Ok(SalvageOutcome::Divergent);
        }
        (SalvageOutcome::UnansweredInput, Some(user_idx), None)
    };
    let expected_planner_steps: std::collections::HashSet<u64> = tail_rows
        .iter()
        .filter(|&&(_, kind, _)| kind == STEP_PLANNER_RESPONSE)
        .map(|&(idx, _, _)| idx)
        .collect();
    let required_steps: std::collections::HashSet<u64> = expected_planner_steps
        .iter()
        .copied()
        .chain(allowed_user_idx)
        .chain(allowed_tool_idx)
        .collect();

    // Cross-check transcript_full.jsonl with the same bounded retry schedule as
    // confirm(), since agy can deliver the ACP terminal frame just before its
    // log writer flushes the tail step(s) (e.g. a CANCELED/ERROR planner with
    // tool_calls or a DONE status differing from SQLite). Fail closed if any
    // expected tail step never appears in the transcript.
    let file = path(&source.session.to_string())?;
    const MAX_WINDOW: u64 = 4 * 1024 * 1024;
    for delay in [0, 5, 15, 40, 100, 250, 500] {
        if delay > 0 {
            std::thread::sleep(Duration::from_millis(delay));
        }
        let Some(mut f) = sandbox::open_profile_file(&source.root, &file, source.sandboxed) else {
            continue;
        };
        let len = f.metadata()?.len();
        let mut window = 256 * 1024u64;
        let scan = loop {
            let start = len.saturating_sub(window);
            f.seek(SeekFrom::Start(start))?;
            let mut tail = Vec::new();
            (&f).take(window).read_to_end(&mut tail)?;
            let mut reached = start == 0;
            let mut seen_steps = std::collections::HashSet::new();
            let mut incomplete_line = false;
            for line in tail.rsplit(|b| *b == b'\n').filter(|s| !s.is_empty()) {
                let Ok(entry) = serde_json::from_slice::<Value>(line) else {
                    if start > 0 && window < MAX_WINDOW {
                        reached = false;
                        break;
                    }
                    // The log writer may still be flushing the final JSON line;
                    // retry on the next delay slot, failing closed on exhaustion.
                    incomplete_line = true;
                    break;
                };
                let Some(step) = entry["step_index"].as_u64() else {
                    return Ok(SalvageOutcome::Divergent);
                };
                if step <= pre_max_step {
                    if resumed
                        && step == pre_max_step
                        && entry["type"] == "GENERIC"
                        && entry["status"] != "DONE"
                    {
                        return Ok(SalvageOutcome::Divergent);
                    }
                    reached = true;
                    break;
                }
                if candidate == SalvageOutcome::PreTurn {
                    return Ok(SalvageOutcome::Divergent);
                }
                match entry["type"].as_str() {
                    Some("USER_INPUT") => {
                        if allowed_user_idx != Some(step) || entry["status"] != "DONE" {
                            return Ok(SalvageOutcome::Divergent);
                        }
                        seen_steps.insert(step);
                    }
                    Some("GENERIC") => {
                        if allowed_tool_idx != Some(step) || entry["status"] != "DONE" {
                            return Ok(SalvageOutcome::Divergent);
                        }
                        seen_steps.insert(step);
                    }
                    Some("ERROR_MESSAGE") => {}
                    Some("PLANNER_RESPONSE") => {
                        let status_ok =
                            matches!(entry["status"].as_str(), Some("CANCELED" | "ERROR"));
                        let no_tools = entry
                            .get("tool_calls")
                            .and_then(Value::as_array)
                            .is_none_or(Vec::is_empty);
                        if !status_ok || !no_tools {
                            return Ok(SalvageOutcome::Divergent);
                        }
                        seen_steps.insert(step);
                    }
                    _ => return Ok(SalvageOutcome::Divergent),
                }
            }
            if incomplete_line {
                break None;
            }
            if reached {
                break Some(required_steps.is_subset(&seen_steps));
            }
            if window >= MAX_WINDOW {
                return Ok(SalvageOutcome::Divergent);
            }
            window = (window * 4).min(MAX_WINDOW);
        };
        if scan == Some(true) {
            return Ok(candidate);
        }
    }
    Ok(SalvageOutcome::Divergent)
}

pub async fn verify_salvage(source: Source, pre_max_step: u64, resumed: bool) -> SalvageOutcome {
    tokio::task::spawn_blocking(move || verify_salvage_sync(&source, pre_max_step, resumed))
        .await
        .ok()
        .and_then(Result::ok)
        .unwrap_or(SalvageOutcome::Divergent)
}

#[cfg(test)]
mod tests {
    use super::*;
    use rusqlite::Connection;
    use std::fs;

    fn setup(steps: &[(u32, u32, u32)], logs: &[&str]) -> Result<(tempfile::TempDir, Source)> {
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
             CREATE TABLE steps (idx INTEGER, step_type INTEGER, status INTEGER, step_payload BLOB);",
        )?;
        db.execute(
            "INSERT INTO trajectory_meta (cascade_id) VALUES (?1)",
            [session.to_string()],
        )?;
        for &(idx, kind, status) in steps {
            db.execute(
                "INSERT INTO steps (idx, step_type, status, step_payload) VALUES (?1, ?2, ?3, ?4)",
                rusqlite::params![idx, kind, status, b"p".as_slice()],
            )?;
        }
        let log_path = root.path().join(path(&session.to_string())?);
        fs::create_dir_all(log_path.parent().unwrap())?;
        let mut body = String::new();
        for line in logs {
            body.push_str(line);
            body.push('\n');
        }
        fs::write(&log_path, body)?;
        Ok((root, source))
    }

    #[test]
    fn verify_salvage_classifies_clean_and_divergent_states() -> Result<()> {
        // Exact pre-turn state (no new steps after step 1).
        let (_d, s) = setup(
            &[(0, 14, 3), (1, 15, 3)],
            &[
                r#"{"type":"USER_INPUT","step_index":0,"status":"DONE"}"#,
                r#"{"type":"PLANNER_RESPONSE","step_index":1,"status":"DONE"}"#,
            ],
        )?;
        assert_eq!(verify_salvage_sync(&s, 1, false)?, SalvageOutcome::PreTurn);

        // Clean cancel after USER_INPUT and CANCELED PLANNER_RESPONSE.
        let (_d, s) = setup(
            &[(0, 14, 3), (1, 15, 3), (2, 14, 3), (3, 15, 6)],
            &[
                r#"{"type":"PLANNER_RESPONSE","step_index":1,"status":"DONE"}"#,
                r#"{"type":"USER_INPUT","step_index":2,"status":"DONE"}"#,
                r#"{"type":"PLANNER_RESPONSE","step_index":3,"status":"CANCELED","thinking":"..."}"#,
            ],
        )?;
        assert_eq!(
            verify_salvage_sync(&s, 1, false)?,
            SalvageOutcome::UnansweredInput
        );

        // Clean 429/503 after USER_INPUT + ERROR_MESSAGE.
        let (_d, s) = setup(
            &[(0, 14, 3), (1, 15, 3), (2, 14, 3), (3, 17, 3)],
            &[
                r#"{"type":"PLANNER_RESPONSE","step_index":1,"status":"DONE"}"#,
                r#"{"type":"USER_INPUT","step_index":2,"status":"DONE"}"#,
            ],
        )?;
        assert_eq!(
            verify_salvage_sync(&s, 1, false)?,
            SalvageOutcome::UnansweredInput
        );

        // Divergent: committed DONE PLANNER_RESPONSE after pre_max_step.
        let (_d, s) = setup(
            &[(0, 14, 3), (1, 15, 3), (2, 14, 3), (3, 15, 3)],
            &[
                r#"{"type":"PLANNER_RESPONSE","step_index":1,"status":"DONE"}"#,
                r#"{"type":"USER_INPUT","step_index":2,"status":"DONE"}"#,
                r#"{"type":"PLANNER_RESPONSE","step_index":3,"status":"DONE","content":"committed"}"#,
            ],
        )?;
        assert_eq!(
            verify_salvage_sync(&s, 1, false)?,
            SalvageOutcome::Divergent
        );

        // Divergent: tool execution step on non-resumed turn.
        let (_d, s) = setup(
            &[(0, 14, 3), (1, 15, 3), (2, 14, 3), (3, 132, 3)],
            &[
                r#"{"type":"PLANNER_RESPONSE","step_index":1,"status":"DONE"}"#,
                r#"{"type":"USER_INPUT","step_index":2,"status":"DONE"}"#,
                r#"{"type":"GENERIC","step_index":3,"status":"DONE"}"#,
            ],
        )?;
        assert_eq!(
            verify_salvage_sync(&s, 1, false)?,
            SalvageOutcome::Divergent
        );

        // Divergent: transcript has DONE PLANNER_RESPONSE even if DB step had status 6.
        let (_d, s) = setup(
            &[(0, 14, 3), (1, 15, 3), (2, 14, 3), (3, 15, 6)],
            &[
                r#"{"type":"PLANNER_RESPONSE","step_index":1,"status":"DONE"}"#,
                r#"{"type":"USER_INPUT","step_index":2,"status":"DONE"}"#,
                r#"{"type":"PLANNER_RESPONSE","step_index":3,"status":"DONE"}"#,
            ],
        )?;
        assert_eq!(
            verify_salvage_sync(&s, 1, false)?,
            SalvageOutcome::Divergent
        );

        // Resumed tool loop: tool step completed DONE, subsequent planner CANCELED.
        let (_d, s) = setup(
            &[(0, 14, 3), (1, 15, 3), (2, 132, 3), (3, 15, 6)],
            &[
                r#"{"type":"PLANNER_RESPONSE","step_index":1,"status":"DONE"}"#,
                r#"{"type":"GENERIC","step_index":2,"status":"DONE"}"#,
                r#"{"type":"PLANNER_RESPONSE","step_index":3,"status":"CANCELED"}"#,
            ],
        )?;
        assert_eq!(
            verify_salvage_sync(&s, 2, true)?,
            SalvageOutcome::UnansweredInput
        );
        assert_eq!(
            verify_salvage_sync(&s, 1, true)?,
            SalvageOutcome::UnansweredInput
        );

        // Resumed tool loop: tool step did NOT commit (INVALID=4) -> Divergent.
        let (_d, s) = setup(
            &[(0, 14, 3), (1, 15, 3), (2, 132, 4)],
            &[
                r#"{"type":"PLANNER_RESPONSE","step_index":1,"status":"DONE"}"#,
                r#"{"type":"GENERIC","step_index":2,"status":"INVALID"}"#,
            ],
        )?;
        assert_eq!(verify_salvage_sync(&s, 2, true)?, SalvageOutcome::Divergent);
        assert_eq!(verify_salvage_sync(&s, 1, true)?, SalvageOutcome::Divergent);
        Ok(())
    }

    #[test]
    fn verify_salvage_retries_delayed_transcript_flush_and_fails_closed() -> Result<()> {
        use std::io::Write;

        // Delayed divergent PLANNER_RESPONSE (tool_calls non-empty) must be caught.
        let (dir, source) = setup(
            &[(0, 14, 3), (1, 15, 3), (2, 14, 3), (3, 15, 6)],
            &[
                r#"{"type":"PLANNER_RESPONSE","step_index":1,"status":"DONE"}"#,
                r#"{"type":"USER_INPUT","step_index":2,"status":"DONE"}"#,
            ],
        )?;
        let log_path = dir.path().join(path(&source.session.to_string())?);
        let writer_path = log_path.clone();
        let writer = std::thread::spawn(move || {
            std::thread::sleep(Duration::from_millis(25));
            let mut f = fs::OpenOptions::new()
                .append(true)
                .open(writer_path)
                .unwrap();
            writeln!(
                f,
                r#"{{"type":"PLANNER_RESPONSE","step_index":3,"status":"CANCELED","tool_calls":[{{"name":"lookup"}}]}}"#
            )
            .unwrap();
        });
        assert_eq!(
            verify_salvage_sync(&source, 1, false)?,
            SalvageOutcome::Divergent
        );
        writer.join().unwrap();

        // Delayed clean CANCELED PLANNER_RESPONSE recovers after flush.
        let (dir2, source2) = setup(
            &[(0, 14, 3), (1, 15, 3), (2, 14, 3), (3, 15, 6)],
            &[
                r#"{"type":"PLANNER_RESPONSE","step_index":1,"status":"DONE"}"#,
                r#"{"type":"USER_INPUT","step_index":2,"status":"DONE"}"#,
            ],
        )?;
        let log_path2 = dir2.path().join(path(&source2.session.to_string())?);
        let writer2 = std::thread::spawn(move || {
            std::thread::sleep(Duration::from_millis(25));
            let mut f = fs::OpenOptions::new().append(true).open(log_path2).unwrap();
            writeln!(
                f,
                r#"{{"type":"PLANNER_RESPONSE","step_index":3,"status":"CANCELED"}}"#
            )
            .unwrap();
        });
        assert_eq!(
            verify_salvage_sync(&source2, 1, false)?,
            SalvageOutcome::UnansweredInput
        );
        writer2.join().unwrap();

        // Never-flushed expected PLANNER_RESPONSE fails closed as Divergent.
        let (_dir3, source3) = setup(
            &[(0, 14, 3), (1, 15, 3), (2, 14, 3), (3, 15, 6)],
            &[
                r#"{"type":"PLANNER_RESPONSE","step_index":1,"status":"DONE"}"#,
                r#"{"type":"USER_INPUT","step_index":2,"status":"DONE"}"#,
            ],
        )?;
        assert_eq!(
            verify_salvage_sync(&source3, 1, false)?,
            SalvageOutcome::Divergent
        );
        Ok(())
    }
}
