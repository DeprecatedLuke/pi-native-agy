use anyhow::{Context, Result, bail, ensure};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::{collections::HashMap, io::Write, path::Path};

pub type Fingerprint = [u8; 32];

pub fn digest(value: &impl serde::Serialize) -> Result<Fingerprint> {
    let mut hash = Sha256::new();
    serde_json::to_writer(&mut hash, value)?;
    Ok(hash.finalize().into())
}

const PROVIDER_IMAGE_OMISSION: &str = "[image omitted: provider image limit]";

#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub enum MediaPart {
    Image(Fingerprint),
    Other(Fingerprint),
}

#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct MediaShape {
    pub parts: Vec<MediaPart>,
    pub omitted: usize,
    pub omitted_all: bool,
}

fn parse_image_omission(text: &str) -> Option<usize> {
    if text == "[1 image omitted: provider image limit]" {
        return Some(1);
    }
    let count = text
        .strip_prefix('[')?
        .strip_suffix(" images omitted: provider image limit]")?;
    if count.is_empty() || count.starts_with('0') || !count.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    count.parse::<usize>().ok().filter(|&n| n > 1)
}

pub fn is_image_omission(text: &str) -> bool {
    text == PROVIDER_IMAGE_OMISSION || parse_image_omission(text).is_some()
}

enum MediaToken {
    OmittedAll(Fingerprint),
    Omitted(usize, Fingerprint),
    Image(Fingerprint),
    Other(Fingerprint),
}

#[derive(Default)]
pub struct MediaShapeBuilder {
    tokens: Vec<MediaToken>,
}

impl MediaShapeBuilder {
    pub fn push_text(&mut self, text: &str) -> Result<()> {
        let fp = digest(&("text", text))?;
        let token = if text == PROVIDER_IMAGE_OMISSION {
            MediaToken::OmittedAll(fp)
        } else if let Some(n) = parse_image_omission(text) {
            MediaToken::Omitted(n, fp)
        } else {
            MediaToken::Other(fp)
        };
        self.tokens.push(token);
        Ok(())
    }

    pub fn push_image(&mut self, part: &Value) -> Result<()> {
        self.tokens.push(MediaToken::Image(digest(part)?));
        Ok(())
    }

    pub fn push_other(&mut self, part: &Value) -> Result<()> {
        self.tokens.push(MediaToken::Other(digest(part)?));
        Ok(())
    }

    pub fn finish(self) -> Option<MediaShape> {
        if matches!(self.tokens.as_slice(), [MediaToken::OmittedAll(_)]) {
            return Some(MediaShape {
                parts: Vec::new(),
                omitted: 0,
                omitted_all: true,
            });
        }
        let mut start = 0;
        let mut omitted: usize = 0;
        while let Some(MediaToken::Omitted(n, _)) = self.tokens.get(start) {
            let Some(next) = omitted.checked_add(*n) else {
                break;
            };
            omitted = next;
            start += 1;
        }
        let mut end = self.tokens.len();
        while end > start {
            let Some(MediaToken::Omitted(n, _)) = self.tokens.get(end - 1) else {
                break;
            };
            let Some(next) = omitted.checked_add(*n) else {
                break;
            };
            omitted = next;
            end -= 1;
        }
        let mut has_image = false;
        let parts = self.tokens[start..end]
            .iter()
            .map(|token| match *token {
                MediaToken::Image(fp) => {
                    has_image = true;
                    MediaPart::Image(fp)
                }
                MediaToken::OmittedAll(fp) | MediaToken::Omitted(_, fp) | MediaToken::Other(fp) => {
                    MediaPart::Other(fp)
                }
            })
            .collect();
        if !has_image && omitted == 0 {
            return None;
        }
        Some(MediaShape {
            parts,
            omitted,
            omitted_all: false,
        })
    }
}

pub fn media_shape_from_parts(parts: &[Value]) -> Result<Option<MediaShape>> {
    let interesting = parts.iter().any(|part| {
        part.get("inlineData").is_some()
            || part.get("fileData").is_some()
            || part["text"].as_str().is_some_and(is_image_omission)
    });
    if !interesting {
        return Ok(None);
    }
    let mut builder = MediaShapeBuilder::default();
    for part in parts {
        if part.get("inlineData").is_some() || part.get("fileData").is_some() {
            builder.push_image(part)?;
        } else if let Some(text) = part["text"].as_str() {
            builder.push_text(text)?;
        } else {
            builder.push_other(part)?;
        }
    }
    Ok(builder.finish())
}

impl MediaShape {
    pub fn matches_image_omission(&self, current: &Self) -> bool {
        if !self.parts.iter().any(|p| matches!(p, MediaPart::Image(_))) {
            return false;
        }
        let mut cursor = 0;
        let mut dropped = 0;
        for part in &self.parts {
            match part {
                MediaPart::Other(h) => {
                    if current.parts.get(cursor) != Some(&MediaPart::Other(*h)) {
                        return false;
                    }
                    cursor += 1;
                }
                MediaPart::Image(h) => {
                    if current.parts.get(cursor) == Some(&MediaPart::Image(*h)) {
                        cursor += 1;
                    } else {
                        dropped += 1;
                    }
                }
            }
        }
        if cursor != current.parts.len() || dropped == 0 {
            return false;
        }
        if current.omitted_all {
            current.parts.is_empty()
        } else {
            !self.omitted_all && self.omitted.checked_add(dropped) == Some(current.omitted)
        }
    }
}

// Check call identity even when omp rewrites tool arguments. Result payloads
// have a separate ledger so marked elisions do not hide ordinary corrections.
pub fn fingerprint(entry: &Value) -> Result<Fingerprint> {
    let mut hash = Sha256::new();
    serde_json::to_writer(&mut hash, &entry["role"])?;
    for part in entry["parts"]
        .as_array()
        .context("Missing transcript parts")?
    {
        if let Some(call) = part.get("functionCall") {
            serde_json::to_writer(&mut hash, &("call", &call["id"], &call["name"]))?;
        } else if let Some(reply) = part.get("functionResponse") {
            serde_json::to_writer(
                &mut hash,
                &(
                    "result",
                    &reply["id"],
                    &reply["name"],
                    reply["response"].get("error").is_some(),
                ),
            )?;
        } else if part["thought"] != true {
            if let Some(text) = part["text"].as_str() {
                serde_json::to_writer(&mut hash, &("text", text))?;
            } else {
                serde_json::to_writer(&mut hash, part)?;
            }
        }
    }
    Ok(hash.finalize().into())
}

// omp inserts one zero-width space in front of an edit operation when
// quoting it in history. Only undo that precise grammar for comparison.
fn restore_headers(text: &str) -> String {
    let mut spans = text.split("@@\u{200b}");
    let mut out = spans.next().unwrap().to_owned();
    for span in spans {
        out.push_str("@@");
        let op = span
            .trim_start_matches('\u{200b}')
            .strip_prefix(':')
            .and_then(|s| {
                s.split(|c: char| !c.is_ascii_alphanumeric() && c != '_')
                    .next()
            });
        if !matches!(
            op,
            Some("open" | "find" | "rep" | "repn" | "before" | "after")
        ) {
            out.push('\u{200b}');
        }
        out.push_str(span);
    }
    out
}

// Only the just-emitted answer can be newly rewritten. Compare against
// the exact text we sent; never change the transcript used for cold replay.
pub fn matches_rewritten_answer(entry: &Value, expected: &Fingerprint) -> bool {
    if entry["role"] != "model" {
        return false;
    }
    let mut restored = entry.clone();
    let Some(parts) = restored["parts"].as_array_mut() else {
        return false;
    };
    for part in parts {
        if part["thought"] != true
            && let Some(Value::String(text)) = part.get_mut("text")
            && text.contains("@@\u{200b}")
        {
            *text = restore_headers(text);
        }
    }
    let matches = |v: &Value| fingerprint(v).is_ok_and(|id| id == *expected);
    if matches(&restored) {
        return true;
    }
    // The omp stream scanner can split inline reasoning out of a text
    // block. Rejoining is only a candidate for the digest, never for output.
    let parts = restored["parts"].as_array().unwrap();
    if !parts.iter().any(|p| p["thought"] == true) {
        return false;
    }
    for (open, close) in [
        ("<think>", "</think>"),
        ("<thinking>", "</thinking>"),
        ("```thinking\n", "```"),
    ] {
        let mut joined = Vec::new();
        let mut block = String::new();
        for part in parts {
            if let Some(text) = part["text"].as_str() {
                if part["thought"] == true {
                    block.push_str(open);
                    block.push_str(text);
                    block.push_str(close);
                } else {
                    block.push_str(text);
                }
            } else {
                if !block.is_empty() {
                    joined.push(json!({"text":std::mem::take(&mut block)}));
                }
                joined.push(part.clone());
            }
        }
        if !block.is_empty() {
            joined.push(json!({"text":block}));
        }
        if matches(&json!({"role":"model","parts":joined})) {
            return true;
        }
    }
    false
}

pub fn assistant(message: &Value) -> Result<Option<Fingerprint>> {
    let mut parts = Vec::new();
    for block in message["content"]
        .as_array()
        .context("Invalid assistant answer")?
    {
        match block["type"].as_str() {
            Some("toolCall") => {
                parts.push(json!({"functionCall":{"id":block["id"],"name":block["name"]}}))
            }
            Some("text") if block["text"].as_str().is_some_and(|s| !s.trim().is_empty()) => {
                parts.push(json!({"text":block["text"]}))
            }
            Some("image") => parts
                .push(json!({"inlineData":{"mimeType":block["mimeType"],"data":block["data"]}})),
            Some("thinking") => parts.push(json!({"thought":true})),
            _ => (),
        }
    }
    if parts.is_empty() {
        return Ok(None);
    }
    let mut entry = json!({"role":"model"});
    entry["parts"] = Value::Array(parts);
    fingerprint(&entry).map(Some)
}

// agy wraps user text in USER_REQUEST and appends workspace metadata before
// applying its 192,000-byte limit. Keep headroom even for split instructions.
const PROMPT_BYTES: usize = 180_000;
const INLINE_BYTES: usize = 8 * 1024;

fn image(part: &Value) -> Result<Value> {
    let inline = &part["inlineData"];
    ensure!(
        inline["data"].is_string() && inline["mimeType"].is_string(),
        "agy ACP needs inline image data, not a remote file reference"
    );
    Ok(json!({"type":"image","mimeType":inline["mimeType"],"data":inline["data"]}))
}

// Some accounts spill at 10 KiB, and agy's private output.txt cannot be
// opened by omp. Keep the full text on the host, not in the sandbox mount.
fn excerpt(dir: &Path, text: &str) -> Option<String> {
    let mut file = tempfile::Builder::new()
        .prefix("result-")
        .suffix(".log")
        .tempfile_in(dir)
        .ok()?;
    file.write_all(text.as_bytes()).ok()?;
    let path = file.path().to_str()?;
    let pointer = text.match_indices("local://").find_map(|(i, _)| {
        let digits = text[i + 8..]
            .bytes()
            .take(20)
            .take_while(u8::is_ascii_digit)
            .count();
        let suffix = &text[i + 8 + digits..];
        (digits != 0 && suffix.starts_with(".log")).then(|| &text[i..i + 12 + digits])
    });
    let available = INLINE_BYTES.checked_sub(path.len() + 96 + pointer.map_or(0, str::len))?;
    let head = text.floor_char_boundary(available * 2 / 3);
    let tail = text.ceil_char_boundary(text.len() - (available - head));
    let extra = pointer
        .filter(|s| !text[..head].contains(s) && !text[tail..].contains(s))
        .unwrap_or("");
    let out = format!(
        "{}\n[... omitted {} bytes; full output: {path} ...]\n{extra}\n{}",
        &text[..head],
        tail - head,
        &text[tail..]
    );
    file.keep().ok()?;
    Some(out)
}

pub fn mcp_reply(reply: &Value, dir: &Path) -> Result<Option<Value>> {
    let result = &reply["response"];
    let text = result
        .get("error")
        .unwrap_or(&result["output"])
        .as_str()
        .context("Missing tool output")?;
    let mut attachments = Vec::new();
    for part in reply["parts"].as_array().into_iter().flatten() {
        let block = image(part)?;
        // agy offloads MCP image blocks above ~10 KiB and strips inlineData;
        // deliver larger images via ACP prompt blocks instead.
        if block["data"]
            .as_str()
            .is_some_and(|data| data.len() > INLINE_BYTES)
        {
            return Ok(None);
        }
        attachments.push(block);
    }
    // Keep text tool results of any size on the MCP excerpt path so agy does
    // not escalate them to synthetic USER_INPUT turns. Fall back to steering
    // only when the host cannot persist the recovery file.
    let preview;
    let text = if text.len() > INLINE_BYTES {
        let Some(short) = excerpt(dir, text) else {
            return Ok(None);
        };
        preview = short;
        &preview
    } else {
        text
    };
    let mut blocks = Vec::with_capacity(1 + attachments.len());
    blocks.push(json!({"type":"text","text":text}));
    blocks.extend(attachments);
    Ok(Some(
        json!({"content":blocks,"isError":result.get("error").is_some()}),
    ))
}

const REPLAY_OMIT_BYTES: usize = 4096;

fn read_target(call: &Value) -> Option<(String, String)> {
    if !matches!(call["name"].as_str(), Some("read" | "read_file")) {
        return None;
    }
    let args = call["args"].as_object()?;
    for (key, value) in args {
        if !value.is_null()
            && !matches!(
                key.as_str(),
                "path"
                    | "file_path"
                    | "AbsolutePath"
                    | "StartLine"
                    | "EndLine"
                    | "offset"
                    | "limit"
                    | "sel"
                    | "toolSummary"
            )
        {
            return None;
        }
    }
    let display_path = ["path", "file_path", "AbsolutePath"]
        .into_iter()
        .find_map(|k| args.get(k)?.as_str())
        .filter(|p| !p.is_empty())?;
    let mut key = display_path.to_owned();
    let line = |name: &str| -> Option<Option<u64>> {
        match args.get(name) {
            None | Some(Value::Null) => Some(None),
            Some(v) => Some(Some(v.as_u64()?)),
        }
    };
    let start = line("StartLine")?;
    let end = line("EndLine")?;
    if start.is_some() || end.is_some() {
        key.push_str(&format!(":{}-", start.unwrap_or(1)));
        if let Some(n) = end {
            key.push_str(&n.to_string());
        }
    }
    for extra in ["offset", "limit", "sel"] {
        if let Some(value) = args.get(extra)
            && !value.is_null()
        {
            key.push('\0');
            key.push_str(extra);
            key.push('=');
            key.push_str(&value.to_string());
        }
    }
    Some((key, display_path.to_owned()))
}

fn superseded_read_replies(entries: &[Value]) -> HashMap<(usize, usize), (String, String)> {
    struct ReadOccurrence {
        entry: usize,
        part: usize,
        path: String,
        id: String,
        len: usize,
    }

    let mut by_target: HashMap<String, Vec<ReadOccurrence>> = HashMap::new();
    for (i, entry) in entries.iter().enumerate() {
        if entry["role"] != "model" {
            continue;
        }
        let Some(next) = entries.get(i + 1) else {
            continue;
        };
        let Some(call_parts) = entry["parts"].as_array() else {
            continue;
        };
        let Some(reply_parts) = next["parts"].as_array() else {
            continue;
        };
        let calls = call_parts.iter().filter_map(|p| p.get("functionCall"));
        let replies = reply_parts
            .iter()
            .enumerate()
            .filter_map(|(part_idx, p)| Some((part_idx, p.get("functionResponse")?)));
        for (call, (part_idx, reply)) in calls.zip(replies) {
            if reply["id"] != call["id"] || reply["name"] != call["name"] {
                continue;
            }
            let Some((key, path)) = read_target(call) else {
                continue;
            };
            let result = &reply["response"];
            let Some(output) = result["output"].as_str() else {
                continue;
            };
            if result.get("error").is_some()
                || reply["parts"].as_array().is_some_and(|a| !a.is_empty())
            {
                continue;
            }
            let Some(id) = reply["id"].as_str() else {
                continue;
            };
            by_target.entry(key).or_default().push(ReadOccurrence {
                entry: i + 1,
                part: part_idx,
                path,
                id: id.to_owned(),
                len: output.len(),
            });
        }
    }

    let mut superseded = HashMap::new();
    for occurrences in by_target.into_values() {
        let Some((latest, earlier)) = occurrences.split_last() else {
            continue;
        };
        for old in earlier {
            if old.len > REPLAY_OMIT_BYTES && old.entry + 1 < entries.len() {
                superseded.insert((old.entry, old.part), (old.path.clone(), latest.id.clone()));
            }
        }
    }
    superseded
}

fn replay_call(call: &Value, reply: Option<&Value>) -> String {
    let applied = reply.is_some_and(|r| {
        r["id"] == call["id"]
            && r["name"] == call["name"]
            && r["response"]["output"].is_string()
            && r["response"].get("error").is_none()
    });
    if !applied
        || !matches!(
            call["name"].as_str(),
            Some("write" | "edit" | "write_file" | "edit_file")
        )
        || call["args"].to_string().len() <= REPLAY_OMIT_BYTES
    {
        return call.to_string();
    }
    fn omit(value: &mut Value) {
        match value {
            Value::String(text) if text.len() > 1024 => {
                *text = format!("[omitted {} bytes already applied]", text.len());
            }
            Value::Object(fields) => {
                for (key, v) in fields {
                    if !matches!(
                        key.as_str(),
                        "path" | "file_path" | "TargetFile" | "AbsolutePath"
                    ) {
                        omit(v);
                    }
                }
            }
            Value::Array(values) => values.iter_mut().for_each(omit),
            _ => (),
        }
    }
    let mut compact = call.clone();
    omit(&mut compact["args"]);
    compact.to_string()
}

#[derive(Default)]
struct Builder {
    chunks: Vec<Vec<Value>>,
    blocks: Vec<Value>,
    text: String,
    bytes: usize,
}

impl Builder {
    fn flush(&mut self) {
        if !self.text.is_empty() {
            self.blocks
                .push(json!({"type":"text","text":std::mem::take(&mut self.text)}));
        }
    }
    fn finish(&mut self) {
        self.flush();
        if !self.blocks.is_empty() {
            self.chunks.push(std::mem::take(&mut self.blocks));
            self.bytes = 0;
        }
    }
    fn append(&mut self, mut text: &str) {
        while !text.is_empty() {
            let mut n = (PROMPT_BYTES - self.bytes).min(text.len());
            while !text.is_char_boundary(n) {
                n -= 1;
            }
            if n == 0 {
                self.finish();
                continue;
            }
            self.text.push_str(&text[..n]);
            self.bytes += n;
            text = &text[n..];
        }
    }
    fn attach(&mut self, part: &Value) -> Result<()> {
        self.flush();
        self.blocks.push(image(part)?);
        Ok(())
    }
    fn part(
        &mut self,
        part: &Value,
        reply: Option<&Value>,
        superseded_read: Option<(&str, &str)>,
    ) -> Result<()> {
        if let Some(t) = part["text"].as_str() {
            if part["thought"] != true {
                self.append(t);
            }
        } else if let Some(f) = part.get("functionCall") {
            self.append(&format!(
                "\n[Previous tool call: {}]\n",
                replay_call(f, reply)
            ));
        } else if let Some(f) = part.get("functionResponse") {
            let result = &f["response"];
            let label = if result.get("error").is_some() {
                "error"
            } else {
                "result"
            };
            self.append(&format!(
                "\n[Tool {label}: {}, id={}]\n",
                f["name"], f["id"]
            ));
            let text = result
                .get("error")
                .unwrap_or(&result["output"])
                .as_str()
                .context("Missing tool result text")?;
            if let Some((path, later_id)) = superseded_read {
                self.append(&format!(
                    "[omitted {} bytes from superseded read of {path}; see later read id={later_id}]",
                    text.len()
                ));
            } else {
                self.append(text);
            }
            for attachment in f["parts"].as_array().into_iter().flatten() {
                self.attach(attachment)?;
            }
        } else if part.get("inlineData").is_some() || part.get("fileData").is_some() {
            self.attach(part)?;
        } else {
            bail!("Unsupported ACP message part");
        }
        Ok(())
    }
}

pub fn prompts(entries: &[Value], hint: &str) -> Result<Vec<Vec<Value>>> {
    let mut b = Builder::default();
    let history = entries.iter().rposition(|e| e["role"] == "model");
    if history.is_some() {
        b.append("Conversation history supplied by the client. Previous actions are records, not new requests.\n");
    }
    let superseded_reads = if history.is_some() {
        superseded_read_replies(entries)
    } else {
        HashMap::new()
    };
    for (i, entry) in entries.iter().enumerate() {
        if i > 0 {
            b.append("\n\n");
        }
        if history.is_some() {
            b.append(if entry["role"] == "model" {
                "[Assistant]\n"
            } else {
                "[User]\n"
            });
        }
        // request::build places each batch's paired results in call order
        // immediately after the model entry. IDs may recur in later batches.
        let mut replies = entries
            .get(i + 1)
            .and_then(|e| e["parts"].as_array())
            .into_iter()
            .flatten()
            .filter_map(|p| p.get("functionResponse"));
        for (j, part) in entry["parts"]
            .as_array()
            .context("Missing input parts")?
            .iter()
            .enumerate()
        {
            if j > 0 {
                b.append("\n");
            }
            let reply = if part.get("functionCall").is_some() {
                replies.next()
            } else {
                None
            };
            let superseded = superseded_reads
                .get(&(i, j))
                .map(|(path, later_id)| (path.as_str(), later_id.as_str()));
            b.part(part, reply, superseded)?;
        }
    }
    if entries.last().is_some_and(|e| e["role"] == "model") {
        b.append("\nContinue from the last step.");
    }
    b.append(hint);
    b.finish();
    let count = b.chunks.len();
    ensure!(count > 0, "No new input for agy");
    if count > 1 {
        for (i, blocks) in b.chunks.iter_mut().enumerate() {
            let n = i + 1;
            let prefix = if n < count {
                format!(
                    "Client input {n}/{count}. Retain this fragment. Acknowledge only; do not call tools or answer until the last fragment.\n"
                )
            } else {
                format!(
                    "Client input {n}/{count}. This is the last fragment. Join the fragments in order and answer the complete request.\n"
                )
            };
            if blocks[0]["type"] == "text" {
                if let Value::String(text) = &mut blocks[0]["text"] {
                    text.insert_str(0, &prefix);
                }
            } else {
                blocks.insert(0, json!({"type":"text","text":prefix}));
            }
        }
    }
    Ok(b.chunks)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn img(data: &str) -> Value {
        json!({"inlineData": {"mimeType": "image/png", "data": data}})
    }

    fn txt(text: &str) -> Value {
        json!({"text": text})
    }

    #[test]
    fn mcp_reply_excerpts_text_over_46k_preserving_local_pointer() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let mut original = "東京".repeat(12_000);
        original.push_str("[raw output: local://42.log]");
        original.push_str(&"大阪".repeat(12_000));
        assert!(original.len() > 100 * 1024);
        let reply = json!({"response": {"output": original}});
        let out = mcp_reply(&reply, dir.path())?.context("expected MCP excerpt")?;
        assert_eq!(out["isError"], false);
        let blocks = out["content"].as_array().unwrap();
        assert_eq!(blocks.len(), 1);
        let text = blocks[0]["text"].as_str().unwrap();
        assert!(text.len() <= INLINE_BYTES, "{} bytes", text.len());
        assert!(text.contains("local://42.log"));
        let (_, rest) = text
            .split_once(" bytes; full output: ")
            .context("missing host path")?;
        let (path, _) = rest.split_once(" ...]").context("incomplete pointer")?;
        assert_eq!(std::fs::read_to_string(path)?, original);
        Ok(())
    }

    #[test]
    fn mcp_reply_falls_back_when_excerpt_dir_is_unwritable() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let missing = dir.path().join("does-not-exist");
        let small = json!({"response": {"output": "ok"}});
        assert!(mcp_reply(&small, &missing)?.is_some());
        let large = json!({"response": {"output": "x".repeat(60 * 1024)}});
        assert!(mcp_reply(&large, &missing)?.is_none());
        Ok(())
    }

    #[test]
    fn mcp_reply_steers_oversized_inline_image_without_leaking_spill_file() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let reply = json!({
            "response": {"output": "x".repeat(60 * 1024)},
            "parts": [img(&"A".repeat(INLINE_BYTES + 1))]
        });
        assert!(mcp_reply(&reply, dir.path())?.is_none());
        assert_eq!(std::fs::read_dir(dir.path())?.count(), 0);
        Ok(())
    }

    #[test]
    fn mcp_reply_keeps_small_inline_image_with_excerpted_text() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let original = "x".repeat(60 * 1024);
        let reply = json!({
            "response": {"output": original},
            "parts": [img("small-png")]
        });
        let out = mcp_reply(&reply, dir.path())?.context("expected MCP excerpt")?;
        let blocks = out["content"].as_array().unwrap();
        assert_eq!(blocks.len(), 2);
        assert!(blocks[0]["text"].as_str().unwrap().len() <= INLINE_BYTES);
        assert_eq!(blocks[1]["type"], "image");
        assert_eq!(blocks[1]["data"], "small-png");
        assert_eq!(std::fs::read_dir(dir.path())?.count(), 1);
        Ok(())
    }

    #[test]
    fn parses_strict_provider_image_omissions() {
        assert_eq!(
            parse_image_omission("[1 image omitted: provider image limit]"),
            Some(1)
        );
        assert_eq!(
            parse_image_omission("[2 images omitted: provider image limit]"),
            Some(2)
        );
        assert_eq!(
            parse_image_omission("[12 images omitted: provider image limit]"),
            Some(12)
        );
        for bad in [
            PROVIDER_IMAGE_OMISSION,
            "[0 images omitted: provider image limit]",
            "[1 images omitted: provider image limit]",
            "[2 image omitted: provider image limit]",
            "[02 images omitted: provider image limit]",
            "[+2 images omitted: provider image limit]",
            "[-1 images omitted: provider image limit]",
            "[ images omitted: provider image limit]",
        ] {
            assert_eq!(
                parse_image_omission(bad),
                None,
                "unexpected match for {bad}"
            );
        }
    }

    #[test]
    fn matches_partial_and_full_image_omissions_without_false_positives() -> Result<()> {
        assert_eq!(media_shape_from_parts(&[txt("plain text")])?, None);

        let orig = media_shape_from_parts(&[txt("look"), img("aaa"), img("bbb")])?.unwrap();
        let drop_one = media_shape_from_parts(&[
            txt("look"),
            img("bbb"),
            txt("[1 image omitted: provider image limit]"),
        ])?
        .unwrap();
        let drop_one_prepended = media_shape_from_parts(&[
            txt("[1 image omitted: provider image limit]"),
            txt("look"),
            img("bbb"),
        ])?
        .unwrap();
        let drop_two = media_shape_from_parts(&[
            txt("look"),
            txt("[2 images omitted: provider image limit]"),
        ])?
        .unwrap();
        let wrong_count =
            media_shape_from_parts(&[txt("look"), txt("[1 image omitted: provider image limit]")])?
                .unwrap();
        let edited_text = media_shape_from_parts(&[
            txt("edited"),
            txt("[2 images omitted: provider image limit]"),
        ])?
        .unwrap();
        let swapped_img = media_shape_from_parts(&[
            txt("look"),
            img("ccc"),
            txt("[1 image omitted: provider image limit]"),
        ])?
        .unwrap();
        let omitted_all = media_shape_from_parts(&[txt(PROVIDER_IMAGE_OMISSION)])?.unwrap();

        assert!(orig.matches_image_omission(&drop_one));
        assert!(orig.matches_image_omission(&drop_one_prepended));
        assert!(orig.matches_image_omission(&drop_two));
        assert!(drop_one.matches_image_omission(&drop_two));
        assert!(!orig.matches_image_omission(&orig));
        assert!(!orig.matches_image_omission(&wrong_count));
        assert!(!orig.matches_image_omission(&edited_text));
        assert!(!orig.matches_image_omission(&swapped_img));
        // Non-image-only message must never match the image-only placeholder.
        assert!(!orig.matches_image_omission(&omitted_all));
        // Message with no images left cannot match further omissions.
        assert!(!drop_two.matches_image_omission(&drop_two));

        let img_only = media_shape_from_parts(&[img("aaa"), img("bbb")])?.unwrap();
        assert!(img_only.matches_image_omission(&omitted_all));
        assert!(!omitted_all.matches_image_omission(&omitted_all));
        Ok(())
    }

    fn read_turn(id: &str, name: &str, args: Value, output: &str) -> [Value; 2] {
        [
            json!({"role":"model","parts":[{"functionCall":{"id":id,"name":name,"args":args}}]}),
            json!({"role":"user","parts":[{"functionResponse":{"id":id,"name":name,"response":{"output":output}}}]}),
        ]
    }

    fn join_prompts(chunks: &[Vec<Value>]) -> String {
        chunks
            .iter()
            .flatten()
            .filter_map(|b| b["text"].as_str())
            .collect()
    }

    #[test]
    fn cold_replay_elides_superseded_large_reads_but_keeps_latest_and_distinct_slices() -> Result<()>
    {
        let old_body = format!("OLD_CONTENT_{}", "a".repeat(5000));
        let new_body = format!("NEW_CONTENT_{}", "b".repeat(5000));
        let slice_two = format!("SLICE_TWO_{}", "c".repeat(5000));
        let mut entries = vec![json!({"role":"user","parts":[{"text":"Inspect foo.rs"}]})];
        entries.extend(read_turn(
            "r1",
            "read",
            json!({"path":"src/foo.rs:1-50"}),
            &old_body,
        ));
        entries.extend(read_turn(
            "r2",
            "read",
            json!({"path":"src/foo.rs:51-100"}),
            &slice_two,
        ));
        entries.extend(read_turn(
            "r3",
            "read_file",
            json!({"AbsolutePath":"src/foo.rs","StartLine":1,"EndLine":50}),
            &new_body,
        ));
        entries.push(json!({"role":"model","parts":[{"text":"Checked."}]}));
        entries.push(json!({"role":"user","parts":[{"text":"Continue."}]}));

        let text = join_prompts(&prompts(&entries, "")?);
        assert!(!text.contains("OLD_CONTENT_"), "superseded read was kept");
        assert!(
            text.contains(&format!(
                "[omitted {} bytes from superseded read of src/foo.rs:1-50; see later read id=r3]",
                old_body.len()
            )),
            "missing superseded omission notice: {text}"
        );
        assert!(
            text.contains("SLICE_TWO_"),
            "distinct line slice was elided"
        );
        assert!(text.contains("NEW_CONTENT_"), "latest read was elided");
        Ok(())
    }

    #[test]
    fn cold_replay_preserves_small_failed_media_and_single_reads() -> Result<()> {
        let small = "SMALL_READ_BODY";
        let large_a = format!("LARGE_KEEP_A_{}", "x".repeat(5000));
        let large_img = format!("LARGE_IMG_BODY_{}", "y".repeat(5000));
        let mut entries = vec![json!({"role":"user","parts":[{"text":"Read files"}]})];
        // Small duplicate read: stays verbatim
        entries.extend(read_turn("s1", "read", json!({"path":"small.rs"}), small));
        entries.extend(read_turn("s2", "read", json!({"path":"small.rs"}), small));
        // Large read followed by a FAILED read of same path: earlier read stays verbatim
        entries.extend(read_turn("f1", "read", json!({"path":"fail.rs"}), &large_a));
        entries.push(json!({"role":"model","parts":[{"functionCall":{"id":"f2","name":"read","args":{"path":"fail.rs"}}}]}));
        entries.push(json!({"role":"user","parts":[{"functionResponse":{"id":"f2","name":"read","response":{"error":"ENOENT"}}}]}));
        // Large read with image attachment: stays verbatim even if re-read later
        entries.push(json!({"role":"model","parts":[{"functionCall":{"id":"m1","name":"read","args":{"path":"shot.png"}}}]}));
        entries.push(json!({"role":"user","parts":[{"functionResponse":{"id":"m1","name":"read","response":{"output":large_img},"parts":[img("aW1n")]}}]}));
        entries.extend(read_turn(
            "m2",
            "read",
            json!({"path":"shot.png"}),
            &format!("RE_READ_{}", "z".repeat(5000)),
        ));
        entries.push(json!({"role":"user","parts":[{"text":"Summarize."}]}));

        let text = join_prompts(&prompts(&entries, "")?);
        assert_eq!(text.matches(small).count(), 2, "small read was elided");
        assert!(
            text.contains("LARGE_KEEP_A_"),
            "failed later read must not supersede earlier read"
        );
        assert!(
            text.contains("LARGE_IMG_BODY_"),
            "image-bearing read must not be elided"
        );
        Ok(())
    }
}
