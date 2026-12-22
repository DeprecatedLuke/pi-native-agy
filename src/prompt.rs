use anyhow::{Context, Result, bail, ensure};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::{io::Write, path::Path};

pub type Fingerprint = [u8; 32];

pub fn digest(value: &impl serde::Serialize) -> Result<Fingerprint> {
    let mut hash = Sha256::new();
    serde_json::to_writer(&mut hash, value)?;
    Ok(hash.finalize().into())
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
const VERBATIM_BYTES: usize = 46 * 1024;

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
    // Retain the existing lossless chunked path for very large results
    // and use it as a fallback when the host cannot keep a recovery file.
    let preview;
    let text = if text.len() > VERBATIM_BYTES {
        return Ok(None);
    } else if text.len() > INLINE_BYTES {
        let Some(short) = excerpt(dir, text) else {
            return Ok(None);
        };
        preview = short;
        &preview
    } else {
        text
    };
    let mut blocks = vec![json!({"type":"text","text":text})];
    for part in reply["parts"].as_array().into_iter().flatten() {
        blocks.push(image(part)?);
    }
    Ok(Some(
        json!({"content":blocks,"isError":result.get("error").is_some()}),
    ))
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
        || call["args"].to_string().len() <= 4096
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
    fn part(&mut self, part: &Value, reply: Option<&Value>) -> Result<()> {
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
            self.append(
                result
                    .get("error")
                    .unwrap_or(&result["output"])
                    .as_str()
                    .context("Missing tool result text")?,
            );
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
            b.part(part, reply)?;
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
