use anyhow::{Context, Result, ensure};
use serde::Serialize;
use serde_json::{Value, json};
use std::collections::HashSet;

// The route is part of worker identity, but never sent to MCP. A native tool
// called read_file is distinct from the adapter over omp's read tool.
#[derive(PartialEq, Serialize)]
pub struct Tool {
    pub name: String,
    pub description: String,
    pub schema: Value,
    pub route: Route,
}

#[derive(Clone, Copy, PartialEq, Serialize)]
pub enum Route {
    Native,
    ReadFile,
    ListDir,
    ReadUrl,
    Grep { skip: bool, gitignore: bool },
    Find,
    Write,
    Edit,
    NativeEdit,
    Command,
    Web,
}

pub fn bridge<'a>(tools: impl Iterator<Item = &'a Value>) -> Vec<Tool> {
    let tools: Vec<_> = tools.collect();
    let reserved: HashSet<_> = tools.iter().filter_map(|t| t["name"].as_str()).collect();
    let mut out = Vec::new();
    for tool in tools {
        let name = tool["name"].as_str().unwrap();
        let schema = &tool["parametersJsonSchema"];
        let properties = &schema["properties"];
        let has = |keys: &[&str]| keys.iter().all(|k| properties.get(*k).is_some());
        let start = out.len();
        let mut add = |alias: &str, route, description: &str, fields: Value, required: &[&str]| {
            if !reserved.contains(alias) {
                out.push(Tool {
                    name: alias.to_owned(),
                    description: description.to_owned(),
                    schema: json!({"type":"object", "properties":fields, "required":required}),
                    route,
                });
            }
        };
        match name {
            "read" if has(&["path"]) => {
                add(
                    "read_file",
                    Route::ReadFile,
                    "Read a file. Optional line numbers are 1-based and inclusive.",
                    json!({
                        "AbsolutePath":{"type":"string","description":"File path or internal URI, including any omp selector."},
                        "StartLine":{"type":"integer","minimum":1}, "EndLine":{"type":"integer","minimum":1}
                    }),
                    &["AbsolutePath"],
                );
                add(
                    "list_dir",
                    Route::ListDir,
                    "List the contents of a directory.",
                    json!({
                        "DirectoryPath":{"type":"string"}
                    }),
                    &["DirectoryPath"],
                );
                add(
                    "read_url_content",
                    Route::ReadUrl,
                    "Read content from a URL.",
                    json!({
                        "Url":{"type":"string"}
                    }),
                    &["Url"],
                );
            }
            "grep" if has(&["pattern", "path", "case"]) => {
                let skip = has(&["skip"]);
                let gitignore = has(&["gitignore"]);
                let mut fields = json!({
                    "SearchPath":{"type":"string"}, "Query":{"type":"string"},
                    "IsRegex":{"type":"boolean"}, "CaseInsensitive":{"type":"boolean"},
                    "Includes":{"type":"array","items":{"type":"string"},"description":"File globs; prefix exclusions with !."}
                });
                if skip {
                    fields["skip"] = json!({"type":"integer","minimum":0,"description":"Number of matching files to skip."});
                }
                if gitignore {
                    fields["gitignore"] = json!({"type":"boolean"});
                }
                add(
                    "grep_search",
                    Route::Grep { skip, gitignore },
                    "Search file contents under SearchPath. Query is literal unless IsRegex is true.",
                    fields,
                    &["SearchPath", "Query"],
                );
            }
            "glob" if has(&["path"]) => {
                add(
                    "find_by_name",
                    Route::Find,
                    "Find files and directories matching a glob below SearchDirectory.",
                    json!({
                        "SearchDirectory":{"type":"string"}, "Pattern":{"type":"string"}
                    }),
                    &["SearchDirectory", "Pattern"],
                );
            }
            "write" if has(&["path", "content"]) => {
                add(
                    "write_file",
                    Route::Write,
                    "Create or replace a file with CodeContent.",
                    json!({
                        "TargetFile":{"type":"string"}, "CodeContent":{"type":"string"}
                    }),
                    &["TargetFile", "CodeContent"],
                );
            }
            "edit" if has(&["path", "old_string", "new_string", "replace_all"]) => {
                add(
                    "edit_file",
                    Route::Edit,
                    "Replace exact text, including whitespace. Target must be unique unless AllowMultiple is true.",
                    json!({
                        "TargetFile":{"type":"string"}, "Target":{"type":"string"},
                        "Replacement":{"type":"string"}, "AllowMultiple":{"type":"boolean"}
                    }),
                    &["TargetFile", "Target", "Replacement"],
                );
            }
            "bash" if has(&["command"]) => {
                add(
                    "run_command",
                    Route::Command,
                    "Run a shell command, optionally in Cwd.",
                    json!({
                        "CommandLine":{"type":"string"}, "Cwd":{"type":"string"}
                    }),
                    &["CommandLine"],
                );
            }
            "web_search" if has(&["query"]) => {
                add(
                    "search_web",
                    Route::Web,
                    "Search the web, optionally restricting results to a domain.",
                    json!({
                        "query":{"type":"string"}, "domain":{"type":"string"}
                    }),
                    &["query"],
                );
            }
            _ => (),
        }
        if out.len() == start {
            // Patch and hashline editors require their own grammar, not a
            // fabricated old_string replacement. Preserve the schema verbatim.
            let native_edit = name == "edit"
                && (has(&["input"]) || has(&["path", "edits"]))
                && !reserved.contains("edit_file");
            let mut schema = schema.clone();
            schema.sort_all_objects();
            out.push(Tool {
                name: if native_edit { "edit_file" } else { name }.to_owned(),
                description: tool["description"].as_str().unwrap_or_default().to_owned(),
                schema,
                route: if native_edit {
                    Route::NativeEdit
                } else {
                    Route::Native
                },
            });
        }
    }
    // omp can rebuild the same enabled set in a different iteration order.
    // Keep both the worker key and the actual MCP declaration order stable.
    out.sort_unstable_by(|a, b| a.name.cmp(&b.name));
    out
}

fn under(root: &str, pattern: &str) -> String {
    let root = root.trim_end_matches('/');
    let mut prefix = if root == "." {
        String::new()
    } else {
        format!("{root}/")
    };
    if !pattern.contains('/') {
        prefix.push_str("**/");
    }
    prefix.push_str(pattern.trim_start_matches('/'));
    prefix
}

fn search_paths(root: &str, includes: &Value) -> Result<String> {
    if includes.is_null() {
        return Ok(root.to_owned());
    }
    let mut paths = Vec::new();
    let mut exclude = Vec::new();
    for glob in includes.as_array().context("Expected Includes array")? {
        let glob = glob.as_str().context("Expected a glob string")?;
        if glob.starts_with('!') {
            exclude.push(glob.to_owned());
        } else if !glob.is_empty() {
            paths.push(under(root, glob));
        }
    }
    if paths.is_empty() {
        paths.push(root.to_owned());
    }
    paths.extend(exclude);
    Ok(paths.join(";"))
}

fn literal(text: &str) -> String {
    let mut escaped = String::with_capacity(text.len());
    for c in text.chars() {
        if r".*+?^${}()|[]\".contains(c) {
            escaped.push('\\');
        }
        escaped.push(c);
    }
    escaped
}

impl Route {
    pub fn translate<'a>(self, name: &'a str, args: &Value) -> Result<(&'a str, Value)> {
        let text = |key: &str| {
            args[key]
                .as_str()
                .with_context(|| format!("{name}: expected {key} string"))
        };
        let flag = |key: &str| -> Result<bool> {
            if args[key].is_null() {
                return Ok(false);
            }
            args[key]
                .as_bool()
                .with_context(|| format!("{name}: expected {key} boolean"))
        };
        Ok(match self {
            Self::Native => (name, args.clone()),
            Self::NativeEdit => ("edit", args.clone()),
            Self::ReadFile => {
                let mut path = text("AbsolutePath")?.to_owned();
                let line = |key: &str| -> Result<Option<u64>> {
                    if args[key].is_null() {
                        return Ok(None);
                    }
                    Ok(Some(
                        args[key]
                            .as_u64()
                            .filter(|n| *n > 0)
                            .with_context(|| format!("Invalid {key}"))?,
                    ))
                };
                let (start, end) = (line("StartLine")?, line("EndLine")?);
                if start.is_some() || end.is_some() {
                    let start = start.unwrap_or(1);
                    ensure!(end.is_none_or(|n| n >= start), "EndLine precedes StartLine");
                    path.push_str(&format!(":{start}-"));
                    if let Some(n) = end {
                        path.push_str(&n.to_string());
                    }
                }
                ("read", json!({"path":path}))
            }
            Self::ListDir => ("read", json!({"path":text("DirectoryPath")?})),
            Self::ReadUrl => ("read", json!({"path":text("Url")?})),
            Self::Grep { skip, gitignore } => {
                let q = text("Query")?;
                let pattern = if flag("IsRegex")? {
                    q.to_owned()
                } else {
                    literal(q)
                };
                let path = search_paths(text("SearchPath")?, &args["Includes"])?;
                let mut out = json!({"pattern":pattern,"path":path});
                if flag("CaseInsensitive")? {
                    out["case"] = json!(false);
                }
                if skip && !args["skip"].is_null() {
                    out["skip"] = json!(args["skip"].as_u64().context("Invalid grep skip")?);
                }
                if gitignore && !args["gitignore"].is_null() {
                    out["gitignore"] = json!(flag("gitignore")?);
                }
                ("grep", out)
            }
            Self::Find => (
                "glob",
                json!({"path":under(text("SearchDirectory")?,text("Pattern")?)}),
            ),
            Self::Write => (
                "write",
                json!({"path":text("TargetFile")?,"content":text("CodeContent")?}),
            ),
            Self::Edit => {
                let mut out = json!({"path":text("TargetFile")?,"old_string":text("Target")?,"new_string":text("Replacement")?});
                if flag("AllowMultiple")? {
                    out["replace_all"] = json!(true);
                }
                ("edit", out)
            }
            Self::Command => {
                let cmd = text("CommandLine")?;
                // The entire compound command must depend on cd succeeding.
                let command = match args["Cwd"].as_str().filter(|v| !v.is_empty()) {
                    Some(cwd) => format!("cd '{}' && {{\n{cmd}\n}}", cwd.replace('\'', "'\\''")),
                    None => cmd.to_owned(),
                };
                ("bash", json!({"command":command}))
            }
            Self::Web => {
                let mut query = text("query")?.to_owned();
                if let Some(domain) = args["domain"].as_str().filter(|v| !v.is_empty()) {
                    query.push_str(" site:");
                    query.push_str(domain);
                }
                ("web_search", json!({"query":query}))
            }
        })
    }
}
