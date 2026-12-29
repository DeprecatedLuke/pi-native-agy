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
                let mut schema = json!({"type":"object", "properties":fields, "required":required});
                canonicalize_schema(&mut schema);
                out.push(Tool {
                    name: alias.to_owned(),
                    description: description.to_owned(),
                    schema,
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
            canonicalize_schema(&mut schema);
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

fn canonicalize_string_set(value: &mut Value) {
    if let Value::Array(items) = value
        && items.iter().all(Value::is_string)
    {
        items.sort_unstable_by(|a, b| a.as_str().cmp(&b.as_str()));
        items.dedup_by(|a, b| a.as_str() == b.as_str());
    }
}

fn canonicalize_schema_inner(value: &mut Value) {
    let Value::Object(map) = value else {
        return;
    };
    for (key, child) in map.iter_mut() {
        match key.as_str() {
            // Literal data keywords: object keys are already sorted, but array
            // order and inner fields must stay semantically untouched.
            "const" | "default" | "examples" => (),
            "enum" => {
                if let Value::Array(items) = child {
                    items
                        .sort_by_cached_key(|item| serde_json::to_string(item).unwrap_or_default());
                    items.dedup();
                }
            }
            "required" => canonicalize_string_set(child),
            "dependentRequired" => {
                if let Value::Object(deps) = child {
                    for dep in deps.values_mut() {
                        canonicalize_string_set(dep);
                    }
                }
            }
            "anyOf" => {
                if let Value::Array(items) = child {
                    for item in items.iter_mut() {
                        canonicalize_schema_inner(item);
                    }
                    items
                        .sort_by_cached_key(|item| serde_json::to_string(item).unwrap_or_default());
                    items.dedup();
                }
            }
            // oneOf duplicates change validation semantics (matching both
            // duplicates fails oneOf), so sort deterministically without dedup.
            "oneOf" => {
                if let Value::Array(items) = child {
                    for item in items.iter_mut() {
                        canonicalize_schema_inner(item);
                    }
                    items
                        .sort_by_cached_key(|item| serde_json::to_string(item).unwrap_or_default());
                }
            }
            // Keyword maps whose keys are user property/definition names, not schema keywords.
            "properties" | "patternProperties" | "$defs" | "definitions" | "dependentSchemas"
            | "dependencies" => {
                if let Value::Object(subschemas) = child {
                    for sub in subschemas.values_mut() {
                        canonicalize_schema_inner(sub);
                    }
                }
            }
            "allOf" | "prefixItems" | "items" if child.is_array() => {
                for item in child.as_array_mut().unwrap() {
                    canonicalize_schema_inner(item);
                }
            }
            "items"
            | "additionalItems"
            | "additionalProperties"
            | "unevaluatedItems"
            | "unevaluatedProperties"
            | "contains"
            | "propertyNames"
            | "contentSchema"
            | "not"
            | "if"
            | "then"
            | "else" => canonicalize_schema_inner(child),
            // Unknown annotations can contain literal data, not subschemas.
            _ => (),
        }
    }
}

// A JSON Pointer into an array makes its indices observable. Preserve the
// whole schema's array order in that case, including percent-escaped pointers.
fn references_index(value: &Value) -> bool {
    match value {
        Value::Object(map) => map.iter().any(|(key, child)| {
            (matches!(key.as_str(), "$ref" | "$dynamicRef" | "$recursiveRef")
                && child
                    .as_str()
                    .and_then(|s| s.split_once('#'))
                    .is_some_and(|(_, fragment)| {
                        fragment.contains('%')
                            || fragment.split('/').any(|s| s.parse::<usize>().is_ok())
                    }))
                || references_index(child)
        }),
        Value::Array(items) => items.iter().any(references_index),
        _ => false,
    }
}

pub(crate) fn canonicalize_schema(value: &mut Value) {
    value.sort_all_objects();
    if !references_index(value) {
        canonicalize_schema_inner(value);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::prompt;

    fn decl(name: &str, schema: Value) -> Value {
        json!({
            "name": name,
            "description": "test tool",
            "parametersJsonSchema": schema
        })
    }

    #[test]
    fn canonicalization_preserves_pointer_targets_and_literal_annotations() {
        let schema = json!({
            "$defs": {"choice": {"anyOf": [{"type":"string"}, {"type":"number"}]}},
            "properties": {"enum": {"$ref":"#/$defs/choice/anyOf/0"}}
        });
        let tool = decl("select", schema.clone());
        let menu = bridge([&tool].into_iter());
        assert_eq!(menu[0].schema, schema);

        let mut annotated = json!({
            "x-data": {"required":["z", "a"], "enum":[2, 1]},
            "properties": {"enum":{"required":["z", "a"]}}
        });
        canonicalize_schema(&mut annotated);
        assert_eq!(
            annotated["x-data"],
            json!({"required":["z", "a"], "enum":[2, 1]})
        );
        assert_eq!(
            annotated["properties"]["enum"]["required"],
            json!(["a", "z"])
        );
    }

    #[test]
    fn permuting_required_enum_any_of_and_one_of_yields_identical_schema_and_key() {
        let a = decl(
            "deploy",
            json!({
                "type": "object",
                "required": ["target", "mode", "target"],
                "properties": {
                    "mode": {
                        "type": "string",
                        "enum": ["prod", "staging", "dev"]
                    },
                    "target": {
                        "anyOf": [
                            {"type": "string", "enum": ["b", "a"]},
                            {"type": "object", "required": ["z", "a"], "properties": {"z": {"type": "string"}, "a": {"type": "integer"}}}
                        ]
                    },
                    "selector": {
                        "oneOf": [
                            {"type": "integer"},
                            {"type": "string"}
                        ]
                    },
                    "mixed_enum": {
                        "enum": [true, "1", 1, null, {"b": 2, "a": 1}]
                    }
                }
            }),
        );
        let b = decl(
            "deploy",
            json!({
                "properties": {
                    "mixed_enum": {
                        "enum": [{"a": 1, "b": 2}, null, 1, "1", true]
                    },
                    "selector": {
                        "oneOf": [
                            {"type": "string"},
                            {"type": "integer"}
                        ]
                    },
                    "target": {
                        "anyOf": [
                            {"properties": {"a": {"type": "integer"}, "z": {"type": "string"}}, "required": ["a", "z"], "type": "object"},
                            {"enum": ["a", "b"], "type": "string"}
                        ]
                    },
                    "mode": {
                        "enum": ["dev", "prod", "staging"],
                        "type": "string"
                    }
                },
                "required": ["mode", "target"],
                "type": "object"
            }),
        );

        let menu_a = bridge([&a].into_iter());
        let menu_b = bridge([&b].into_iter());
        assert_eq!(menu_a.len(), 1);
        assert_eq!(menu_a[0].schema, menu_b[0].schema);
        assert_eq!(
            serde_json::to_string(&menu_a[0].schema).unwrap(),
            serde_json::to_string(&menu_b[0].schema).unwrap()
        );
        assert_eq!(
            prompt::digest(&("sess", "gemini-4-neon", "high", "sys", &menu_a)).unwrap(),
            prompt::digest(&("sess", "gemini-4-neon", "high", "sys", &menu_b)).unwrap()
        );
        // Type distinctions inside enum remain intact (1 != "1").
        let mixed = menu_a[0].schema["properties"]["mixed_enum"]["enum"]
            .as_array()
            .unwrap();
        assert!(mixed.contains(&json!(1)));
        assert!(mixed.contains(&json!("1")));
        assert_eq!(mixed.len(), 5);
        assert_eq!(menu_a[0].schema["required"], json!(["mode", "target"]));
    }

    #[test]
    fn order_sensitive_arrays_and_property_names_are_preserved() {
        let mut schema = json!({
            "type": "object",
            "properties": {
                "tuple": {
                    "type": "array",
                    "prefixItems": [
                        {"type": "object", "required": ["b", "a"]},
                        {"type": "string"}
                    ]
                },
                "default_obj": {
                    "type": "object",
                    "default": {"required": ["z", "a"], "enum": [2, 1]}
                },
                "examples_field": {
                    "type": "array",
                    "examples": [[3, 1, 2]]
                },
                "required": {
                    "type": "array",
                    "items": {"type": "string"},
                    "default": ["b", "a"]
                }
            }
        });
        canonicalize_schema(&mut schema);
        // prefixItems keeps its positional order, while inner subschemas are canonicalized.
        assert_eq!(
            schema["properties"]["tuple"]["prefixItems"][0]["required"],
            json!(["a", "b"])
        );
        assert_eq!(
            schema["properties"]["tuple"]["prefixItems"][1]["type"],
            json!("string")
        );
        // Literal data inside default / examples is never reordered.
        assert_eq!(
            schema["properties"]["default_obj"]["default"]["required"],
            json!(["z", "a"])
        );
        assert_eq!(
            schema["properties"]["default_obj"]["default"]["enum"],
            json!([2, 1])
        );
        assert_eq!(
            schema["properties"]["examples_field"]["examples"],
            json!([[3, 1, 2]])
        );
        assert_eq!(
            schema["properties"]["required"]["default"],
            json!(["b", "a"])
        );
    }

    #[test]
    fn enum_and_any_of_deduplicate_while_one_of_keeps_duplicates() {
        let mut dup = json!({
            "type": "object",
            "properties": {
                "kind": { "enum": ["b", "a", "b", 1, "1", 1] },
                "either": {
                    "anyOf": [
                        { "type": "string" },
                        { "type": "number" },
                        { "type": "string" }
                    ]
                },
                "exclusive": {
                    "oneOf": [
                        { "type": "string" },
                        { "type": "string" }
                    ]
                }
            }
        });
        let mut clean = json!({
            "type": "object",
            "properties": {
                "kind": { "enum": [1, "1", "a", "b"] },
                "either": {
                    "anyOf": [
                        { "type": "number" },
                        { "type": "string" }
                    ]
                },
                "exclusive": {
                    "oneOf": [
                        { "type": "string" },
                        { "type": "string" }
                    ]
                }
            }
        });
        canonicalize_schema(&mut dup);
        canonicalize_schema(&mut clean);
        assert_eq!(dup, clean);
        assert_eq!(
            dup["properties"]["kind"]["enum"].as_array().unwrap().len(),
            4
        );
        assert_eq!(
            dup["properties"]["either"]["anyOf"]
                .as_array()
                .unwrap()
                .len(),
            2
        );
        assert_eq!(
            dup["properties"]["exclusive"]["oneOf"]
                .as_array()
                .unwrap()
                .len(),
            2
        );
    }
}
