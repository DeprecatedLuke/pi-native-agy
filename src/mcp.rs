use crate::tools::{Route, Tool};
use anyhow::{Context, Result, bail, ensure};
use serde_json::{Value, json};
use std::{
    collections::{HashMap, HashSet},
    fs, io,
    path::Path,
    sync::Arc,
};
use tokio::{
    io::{AsyncBufReadExt, AsyncWriteExt, BufReader},
    net::{UnixListener, UnixStream},
    sync::{mpsc, oneshot, watch},
    task::{JoinHandle, JoinSet},
};

// agy qualifies each bare MCP tool as mcp_<server>_<tool>.
const SERVER_NAME: &str = "ide-tools";
pub const TOOL_PREFIX: &str = "mcp_ide-tools_";

pub fn client_tool(name: &str) -> Option<&str> {
    name.strip_prefix(TOOL_PREFIX)
}

/// A child launched by agy as a stdio MCP server. Neither the session ID nor
/// any login material needs to cross the command line.
pub fn stdio(path: &Path) -> Result<()> {
    // Do not use splice-backed io::copy: blocking on the next socket read
    // while holding the pipe lock can stall the CLI after a partial read.
    fn shuttle(mut from: impl io::Read, mut to: impl io::Write) -> io::Result<()> {
        let mut buf = [0; 16 * 1024];
        loop {
            let n = from.read(&mut buf)?;
            if n == 0 {
                return Ok(());
            }
            to.write_all(&buf[..n])?;
            to.flush()?;
        }
    }
    let socket = std::os::unix::net::UnixStream::connect(path)?;
    let mut write = socket.try_clone()?;
    std::thread::spawn(move || {
        let _ = shuttle(io::stdin().lock(), &mut write);
        let _ = write.shutdown(std::net::Shutdown::Both);
    });
    shuttle(socket, io::stdout().lock())?;
    Ok(())
}

pub struct Call {
    pub name: String,
    pub args: Value,
    pub session: Option<String>,
    pub reply: oneshot::Sender<Value>,
}

type Inventory = Arc<Vec<Value>>;

fn inventory(definitions: &[Tool]) -> Inventory {
    Arc::new(
        definitions
            .iter()
            .map(|d| {
                json!({
                    "name":d.name,"description":d.description,"inputSchema":d.schema,
                    "_meta":{"antigravity/alwaysLoad":true}
                })
            })
            .collect(),
    )
}

pub struct Bridge {
    calls: mpsc::Receiver<Call>,
    server: JoinHandle<()>,
    tools: watch::Sender<Inventory>,
    listed: watch::Receiver<Option<Inventory>>,
    agent_listed: watch::Receiver<Option<Inventory>>,
    pub session_servers: Vec<Value>,
    pub routes: HashMap<String, Route>,
}

impl Drop for Bridge {
    fn drop(&mut self) {
        self.server.abort();
    }
}

impl Bridge {
    pub fn install(dir: &Path, definitions: &[Tool], sandboxed: bool) -> Result<Self> {
        let path = dir.join("client.sock");
        let listener = UnixListener::bind(&path).context("Cannot open private MCP socket")?;
        let routes = definitions
            .iter()
            .map(|d| (d.name.clone(), d.route))
            .collect();
        let mut agent = String::from(
            "---\nname: pi-native-agy\ndescription: Workspace agent for the pi-native client\nmainAgent: true\nsubagent: false\ntools: []\nexcludeDefaultComponents: true\ninheritCustomizations: false\n",
        );
        // A private PID namespace cannot resolve the host's /proc/<pid>/exe.
        // Both paths refer to the running gateway image, even after a rebuild.
        let (program, socket) = if sandboxed {
            (
                Path::new(crate::sandbox::BRIDGE).to_owned(),
                Path::new(crate::sandbox::CWD).join("client.sock"),
            )
        } else {
            #[cfg(target_os = "linux")]
            let program = std::path::PathBuf::from(format!("/proc/{}/exe", std::process::id()));
            #[cfg(not(target_os = "linux"))]
            let program = std::env::current_exe()?;
            // agy persists the agent's MCP commands across session/load. Both
            // the gateway PID and scratch directory change on restart. Resolve
            // them from the new worker's private cwd, not the retired worker.
            if !definitions.is_empty() {
                std::os::unix::fs::symlink(program, dir.join("bridge"))?;
            }
            ("./bridge".into(), "client.sock".into())
        };
        // session/new preloads the server before the first model request, even
        // when agy loads agent customizations in the background. 1.5 also
        // requires the same name in the agent's own allowlist.
        let mut session_servers = Vec::new();
        let agents = dir.join(".agents/agents");
        fs::create_dir_all(&agents)?;
        // Even a disabled agent MCP feature completes the ACP preload, then
        // strips the tools. Only the agent can start this empty inventory.
        let probe = UnixListener::bind(agents.join("check.sock"))?;
        if !definitions.is_empty() {
            let args = json!(["--mcp", socket]);
            session_servers
                .push(json!({"name":SERVER_NAME,"command":program,"args":args,"env":[]}));
            let program = serde_json::to_string(&program)?;
            agent.push_str(&format!(
                "mcpServers:\n  - name: {SERVER_NAME}\n    command: {program}\n    args: {args}\n"
            ));
            let path = socket.with_file_name(".agents").join("agents/check.sock");
            let check_args = json!(["--mcp", path]);
            agent.push_str(&format!(
                "  - name: pi-check\n    command: {program}\n    args: {check_args}\n"
            ));
            agent.push_str(&format!(
                "---\nUse the client's {TOOL_PREFIX} tools for workspace actions. The workspace is managed by the client.\n"
            ));
        } else {
            agent.push_str("---\nThe workspace is managed by the client.\n");
        }
        let (agent_ready, agent_listed) = watch::channel(None);
        fs::write(agents.join("pi-native-agy.md"), agent)?;
        let (tx, calls) = mpsc::channel(16);
        let (tools, current) = watch::channel(inventory(definitions));
        let (ready, listed) = watch::channel(None);
        let server = tokio::spawn(async move {
            let mut tasks = JoinSet::new();
            let (empty, _) = watch::channel(inventory(&[]));
            loop {
                tokio::select! {
                    result = listener.accept() => {
                        let Ok((conn,_))=result else {break};
                        if tasks.len()<4 {tasks.spawn(serve(conn,current.clone(),tx.clone(),ready.clone()));}
                    },
                    result = probe.accept() => {
                        let Ok((conn,_))=result else {break};
                        if tasks.len()<4 {tasks.spawn(serve(conn,empty.subscribe(),tx.clone(),agent_ready.clone()));}
                    },
                    _=tasks.join_next(), if !tasks.is_empty()=>(),
                }
            }
        });
        Ok(Self {
            calls,
            server,
            tools,
            listed,
            agent_listed,
            session_servers,
            routes,
        })
    }

    pub async fn check_agent(&mut self) -> Result<()> {
        if !self.routes.is_empty() {
            tokio::time::timeout(
                std::time::Duration::from_secs(3),
                self.agent_listed.wait_for(Option::is_some),
            )
            .await
            .context("agy did not enable MCP tools for the pi-native-agy agent; check MCP customization availability")?
            .context("MCP bridge stopped")?;
        }
        Ok(())
    }

    pub async fn ready(&mut self) -> Result<()> {
        let current = self.tools.borrow().clone();
        if current.is_empty() {
            return Ok(());
        }
        tokio::time::timeout(
            std::time::Duration::from_secs(5),
            self.listed
                .wait_for(|seen| seen.as_ref().is_some_and(|v| Arc::ptr_eq(v, &current))),
        )
        .await
        .context("agy did not preload the requested MCP tool list")?
        .context("MCP bridge stopped")?;
        Ok(())
    }

    // Keep the tool reply parked until agy has fetched the expanded menu.
    // Only one worker owns the connection and can change its inventory.
    pub async fn expand(&mut self, definitions: &[Tool]) -> Result<()> {
        self.tools
            .send(inventory(definitions))
            .context("MCP bridge stopped")?;
        self.ready().await?;
        self.routes
            .extend(definitions.iter().map(|d| (d.name.clone(), d.route)));
        Ok(())
    }

    pub async fn next(&mut self) -> Result<Call> {
        self.calls.recv().await.context("MCP bridge stopped")
    }
}

async fn serve(
    conn: UnixStream,
    mut tools: watch::Receiver<Inventory>,
    tx: mpsc::Sender<Call>,
    listed: watch::Sender<Option<Inventory>>,
) -> Result<()> {
    let (read, mut write) = conn.into_split();
    let mut lines = BufReader::new(read).lines();
    let mut active = HashSet::new();
    let mut replies = JoinSet::new();
    tools.mark_unchanged();
    loop {
        let mut delivered = None;
        let (id, body) = tokio::select! {
            changed=tools.changed()=>{
                changed.context("MCP bridge stopped")?;
                write.write_all(b"{\"jsonrpc\":\"2.0\",\"method\":\"notifications/tools/list_changed\"}\n").await?;
                continue;
            }
            value=replies.join_next(), if !replies.is_empty()=>{
                let Some(Ok((id,Ok(output))))=value else {bail!("MCP call abandoned")};
                active.remove(&id);
                (id,json!({"result":output}))
            },
            line=lines.next_line()=>{
                let Some(line)=line? else {return Ok(())};
                ensure!(line.len()<=32*1024*1024,"MCP frame too large");
                let mut msg:Value=serde_json::from_str(&line)?;
                let id=msg["id"].take();
                if id.is_null(){continue;}
                let p=&msg["params"];
                let body=match msg["method"].as_str(){
                    Some("initialize")=>json!({"result":{"protocolVersion":p["protocolVersion"],"capabilities":{"tools":{"listChanged":true}},"serverInfo":{"name":SERVER_NAME,"version":env!("CARGO_PKG_VERSION")}}}),
                    Some("ping")=>json!({"result":{}}),
                    Some("tools/list")=>{
                        let snapshot = tools.borrow_and_update().clone();
                        let result = json!({"result":{"tools":*snapshot}});
                        delivered = Some(snapshot);
                        result
                    },
                    Some("tools/call")=>{
                        ensure!(active.len()<64 && active.insert(id.clone()),"Duplicate or excessive MCP request");
                        let name=p["name"].as_str().context("Missing MCP tool name")?.to_owned();
                        let args=p.get("arguments").cloned().unwrap_or_else(||json!({}));
                        ensure!(args.is_object() && tools.borrow().iter().any(|d|d["name"]==name),"Invalid MCP tool call");
                        let session=p["_meta"]["antigravity.google/conversation_id"].as_str().map(str::to_owned);
                        let (reply,rx)=oneshot::channel();
                        tx.send(Call{name,args,session,reply}).await.context("Expired MCP session")?;
                        replies.spawn(async move {(id,rx.await)});
                        continue;
                    },
                    _=>json!({"error":{"code":-32601,"message":"Method not available"}}),
                };
                (id,body)
            }
        };
        let mut msg = json!({"jsonrpc":"2.0","id":id});
        if let Value::Object(fields) = body {
            msg.as_object_mut().unwrap().extend(fields);
        }
        let mut data = serde_json::to_vec(&msg)?;
        data.push(b'\n');
        write.write_all(&data).await?;
        if let Some(snapshot) = delivered {
            listed.send_replace(Some(snapshot));
        }
    }
}
