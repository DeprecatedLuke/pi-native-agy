# pi-native-agy

Use Antigravity CLI from omp with the existing `antigravity-cli/<model>` selectors. The [omp plugin](plugin/) loads the [Rust engine](src/) directly into Bun through a [Node-API addon](native/). **No gateway process, HTTP listener or gateway token is required.** The engine runs `agy acp` for login and conversation state. A small `pi-native-agy-mcp` stdio helper connects agy to the tools that omp validates and executes.

## Install

On Linux, install [go-task](https://taskfile.dev/), Rust with Cargo (2024 edition), [Bun](https://bun.sh/), `omp` and [Antigravity CLI](https://antigravity.google/docs/cli/acp/). Run `agy` once to sign in. The integration suite covers agy 1.5.25 and 1.6.2.

```sh
git clone https://github.com/DeprecatedLuke/pi-native-agy.git
cd pi-native-agy
task link
```

`task link` installs the plugin dependencies, builds `target/release/pi-native-agy.node` and its `pi-native-agy-mcp` helper, and runs `omp plugin link ./plugin`. Keep the checkout in place and restart omp. If you previously linked the repository root, run `task link` again. Unset `PI_NATIVE_AGY_URL` and `PI_NATIVE_AGY_PROXY` to switch an existing installation to native mode.

```sh
omp models antigravity-cli --json
omp --model antigravity-cli/gemini-4-neon --thinking high
```

Use a model and effort listed for your login. To remove the link, run `task unlink` from the repository root.

## Try it without linking

```sh
task models
task run -- --model antigravity-cli/gemini-4-neon --thinking high -p 'Read the package name in Cargo.toml.'
```

These commands load [plugin/index.ts](plugin/index.ts) explicitly with other extensions disabled and use a debug build. `task run` reads your Antigravity prompt template from `~/.omp/agent/prompts/antigravity.md`. Set `PI_NATIVE_AGY_PROMPT` to an absolute path if yours lives elsewhere. The template is not bundled. The linked plugin leaves normal omp prompt settings alone.

## Tools and conversation reuse

The model sees `mcp_ide-tools_` names. omp receives its own tool names and arguments, validates the call and returns the result to the original MCP request.

| Model suffix | omp tool |
| --- | --- |
| `read_file`, `list_dir`, `read_url_content` | `read` |
| `grep_search`, `find_by_name` | `grep`, `glob` |
| `edit_file`, `write_file` | `edit`, `write` |
| `run_command`, `search_web` | `bash`, `web_search` |

`edit_file` uses `TargetFile`, `Target` and `Replacement` for a string-replacement editor. Patch editors keep their own input format. Other tools such as `task` and `wait` retain their names and schemas. Each agent sees only its enabled tools.

Tool-enabled sessions require both custom agents and MCP support in agy. The engine registers the workspace server in `session/new` and in the agent definition, and waits for the requested tool list before sending a prompt. If agy loads the server but disables the agent's MCP tools, the engine reports an error instead of accepting a tool-free answer.

agy can emit text and thoughts from an attempt it later discards. The engine buffers each response until the next client tool call or the end of the turn, then checks it against agy's local `transcript_full.jsonl` before sending any content to omp. If it cannot verify the response, the request fails. Usage includes the discarded attempts.

The parent and each subagent have separate conversations. For direct pi-native calls, keep `options.sessionId` stable (`options.promptCacheKey` is the fallback). Reuse also requires the same model, effort, instructions, effective tools and matching history. Set `PI_NATIVE_AGY_STATE_DIR` to resume completed conversations after idle eviction or restart.

The engine keeps up to **24 idle workers**. Completed conversations expire after 10 minutes. Scoped conversations can wait up to 30 minutes for a tool result: the engine holds the ACP permission request so agy's three-minute MCP timeout hasn't started yet. Calls already authorized by agy and anonymous waits expire after 155 seconds. Waiting and completed conversations can borrow unused slots from each other's 12-slot share. Anonymous waits are evicted first, and active parents take priority over children parked on terminal `yield` calls.

Reordering tools or schema keys does not start a new conversation. After a forced tool call, switching back to automatic selection preserves its siblings. agy applies the restored menu on the next prompt. Marked pruning or compaction keeps the original tool result in agy; an unmarked correction replays the amended history.

- **Tool results:** Up to 8 KiB of text goes inline. Through 46 KiB, the engine sends a UTF-8 head and tail, an omitted-byte count and a host path to the full text. That file lasts for the worker's lifetime. Existing `local://` log references and inline images survive. Larger results use chunked ACP input, as do results the engine cannot save.
- **Cold replay:** For successful writes and edits with over 4 KiB of arguments, the engine replaces large body fields with byte counts. It keeps paths, failed calls and unanswered calls intact.
- **Usage:** Sibling calls share a generation. Its tokens appear once, at the first tool boundary. The final answer reports the balance of agy's total. When the CLI's generation metadata is unavailable, the aggregate still arrives at the end.

## Configuration

The engine advertises the models in its compiled [catalog](models.json) that the current agy login offers. The plugin uses those prices, limits and effort levels even if its own omp package is older.

agy ACP exposes model and effort selection, but not per-request sampling or output limits. The plugin omits `maxTokens`, including caps generated by older omp helpers. For direct HTTP clients, `/v1/pi/stream` returns HTTP 400 before generation for explicit `maxTokens`, `temperature`, `topP`, `topK`, `minP`, `presencePenalty`, `frequencyPenalty`, `repetitionPenalty` or nonempty `stopSequences`.

The plugin and `/v1/pi/models` advertise `sideTurnCache: "never"`, `handoffSession: "live"` and `omitMaxOutputTokens: true`. On [omp 19.8.11](https://github.com/can1357/oh-my-pi/issues/23945#issuecomment-7974774347), automatic side requests that need a shared cache are skipped. Only a blocking threshold handoff at a completed turn boundary can reuse the active conversation. Manual handoffs still fork. Older hosts ignore unsupported `optionalRules`; the plugin retains the earlier fork's capability flags.

The live handoff keeps the tool inventory but enforces `toolChoice: "none"` before dispatch. **omp's transcript is authoritative.** An interrupted generation loses its checked-out worker. A completed handoff omitted from the next request fails the history check. In either case the engine can load a matching checkpoint or replay the supplied history in a new conversation, without the draft.

The default transport stays in process. Setting `PI_NATIVE_AGY_URL` selects TCP; otherwise `PI_NATIVE_AGY_PROXY` explicitly selects the legacy Unix-socket child. Neither is an automatic fallback if the addon fails to load.

| Variable | Purpose |
| --- | --- |
| `PI_NATIVE_AGY_BIN` | Path to the Antigravity CLI if `agy` is not on `PATH`. |
| `PI_NATIVE_AGY_SANDBOX` | `1` or `true` to run agy in bubblewrap on Linux. Off by default. |
| `PI_NATIVE_AGY_ADDON` | Path to `pi-native-agy.node` with `pi-native-agy-mcp` beside it. Defaults to `target/release/`, then `target/debug/`. |
| `PI_NATIVE_AGY_PROXY` | Start this standalone `pi-native-agy` binary as a private Unix-socket child instead of loading the addon. |
| `PI_NATIVE_AGY_URL` | Use an existing gateway at `http://127.0.0.1:PORT`. Requires `PI_NATIVE_AGY_TOKEN`. |
| `PI_NATIVE_AGY_TOKEN` | Shared bearer token for the optional TCP gateway, separate from the agy login. |
| `PI_NATIVE_AGY_STATE_DIR` | Absolute directory for completed conversation checkpoints. Off by default. |
| `PI_NATIVE_AGY_STATE_TTL_SECS` | Checkpoint lifetime, default `86400` (24 hours). |
| `PI_NATIVE_AGY_STATE_MAX_BYTES` | Checkpoint budget, default `536870912` (512 MiB). Oldest unlocked checkpoints are removed first. |
| `PI_NATIVE_AGY_DIAG_DIR` | Absolute directory for per-conversation JSONL with request IDs, token counts, boundary and discarded-attempt status. No prompts, tool bodies or credentials. Off by default. |

For TCP mode, set `PI_NATIVE_AGY_TOKEN` to a fresh random value and `PI_NATIVE_AGY_URL=http://127.0.0.1:8791` in the ignored root `.env`. Start `task serve` in one terminal and use `task models` or `task run` in another. These tasks read `.env`; when launching `omp` directly, export the variables in its environment. For a process supervisor, pass the token in the environment and run `./serve` so the supervised PID belongs to the release gateway.

### Optional restart recovery

```sh
export PI_NATIVE_AGY_STATE_DIR="${XDG_STATE_HOME:-$HOME/.local/state}/pi-native-agy"
omp --model antigravity-cli/gemini-4-neon --thinking high
```

Resume the same omp session. The engine checks the saved history and the latest completed agy step before `session/load`. Missing, changed, expired or corrupt state falls back to a new conversation and client replay. Pending tool calls and `:side:` requests are not checkpointed.

Direct mode keeps a manifest alongside agy's existing profile data. In sandbox mode, the checkpoint also contains the conversation database and transcript, which can include source code and tool output. Only that conversation is copied into the new worker. Checkpoints never include the CLI login file. The retention settings apply to checkpoints, not the native profile or diagnostic logs.

### Optional filesystem sandbox

Install `bubblewrap` and enable unprivileged user namespaces. Start a new session with:

```sh
PI_NATIVE_AGY_SANDBOX=1 omp --model antigravity-cli/gemini-4-neon --thinking high
```

For TCP, start the **gateway** with `./serve --sandbox` (alias `--bwrap`) or `task serve -- --sandbox`. Setting the variable on a client cannot change an already running server. A requested sandbox never falls back to running agy directly.

Both discovery and chat workers get a private home, `/tmp`, `/work` and process list. The checkout, host home, desktop keyring and other agy sessions are not mounted. The CLI keeps network access, read-only runtime files, DNS and TLS configuration. Only omp executes workspace tools, via the worker's private MCP socket. Bubblewrap does not restrict omp itself.

The sandbox uses a temporary copy of `~/.gemini/antigravity-cli/antigravity-oauth-token`. If your login is only in the desktop keyring, run `SSH_TTY=pi-native-agy agy acp --login` once outside the sandbox. The CLI and its own tools can see the copy. Changes to the login are discarded on exit, even with restart recovery enabled.

## Development

Run tasks from the repository root. The [addon](native/) and [optional HTTP server](src/main.rs) share one [engine](src/lib.rs) and [integration suite](tests/). The TypeScript package, tests, compiler settings and Bun lockfile live directly in [plugin/](plugin/). Its [manifest](plugin/package.json) registers `./index.ts`.

```sh
task setup
task check
task test
task release
```

- `task setup` uses `plugin/bun.lock` unless it finds a prepared omp checkout at `~/p/can1357/oh-my-pi-squared`. Set `OMP_ROOT` to the absolute path of another checkout to use its packages and tooling.
- `task check` runs rustfmt, Clippy, TypeScript and oxfmt. `task fmt` applies formatting.
- `task test` runs the Rust integration suites and the Bun plugin tests. The CLI tests require `agy` on `PATH` but use an isolated profile and a local fixture, not a live account.
- `task test:sandbox` runs the real CLI suite in bubblewrap and checks that both discovery and chat workers are isolated. It requires working Linux user namespaces and `bwrap` on `PATH`.
- `task catalog` regenerates [models.json](models.json) from the installed omp catalog. It refuses to drop model IDs unless you run `task catalog ALLOW_MODEL_REMOVAL=1`. Review price changes and rebuild after regeneration.
- `task release` rebuilds the addon, stdio helper and standalone binary for an existing link. Restart omp to load the new addon.
