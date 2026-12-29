# pi-native-agy

Use Antigravity CLI from omp with the existing `antigravity-cli/<model>` selectors. The [omp plugin](plugin/) loads the [Rust engine](src/) directly into Bun through a [Node-API addon](native/). The engine runs `agy acp` for login and conversation state. A small `pi-native-agy-mcp` stdio helper connects agy to the tools that omp validates and executes.

## Install

On Linux, install [go-task](https://taskfile.dev/), Rust through [rustup](https://rustup.rs/) (it fetches the pinned nightly), [Bun](https://bun.sh/), [bubblewrap](https://github.com/containers/bubblewrap), `omp` and [Antigravity CLI](https://antigravity.google/docs/cli/acp/). Sign in once with `SSH_TTY=pi-native-agy agy acp --login`, which stores the login in a file the [sandbox](#filesystem-sandbox) can use. The integration suite covers agy 1.5.25, 1.6.2 and 1.6.4.

```sh
git clone https://github.com/DeprecatedLuke/pi-native-agy.git
cd pi-native-agy
task link
```

`task link` installs the plugin dependencies, builds `target/release/pi-native-agy.node` and its `pi-native-agy-mcp` helper, and runs `omp plugin link ./plugin`. Keep the checkout in place and restart omp. If you previously linked the repository root, run `task link` again.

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

The parent and each subagent have separate conversations. Bun threads in one process share an engine when the MCP helper path, arguments and environment match. A subagent can resume on another thread without replaying its history. The engine looks up omp's `sessionId` (or `promptCacheKey` if absent), then checks the model, effort, instructions, effective tools and history. Set `PI_NATIVE_AGY_STATE_DIR` to resume completed conversations after idle eviction or restart.

Each engine keeps up to **48 idle workers**. Completed main and subagent conversations stay available for an hour by default (`PI_NATIVE_AGY_IDLE_TTL_SECS`). They can wait up to 30 minutes for a tool result when the engine holds the ACP permission request, before agy's three-minute MCP timeout starts. Waiting and completed conversations can borrow unused slots from each other's share. Active parents take priority over children parked on terminal `yield` calls, and primary or larger-context completed conversations take priority over smaller completed subagents during eviction.

Completed one-shot side requests release their workers immediately. Interactive side conversations (`:side:conversation:`) keep the idle TTL (`PI_NATIVE_AGY_IDLE_TTL_SECS`) while remaining evicted before main and subagent sessions and skipping disk checkpoints. Anonymous waits and calls already authorized by agy expire after 155 seconds.

Reordering tools or schema keys does not start a new conversation. After a forced tool call, switching back to automatic selection preserves its siblings. agy applies the restored menu on the next prompt. Marked pruning, compaction and `collapsedStub` keep the original tool result in agy. When omp removes images to fit its provider budget, the engine checks the omission markers, remaining images and text against the original history. An unmarked correction replays the amended history.

- **Tool results:** Up to 8 KiB of text goes inline. Larger text results stay on the MCP path as a UTF-8 head and tail, an omitted-byte count and a host path (`result-*.log`) to the full text; that file lasts for the worker's lifetime and is removed on idle eviction or restart. Existing `local://` log references and inline images up to 8 KiB (base64) survive on MCP. Oversized inline images, results the engine cannot save to disk and mid-park user messages use chunked ACP steering input.
- **Cold replay:** For successful writes and edits with over 4 KiB of arguments, the engine replaces large body fields with byte counts. When a later read returns the same text as an earlier one of over 4 KiB, the earlier copy becomes a byte count and a reference to the later read. Paths, changed reads, failed calls and unanswered calls stay intact.
- **Usage:** Sibling calls share a generation. Its tokens appear once, at the first tool boundary. The final answer reports the balance of agy's total. When the CLI's generation metadata is unavailable, the aggregate still arrives at the end.

## Configuration

The engine advertises the models in its compiled [catalog](models.json) that the current agy login offers. The plugin uses those prices, limits and effort levels even if its own omp package is older.

agy ACP exposes model and effort selection, but not per-request sampling or output limits. The plugin omits `maxTokens`, including caps generated by older omp helpers. The engine rejects explicit `maxTokens`, `temperature`, `topP`, `topK`, `minP`, `presencePenalty`, `frequencyPenalty`, `repetitionPenalty` and nonempty `stopSequences` before generation.

The plugin advertises `sideTurnCache: "never"`, `handoffSession: "live"` and `omitMaxOutputTokens: true`. On [omp 19.8.11](https://github.com/can1357/oh-my-pi/issues/23945#issuecomment-7974774347), automatic side requests that need a shared cache are skipped. Only a blocking threshold handoff at a completed turn boundary can reuse the active conversation. Manual handoffs still fork. Older hosts ignore unsupported `optionalRules`; the plugin retains the earlier fork's capability flags.

The live handoff keeps the tool inventory but enforces `toolChoice: "none"` before dispatch, reusing either a completed worker or a parked worker with no unpublished sibling calls (answering the pending tool call while steering the handoff prompt). When no matching live worker is available, a `toolChoice: "none"` handoff can restore a matching full-tool disk checkpoint (read-only in sandboxed mode without clobbering the saved tip). A side handoff or `/btw` can instead use ACP `session/fork` from the matching main conversation, even while a tool waits for permission. In the sandbox, a copy of the last completed turn is tried first: it keeps the conversation and session IDs the provider caches by, with request IDs of its own. Only the new suffix is sent as client input. The fork gets a separate worker and bridge; a pending tool stays on the main worker. Native prefix reuse does not guarantee a provider cache hit.

**omp's transcript is authoritative.** The engine pins a read-only view of the last completed response or held permission for each scoped conversation (up to 48 views and 512 MiB of logical database size). Cancellation or failure drops the running worker, not its previous view. A matching next request can fork that view without inheriting the failed draft. If the history changed, the view expired, or the CLI cannot verify the fork, the engine falls back to a matching checkpoint or client replay. It never retries a generation on its own.

| Variable | Purpose |
| --- | --- |
| `PI_NATIVE_AGY_BIN` | Path to the Antigravity CLI if `agy` is not on `PATH`. |
| `PI_NATIVE_AGY_ACCOUNTS_DIR` | Directory with one agy home per account. See [several accounts](#several-accounts). |
| `PI_NATIVE_AGY_UNSAFE` | `1` or `true` to run agy without its [bubblewrap sandbox](#filesystem-sandbox). Required outside Linux and where bubblewrap cannot start. |
| `PI_NATIVE_AGY_ADDON` | Path to `pi-native-agy.node` with `pi-native-agy-mcp` beside it. Defaults to `target/release/`, then `target/debug/`. |
| `PI_NATIVE_AGY_IDLE_TTL_SECS` | Idle lifetime of completed main, subagent and interactive side conversations, default `3600` (range `0` to `86400`). Does not extend MCP timeouts. |
| `PI_NATIVE_AGY_IDLE_LIMIT` | Idle agy processes to keep per login, default `48` (range `1` to `1024`). Lower it when memory is short. |
| `PI_NATIVE_AGY_STATE_DIR` | Absolute directory for completed conversation checkpoints. Off by default. |
| `PI_NATIVE_AGY_STATE_TTL_SECS` | Checkpoint lifetime, default `86400` (24 hours). |
| `PI_NATIVE_AGY_STATE_MAX_BYTES` | Checkpoint budget, default `536870912` (512 MiB). Oldest unlocked checkpoints are removed first. |
| `PI_NATIVE_AGY_DIAG_DIR` | Absolute directory for per-conversation JSONL with request IDs, token counts, boundary and discarded-attempt status. No prompts, tool bodies or credentials. Off by default. |

`task models` and `task run` read the ignored root `.env`. When starting `omp` directly, export the variables in its environment.

### Several accounts

Set `PI_NATIVE_AGY_ACCOUNTS_DIR` to use more than one login, for example in an omp auth gateway. Each subdirectory is the home of one login. Name it after the account's email address:

```sh
export PI_NATIVE_AGY_ACCOUNTS_DIR="$HOME/.local/share/pi-native-agy/accounts"
mkdir -p "$PI_NATIVE_AGY_ACCOUNTS_DIR/me@example.com"
HOME="$PI_NATIVE_AGY_ACCOUNTS_DIR/me@example.com" SSH_TTY=pi-native-agy agy acp --login
```

omp keeps a session on one account and moves it to another when agy reports an exhausted quota or a failed login. A quota error blocks only the requested model on that account. omp lists the directory every minute, so adding or removing an account needs no restart. The process's own agy login is not used while the variable is set, and logins for `antigravity-cli` stored in omp must be removed.

The plugin never contacts Google's sign-in or quota endpoints. agy renews each login in its own home, and omp's usage reports come from `agy -p /usage`, which starts no conversation.

### Optional restart recovery

```sh
export PI_NATIVE_AGY_STATE_DIR="${XDG_STATE_HOME:-$HOME/.local/state}/pi-native-agy"
omp --model antigravity-cli/gemini-4-neon --thinking high
```

Resume the same omp session. The engine checks the saved history and the latest completed agy step before `session/load`. Missing, changed, expired or corrupt state falls back to a new conversation and client replay. Pending tool calls and `:side:` requests are not checkpointed.

Outside the sandbox, a checkpoint contains a manifest that references agy's existing profile. A recovered fork uses a temporary profile and stays process-local in this mode. In sandbox mode, the checkpoint also contains the conversation database and transcript, which can include source code and tool output. Only that conversation is copied into the new worker. Checkpoints never include the CLI login file. The retention settings apply to checkpoints, not the native profile or diagnostic logs.

### Filesystem sandbox

agy runs in bubblewrap for model discovery, chat and `/usage`. This needs `bwrap` on `PATH` and unprivileged user namespaces. If bubblewrap cannot start, the request fails rather than running agy directly.

Each worker gets a private home, `/tmp`, `/work` and process list. The checkout, host home, desktop keyring and other agy sessions are not mounted. The CLI keeps network access, read-only runtime files, DNS and TLS configuration. Only omp executes workspace tools, via the worker's private MCP socket. Bubblewrap does not restrict omp itself.

The sandbox uses a temporary copy of `~/.gemini/antigravity-cli/antigravity-oauth-token`. If your login is only in the desktop keyring, run `SSH_TTY=pi-native-agy agy acp --login` once outside the sandbox. The CLI and its own tools can see the copy. Changes to the login are discarded on exit, even with restart recovery enabled.

To run agy without the sandbox, for example in a container that is already isolated or outside Linux:

```sh
PI_NATIVE_AGY_UNSAFE=1 omp --model antigravity-cli/gemini-4-neon --thinking high
```

agy and its own tools then have your user's access to files, and the desktop keyring login works.

## Development

Run tasks from the repository root. The [addon](native/) wraps the [Rust engine](src/lib.rs). The TypeScript package, tests, compiler settings and Bun lockfile live directly in [plugin/](plugin/). Its [manifest](plugin/package.json) registers `./index.ts`.

```sh
task setup
task check
task test
task release
```

- `task setup` uses `plugin/bun.lock` unless it finds a prepared omp checkout at `~/p/can1357/oh-my-pi-squared`. Set `OMP_ROOT` to the absolute path of another checkout to use its packages and tooling.
- `task check` runs rustfmt, Clippy, TypeScript and oxfmt. `task fmt` applies formatting.
- `task test` runs the [Rust integration suites](tests/) and Bun plugin tests. The Rust tests call the engine directly. They require `agy` on `PATH` but use an isolated profile and a loopback model fixture, not a live account.
- `task test:sandbox` runs the real CLI suite in bubblewrap and checks that both discovery and chat workers are isolated. It requires working Linux user namespaces and `bwrap` on `PATH`.
- `task catalog` regenerates [models.json](models.json) from the installed omp catalog. It refuses to drop model IDs unless you run `task catalog ALLOW_MODEL_REMOVAL=1`. Review price changes and rebuild after regeneration.
- `task release` rebuilds the addon and its stdio helper for an existing link. Restart omp to load the new addon.
