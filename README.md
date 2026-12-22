# pi-native-agy

Use Antigravity CLI from omp with the existing `antigravity-cli/<model>` selectors. The [omp plugin](plugin/) speaks pi-native to a local [Rust gateway](src/). The gateway runs `agy acp`; agy owns login and conversation state, while omp validates and executes workspace tools over MCP.

## Install

On Linux, install [go-task](https://taskfile.dev/), Rust with Cargo (2024 edition), [Bun](https://bun.sh/), `omp` and [Antigravity CLI](https://antigravity.google/docs/cli/acp/). Run `agy` once to sign in. The integration suite covers agy 1.5.25 and 1.6.2.

```sh
git clone https://github.com/DeprecatedLuke/pi-native-agy.git
cd pi-native-agy
task link
```

`task link` installs the plugin dependencies, builds `target/release/pi-native-agy` and runs `omp plugin link ./plugin`. **If you linked the old repository root, run `task link` again.** Keep the checkout in place and start a new omp session.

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

Tool-enabled sessions require both custom agents and MCP support in agy. The gateway registers the workspace server in `session/new` and in the agent definition, and waits for the requested tool list before sending a prompt. If agy loads the server but disables the agent's MCP tools, the gateway reports an error instead of accepting a tool-free answer.

agy can emit text and thoughts from an attempt it later discards. The gateway buffers each response until the next client tool call or the end of the turn, then checks it against agy's local `transcript_full.jsonl` before sending any content to omp. If it cannot verify the response, the request fails. Usage includes the discarded attempts.

The parent and each subagent have separate conversations. For direct pi-native calls, keep `options.sessionId` stable (`options.promptCacheKey` is the fallback). Reuse also requires the same model, effort, instructions, effective tools and matching history. Restarting the gateway loses its workers. To resume across omp restarts, keep the TCP gateway running.

The gateway keeps up to **24 idle workers**. Completed conversations expire after 10 minutes. Scoped conversations can wait up to 30 minutes for a tool result: the gateway holds the ACP permission request so agy's three-minute MCP timeout hasn't started yet. Calls already authorized by agy and anonymous waits expire after 155 seconds. Waiting and completed conversations can borrow unused slots from each other's 12-slot share. The gateway evicts anonymous waits first and favors active parents over children parked on terminal `yield` calls.

Reordering tools or schema keys does not start a new conversation. After a forced tool call, switching back to automatic selection preserves its siblings. agy applies the restored menu on the next prompt. Marked pruning or compaction keeps the original tool result in agy; an unmarked correction replays the amended history. Results over 46 KiB go through chunked ACP input before the MCP reply is released.

## Configuration

The gateway advertises the models in its compiled [catalog](models.json) that the current agy login offers. The plugin uses those prices, limits and effort levels even if its own omp package is older.

agy ACP exposes model and effort selection, but not per-request sampling or output limits. `/v1/pi/stream` returns HTTP 400 before starting a generation for explicit `maxTokens`, `temperature`, `topP`, `topK`, `minP`, `presencePenalty`, `frequencyPenalty`, `repetitionPenalty` or nonempty `stopSequences`. Omit these options to use the CLI defaults.

This also affects omp helpers that set their own limits, including automatic titles, local summaries and handoffs. Select a model that supports output limits for those jobs.

By default the plugin starts a private gateway on a Unix socket. No port or gateway token is needed. The child exits when omp closes its input.

| Variable | Purpose |
| --- | --- |
| `PI_NATIVE_AGY_BIN` | Path to the Antigravity CLI if `agy` is not on `PATH`. |
| `PI_NATIVE_AGY_SANDBOX` | `1` or `true` to run agy in bubblewrap on Linux. Off by default. |
| `PI_NATIVE_AGY_PROXY` | Path to a prebuilt Rust gateway. Otherwise the linked plugin looks in `../target/release/`, then `../target/debug/`, relative to `plugin/`. |
| `PI_NATIVE_AGY_URL` | Use an existing gateway at `http://127.0.0.1:PORT` instead of starting a child. |
| `PI_NATIVE_AGY_TOKEN` | Shared bearer token for the optional TCP gateway, separate from the agy login. |

For TCP mode, set `PI_NATIVE_AGY_TOKEN` to a fresh random value and `PI_NATIVE_AGY_URL=http://127.0.0.1:8791` in the ignored root `.env`. Start `task serve` in one terminal and use `task models` or `task run` in another. These tasks read `.env`; when launching `omp` directly, export the variables in its environment. For a process supervisor, pass the token in the environment and run `./serve` so the supervised PID belongs to the release gateway.

### Optional filesystem sandbox

Install `bubblewrap` and enable unprivileged user namespaces. If the plugin is already linked, run `task release` to rebuild its gateway. Start a new session with:

```sh
PI_NATIVE_AGY_SANDBOX=1 omp --model antigravity-cli/gemini-4-neon --thinking high
```

For TCP, start the **gateway** with `./serve --sandbox` (alias `--bwrap`) or `task serve -- --sandbox`. Setting the variable on a client cannot change an already running server. A requested sandbox never falls back to running agy directly.

Both discovery and chat workers get a private home, `/tmp`, `/work` and process list. The checkout, host home, desktop keyring and other agy sessions are not mounted. The CLI keeps network access, read-only runtime files, DNS and TLS configuration. Only omp executes workspace tools, via the worker's private MCP socket. Bubblewrap does not restrict omp itself.

The sandbox uses a temporary copy of `~/.gemini/antigravity-cli/antigravity-oauth-token`. If your login is only in the desktop keyring, run `SSH_TTY=pi-native-agy agy acp --login` once outside the sandbox. The CLI and its own tools can see the copy; token updates and worker state are discarded when the worker exits.

## Development

Run tasks from the repository root. The Rust gateway and its integration tests live in [src/](src/) and [tests/](tests/). The TypeScript package, test, compiler settings and Bun lockfile live directly in [plugin/](plugin/). Its [manifest](plugin/package.json) registers `./index.ts`.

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
- `task catalog` regenerates [models.json](models.json) from the installed omp catalog. It refuses to drop model IDs unless you run `task catalog ALLOW_MODEL_REMOVAL=1`. Review price changes and rebuild the gateway after regeneration.
- `task release` rebuilds the binary for an existing link. Restart omp to pick up the new process.
