import { existsSync, mkdirSync, mkdtempSync, readFileSync, rmSync, writeFileSync } from "node:fs";
import { createRequire } from "node:module";
import { dirname, join, resolve } from "node:path";
import type { Model } from "@oh-my-pi/pi-ai";
import type { ExtensionAPI } from "@oh-my-pi/pi-coding-agent";

const D = "$";
const acp = String.raw`#!/bin/sh
session_id="5eaf8123-084e-4332-b613-cda8c86708bf"
account=""
offer="gemini-4-neon-high"
token="$HOME/.gemini/antigravity-cli/antigravity-oauth-token"
if [ -r "$token" ]; then
  IFS='|' read -r account offer < "$token" || :
  [ -n "$offer" ] || offer="gemini-4-neon-high"
fi
for arg in "$@"; do
  if [ "$arg" = "/usage" ]; then
    if [ "$account" = "b@example.com" ]; then
      printf '%s\n%s\n' 'not signed in' 'https://accounts.example/sign-in' >&2
      exit 1
    fi
    printf 'Gemini Models\tWeekly Limit Remaining\t79%%\t2027-01-01T14:08:27Z\n'
    printf 'Claude and GPT models\tFive Hour Limit Remaining\t0%%\t2026-12-28T02:43:32Z\n'
    exit 0
  fi
done
step_index=0
logs="$HOME/.gemini/antigravity-cli/brain/$session_id/.system_generated/logs"
while IFS= read -r line; do
  id=${D}{line#*\"id\":}
  id=${D}{id%%,*}
  id=${D}{id%%\}*}
  case "$line" in
    *'"method":"initialize"'*)
      printf '{"jsonrpc":"2.0","id":%s,"result":{"protocolVersion":1,"agentCapabilities":{}}}\n' "$id"
      ;;
    *'"method":"session/new"'*)
      printf '{"jsonrpc":"2.0","id":%s,"result":{"sessionId":"%s","configOptions":[{"id":"model","currentValue":"%s","options":[{"value":"%s"}]}]}}\n' "$id" "$session_id" "$offer" "$offer"
      ;;
    *'"method":"session/prompt"'*)
      text=${D}{line#*\"text\":\"}
      text=${D}{text%%\"*}
      if [ "$text" = "hold" ]; then
        printf 'held\n' > "$logs/held"
        while IFS= read -r _; do :; done
        exit 0
      fi
      step_index=$((step_index + 1))
      printf '{"type":"PLANNER_RESPONSE","step_index":%s,"status":"DONE","content":"received: %s"}\n' "$step_index" "$text" >> "$logs/transcript_full.jsonl"
      printf '{"jsonrpc":"2.0","method":"session/update","params":{"sessionId":"%s","update":{"sessionUpdate":"agent_message_chunk","content":{"type":"text","text":"received: %s"}}}}\n' "$session_id" "$text"
      printf '{"jsonrpc":"2.0","id":%s,"result":{"stopReason":"end_turn"}}\n' "$id"
      ;;
    *'"method":"session/cancel"'*)
      ;;
    *)
      printf '{"jsonrpc":"2.0","id":%s,"error":{"code":-32601,"message":"Unexpected method"}}\n' "$id"
      ;;
  esac
done
`;

function bwrapShim(home: string, realBwrap: string): string {
  const q = (value: string) => `'${value.replaceAll("'", "'\\''")}'`;
  return `#!/bin/sh
if [ -d antigravity-cli/brain ]; then
  mkdir -p antigravity-cli/brain/5eaf8123-084e-4332-b613-cda8c86708bf/.system_generated/logs
  printf '%s\\n' "$PWD" >> ${q(join(home, "scratch-dirs"))}
fi
printf '%s\\n' "$PPID" >> ${q(join(home, "parents"))}
exec ${q(realBwrap)} "$@"
`;
}

interface NativeRequest {
  status(): Promise<number>;
  read(): Promise<Uint8Array | null>;
  cancel(): void;
}
interface NativeEngine {
  request(operation: "models" | "stream" | "usage", body: string): NativeRequest;
  close(): void;
}
interface NativeAddon {
  createEngine(helper: string, args: string[], env: Record<string, string>): Promise<NativeEngine>;
}
interface AssistantReply {
  role: "assistant";
  content: Array<{ type: string; text?: string }>;
  stopReason: string;
  errorMessage?: string;
}
interface WorkerJob {
  addonPath: string;
  helper: string;
  args: string[];
  env: Record<string, string>;
  sessionId: string;
  messages: unknown[];
}

async function runNativeTurn(
  engine: NativeEngine,
  messages: unknown[],
  sessionId: string,
): Promise<AssistantReply> {
  const req = engine.request(
    "stream",
    JSON.stringify({
      modelId: "gemini-4-neon",
      context: { messages },
      options: { sessionId },
    }),
  );
  const status = await req.status();
  const chunks: Uint8Array[] = [];
  for (;;) {
    const chunk = await req.read();
    if (chunk === null) break;
    chunks.push(chunk);
  }
  const text = Buffer.concat(chunks).toString("utf8");
  if (status !== 200) throw new Error(`Unexpected status ${status}: ${text}`);
  let reply: AssistantReply | undefined;
  for (const line of text.split("\n")) {
    if (!line.startsWith("data:")) continue;
    const payload = line.slice(5).trim();
    if (!payload || payload === "[DONE]") continue;
    const event = JSON.parse(payload) as {
      type: string;
      message?: AssistantReply;
      error?: AssistantReply;
    };
    if (event.type === "done" && event.message) reply = event.message;
    else if (event.type === "error" && event.error) reply = event.error;
  }
  if (!reply) throw new Error(`Missing terminal SSE event: ${text}`);
  if (reply.stopReason === "error") throw new Error(reply.errorMessage);
  return reply;
}

if (!Bun.isMainThread) {
  const port = globalThis as unknown as {
    addEventListener(type: "message", listener: (event: MessageEvent<WorkerJob>) => void): void;
    postMessage(message: unknown): void;
  };
  port.addEventListener("message", async ({ data }) => {
    try {
      const addon: NativeAddon = createRequire(import.meta.url)(data.addonPath);
      const engine = await addon.createEngine(data.helper, data.args, data.env);
      const reply = await runNativeTurn(engine, data.messages, data.sessionId);
      engine.close();
      port.postMessage({ ok: true, reply });
    } catch (error) {
      port.postMessage({
        ok: false,
        error: error instanceof Error ? error.message : String(error),
      });
    }
  });
} else if (process.argv[1] === import.meta.path && process.argv[2] === "probe") {
  // Only load the native provider inside the isolated host, never with the caller's profile.
  if (process.env.PI_NATIVE_AGY_BIN !== join(process.env.HOME!, "fake-acp.sh")) {
    throw new Error("Missing isolated ACP fixture");
  }
  const { default: activate } = await import("./index");
  type Provider = Parameters<ExtensionAPI["registerProvider"]>[1];
  const providers = new Map<string, Provider>();
  const host: Pick<ExtensionAPI, "registerProvider" | "on"> = {
    registerProvider(name, config) {
      providers.set(name, config);
    },
    on() {},
  };
  activate(host as ExtensionAPI);
  const provider = providers.get("antigravity-cli")!;
  const models = await provider.fetchDynamicModels!(undefined);
  const turn = (content: string, signal?: AbortSignal) =>
    provider.streamSimple!(
      models[0] as Model,
      { messages: [{ role: "user", content, timestamp: 0 }] },
      { maxTokens: 128, signal },
    );
  const stream = turn("native probe");
  let text = "";
  for await (const event of stream) {
    if (event.type === "text_delta") text += event.delta;
  }
  const message = await stream.result();
  if (message.stopReason === "error") throw new Error(message.errorMessage);

  // The held marker proves ACP received the second prompt inside bwrap. Removal of its
  // scratch directory proves the worker and bwrap were dropped, not just the stream reader.
  const heldSuffix =
    "antigravity-cli/brain/5eaf8123-084e-4332-b613-cda8c86708bf/.system_generated/logs/held";
  const scratchList = join(process.env.HOME!, "scratch-dirs");
  const findHeldScratch = () => {
    if (!existsSync(scratchList)) return undefined;
    const dirs = readFileSync(scratchList, "utf8").trim().split("\n").filter(Boolean);
    for (let i = dirs.length - 1; i >= 0; i--) {
      if (existsSync(join(dirs[i], heldSuffix))) return dirs[i];
    }
    return undefined;
  };
  const waitFor = async <T>(
    check: () => T | undefined,
    timeoutMs: number,
    message: string,
  ): Promise<T> => {
    const deadline = Date.now() + timeoutMs;
    // Cross-process bwrap/Rust filesystem state cannot be driven by fake timers.
    while (Date.now() < deadline) {
      const value = check();
      if (value !== undefined) return value;
      await Bun.sleep(10);
    }
    throw new Error(message);
  };
  const controller = new AbortController();
  const pending = turn("hold", controller.signal).result();
  const heldScratch = await Promise.race([
    waitFor(findHeldScratch, 5_000, "ACP worker never wrote held marker inside bwrap"),
    pending.then((result) => {
      throw new Error(`Prompt finished before cancellation: ${JSON.stringify(result)}`);
    }),
  ]);
  controller.abort();
  const cancelled = await pending.then(
    (result) => result.stopReason,
    (err) => {
      if (err.name !== "AbortError") throw err;
      return "aborted";
    },
  );
  await waitFor(
    () => (!existsSync(heldScratch) ? true : undefined),
    5_000,
    `Worker scratch directory was not cleaned up: ${heldScratch}`,
  );
  console.log(JSON.stringify({ ids: models.map((m) => m.id), text, message, cancelled }));
} else if (process.argv[1] === import.meta.path && process.argv[2] === "shared") {
  if (process.env.PI_NATIVE_AGY_BIN !== join(process.env.HOME!, "fake-acp.sh")) {
    throw new Error("Missing isolated ACP fixture");
  }
  const root = join(import.meta.dir, "../target");
  const release = join(root, "release/pi-native-agy.node");
  const addonPath = process.env.PI_NATIVE_AGY_ADDON
    ? resolve(process.env.PI_NATIVE_AGY_ADDON)
    : existsSync(release)
      ? release
      : join(root, "debug/pi-native-agy.node");
  const helper = join(dirname(addonPath), "pi-native-agy-mcp");
  const args = [`--agy=${process.env.PI_NATIVE_AGY_BIN}`];
  const env = {
    HOME: process.env.HOME!,
    PATH: process.env.PATH!,
    TMPDIR: process.env.TMPDIR!,
  };
  const addon: NativeAddon = createRequire(import.meta.url)(addonPath);
  const mainEngine = await addon.createEngine(helper, args, env);

  const sessionId = "cross-thread-subagent";
  const user1 = { role: "user", content: "first turn", timestamp: 0 };
  const turn1 = await runNativeTurn(mainEngine, [user1], sessionId);

  const user2 = { role: "user", content: "second turn", timestamp: 1 };
  const worker = new Worker(import.meta.path);
  const {
    promise: workerReply,
    resolve: resolveReply,
    reject: rejectReply,
  } = Promise.withResolvers<AssistantReply>();
  worker.addEventListener("error", (event) => rejectReply(new Error(event.message)));
  worker.addEventListener(
    "message",
    (event: MessageEvent<{ ok: boolean; reply?: AssistantReply; error?: string }>) => {
      if (event.data.ok && event.data.reply) resolveReply(event.data.reply);
      else rejectReply(new Error(event.data.error ?? "Worker turn failed"));
    },
  );
  const job: WorkerJob = {
    addonPath,
    helper,
    args,
    // Reverse key insertion order to confirm canonical EngineKey sorting.
    env: { TMPDIR: env.TMPDIR, PATH: env.PATH, HOME: env.HOME },
    sessionId,
    messages: [user1, turn1, user2],
  };
  worker.postMessage(job);
  const turn2 = await workerReply;
  worker.terminate();

  const user3 = { role: "user", content: "third turn", timestamp: 2 };
  const turn3 = await runNativeTurn(mainEngine, [user1, turn1, user2, turn2, user3], sessionId);
  mainEngine.close();
  console.log(JSON.stringify({ turn1, turn2, turn3 }));
} else if (process.argv[1] === import.meta.path && process.argv[2] === "accounts") {
  if (process.env.PI_NATIVE_AGY_BIN !== join(process.env.HOME!, "fake-acp.sh")) {
    throw new Error("Missing isolated ACP fixture");
  }
  const { default: activate } = await import("./index");
  type Provider = Parameters<ExtensionAPI["registerProvider"]>[1];
  let provider: Provider | undefined;
  const host: Pick<ExtensionAPI, "registerProvider" | "on"> = {
    registerProvider(_name, config) {
      provider = config;
    },
    on() {},
  };
  activate(host as ExtensionAPI);
  const { apiKey, credentials, fetchDynamicModels, streamSimple, usage } = provider!;
  const lent = await credentials!.list();
  const models = await fetchDynamicModels!(undefined);
  const turn = (key: string, model: string, access: string) => {
    // The envelope omp builds for an antigravity-cli login.
    const apiKey = JSON.stringify({ token: access, accountId: key });
    const context = { messages: [{ role: "user" as const, content: key, timestamp: 0 }] };
    const row = models.find((m) => m.id === model) as Model;
    return streamSimple!(row, context, { apiKey }).result();
  };
  const replies: string[] = [];
  for (const { key, credential } of lent) {
    for (const model of ["gemini-4-neon", "gemini-helium"]) {
      const reply = await turn(key, model, credential.access);
      const text = reply.content.map((block) => (block.type === "text" ? block.text : ""));
      replies.push(reply.errorMessage ?? text.join(""));
    }
  }
  const ids = models.map((m) => m.id);
  let foreign = "accepted";
  try {
    await turn("foreign", ids[0], "ya29.stored-in-omp");
  } catch (error) {
    foreign = (error as Error).message;
  }
  const gone = await credentials!.fetch("signed-out@example.com");
  const quota = await Promise.allSettled(
    lent.map(({ credential }) =>
      usage!.fetchUsage(
        {
          provider: "antigravity-cli",
          credential: { type: "oauth", accessToken: credential.access, email: credential.email },
        },
        { fetch },
      ),
    ),
  );
  const reports = quota.map((r) => (r.status === "fulfilled" ? r.value : String(r.reason)));
  console.log(JSON.stringify({ apiKey, lent, ids, replies, foreign, gone, reports }));
} else {
  // This file also runs as the standalone plugin host, where bun:test is unavailable.
  const { expect, test } = await import("bun:test");
  const realBwrap = Bun.which("bwrap");
  if (!realBwrap) throw new Error("bwrap is required on PATH to run native tests");

  function setupFixture(home: string, token?: string) {
    const binary = join(home, "fake-acp.sh");
    writeFileSync(binary, acp, { mode: 0o700 });
    writeFileSync(join(home, "bwrap"), bwrapShim(home, realBwrap!), { mode: 0o700 });
    if (token !== undefined) {
      const profile = join(home, ".gemini/antigravity-cli");
      mkdirSync(profile, { recursive: true });
      writeFileSync(join(profile, "antigravity-oauth-token"), `${token}\n`);
    }
    return binary;
  }

  function checkNative(settings: Record<string, string>) {
    const extra = Object.fromEntries(
      Object.entries(settings).map(([key, value]) => [`PI_NATIVE_AGY_${key}`, value]),
    );
    const home = mkdtempSync("/tmp/agy-addon-");
    try {
      const binary = setupFixture(home, "default|gemini-4-neon-high");
      const child = Bun.spawnSync([process.execPath, "--no-env-file", import.meta.path, "probe"], {
        cwd: import.meta.dir,
        env: {
          ...extra,
          HOME: home,
          TMPDIR: home,
          PATH: home,
          PI_NATIVE_AGY_BIN: binary,
          PI_NATIVE_AGY_ADDON: process.env.PI_NATIVE_AGY_ADDON,
        },
        timeout: 10_000,
        killSignal: "SIGKILL",
      });
      expect(child.exitedDueToTimeout, "Native host did not release the ACP worker").not.toBe(true);
      expect(child.exitCode, child.stderr.toString()).toBe(0);
      const parents = readFileSync(join(home, "parents"), "utf8").trim().split("\n");
      expect([...new Set(parents)]).toEqual([String(child.pid)]);
      expect(JSON.parse(child.stdout.toString())).toMatchObject({
        ids: ["gemini-4-neon"],
        text: "received: native probe",
        message: {
          model: "gemini-4-neon",
          stopReason: "stop",
          content: [{ type: "text", text: "received: native probe" }],
        },
        cancelled: "aborted",
      });
    } finally {
      rmSync(home, { recursive: true, force: true });
    }
  }

  for (const [name, settings] of [
    ["clean environment", {}],
    ["stale endpoint", { URL: "http://127.0.0.1:0", TOKEN: "stale" }],
    ["stale executable", { PROXY: "/bin/false" }],
  ] as const) {
    test(`discovery, streaming and cancellation use ACP directly from Bun: ${name}`, () => {
      checkNative(settings);
    }, 15_000);
  }

  test("main thread and Bun Worker share one process-wide NativeEngine and warm ACP worker", () => {
    const home = mkdtempSync("/tmp/agy-addon-shared-");
    try {
      const binary = setupFixture(home, "default|gemini-4-neon-high");
      const child = Bun.spawnSync([process.execPath, "--no-env-file", import.meta.path, "shared"], {
        cwd: import.meta.dir,
        env: {
          HOME: home,
          TMPDIR: home,
          PATH: home,
          PI_NATIVE_AGY_BIN: binary,
          PI_NATIVE_AGY_ADDON: process.env.PI_NATIVE_AGY_ADDON,
        },
        timeout: 15_000,
        killSignal: "SIGKILL",
      });
      expect(child.exitedDueToTimeout, "Cross-thread native host timed out").not.toBe(true);
      expect(child.exitCode, child.stderr.toString()).toBe(0);
      const parents = readFileSync(join(home, "parents"), "utf8").trim().split("\n");
      expect(parents).toEqual([String(child.pid)]);
      const output = JSON.parse(child.stdout.toString()) as {
        turn1: AssistantReply;
        turn2: AssistantReply;
        turn3: AssistantReply;
      };
      const textOf = (reply: AssistantReply) =>
        reply.content.map((block) => block.text ?? "").join("");
      expect(textOf(output.turn1)).toBe("received: first turn");
      expect(textOf(output.turn2)).toBe("received: second turn");
      expect(textOf(output.turn2)).not.toContain("Conversation history supplied by the client");
      expect(textOf(output.turn3)).toBe("received: third turn");
      expect(textOf(output.turn3)).not.toContain("Conversation history supplied by the client");
    } finally {
      rmSync(home, { recursive: true, force: true });
    }
  }, 20_000);

  test("accounts run in their own homes, and a model only one offers is refused on the other", () => {
    const home = mkdtempSync("/tmp/agy-addon-accounts-");
    try {
      const binary = setupFixture(home);
      const accounts = join(home, "accounts");
      const names = ["a@example.com", "b@example.com"];
      for (const name of names) {
        const profile = join(accounts, name, ".gemini/antigravity-cli");
        mkdirSync(profile, { recursive: true });
        const offer = name === names[0] ? "gemini-4-neon-high" : "gemini-helium-high";
        writeFileSync(join(profile, "antigravity-oauth-token"), `${name}|${offer}\n`);
      }
      mkdirSync(join(accounts, "signed-out@example.com"));
      const child = Bun.spawnSync(
        [process.execPath, "--no-env-file", import.meta.path, "accounts"],
        {
          cwd: import.meta.dir,
          env: {
            HOME: home,
            TMPDIR: home,
            PATH: home,
            PI_NATIVE_AGY_BIN: binary,
            PI_NATIVE_AGY_ADDON: process.env.PI_NATIVE_AGY_ADDON,
            PI_NATIVE_AGY_ACCOUNTS_DIR: accounts,
          },
          timeout: 15_000,
          killSignal: "SIGKILL",
        },
      );
      expect(child.exitedDueToTimeout, "Accounts host timed out").not.toBe(true);
      expect(child.exitCode, child.stderr.toString()).toBe(0);
      const output = JSON.parse(child.stdout.toString());
      expect(output.lent.map((login: { key: string }) => login.key)).toEqual(names);
      expect(output.lent[0].credential.email).toBe(names[0]);
      expect(output.ids.sort()).toEqual(["gemini-4-neon", "gemini-helium"]);
      // omp matches this wording to move the request to an account that offers the model.
      expect(output.replies).toEqual([
        "received: a@example.com",
        "Unknown model ID: gemini-helium",
        "Unknown model ID: gemini-4-neon",
        "received: b@example.com",
      ]);
      const [report, failure] = output.reports;
      expect(report.metadata.email).toBe(names[0]);
      // agy prints what remains; omp reports what is used.
      expect(report.limits).toMatchObject([
        {
          id: "antigravity-cli:gemini-models:7d",
          window: { resetsAt: Date.parse("2027-01-01T14:08:27Z") },
          amount: { remainingFraction: 0.79 },
          status: "ok",
        },
        {
          id: "antigravity-cli:claude-and-gpt-models:5h",
          amount: { usedFraction: 1 },
          status: "exhausted",
        },
      ]);
      expect(failure).toContain("not signed in");
      expect(failure).not.toContain("https://");
      // A registered key would override the lent accounts.
      expect(output.apiKey).toBeUndefined();
      expect(output.foreign).toContain("PI_NATIVE_AGY_ACCOUNTS_DIR");
      expect(output.gone).toBeNull();
      // Every CLI launch (discovery, chat, and /usage) runs through bwrap from the host process.
      const parents = readFileSync(join(home, "parents"), "utf8").trim().split("\n");
      expect([...new Set(parents)]).toEqual([String(child.pid)]);
      // Account homes are never mounted writable inside bwrap.
      for (const name of names) expect(existsSync(join(accounts, name, "parents"))).toBe(false);
    } finally {
      rmSync(home, { recursive: true, force: true });
    }
  }, 20_000);

  test("native createEngine rejects disabling the sandbox via env or flags", async () => {
    const root = join(import.meta.dir, "../target");
    const release = join(root, "release/pi-native-agy.node");
    const addonPath = process.env.PI_NATIVE_AGY_ADDON
      ? resolve(process.env.PI_NATIVE_AGY_ADDON)
      : existsSync(release)
        ? release
        : join(root, "debug/pi-native-agy.node");
    const helper = join(dirname(addonPath), "pi-native-agy-mcp");
    const addon: NativeAddon = createRequire(import.meta.url)(addonPath);
    for (const value of ["0", "false", "no", "off", ""]) {
      await expect(
        addon.createEngine(helper, [], { PI_NATIVE_AGY_SANDBOX: value }),
      ).rejects.toThrow(/sandboxing is mandatory/i);
    }
    for (const flag of ["--sandbox=0", "--sandbox=false", "--bwrap=0", "--bwrap=off"]) {
      await expect(addon.createEngine(helper, [flag], {})).rejects.toThrow(
        /sandboxing is mandatory/i,
      );
    }
  });
}
