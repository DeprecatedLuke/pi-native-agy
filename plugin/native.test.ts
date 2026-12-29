import { once } from "node:events";
import { existsSync, mkdirSync, mkdtempSync, readFileSync, rmSync, writeFileSync } from "node:fs";
import { createRequire } from "node:module";
import { createServer } from "node:net";
import { dirname, join, resolve } from "node:path";
import type { Model } from "@oh-my-pi/pi-ai";
import type { ExtensionAPI } from "@oh-my-pi/pi-coding-agent";

const acp = String.raw`#!${process.execPath} --no-env-file
import { appendFileSync, existsSync, mkdirSync, readFileSync, writeFileSync } from "node:fs";
import { connect } from "node:net";
import { createInterface } from "node:readline";

const home = process.env.HOME;
const sessionId = "5eaf8123-084e-4332-b613-cda8c86708bf";
const offer = home + "/offer";
const value = existsSync(offer) ? readFileSync(offer, "utf8") : "gemini-4-neon-high";
let stepIndex = 0;
const send = frame => console.log(JSON.stringify({ jsonrpc: "2.0", ...frame }));
if (process.argv.includes("/usage")) {
  if (home.endsWith("b@example.com")) {
    console.error("not signed in\nhttps://accounts.example/sign-in");
    process.exit(1);
  }
  console.log("Gemini Models\tWeekly Limit Remaining\t79%\t2027-01-01T14:08:27Z");
  console.log("Claude and GPT models\tFive Hour Limit Remaining\t0%\t2026-12-28T02:43:32Z");
  process.exit(0);
}
for await (const line of createInterface({ input: process.stdin })) {
  const { id, method, params } = JSON.parse(line);
  if (method === "initialize") {
    appendFileSync(home + "/parents", process.ppid + "\n");
    send({ id, result: { protocolVersion: 1, agentCapabilities: {} } });
  } else if (method === "session/new") {
    const configOptions = [{ id: "model", currentValue: value, options: [{ value }] }];
    send({ id, result: { sessionId, configOptions } });
  } else if (method === "session/prompt") {
    const prompt = params.prompt[0].text;
    if (prompt === "hold") {
      connect(home + "/pending.sock").on("close", () => process.exit(0));
      continue;
    }
    const text = "received: " + prompt;
    const logs = home + "/.gemini/antigravity-cli/brain/" + sessionId + "/.system_generated/logs";
    mkdirSync(logs, { recursive: true });
    const step = { type: "PLANNER_RESPONSE", step_index: ++stepIndex, status: "DONE", content: text };
    appendFileSync(logs + "/transcript_full.jsonl", JSON.stringify(step) + "\n");
    const update = { sessionUpdate: "agent_message_chunk", content: { type: "text", text } };
    send({ method: "session/update", params: { sessionId, update } });
    send({ id, result: { stopReason: "end_turn" } });
  } else {
    send({ id, error: { code: -32601, message: "Unexpected method: " + method } });
  }
}
`;

interface NativeRequest {
  status(): Promise<number>;
  read(): Promise<Uint8Array | null>;
  cancel(): void;
}
interface NativeEngine {
  request(operation: "models" | "stream", body: string): NativeRequest;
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
  if (process.env.PI_NATIVE_AGY_BIN !== join(process.env.HOME!, "fake-acp.js")) {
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

  // A connection proves ACP received the second prompt. Its close proves the worker
  // was released, not just that the client stopped reading the stream.
  const server = createServer();
  const listening = once(server, "listening");
  server.listen(join(process.env.HOME!, "pending.sock"));
  await listening;
  const controller = new AbortController();
  const pending = turn("hold", controller.signal).result();
  const [socket] = await Promise.race([
    once(server, "connection"),
    pending.then((result) => {
      throw new Error(`Prompt finished before cancellation: ${JSON.stringify(result)}`);
    }),
  ]);
  const closed = once(socket, "close");
  socket.resume();
  controller.abort();
  const cancelled = await pending.then(
    (result) => result.stopReason,
    (err) => {
      if (err.name !== "AbortError") throw err;
      return "aborted";
    },
  );
  await closed;
  server.close();
  console.log(JSON.stringify({ ids: models.map((m) => m.id), text, message, cancelled }));
} else if (process.argv[1] === import.meta.path && process.argv[2] === "shared") {
  if (process.env.PI_NATIVE_AGY_BIN !== join(process.env.HOME!, "fake-acp.js")) {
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
  const args = [`--agy=${process.env.PI_NATIVE_AGY_BIN}`, "--unsafe"];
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
} else if (process.argv[1] === import.meta.path && process.argv[2] === "transient-workers") {
  if (process.env.PI_NATIVE_AGY_BIN !== join(process.env.HOME!, "fake-acp.js")) {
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
  const baseEnv = {
    HOME: process.env.HOME!,
    PATH: process.env.PATH!,
    TMPDIR: process.env.TMPDIR!,
  };
  const sessionId = "transient-worker-subagent";
  const runInWorker = async (
    args: string[],
    env: Record<string, string>,
    messages: unknown[],
  ): Promise<AssistantReply> => {
    const worker = new Worker(import.meta.path);
    const { promise: closed, resolve: resolveClosed } = Promise.withResolvers<void>();
    worker.addEventListener("close", () => resolveClosed(), { once: true });
    const {
      promise,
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
    const job: WorkerJob = { addonPath, helper, args, env, sessionId, messages };
    worker.postMessage(job);
    try {
      return await promise;
    } finally {
      worker.terminate();
      await closed;
    }
  };

  // Main thread never calls createEngine (e.g. main session uses a non-agy model).
  // Worker 1 creates the Engine, completes Turn 1, closes its handle, and exits.
  const user1 = { role: "user", content: "worker one turn", timestamp: 0 };
  const turn1 = await runInWorker(
    [`--agy=${process.env.PI_NATIVE_AGY_BIN}`, "--unsafe=1"],
    { ...baseEnv, PI_NATIVE_AGY_DEBUG: "off" },
    [user1],
  );
  // Worker 2 uses equivalent boolean spellings (--unsafe=true and unset DEBUG)
  // and must reuse the retained warm Engine and ACP worker without replay.
  const user2 = { role: "user", content: "worker two turn", timestamp: 1 };
  const turn2 = await runInWorker(
    [`--agy=${process.env.PI_NATIVE_AGY_BIN}`, "--unsafe=true"],
    { TMPDIR: baseEnv.TMPDIR, PATH: baseEnv.PATH, HOME: baseEnv.HOME },
    [user1, turn1, user2],
  );
  console.log(JSON.stringify({ turn1, turn2 }));
} else if (process.argv[1] === import.meta.path && process.argv[2] === "accounts") {
  if (process.env.PI_NATIVE_AGY_BIN !== join(process.env.HOME!, "fake-acp.js")) {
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
  function checkNative(settings: Record<string, string>) {
    const extra = Object.fromEntries(
      Object.entries(settings).map(([key, value]) => [`PI_NATIVE_AGY_${key}`, value]),
    );
    const home = mkdtempSync("/tmp/agy-addon-");
    try {
      const binary = join(home, "fake-acp.js");
      writeFileSync(binary, acp, { mode: 0o700 });
      const child = Bun.spawnSync([process.execPath, "--no-env-file", import.meta.path, "probe"], {
        cwd: import.meta.dir,
        env: {
          ...extra,
          HOME: home,
          TMPDIR: home,
          PATH: home,
          PI_NATIVE_AGY_BIN: binary,
          PI_NATIVE_AGY_UNSAFE: "1",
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
      const binary = join(home, "fake-acp.js");
      writeFileSync(binary, acp, { mode: 0o700 });
      const child = Bun.spawnSync([process.execPath, "--no-env-file", import.meta.path, "shared"], {
        cwd: import.meta.dir,
        env: {
          HOME: home,
          TMPDIR: home,
          PATH: home,
          PI_NATIVE_AGY_BIN: binary,
          PI_NATIVE_AGY_UNSAFE: "1",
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
      const binary = join(home, "fake-acp.js");
      writeFileSync(binary, acp, { mode: 0o700 });
      const accounts = join(home, "accounts");
      const names = ["a@example.com", "b@example.com"];
      for (const name of names) {
        const profile = join(accounts, name, ".gemini/antigravity-cli");
        mkdirSync(profile, { recursive: true });
        writeFileSync(join(profile, "antigravity-oauth-token"), "{}");
        const offer = name === names[0] ? "gemini-4-neon-high" : "gemini-helium-high";
        writeFileSync(join(accounts, name, "offer"), offer);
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
            PI_NATIVE_AGY_UNSAFE: "1",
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
      // The fake CLI writes its launches to its own HOME.
      for (const name of names) expect(existsSync(join(accounts, name, "parents"))).toBe(true);
      expect(existsSync(join(home, "parents"))).toBe(false);
    } finally {
      rmSync(home, { recursive: true, force: true });
    }
  }, 20_000);

  test("transient Bun Workers retain warm Engine across thread exit and normalize boolean EngineKey flags", () => {
    const home = mkdtempSync("/tmp/agy-addon-transient-");
    try {
      const binary = join(home, "fake-acp.js");
      writeFileSync(binary, acp, { mode: 0o700 });
      const child = Bun.spawnSync(
        [process.execPath, "--no-env-file", import.meta.path, "transient-workers"],
        {
          cwd: import.meta.dir,
          env: {
            HOME: home,
            TMPDIR: home,
            PATH: home,
            PI_NATIVE_AGY_BIN: binary,
            PI_NATIVE_AGY_UNSAFE: "1",
            PI_NATIVE_AGY_ADDON: process.env.PI_NATIVE_AGY_ADDON,
          },
          timeout: 15_000,
          killSignal: "SIGKILL",
        },
      );
      expect(child.exitedDueToTimeout, "Transient worker host timed out").not.toBe(true);
      expect(child.exitCode, child.stderr.toString()).toBe(0);
      const parents = readFileSync(join(home, "parents"), "utf8").trim().split("\n");
      expect(parents).toEqual([String(child.pid)]);
      const output = JSON.parse(child.stdout.toString()) as {
        turn1: AssistantReply;
        turn2: AssistantReply;
      };
      const turn1Text = output.turn1.content.map((block) => block.text ?? "").join("");
      const turn2Text = output.turn2.content.map((block) => block.text ?? "").join("");
      expect(turn1Text).toBe("received: worker one turn");
      expect(turn2Text).toBe("received: worker two turn");
      expect(turn2Text).not.toContain("Conversation history supplied by the client");
    } finally {
      rmSync(home, { recursive: true, force: true });
    }
  }, 20_000);
}
