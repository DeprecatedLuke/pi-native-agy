import { once } from "node:events";
import { mkdtempSync, readFileSync, rmSync, writeFileSync } from "node:fs";
import { createServer } from "node:net";
import { join } from "node:path";
import type { Model } from "@oh-my-pi/pi-ai";
import type { ExtensionAPI } from "@oh-my-pi/pi-coding-agent";

const acp = String.raw`#!${process.execPath} --no-env-file
import { appendFileSync, mkdirSync, writeFileSync } from "node:fs";
import { connect } from "node:net";
import { createInterface } from "node:readline";

const home = process.env.HOME;
const sessionId = "5eaf8123-084e-4332-b613-cda8c86708bf";
const value = "gemini-4-neon-high";
const send = frame => console.log(JSON.stringify({ jsonrpc: "2.0", ...frame }));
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
    const step = { type: "PLANNER_RESPONSE", step_index: 1, status: "DONE", content: text };
    writeFileSync(logs + "/transcript_full.jsonl", JSON.stringify(step) + "\n");
    const update = { sessionUpdate: "agent_message_chunk", content: { type: "text", text } };
    send({ method: "session/update", params: { sessionId, update } });
    send({ id, result: { stopReason: "end_turn" } });
  } else {
    send({ id, error: { code: -32601, message: "Unexpected method: " + method } });
  }
}
`;

if (process.argv[1] === import.meta.path && process.argv[2] === "probe") {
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
}
