import { mkdir, mkdtemp, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { ProviderHttpError } from "@oh-my-pi/pi-ai/error";
import {
  ClientSideConnection,
  ndJsonStream,
  type SessionConfigOption,
} from "@oh-my-pi/pi-utils/acp";
import { Relay, type Route } from "./relay";
import type { Grant } from "./grant";

function select(options: SessionConfigOption[], id: string) {
  const option = options.find((o) => o.id === id);
  return option?.type === "select" ? option : undefined;
}

class Worker {
  readonly relay = new Relay();
  readonly child;
  readonly rpc: ClientSideConnection;
  readonly cleaned: Promise<void>;
  sessionId?: string;
  notice = "";
  idle?: NodeJS.Timeout;
  uses = 0;

  constructor(
    readonly dir: string,
    binary: string,
  ) {
    let spawned: Bun.Subprocess | undefined;
    try {
      const child = Bun.spawn(
        [
          binary,
          "acp",
          "--gemini-dir",
          dir,
          "--cloud_code_endpoint",
          this.relay.endpoint,
          "--disable-telemetry",
          "--include-default-customizations=false",
        ],
        {
          cwd: dir,
          stdin: "pipe",
          stdout: "pipe",
          stderr: "ignore",
          env: {
            PATH: process.env.PATH,
            HOME: dir,
            SSH_TTY: "pi-native-agy",
            AGY_CLI_DISABLE_AUTO_UPDATE: "1",
          },
        },
      );
      spawned = child;
      this.child = child;
      this.cleaned = child.exited.then(async () => {
        clearTimeout(this.idle);
        this.relay.close();
        await rm(dir, { recursive: true, force: true });
      });
      const sink = new WritableStream<Uint8Array>({
        async write(chunk) {
          child.stdin.write(chunk);
          await child.stdin.flush();
        },
        async close() {
          await child.stdin.end();
        },
      });
      this.rpc = new ClientSideConnection(
        () => ({
          requestPermission: () => ({ outcome: { outcome: "cancelled" } }),
          sessionUpdate: ({ update }) => {
            if (update.sessionUpdate === "agent_message_chunk" && update.content.type === "text") {
              this.notice = (this.notice + update.content.text).slice(-1024);
            }
          },
        }),
        ndJsonStream(sink, child.stdout),
      );
    } catch (error) {
      spawned?.kill("SIGKILL");
      this.relay.close();
      throw error;
    }
  }

  static async open(grant: Grant) {
    const binary = Bun.which(process.env.PI_NATIVE_AGY_BIN || "agy");
    if (!binary) throw new Error("agy not found; set PI_NATIVE_AGY_BIN or install agy on PATH");
    const dir = await mkdtemp(join(tmpdir(), "pi-native-agy-"));
    try {
      const data = join(dir, "antigravity-cli");
      await mkdir(data, { mode: 0o700 });
      await writeFile(
        join(data, "antigravity-oauth-token"),
        JSON.stringify({
          auth_method: "consumer",
          token: {
            access_token: grant.token,
            token_type: "Bearer",
            expiry: new Date(grant.expiresAt).toISOString(),
          },
        }),
        { mode: 0o600, flag: "wx" },
      );
      return new Worker(dir, binary);
    } catch (error) {
      await rm(dir, { recursive: true, force: true });
      throw error;
    }
  }

  async #configure(model: string, effort?: string) {
    await this.rpc.initialize({
      protocolVersion: 1,
      clientCapabilities: { terminal: false, fs: { readTextFile: false, writeTextFile: false } },
    });
    const { sessionId, configOptions } = await this.rpc.newSession({
      cwd: this.dir,
      mcpServers: [],
    });
    // agy keeps this access grant in memory once session/new resolves.
    // A warm worker or an abrupt parent exit must not leave a token on disk.
    await rm(join(this.dir, "antigravity-cli", "antigravity-oauth-token"), { force: true });
    this.sessionId = sessionId;
    let options = configOptions ?? [];
    const models = select(options, "model");
    const offered = models?.options.map((o) => o.value) ?? [];
    const value = offered.includes(model) || !effort ? model : `${model}-${effort}`;
    if (!offered.includes(value))
      throw (
        this.relay.failure ??
        new Error(`agy does not offer ${value}. Available: ${offered.join(", ") || "none"}`)
      );
    if (models?.currentValue !== value) {
      const changed = await this.rpc.setSessionConfigOption({
        sessionId,
        configId: "model",
        value,
      });
      options = changed.configOptions;
    }
    const levels = select(options, "thought_level");
    if (value === model && effort && levels && levels.currentValue !== effort) {
      if (!levels.options.some((o) => o.value === effort))
        throw new Error(`agy does not offer ${model} at ${effort}`);
      await this.rpc.setSessionConfigOption({
        sessionId,
        configId: "thought_level",
        value: effort,
      });
    }
  }

  async dispatch(model: string, effort: string | undefined, signal: AbortSignal): Promise<Route> {
    const stop = () => this.close();
    signal.addEventListener("abort", stop, { once: true });
    try {
      signal.throwIfAborted();
      if (!this.sessionId) await this.#configure(model, effort);
      this.notice = "";
      this.uses++;
      const marker = this.relay.begin();
      await this.rpc.prompt({
        sessionId: this.sessionId!,
        prompt: [{ type: "text", text: marker }],
      });
      signal.throwIfAborted();
      return this.relay.take(this.notice);
    } catch (error) {
      signal.throwIfAborted();
      throw this.relay.failure ?? error;
    } finally {
      signal.removeEventListener("abort", stop);
    }
  }

  close() {
    clearTimeout(this.idle);
    if (this.child.exitCode === null) this.child.kill("SIGKILL");
  }
}

/** A lease ends at the local receipt, not when the user or a tool replies. */
export class AgyPool {
  readonly #idle = new Map<string, Worker>();
  readonly #all = new Set<Worker>();
  readonly #shutdown = new AbortController();
  #opening = 0;

  async route(
    grant: Grant,
    session: string | undefined,
    model: string,
    effort: string | undefined,
    caller: AbortSignal,
  ) {
    const signal = AbortSignal.any([caller, this.#shutdown.signal, AbortSignal.timeout(60_000)]);
    signal.throwIfAborted();
    const key = Bun.SHA256.hash(JSON.stringify([grant.token, session, model, effort]), "hex");
    let worker = this.#idle.get(key);
    if (worker) {
      clearTimeout(worker.idle);
      this.#idle.delete(key);
      if (worker.rpc.signal.aborted) {
        worker.close();
        worker = undefined;
      }
    }
    if (!worker) {
      if (this.#opening + this.#all.size >= 16)
        throw new ProviderHttpError("All agy dispatchers are busy", 503);
      this.#opening++;
      try {
        worker = await Worker.open(grant);
      } finally {
        this.#opening--;
      }
      const current = worker;
      this.#all.add(current);
      void current.cleaned
        .finally(() => {
          if (this.#idle.get(key) === current) this.#idle.delete(key);
          this.#all.delete(current);
        })
        .catch(() => console.error("Failed to remove private agy directory"));
    }
    let reusable = false;
    try {
      const route = await worker.dispatch(model, effort, signal);
      reusable =
        !!session && worker.uses < 64 && !worker.rpc.signal.aborted && !this.#idle.has(key);
      return route;
    } finally {
      if (!reusable || signal.aborted) worker.close();
      else {
        if (this.#idle.size >= 6) {
          const oldest = this.#idle.keys().next().value!;
          this.#idle.get(oldest)?.close();
          this.#idle.delete(oldest);
        }
        this.#idle.set(key, worker);
        worker.idle = setTimeout(
          () => worker.close(),
          Math.min(180_000, grant.expiresAt - Date.now()),
        );
      }
    }
  }

  async close() {
    this.#shutdown.abort();
    for (const worker of this.#all) worker.close();
    await Promise.allSettled([...this.#all].map((w) => w.cleaned));
  }
}
