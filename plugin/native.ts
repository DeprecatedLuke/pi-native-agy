import { existsSync } from "node:fs";
import { createRequire } from "node:module";
import { basename, dirname, join, resolve } from "node:path";

type Operation = "models" | "stream" | "usage";
interface NativeRequest {
  status(): Promise<number>;
  read(): Promise<Uint8Array | null>;
  cancel(): void;
}
interface Engine {
  request(operation: Operation, body: string): NativeRequest;
  close(): void;
}
interface Addon {
  createEngine(helper: string, args: string[], env: Record<string, string>): Promise<Engine>;
}

const SANDBOX_TRUTHY = ["1", "true", "t", "yes", "y", "on"];
export function assertSandboxEnabled(
  value: string | undefined = process.env.PI_NATIVE_AGY_SANDBOX,
): void {
  if (value !== undefined && !SANDBOX_TRUTHY.includes(value.trim().toLowerCase())) {
    throw new Error("PI_NATIVE_AGY_SANDBOX cannot be disabled: bubblewrap sandboxing is mandatory");
  }
}

export function engineArgs(
  source: Record<string, string | undefined> = process.env,
  home?: string,
): string[] {
  assertSandboxEnabled(source.PI_NATIVE_AGY_SANDBOX);
  const args: string[] = [];
  // Bun's process.env may differ from libc's environment after omp startup.
  for (const [name, option] of Object.entries({
    BIN: "agy",
    DIAG_DIR: "diag-dir",
    IDLE_TTL_SECS: "idle-ttl-secs",
    STATE_DIR: "state-dir",
    STATE_TTL_SECS: "state-ttl-secs",
    STATE_MAX_BYTES: "state-max-bytes",
  })) {
    const value = source[`PI_NATIVE_AGY_${name}`];
    if (value === undefined) continue;
    // Checkpoints refer to conversations in one home's profile.
    const resolved = value && home && name === "STATE_DIR" ? join(value, basename(home)) : value;
    args.push(`--${option}=${resolved}`);
  }
  return args;
}

// One engine per agy home; the empty key is the process's own login.
const engines = new Map<string, Promise<Engine>>();

/** agy's environment, for the login in `home` or the process's own. */
export function agyEnv(home?: string): Record<string, string> {
  const env: Record<string, string> = {};
  // Bun's process.env may differ from libc's environment after omp startup.
  for (const name of [
    "PATH",
    "HOME",
    "TMPDIR",
    "SSH_TTY",
    "HTTPS_PROXY",
    "HTTP_PROXY",
    "NO_PROXY",
    "https_proxy",
    "http_proxy",
    "no_proxy",
    "AGY_CLI_DISABLE_AUTO_UPDATE",
  ]) {
    const value = process.env[name];
    if (value !== undefined) env[name] = value;
  }
  if (home) {
    env.HOME = home;
    // The home holds a file login; the desktop keyring has only one.
    env.SSH_TTY = "pi-native-agy";
  }
  return env;
}

async function load(home?: string): Promise<Engine> {
  const root = join(import.meta.dir, "../target");
  const release = join(root, "release/pi-native-agy.node");
  const file = process.env.PI_NATIVE_AGY_ADDON
    ? resolve(process.env.PI_NATIVE_AGY_ADDON)
    : existsSync(release)
      ? release
      : join(root, "debug/pi-native-agy.node");
  if (!existsSync(file))
    throw new Error("Missing pi-native-agy addon. Run task release from the repository root.");
  const addon: Addon = createRequire(import.meta.url)(file);
  const helper = join(dirname(file), "pi-native-agy-mcp");
  const engine = await addon.createEngine(helper, engineArgs(process.env, home), agyEnv(home));
  process.once("exit", () => engine.close());
  return engine;
}

// Reuse omp's pi-native decoder and its watchdog, without opening a listener.
export async function nativeRequest(
  operation: Operation,
  init?: RequestInit,
  caller?: AbortSignal,
  home = "",
) {
  const signal =
    caller && init?.signal ? AbortSignal.any([caller, init.signal]) : (caller ?? init?.signal);
  signal?.throwIfAborted();
  let ready = engines.get(home);
  if (!ready) {
    ready = load(home).catch((error) => {
      engines.delete(home);
      throw error;
    });
    engines.set(home, ready);
  }
  const engine = await ready;
  signal?.throwIfAborted();
  if (init?.body != null && typeof init.body !== "string")
    throw new Error("Expected a JSON request body");
  const request = engine.request(operation, init?.body ?? "");
  const release = () => signal?.removeEventListener("abort", cancel);
  const cancel = () => {
    release();
    request.cancel();
  };
  signal?.addEventListener("abort", cancel, { once: true });
  try {
    const status = await request.status();
    signal?.throwIfAborted();
    const body = new ReadableStream<Uint8Array>({
      async pull(controller) {
        try {
          const chunk = await request.read();
          signal?.throwIfAborted();
          if (chunk !== null) controller.enqueue(chunk);
          else {
            release();
            controller.close();
          }
        } catch (error) {
          cancel();
          controller.error(error);
        }
      },
      cancel,
    });
    const type =
      operation === "stream" && status === 200 ? "text/event-stream" : "application/json";
    return new Response(body, {
      status,
      headers: { "Content-Type": type, "Cache-Control": "no-store" },
    });
  } catch (error) {
    cancel();
    signal?.throwIfAborted();
    throw error;
  }
}
