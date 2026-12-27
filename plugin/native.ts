import { existsSync } from "node:fs";
import { createRequire } from "node:module";
import { dirname, join, resolve } from "node:path";

type Operation = "models" | "stream";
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

let ready: Promise<Engine> | undefined;

async function load(): Promise<Engine> {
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
  const args: string[] = [];
  // Bun's process.env may differ from libc's environment after omp startup.
  for (const [name, option] of Object.entries({
    BIN: "agy",
    SANDBOX: "sandbox",
    DIAG_DIR: "diag-dir",
    IDLE_TTL_SECS: "idle-ttl-secs",
    STATE_DIR: "state-dir",
    STATE_TTL_SECS: "state-ttl-secs",
    STATE_MAX_BYTES: "state-max-bytes",
  })) {
    const value = process.env[`PI_NATIVE_AGY_${name}`];
    if (value !== undefined) args.push(`--${option}=${value}`);
  }
  const env: Record<string, string> = {};
  for (const name of [
    "PATH",
    "HOME",
    "TMPDIR",
    "XDG_CONFIG_HOME",
    "XDG_DATA_HOME",
    "XDG_RUNTIME_DIR",
    "DBUS_SESSION_BUS_ADDRESS",
    "SSH_TTY",
    "HTTPS_PROXY",
    "HTTP_PROXY",
    "NO_PROXY",
    "https_proxy",
    "http_proxy",
    "no_proxy",
  ]) {
    const value = process.env[name];
    if (value !== undefined) env[name] = value;
  }
  const engine = await addon.createEngine(join(dirname(file), "pi-native-agy-mcp"), args, env);
  process.once("exit", () => engine.close());
  return engine;
}

// Reuse omp's pi-native decoder and its watchdog, without opening a listener.
export async function nativeRequest(
  operation: Operation,
  init?: RequestInit,
  caller?: AbortSignal,
) {
  const signal =
    caller && init?.signal ? AbortSignal.any([caller, init.signal]) : (caller ?? init?.signal);
  signal?.throwIfAborted();
  const engine = await (ready ??= load().catch((error) => {
    ready = undefined;
    throw error;
  }));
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
