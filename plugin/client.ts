import { existsSync } from "node:fs";
import { join } from "node:path";
import type { Context, Model, SimpleStreamOptions } from "@oh-my-pi/pi-ai";
import { streamPiNative } from "@oh-my-pi/pi-ai/providers/pi-native-client";
import { fetchPiNativeModels } from "@oh-my-pi/pi-catalog";
import { isChatModel, provider, sessionPolicy } from "./catalog";
import { nativeRequest } from "./native";

let ready: Promise<string> | undefined;

function start() {
  const binary = process.env.PI_NATIVE_AGY_PROXY!;
  if (!existsSync(binary)) {
    throw new Error("Missing pi-native-agy binary. Run task release from the repository root.");
  }
  // An older, already-built gateway must reject a sandbox request instead of
  // silently ignoring an environment variable it doesn't recognize.
  const args = [binary, "--child"];
  const sandbox = process.env.PI_NATIVE_AGY_SANDBOX;
  if (sandbox !== undefined) args.push(`--sandbox=${sandbox}`);
  const child = Bun.spawn(args, {
    cwd: import.meta.dir,
    stdin: "pipe",
    stdout: "pipe",
    stderr: "inherit",
    env: {
      PATH: process.env.PATH,
      HOME: process.env.HOME,
      TMPDIR: process.env.TMPDIR,
      XDG_CONFIG_HOME: process.env.XDG_CONFIG_HOME,
      XDG_DATA_HOME: process.env.XDG_DATA_HOME,
      XDG_RUNTIME_DIR: process.env.XDG_RUNTIME_DIR,
      DBUS_SESSION_BUS_ADDRESS: process.env.DBUS_SESSION_BUS_ADDRESS,
      SSH_TTY: process.env.SSH_TTY,
      HTTPS_PROXY: process.env.HTTPS_PROXY,
      HTTP_PROXY: process.env.HTTP_PROXY,
      NO_PROXY: process.env.NO_PROXY,
      PI_NATIVE_AGY_BIN: process.env.PI_NATIVE_AGY_BIN,
      PI_NATIVE_AGY_DIAG_DIR: process.env.PI_NATIVE_AGY_DIAG_DIR,
      PI_NATIVE_AGY_STATE_DIR: process.env.PI_NATIVE_AGY_STATE_DIR,
      PI_NATIVE_AGY_STATE_TTL_SECS: process.env.PI_NATIVE_AGY_STATE_TTL_SECS,
      PI_NATIVE_AGY_STATE_MAX_BYTES: process.env.PI_NATIVE_AGY_STATE_MAX_BYTES,
    },
  });
  const handshake = (async () => {
    const timeout = setTimeout(() => child.kill("SIGKILL"), 15_000);
    try {
      let path = "";
      for await (const chunk of child.stdout) {
        path += new TextDecoder().decode(chunk);
        if (path.endsWith("\n")) {
          child.unref();
          return path.trimEnd();
        }
      }
      throw new Error(`pi-native-agy exited before listening (exit ${await child.exited})`);
    } finally {
      clearTimeout(timeout);
    }
  })();
  void child.exited.then(() => {
    if (ready === handshake) ready = undefined;
  });
  return handshake;
}

async function localRequest(path: "models" | "stream", init?: RequestInit, caller?: AbortSignal) {
  if (!process.env.PI_NATIVE_AGY_PROXY) return nativeRequest(path, init, caller);
  init?.signal?.throwIfAborted();
  const unix = await (ready ??= start());
  init?.signal?.throwIfAborted();
  const headers = new Headers(init?.headers);
  headers.delete("authorization");
  return fetch(`http://localhost/v1/pi/${path}`, { ...init, unix, headers, redirect: "error" });
}

export async function roster(url?: string, token?: string) {
  const signal = AbortSignal.timeout(65_000);
  // The pi-native decoder whitelists model facts and binds them to our
  // endpoint. No headers or routing overrides from a discovered row survive.
  const rows = await fetchPiNativeModels({
    providerId: provider,
    baseUrl: url ?? "http://localhost",
    apiKey: url ? token : undefined,
    fetch: async (input, init) => {
      if (url) return fetch(input, { ...init, signal, redirect: "error" });
      const response = await localRequest("models", { ...init, signal });
      // Otherwise the catalog reports an auth-gateway failure at a synthetic URL.
      if (!response.ok) {
        const body = (await response.json().catch(() => null)) as {
          error?: { message?: string };
        } | null;
        throw new Error(body?.error?.message || `agy model discovery failed (${response.status})`);
      }
      return response;
    },
  });
  if (!rows) throw new Error("agy gateway does not support model discovery");
  // Older pi-native decoders omit session capabilities from discovery.
  return rows.filter(isChatModel).map((row) => ({ ...row, ...sessionPolicy }));
}

export function stream(model: Model, context: Context, options: SimpleStreamOptions = {}) {
  return streamPiNative({ ...model, baseUrl: "http://localhost", headers: undefined }, context, {
    ...options,
    apiKey: undefined,
    fetch: (_url, init) => localRequest("stream", init, options.signal),
  });
}
