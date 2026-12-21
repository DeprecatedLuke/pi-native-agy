import { existsSync } from "node:fs";
import { join } from "node:path";
import type { Context, Model, SimpleStreamOptions } from "@oh-my-pi/pi-ai";
import { streamPiNative } from "@oh-my-pi/pi-ai/providers/pi-native-client";
import { accessGrant } from "./grant";

let ready: Promise<string> | undefined;

function start() {
  const release = join(import.meta.dir, "../target/release/pi-native-agy");
  const debug = join(import.meta.dir, "../target/debug/pi-native-agy");
  const binary = process.env.PI_NATIVE_AGY_PROXY || (existsSync(release) ? release : debug);
  if (!existsSync(binary)) {
    throw new Error("Missing pi-native-agy binary. Run task release in the plugin directory.");
  }
  const child = Bun.spawn([binary, "--child"], {
    cwd: import.meta.dir,
    stdin: "pipe",
    stdout: "pipe",
    stderr: "inherit",
    env: {
      PATH: process.env.PATH,
      HOME: process.env.HOME,
      TMPDIR: process.env.TMPDIR,
      PI_NATIVE_AGY_BIN: process.env.PI_NATIVE_AGY_BIN,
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

export function stream(model: Model, context: Context, options: SimpleStreamOptions = {}) {
  return streamPiNative({ ...model, baseUrl: "http://localhost", headers: undefined }, context, {
    ...options,
    apiKey: undefined,
    async fetch(_url, init) {
      const grant = accessGrant(options.apiKey);
      const unix = await (ready ??= start());
      init?.signal?.throwIfAborted();
      const headers = new Headers(init?.headers);
      headers.set("x-agy-grant", Buffer.from(JSON.stringify(grant)).toString("base64"));
      return fetch("http://localhost/v1/pi/stream", { ...init, unix, headers, redirect: "error" });
    },
  });
}
