#!/usr/bin/env bun
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { discoverAuthStorage } from "@oh-my-pi/pi-ai/auth-broker/discover";
import { provider } from "./catalog";
import { serve } from "./server";

const args = process.argv.slice(2);
const stopped = Promise.withResolvers<void>();
process.once("SIGTERM", () => stopped.resolve());
process.once("SIGINT", () => stopped.resolve());

if (args[0] === "--child") {
  // The directory, not a guessable TCP port, is the trust boundary. A parent
  // crash closes our stdin even when it cannot run an exit handler.
  const dir = await mkdtemp(join(tmpdir(), "pna-"));
  try {
    const unix = join(dir, "proxy.sock");
    const proxy = serve({ unix });
    process.stdin.once("end", () => stopped.resolve());
    process.stdin.resume();
    console.log(unix);
    await stopped.promise;
    process.stdin.pause();
    await proxy.close();
  } finally {
    await rm(dir, { recursive: true, force: true });
  }
} else if (args.includes("--help") || args.includes("-h")) {
  console.log(
    "pi-native-agy [--port 8791]\nLoopback pi-native gateway. Set PI_NATIVE_AGY_TOKEN and sign in with omp /login antigravity-cli.",
  );
} else {
  const bearer = process.env.PI_NATIVE_AGY_TOKEN?.trim();
  if (!bearer) throw new Error("Set PI_NATIVE_AGY_TOKEN to start the TCP gateway");
  const port =
    args.length === 0 ? 8791 : args.length === 2 && args[0] === "--port" ? Number(args[1]) : NaN;
  if (!Number.isInteger(port) || port < 0 || port > 65535)
    throw new Error("Usage: pi-native-agy [--port 8791]");
  const auth = await discoverAuthStorage();
  try {
    const proxy = serve({
      port,
      gateway: { bearer, resolve: (session) => auth.getApiKey(provider, session) },
    });
    console.log(`pi-native-agy listening on ${proxy.server.url.origin}`);
    await stopped.promise;
    await proxy.close();
  } finally {
    await auth.close();
  }
}
