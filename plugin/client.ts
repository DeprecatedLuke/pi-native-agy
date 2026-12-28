import type { Context, Model, SimpleStreamOptions } from "@oh-my-pi/pi-ai";
import { streamPiNative } from "@oh-my-pi/pi-ai/providers/pi-native-client";
import { fetchPiNativeModels } from "@oh-my-pi/pi-catalog";
import { accountHome, accountHomes } from "./accounts";
import { type AgyModel, isChatModel, provider, sessionPolicy } from "./catalog";
import { nativeRequest } from "./native";

// omp requires a base URL for its pi-native codecs. Both fetch callbacks
// below call the addon directly and never resolve this address.
export const baseUrl = "http://localhost";

async function discover(home?: string): Promise<AgyModel[]> {
  const signal = AbortSignal.timeout(65_000);
  // Decode only model facts, never routing overrides from catalog rows.
  const rows = await fetchPiNativeModels({
    providerId: provider,
    baseUrl,
    fetch: async (_url, init) => {
      const response = await nativeRequest("models", { ...init, signal }, undefined, home);
      // Surface the CLI error rather than a failure at the synthetic URL.
      if (!response.ok) {
        const body = (await response.json().catch(() => null)) as {
          error?: { message?: string };
        } | null;
        throw new Error(body?.error?.message || `agy model discovery failed (${response.status})`);
      }
      return response;
    },
  });
  if (!rows) throw new Error("agy returned no model catalog");
  // Older pi-native decoders omit session capabilities from discovery.
  return rows.filter(isChatModel).map((row) => ({ ...row, ...sessionPolicy }));
}

// agy offers each account its own models. A failed refresh keeps the last list.
const rosters = new Map<string, Promise<AgyModel[]>>();

function refresh(home: string) {
  const previous = rosters.get(home);
  const rows = discover(home).catch((error) => {
    if (previous) {
      rosters.set(home, previous);
      return previous;
    }
    rosters.delete(home);
    throw error;
  });
  rosters.set(home, rows);
  return rows;
}

export async function roster() {
  const homes = await accountHomes();
  if (!homes) return discover();
  const results = await Promise.allSettled(homes.map(refresh));
  const rows = results.flatMap((result) => (result.status === "fulfilled" ? result.value : []));
  if (!rows.length) {
    const failed = results.find((result) => result.status === "rejected");
    throw failed?.reason ?? new Error("No signed-in home in PI_NATIVE_AGY_ACCOUNTS_DIR");
  }
  return [...new Map(rows.map((row) => [row.id, row])).values()];
}

export function stream(model: Model, context: Context, options: SimpleStreamOptions = {}) {
  const home = accountHome(options.apiKey);
  return streamPiNative({ ...model, baseUrl, headers: undefined }, context, {
    ...options,
    apiKey: undefined,
    fetch: async (_url, init) => {
      // If discovery fails, the turn reports why.
      const rows = home && (await (rosters.get(home) ?? refresh(home)).catch(() => undefined));
      if (rows && !rows.some((row) => row.id === model.id)) {
        // agy's own wording. omp reads it as "this account lacks the model" and tries the next one.
        const errorMessage = `Unknown model ID: ${model.id}`;
        const event = JSON.stringify({ type: "error", reason: "error", errorMessage });
        return new Response(`data: ${event}\n\ndata: [DONE]\n\n`, {
          headers: { "Content-Type": "text/event-stream" },
        });
      }
      return nativeRequest("stream", init, options.signal, home);
    },
  });
}
