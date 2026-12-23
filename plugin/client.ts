import type { Context, Model, SimpleStreamOptions } from "@oh-my-pi/pi-ai";
import { streamPiNative } from "@oh-my-pi/pi-ai/providers/pi-native-client";
import { fetchPiNativeModels } from "@oh-my-pi/pi-catalog";
import { isChatModel, provider, sessionPolicy } from "./catalog";
import { nativeRequest } from "./native";

// omp requires a base URL for its pi-native codecs. Both fetch callbacks
// below call the addon directly and never resolve this address.
export const baseUrl = "http://localhost";

export async function roster() {
  const signal = AbortSignal.timeout(65_000);
  // Decode only model facts, never routing overrides from catalog rows.
  const rows = await fetchPiNativeModels({
    providerId: provider,
    baseUrl,
    fetch: async (_url, init) => {
      const response = await nativeRequest("models", { ...init, signal });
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

export function stream(model: Model, context: Context, options: SimpleStreamOptions = {}) {
  return streamPiNative({ ...model, baseUrl, headers: undefined }, context, {
    ...options,
    apiKey: undefined,
    fetch: (_url, init) => nativeRequest("stream", init, options.signal),
  });
}
