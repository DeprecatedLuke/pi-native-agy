import type { ExtensionAPI } from "@oh-my-pi/pi-coding-agent";
import { getProviderDefinition } from "@oh-my-pi/pi-ai/registry/registry";
import { streamPiNative } from "@oh-my-pi/pi-ai/providers/pi-native-client";
import { api, models, provider } from "./catalog";
import { stream } from "./client";

export default function piNativeAgy(pi: ExtensionAPI) {
  const url = process.env.PI_NATIVE_AGY_URL?.trim();
  const token = process.env.PI_NATIVE_AGY_TOKEN?.trim();
  if (url && (!/^http:\/\/127\.0\.0\.1:\d+\/?$/.test(url) || !token)) {
    throw new Error("Set PI_NATIVE_AGY_URL=http://127.0.0.1:PORT and PI_NATIVE_AGY_TOKEN together");
  }
  const baseUrl = url ?? "http://localhost";
  const builtin = getProviderDefinition(provider);
  if (!builtin?.login)
    throw new Error("pi-native-agy requires omp's Antigravity CLI login provider");
  pi.registerProvider(provider, {
    api,
    baseUrl,
    models: models.map((m) => ({
      ...m,
      baseUrl,
      contextWindow: m.contextWindow!,
      maxTokens: m.maxTokens!,
    })),
    apiKey: url ? "PI_NATIVE_AGY_TOKEN" : undefined,
    oauth: url
      ? undefined
      : {
          name: builtin.name,
          login: builtin.login,
          refreshToken: builtin.refreshToken,
          getApiKey: (c) =>
            JSON.stringify({
              token: c.access,
              expiresAt: c.expires,
              refreshToken: c.refresh,
              email: c.email,
              accountId: c.accountId,
            }),
        },
    streamSimple: url
      ? (model, context, options) =>
          streamPiNative({ ...model, baseUrl, headers: undefined }, context, {
            ...options,
            apiKey: token,
            fetch: (input, init) => fetch(input, { ...init, redirect: "error" }),
          })
      : stream,
  });
  // An explicit --model can resolve against the bundled catalog before
  // extension registration. Rebind that selection to the native row.
  pi.on("session_start", async (_event, ctx) => {
    if (ctx.model?.provider !== provider || ctx.model.api === api) return;
    const native = ctx.modelRegistry.find(provider, ctx.model.id);
    if (native?.api !== api) return;
    const effort = pi.getThinkingLevel();
    if ((await pi.setModel(native)) && effort && pi.getThinkingLevel() !== effort) {
      pi.setThinkingLevel(effort);
    }
  });
}
