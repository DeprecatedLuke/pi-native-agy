import type { ExtensionAPI } from "@oh-my-pi/pi-coding-agent";
import { getProviderDefinition } from "@oh-my-pi/pi-ai/registry/registry";
import { api, models, provider } from "./catalog";
import { stream } from "./client";

export default function piNativeAgy(pi: ExtensionAPI) {
  const builtin = getProviderDefinition(provider);
  if (!builtin?.login)
    throw new Error("pi-native-agy requires omp's Antigravity CLI login provider");
  pi.registerProvider(provider, {
    api,
    baseUrl: "http://localhost",
    models: models.map((m) => ({ ...m, contextWindow: m.contextWindow!, maxTokens: m.maxTokens! })),
    oauth: {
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
    streamSimple: stream,
  });
  // An explicit --model can resolve against the bundled catalog before
  // extension registration. Rebind that selection to the native row.
  pi.on("session_start", async (_event, ctx) => {
    if (ctx.model?.provider !== provider || ctx.model.api === api) return;
    const native = ctx.modelRegistry.find(provider, ctx.model.id);
    if (native?.api === api) await pi.setModel(native);
  });
}
