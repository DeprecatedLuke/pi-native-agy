import type { ExtensionAPI } from "@oh-my-pi/pi-coding-agent";
import { getProviderDefinition } from "@oh-my-pi/pi-ai/registry/registry";
import { streamPiNative } from "@oh-my-pi/pi-ai/providers/pi-native-client";
import {
  flattenTopLevelObjectUnion,
  normalizeSchemaForGoogle,
  toolWireSchema,
} from "@oh-my-pi/pi-ai/utils/schema";
import { api, models, provider } from "./catalog";
import { roster, stream } from "./client";

export default function piNativeAgy(pi: ExtensionAPI) {
  const url = process.env.PI_NATIVE_AGY_URL?.trim() || undefined;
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
          // Keep long-lived credentials in omp's auth storage.
          getApiKey: (c) => JSON.stringify({ token: c.access, expiresAt: c.expires }),
        },
    async discoverModels({ accounts }) {
      // Fetch each signed-in account separately. A failed discovery must not
      // replace a complete cached roster with a partial one.
      const keys = url ? [token!] : [...new Set(accounts.map((account) => account.apiKey))];
      if (!keys.length) return null;
      const rows = new Map<string, (typeof models)[number]>();
      for (const key of keys) {
        for (const row of await roster(key, url)) {
          const model = models.find((m) => m.id === row.id);
          if (!model || row.api !== api || row.provider !== provider) continue;
          const previous = rows.get(row.id);
          const thinking = row.thinking ?? previous?.thinking;
          rows.set(row.id, {
            ...model,
            baseUrl,
            thinking:
              thinking && previous?.thinking?.efforts && row.thinking?.efforts
                ? {
                    ...thinking,
                    efforts: [...new Set([...previous.thinking.efforts, ...row.thinking.efforts])],
                  }
                : thinking,
          });
        }
      }
      return [...rows.values()];
    },
    streamSimple(model, context, options) {
      // ArkType and Zod tools are executable objects, not JSON Schema. Convert
      // before the pi-native client serializes the context, on both transports.
      const wire = {
        ...context,
        tools: context.tools?.map((tool) => {
          const schema = toolWireSchema(tool);
          // Claude and GPT reject root unions such as the issues tool. Keep
          // the precise branch validation on omp's execution side.
          const root = model.id.startsWith("gemini-") ? schema : flattenTopLevelObjectUnion(schema);
          return {
            name: tool.name,
            description: tool.description,
            parameters: normalizeSchemaForGoogle(root) as typeof tool.parameters,
          };
        }),
      };
      if (!url) return stream(model, wire, options);
      return streamPiNative({ ...model, baseUrl, headers: undefined }, wire, {
        ...options,
        apiKey: token,
        fetch: (input, init) => fetch(input, { ...init, redirect: "error" }),
      });
    },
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
