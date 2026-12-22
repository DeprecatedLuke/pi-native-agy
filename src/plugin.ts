import type { Context, Model, SimpleStreamOptions } from "@oh-my-pi/pi-ai";
import type { ExtensionAPI } from "@oh-my-pi/pi-coding-agent";
import { streamPiNative } from "@oh-my-pi/pi-ai/providers/pi-native-client";
import {
  mergeRootObjectUnion,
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
  function dispatch(model: Model, context: Context, options?: SimpleStreamOptions) {
    // ArkType and Zod tools are executable objects, not JSON Schema. Convert
    // before the pi-native client serializes the context, on both transports.
    const wire = {
      ...context,
      tools: context.tools?.map((tool) => {
        const schema = toolWireSchema(tool);
        // Claude and GPT reject root unions such as the issues tool. Keep
        // the precise branch validation on omp's execution side.
        const root = model.id.startsWith("gemini-") ? schema : mergeRootObjectUnion(schema);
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
  }

  pi.registerProvider(provider, {
    api,
    baseUrl,
    // The private Unix socket uses file permissions, not an HTTP credential.
    apiKey: url ? "PI_NATIVE_AGY_TOKEN" : api,
    // Register the custom API directly. A provider-wide `stream` override
    // invokes omp's built-in option mapper, which rejects plugin-defined APIs.
    streamSimple: dispatch,
    // Static overlays survive a successful refresh and put unavailable models
    // back on the list. Only the CLI can say which variants this login has.
    async fetchDynamicModels() {
      const rows = await roster(url, token);
      return rows.flatMap((row) => {
        const model = models.find((m) => m.id === row.id);
        if (!model || row.api !== api || row.provider !== provider) return [];
        return [
          {
            ...model,
            baseUrl,
            contextWindow: model.contextWindow!,
            maxTokens: model.maxTokens!,
            thinking: row.thinking,
          },
        ];
      });
    },
  });
  // An explicit --model can resolve against the bundled catalog before
  // extension registration. Rebind that selection to the native row.
  pi.on("session_start", async (_event, ctx) => {
    if (ctx.model?.provider !== provider || ctx.model.api === api) return;
    const selected = ctx.model;
    const found = ctx.modelRegistry.find(provider, selected.id);
    const native = found?.api === api ? found : { ...selected, api, baseUrl };
    const effort = pi.getThinkingLevel();
    if ((await pi.setModel(native)) && effort && pi.getThinkingLevel() !== effort) {
      pi.setThinkingLevel(effort);
    }
  });
}
