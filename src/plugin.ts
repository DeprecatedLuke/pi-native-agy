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
  pi.registerProvider(provider, {
    api,
    baseUrl,
    models: models.map((m) => ({
      ...m,
      baseUrl,
      contextWindow: m.contextWindow!,
      maxTokens: m.maxTokens!,
    })),
    // Satisfy omp's key requirement without borrowing an OAuth account.
    // The private Unix socket uses file permissions, not an HTTP credential.
    apiKey: url ? "PI_NATIVE_AGY_TOKEN" : api,
    async discoverModels() {
      const rows = await roster(url, token);
      return rows.flatMap((row) => {
        const model = models.find((m) => m.id === row.id);
        if (!model || row.api !== api || row.provider !== provider) return [];
        return [{ ...model, baseUrl, thinking: row.thinking }];
      });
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
