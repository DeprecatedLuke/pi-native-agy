import type { Context, Model, SimpleStreamOptions } from "@oh-my-pi/pi-ai";
import type { ExtensionAPI } from "@oh-my-pi/pi-coding-agent";
import { streamPiNative } from "@oh-my-pi/pi-ai/providers/pi-native-client";
import { normalizeSchemaForGoogle, toolWireSchema } from "@oh-my-pi/pi-ai/utils/schema";
import { api, models, provider } from "./catalog";
import { roster, stream } from "./client";

type Schema = Record<string, unknown>;

// The fork's mergeRootObjectUnion is not exported by published omp builds.
// Keep alternative field schemas (especially discriminators) on the wire,
// but require only keys common to every branch of an anyOf/oneOf.
function objectRoot(schema: Schema): Schema {
  const keys = (s: Schema): string[] =>
    Array.isArray(s.required) ? s.required.filter((k) => typeof k === "string") : [];
  for (const kind of ["anyOf", "oneOf", "allOf"]) {
    const branches = schema[kind];
    if (!Array.isArray(branches) || !branches.length) continue;
    if (
      !branches.every(
        (b) => b && typeof b === "object" && !Array.isArray(b) && (!b.type || b.type === "object"),
      )
    ) {
      throw new Error(`Unsupported non-object tool root: ${kind}`);
    }
    const properties = new Map<string, unknown[]>();
    for (const branch of [schema, ...branches]) {
      for (const [name, field] of Object.entries(branch.properties ?? {})) {
        const variants = properties.get(name) ?? [];
        if (!variants.some((v) => Bun.deepEquals(v, field))) variants.push(field);
        properties.set(name, variants);
      }
    }
    const required = new Set(keys(schema));
    const sets = branches.map((b) => new Set(keys(b)));
    const fields = Object.fromEntries(
      Array.from(properties, ([name, variants]) => {
        const needed = (set: Set<string>) => set.has(name);
        if (kind === "allOf" ? sets.some(needed) : sets.every(needed)) required.add(name);
        return [name, variants.length === 1 ? variants[0] : { anyOf: variants }];
      }),
    );
    schema = { ...schema, type: "object", properties: fields };
    delete schema[kind];
    if (required.size) schema.required = [...required];
  }
  return schema;
}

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
        const root = model.id.startsWith("gemini-") ? schema : objectRoot(schema);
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
