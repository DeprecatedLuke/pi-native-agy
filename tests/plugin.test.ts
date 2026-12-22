import { expect, test } from "bun:test";
import type { Model } from "@oh-my-pi/pi-ai";
import { isJsonSchemaValueValid } from "@oh-my-pi/pi-ai/utils/schema";
import { getBundledModels } from "@oh-my-pi/pi-catalog";
import { Effort } from "@oh-my-pi/pi-catalog/effort";
import type { ExtensionAPI } from "@oh-my-pi/pi-coding-agent";
import { __resetInstallIdCacheForTests } from "@oh-my-pi/pi-utils";
import piNativeAgy from "../src/plugin";

test("CLI-discovered Claude sends issues as one object without weakening local validation", async () => {
  const provider = "antigravity-cli";
  const claude = getBundledModels(provider).find((m) => m.id.startsWith("claude-"))!;
  const offered = {
    ...claude,
    provider,
    api: "pi-native-agy",
    thinking: { ...claude.thinking, efforts: ["high"], defaultLevel: "high" },
  };
  const token = crypto.randomUUID();
  const requests: string[] = [];
  const server = Bun.serve({
    hostname: "127.0.0.1",
    port: 0,
    async fetch(req) {
      if (req.headers.get("authorization") !== `Bearer ${token}`) {
        return new Response(null, { status: 401 });
      }
      const path = new URL(req.url).pathname;
      if (req.method === "GET" && path === "/v1/pi/models") {
        return Response.json({ models: [offered] });
      }
      if (req.method !== "POST" || path !== "/v1/pi/stream") {
        return new Response(null, { status: 404 });
      }
      requests.push(await req.text());
      const message = {
        role: "assistant",
        content: [{ type: "text", text: "accepted" }],
        stopReason: "stop",
      };
      const done = JSON.stringify({ type: "done", reason: "stop", message });
      return new Response(`data: ${done}\n\ndata: [DONE]\n\n`, {
        headers: { "Content-Type": "text/event-stream" },
      });
    },
  });

  const env = {
    PI_NATIVE_AGY_URL: `http://127.0.0.1:${server.port}`,
    PI_NATIVE_AGY_TOKEN: token,
    NO_PROXY: "127.0.0.1",
    no_proxy: "127.0.0.1",
    // streamPiNative's installation ID falls back to memory under a non-directory.
    HOME: "/dev/null",
    PI_CONFIG_DIR: ".omp",
  };
  const previous = Object.keys(env).map((key) => [key, process.env[key]] as const);
  try {
    Object.assign(process.env, env);
    __resetInstallIdCacheForTests();
    const providers = new Map<string, Parameters<ExtensionAPI["registerProvider"]>[1]>();
    const host: Pick<ExtensionAPI, "registerProvider" | "on"> = {
      registerProvider(name, config) {
        providers.set(name, config);
      },
      on() {},
    };
    piNativeAgy(host as ExtensionAPI);
    const registered = providers.get(provider)!;
    expect(registered.models ?? []).toEqual([]);
    const models = await registered.fetchDynamicModels!(undefined);
    expect(models.map((m) => m.id)).toEqual([claude.id]);
    const model = models[0] as Model;
    expect(registered.api).toBe("pi-native-agy");
    expect(model.api).toBe("pi-native-agy");
    expect(model.provider).toBe(provider);
    expect(model.thinking?.efforts).toEqual([Effort.High]);
    expect(model.thinking?.defaultLevel).toBe(Effort.High);

    const parameters = {
      anyOf: [
        {
          type: "object",
          properties: { op: { type: "string", const: "create" }, title: { type: "string" } },
          required: ["op", "title"],
        },
        {
          type: "object",
          properties: { op: { type: "string", const: "close" }, id: { type: "integer" } },
          required: ["op", "id"],
        },
      ],
    };
    const tool = { name: "issues", description: "Manage issues", parameters };
    const original = structuredClone(parameters);
    const result = await registered.streamSimple!(model, {
      systemPrompt: ["Use the issue tracker.", "Preserve titles."],
      messages: [{ role: "user", content: "Close issue 7", timestamp: 0 }],
      tools: [tool],
    }).result();
    expect(result.content).toEqual([{ type: "text", text: "accepted" }]);
    expect(requests).toHaveLength(1);
    const { modelId, context } = JSON.parse(requests[0]);
    expect(modelId).toBe(`${provider}/${claude.id}`);
    expect(context.systemPrompt).toEqual(["Use the issue tracker.", "Preserve titles."]);
    expect(context.tools[0].name).toBe("issues");
    const schema = context.tools[0].parameters;
    expect(schema.type).toBe("object");
    for (const key of ["anyOf", "oneOf", "allOf"]) expect(schema).not.toHaveProperty(key);
    expect(schema.required).toEqual(["op"]);
    expect(schema.properties.title.type).toBe("string");
    expect(schema.properties.id.type).toBe("integer");
    expect(isJsonSchemaValueValid(schema, { op: "create", title: "Bug" })).toBe(true);
    expect(isJsonSchemaValueValid(schema, { op: "close", id: 7 })).toBe(true);
    expect(isJsonSchemaValueValid(schema, { op: "unknown", id: 7 })).toBe(false);
    expect(tool.parameters).toEqual(original);
    expect(isJsonSchemaValueValid(tool.parameters, { op: "close", title: "Bug" })).toBe(false);
  } finally {
    for (const [key, value] of previous) {
      if (value === undefined) delete process.env[key];
      else process.env[key] = value;
    }
    __resetInstallIdCacheForTests();
    await server.stop(true);
  }
});
