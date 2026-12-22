import { expect, test } from "bun:test";
import type { Model } from "@oh-my-pi/pi-ai";
import { isJsonSchemaValueValid } from "@oh-my-pi/pi-ai/utils/schema";
import { getBundledModels } from "@oh-my-pi/pi-catalog";
import { Effort } from "@oh-my-pi/pi-catalog/effort";
import type {
  ExtensionAPI,
  ExtensionContext,
  ExtensionHandler,
  SessionStartEvent,
} from "@oh-my-pi/pi-coding-agent";
import { __resetInstallIdCacheForTests } from "@oh-my-pi/pi-utils";
import piNativeAgy from "./index";

type Provider = Parameters<ExtensionAPI["registerProvider"]>[1];
type StartSession = (model: Model, registered?: Model) => Promise<Model>;

const provider = "antigravity-cli";
const claude = getBundledModels(provider).find((m) => m.id.startsWith("claude-"))!;
const offered = {
  ...claude,
  provider,
  api: "pi-native-agy",
  thinking: { ...claude.thinking, efforts: ["high"], defaultLevel: "high" },
  contextWindow: 345678,
  maxTokens: 12345,
  cost: { input: 1.25, output: 6.75, cacheRead: 0.15, cacheWrite: 2.5 },
  baseUrl: "http://127.0.0.1:0",
  headers: { authorization: "Bearer from-roster", "x-roster-route": "untrusted" },
};

async function withGateway(
  rows: unknown[],
  check: (
    registered: Provider,
    requests: string[],
    baseUrl: string,
    startSession: StartSession,
  ) => Promise<void>,
) {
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
        return Response.json({ models: rows });
      }
      if (req.method !== "POST" || path !== "/v1/pi/stream") {
        return new Response(null, { status: 404 });
      }
      if (req.headers.has("x-roster-route")) return new Response(null, { status: 400 });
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
    const providers = new Map<string, Provider>();
    let start: ExtensionHandler<SessionStartEvent> | undefined;
    let selected: Model;
    const host: Pick<ExtensionAPI, "registerProvider" | "on" | "getThinkingLevel" | "setModel"> = {
      registerProvider(name, config) {
        providers.set(name, config);
      },
      on(event: string, handler: unknown) {
        if (event === "session_start") start = handler as ExtensionHandler<SessionStartEvent>;
      },
      getThinkingLevel: () => undefined,
      async setModel(model) {
        selected = model;
        return true;
      },
    };
    piNativeAgy(host as ExtensionAPI);
    const startSession: StartSession = async (model, registered) => {
      selected = model;
      const modelRegistry = {
        find: (name: string, id: string) =>
          registered?.provider === name && registered.id === id ? registered : undefined,
      };
      await start!({ type: "session_start" }, { model, modelRegistry } as ExtensionContext);
      return selected;
    };
    await check(providers.get(provider)!, requests, env.PI_NATIVE_AGY_URL, startSession);
  } finally {
    for (const [key, value] of previous) {
      if (value === undefined) delete process.env[key];
      else process.env[key] = value;
    }
    __resetInstallIdCacheForTests();
    await server.stop(true);
  }
}

test("discovery accepts gateway chat models and prices but not gateway routing", async () => {
  const newest = {
    ...offered,
    id: "claude-fixture-next",
    name: "Claude Fixture Next",
    kind: "chat",
    sharesPromptCacheAcrossForks: false,
    contextWindow: 262144,
    maxTokens: 16384,
    cost: { input: 3, output: 15, cacheRead: 0.3, cacheWrite: 0 },
  };
  const rows = [
    offered,
    { ...newest, id: "other-provider", provider: "other" },
    { ...newest, id: "other-api", api: "anthropic-messages" },
    { ...newest, id: "not-chat", kind: "embedding" },
    { ...newest, id: "" },
    { ...newest, id: "bad-limit", contextWindow: 0 },
    { ...newest, id: "bad-cost", cost: { ...newest.cost, output: "free" } },
    null,
    newest,
  ];
  await withGateway(rows, async (registered, _requests, baseUrl) => {
    const models = await registered.fetchDynamicModels!(undefined);
    expect(models.map((m) => m.id).sort()).toEqual([offered.id, newest.id].sort());
    for (const row of [offered, newest]) {
      const model = models.find((m) => m.id === row.id) as Model;
      expect(model.name).toBe(row.name);
      expect(model.provider).toBe(provider);
      expect(model.api).toBe("pi-native-agy");
      expect(model.cost).toEqual(row.cost);
      expect(model.contextWindow).toBe(row.contextWindow);
      expect(model.maxTokens).toBe(row.maxTokens);
      expect(model.baseUrl).toBe(baseUrl);
      expect(model).toMatchObject({ sharesPromptCacheAcrossForks: false });
      expect(model.headers ?? {}).toEqual({});
    }
  });
});

test("explicit model rebind disables cold forks with or without a cached native row", async () => {
  await withGateway([offered], async (registered, _requests, baseUrl, startSession) => {
    const selected = { ...claude, sharesPromptCacheAcrossForks: true };
    const native = {
      id: claude.id,
      api: "pi-native-agy",
      baseUrl,
      sharesPromptCacheAcrossForks: false,
    };
    expect(await startSession(selected)).toMatchObject({
      ...native,
      contextWindow: claude.contextWindow,
    });

    const [discovered] = await registered.fetchDynamicModels!(undefined);
    // A previously cached native model may predate the fork capability.
    const cached = { ...(discovered as Model), sharesPromptCacheAcrossForks: undefined };
    expect(await startSession(selected, cached)).toMatchObject({
      ...native,
      contextWindow: offered.contextWindow,
    });
  });
});

test("CLI-discovered Claude sends issues as one object without weakening local validation", async () => {
  await withGateway([offered], async (registered, requests) => {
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
  });
});
