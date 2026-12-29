import { expect, spyOn, test } from "bun:test";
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
import * as addon from "./native";
import { usage } from "./usage";

type Provider = Parameters<ExtensionAPI["registerProvider"]>[1];
type StartSession = (model: Model, registered?: Model) => Promise<Model>;

const provider = "antigravity-cli";
const baseUrl = "http://localhost";
const agyPolicy = {
  sideTurnCache: "never",
  handoffSession: "live",
  omitMaxOutputTokens: true,
  sharesPromptCacheAcrossForks: false,
  supportsLiveHandoff: true,
} as const;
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

async function withProvider(
  rows: unknown[],
  check: (registered: Provider, requests: string[], startSession: StartSession) => Promise<void>,
) {
  const requests: string[] = [];
  const request = spyOn(addon, "nativeRequest").mockImplementation(async (operation, init) => {
    if (operation === "models") return Response.json({ models: rows });
    if (new Headers(init?.headers).has("x-roster-route")) {
      throw new Error("Forwarded routing headers from model discovery");
    }
    if (typeof init?.body !== "string") throw new Error("Expected a JSON request body");
    requests.push(init.body);
    const message = {
      role: "assistant",
      content: [{ type: "text", text: "accepted" }],
      stopReason: "stop",
    };
    const done = JSON.stringify({ type: "done", reason: "stop", message });
    return new Response(`data: ${done}\n\ndata: [DONE]\n\n`, {
      headers: { "Content-Type": "text/event-stream" },
    });
  });

  const env = {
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
    await check(providers.get(provider)!, requests, startSession);
  } finally {
    request.mockRestore();
    for (const [key, value] of previous) {
      if (value === undefined) delete process.env[key];
      else process.env[key] = value;
    }
    __resetInstallIdCacheForTests();
  }
}

test("discovery accepts chat models and prices but not routing overrides", async () => {
  const newest = {
    ...offered,
    id: "claude-fixture-next",
    name: "Claude Fixture Next",
    kind: "chat",
    sideTurnCache: "always",
    handoffSession: "fork",
    omitMaxOutputTokens: false,
    sharesPromptCacheAcrossForks: true,
    supportsLiveHandoff: false,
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
  await withProvider(rows, async (registered) => {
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
      expect(model).toMatchObject(agyPolicy);
      expect(model.headers ?? {}).toEqual({});
    }
  });
});

test("registration requires cap omission but leaves newer session rules optional", async () => {
  await withProvider([], async (registered) => {
    expect(Reflect.get(registered, "rules")).toEqual({ "omit-max-output-tokens": true });
    expect(Reflect.get(registered, "optionalRules")).toEqual({
      "side-turn-cache": "never",
      "handoff-session": "live",
    });
  });
});

test("session start upgrades bundled selections, stale native policy and stale routing", async () => {
  await withProvider([offered], async (registered, _requests, startSession) => {
    const selected = { ...claude, sharesPromptCacheAcrossForks: true };
    const native = {
      id: claude.id,
      api: "pi-native-agy",
      baseUrl,
      ...agyPolicy,
    };
    expect(await startSession(selected)).toMatchObject({
      ...native,
      contextWindow: claude.contextWindow,
    });

    const [discovered] = await registered.fetchDynamicModels!(undefined);
    // A native row with all three legacy flags must still acquire the new policy.
    const cached = {
      ...(discovered as Model),
      sideTurnCache: undefined,
      handoffSession: undefined,
    };
    for (const selection of [selected, cached]) {
      expect(await startSession(selection, cached)).toMatchObject({
        ...native,
        contextWindow: offered.contextWindow,
      });
    }

    // Both the selected row and the registry can retain an old route despite current policy.
    for (const route of [
      { baseUrl: offered.baseUrl },
      { headers: offered.headers },
      { baseUrl: offered.baseUrl, headers: offered.headers },
    ]) {
      const stale = { ...(discovered as Model), ...route };
      const rebound = await startSession(stale, stale);
      expect(rebound).toMatchObject({ ...native, contextWindow: offered.contextWindow });
      expect(rebound.headers ?? {}).toEqual({});
    }
  });
});

test("streamSimple strips helper output caps without mutating caller options", async () => {
  await withProvider([offered], async (registered, requests) => {
    const [model] = await registered.fetchDynamicModels!(undefined);
    const context = { messages: [{ role: "user" as const, content: "Summarize", timestamp: 0 }] };
    // Older hosts can dispatch a cached model without the cap directive.
    for (const row of [model, { ...model, omitMaxOutputTokens: undefined }]) {
      const options = { sessionId: "summary:side:1", maxTokens: 256 };
      const original = { ...options };
      const result = await registered.streamSimple!(row as Model, context, options).result();
      expect(result.stopReason).toBe("stop");
      expect(options).toEqual(original);
    }
    expect(requests.map((body) => JSON.parse(body).options)).toEqual([
      { sessionId: "summary:side:1" },
      { sessionId: "summary:side:1" },
    ]);
  });
});

test("CLI-discovered Claude sends issues as one object without weakening local validation", async () => {
  await withProvider([offered], async (registered, requests) => {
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

test("assertSandboxEnabled allows unset and truthy values and rejects falsy or invalid values", () => {
  for (const value of [undefined, "1", "true", "t", "yes", "y", "on", " TRUE "]) {
    expect(() => addon.assertSandboxEnabled(value)).not.toThrow();
  }
  for (const value of ["", "0", "false", "f", "off", "no", "n", "FALSE", " 0 ", "maybe"]) {
    expect(() => addon.assertSandboxEnabled(value)).toThrow(/sandboxing is mandatory/i);
  }
});

test("engineArgs forwards options in deterministic order, omits --sandbox, and rejects falsy PI_NATIVE_AGY_SANDBOX", () => {
  expect(addon.engineArgs({})).toEqual([]);
  expect(
    addon.engineArgs({
      PI_NATIVE_AGY_STATE_TTL_SECS: "3600",
      PI_NATIVE_AGY_IDLE_TTL_SECS: "2400",
      PI_NATIVE_AGY_SANDBOX: "1",
    }),
  ).toEqual(["--idle-ttl-secs=2400", "--state-ttl-secs=3600"]);
  for (const value of ["1", "true", "TRUE", "yes", "y", "t", "on", " true "]) {
    expect(addon.engineArgs({ PI_NATIVE_AGY_SANDBOX: value })).toEqual([]);
  }
  for (const value of ["0", "false", "FALSE", "no", "n", "f", "off", " 0 ", ""]) {
    expect(() => addon.engineArgs({ PI_NATIVE_AGY_SANDBOX: value })).toThrow(
      /sandboxing is mandatory/i,
    );
  }
});

test("agyEnv omits desktop XDG and DBus variables", () => {
  const keys = [
    "XDG_CONFIG_HOME",
    "XDG_DATA_HOME",
    "XDG_RUNTIME_DIR",
    "DBUS_SESSION_BUS_ADDRESS",
  ] as const;
  const previous = keys.map((key) => [key, process.env[key]] as const);
  try {
    for (const key of keys) process.env[key] = `/tmp/${key.toLowerCase()}`;
    const env = addon.agyEnv();
    for (const key of keys) expect(env).not.toHaveProperty(key);
  } finally {
    for (const [key, value] of previous) {
      if (value === undefined) delete process.env[key];
      else process.env[key] = value;
    }
  }
});

test("piNativeAgy throws when PI_NATIVE_AGY_SANDBOX is disabled and registers cleanly otherwise", () => {
  const previous = process.env.PI_NATIVE_AGY_SANDBOX;
  const createHost = () => {
    let registered = 0;
    const host: Pick<ExtensionAPI, "registerProvider" | "on" | "getThinkingLevel" | "setModel"> = {
      registerProvider() {
        registered += 1;
      },
      on() {},
      getThinkingLevel: () => undefined,
      async setModel() {
        return true;
      },
    };
    return { host: host as ExtensionAPI, count: () => registered };
  };
  try {
    for (const value of [undefined, "1"]) {
      if (value === undefined) delete process.env.PI_NATIVE_AGY_SANDBOX;
      else process.env.PI_NATIVE_AGY_SANDBOX = value;
      const { host, count } = createHost();
      expect(() => piNativeAgy(host)).not.toThrow();
      expect(count()).toBe(1);
    }
    for (const value of ["0", "false"]) {
      process.env.PI_NATIVE_AGY_SANDBOX = value;
      const { host, count } = createHost();
      expect(() => piNativeAgy(host)).toThrow(/sandboxing is mandatory/i);
      expect(count()).toBe(0);
    }
  } finally {
    if (previous === undefined) delete process.env.PI_NATIVE_AGY_SANDBOX;
    else process.env.PI_NATIVE_AGY_SANDBOX = previous;
  }
});

test("usage.fetchUsage delegates to nativeRequest('usage'), parses limits, and surfaces errors", async () => {
  const previous = process.env.PI_NATIVE_AGY_ACCOUNTS_DIR;
  delete process.env.PI_NATIVE_AGY_ACCOUNTS_DIR;
  const calls: Array<{
    operation: string;
    init: RequestInit | undefined;
    signal: AbortSignal | undefined;
    home: string | undefined;
  }> = [];
  const native = spyOn(addon, "nativeRequest");
  try {
    native.mockImplementation(async (operation, init, signal, home) => {
      calls.push({ operation, init, signal, home });
      return new Response(
        JSON.stringify({
          output:
            "Gemini Models\tWeekly Limit Remaining\t79%\t2027-01-01T14:08:27Z\n" +
            "Claude and GPT models\tFive Hour Limit Remaining\t0%\t2026-12-28T02:43:32Z\n",
        }),
        { status: 200, headers: { "Content-Type": "application/json" } },
      );
    });

    const report = await usage.fetchUsage(
      {
        provider,
        credential: { type: "oauth", email: "user@example.com", accountId: "acct-1" },
      },
      { fetch },
    );
    expect(calls).toHaveLength(1);
    expect(calls[0].operation).toBe("usage");
    expect(calls[0].init).toBeUndefined();
    expect(calls[0].signal).toBeInstanceOf(AbortSignal);
    expect(calls[0].home).toBeUndefined();
    expect(report).toMatchObject({
      provider,
      metadata: { email: "user@example.com", accountId: "acct-1" },
      limits: [
        {
          id: "antigravity-cli:gemini-models:7d",
          window: { resetsAt: Date.parse("2027-01-01T14:08:27Z") },
          amount: { remainingFraction: 0.79 },
          status: "ok",
        },
        {
          id: "antigravity-cli:claude-and-gpt-models:5h",
          amount: { usedFraction: 1 },
          status: "exhausted",
        },
      ],
    });

    native.mockImplementation(
      async () =>
        new Response(
          JSON.stringify({
            error: {
              message:
                "agy file login required for the sandbox; run SSH_TTY=pi-native-agy agy acp --login",
            },
          }),
          { status: 401, headers: { "Content-Type": "application/json" } },
        ),
    );
    await expect(
      usage.fetchUsage({ provider, credential: { type: "oauth" } }, { fetch }),
    ).rejects.toThrow("agy file login required for the sandbox");

    native.mockImplementation(
      async () =>
        new Response(JSON.stringify({ output: "no quota rows here\n" }), {
          status: 200,
          headers: { "Content-Type": "application/json" },
        }),
    );
    await expect(
      usage.fetchUsage({ provider, credential: { type: "oauth" } }, { fetch }),
    ).rejects.toThrow("agy /usage returned no quota limits");
  } finally {
    native.mockRestore();
    if (previous === undefined) delete process.env.PI_NATIVE_AGY_ACCOUNTS_DIR;
    else process.env.PI_NATIVE_AGY_ACCOUNTS_DIR = previous;
  }
});
