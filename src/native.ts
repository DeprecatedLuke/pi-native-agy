import { setTimeout as delay } from "node:timers/promises";
import type { Context, Model, SimpleStreamOptions, ToolChoice } from "@oh-my-pi/pi-ai";
import { finalize, ProviderHttpError } from "@oh-my-pi/pi-ai/error";
import {
  createInitialAssistantMessage,
  failStream,
  finishStream,
} from "@oh-my-pi/pi-ai/providers/assistant-stream";
import {
  buildGoogleGenerateContentParams,
  consumeGoogleStream,
  followGoogleContinuations,
  type GenerateContentResponse,
  type GoogleSharedStreamOptions,
} from "@oh-my-pi/pi-ai/providers/google-shared";
import { AssistantMessageEventStream } from "@oh-my-pi/pi-ai/utils/event-stream";
import { readSseJson } from "@oh-my-pi/pi-utils";
import { effortFor } from "./catalog";
import type { AgyPool } from "./agy";
import type { Grant } from "./grant";
import type { Route } from "./relay";

function toolChoice(
  choice: ToolChoice | undefined,
  context: Context,
): GoogleSharedStreamOptions["toolChoice"] {
  if (!choice || choice === "auto" || choice === "none") return choice;
  if (!context.tools?.length) throw new Error("Tool choice requires tool definitions");
  if (typeof choice === "string") return "any";
  const name =
    "function" in choice ? choice.function.name : "name" in choice ? choice.name : "computer";
  if (!context.tools.some((t) => t.name === name))
    throw new Error(`Unknown required tool: ${name}`);
  return { mode: "ANY", allowedFunctionNames: [name] };
}

// The Google codec's public types name its two built-in transports. Keep our
// actual API identity at runtime: transformMessages uses it to retain signatures.
function wireModel(model: Model) {
  return {
    ...model,
    compat: { supportsFunctionPartId: true, multimodalFunctionResponse: true },
  } as Model<"google-generative-ai">;
}

export function nativeBody(
  route: Route,
  model: Model,
  context: Context,
  options: SimpleStreamOptions,
) {
  const { contents, config } = buildGoogleGenerateContentParams(wireModel(model), context, {
    toolChoice: toolChoice(options.toolChoice, context),
    temperature: options.temperature,
    topP: options.topP,
    topK: options.topK,
    presencePenalty: options.presencePenalty,
    maxTokens: options.maxTokens,
  });
  if (!contents.length) throw new Error("No input messages for agy");
  const { systemInstruction, tools, toolConfig, ...sampling } = config ?? {};
  const { labels, sessionId, generationConfig } = route.envelope.request;
  const session = options.promptCacheKey || options.sessionId;
  // agy uses a signed decimal int64. A stable key survives worker retirement,
  // broker refresh and restart. No transcript, cwd or literal session id leaks.
  const cacheId = session
    ? Buffer.from(Bun.SHA256.hash(session, "hex"), "hex").readBigInt64BE().toString()
    : sessionId;
  return {
    ...route.envelope,
    request: {
      sessionId: cacheId,
      labels,
      contents,
      systemInstruction: systemInstruction && { ...systemInstruction, role: "user" },
      tools,
      toolConfig,
      generationConfig: {
        ...generationConfig,
        ...sampling,
        stopSequences: options.stopSequences,
        frequencyPenalty: options.frequencyPenalty,
        ...(options.hideThinkingSummary && generationConfig?.thinkingConfig
          ? { thinkingConfig: { ...generationConfig.thinkingConfig, includeThoughts: false } }
          : {}),
      },
    },
  };
}

interface Frame {
  response?: GenerateContentResponse;
  error?: GenerateContentResponse["error"];
}

async function* upstream(route: Route, body: object, signal: AbortSignal) {
  const payload = JSON.stringify(body);
  for (let attempt = 0; ; attempt++) {
    const res = await fetch(route.url, {
      method: "POST",
      headers: route.headers,
      body: payload,
      redirect: "error",
      signal,
      timeout: false,
    });
    if (!res.ok) {
      const text = await res.text();
      let detail: Frame["error"];
      try {
        detail = JSON.parse(text)?.error;
      } catch {
        /* non-JSON gateway error */
      }
      // A transient upstream NOT_FOUND is common. Never replay a 200 stream
      // after even one partial call; auth/quota rotation belongs to omp.
      if (attempt === 0 && res.status === 404 && detail?.status === "NOT_FOUND") {
        await delay(350, undefined, { signal });
        continue;
      }
      const reason = (detail?.message || res.statusText).slice(0, 2048);
      throw new ProviderHttpError(
        `agy ${detail?.status ?? "HTTP"} (${res.status}): ${reason}`,
        res.status,
        { headers: res.headers, code: detail?.status },
      );
    }
    if (!res.body || !res.headers.get("content-type")?.includes("text/event-stream"))
      throw new Error("Expected agy SSE response");
    for await (const frame of readSseJson<Frame>(res.body, signal)) {
      if (frame.error) yield { error: frame.error };
      else if (frame.response) yield frame.response;
    }
    return;
  }
}

export function streamNative(
  pool: AgyPool,
  grant: Grant,
  model: Model,
  context: Context,
  options: SimpleStreamOptions,
  signal: AbortSignal,
) {
  const stream = new AssistantMessageEventStream();
  const output = createInitialAssistantMessage(model.api, model.provider, model.id);
  const start = performance.now();
  let first: number | undefined;
  stream.push({ type: "start", partial: output });
  void (async () => {
    const route = await pool.route(
      grant,
      options.sessionId,
      model.id,
      effortFor(model, options),
      signal,
    );
    const body = nativeBody(route, model, context, options);
    const segments = followGoogleContinuations(
      upstream(route, body, signal),
      (chunk) => chunk,
      async (continuationToken) =>
        upstream(route, { ...body, request: { ...body.request, continuationToken } }, signal),
    );
    async function* chunks() {
      for await (const chunk of segments) {
        if (chunk.responseId) output.responseId = chunk.responseId;
        if (chunk.candidates?.[0]?.content?.parts?.length) first ??= performance.now();
        yield chunk;
      }
    }
    await consumeGoogleStream({
      googleStream: chunks(),
      output,
      stream,
      model: wireModel(model),
      options: { signal },
    });
    output.usage.contextTokens ??= output.usage.totalTokens;
    if (output.stopReason === "error" || output.stopReason === "aborted")
      throw new Error(output.errorMessage);
    finishStream(stream, output, output.stopReason, start, first);
  })().catch(async (error) => {
    const failure = await finalize(error, {
      api: model.api,
      provider: model.provider,
      model: model.id,
      signal,
    });
    failStream(stream, output, failure, start, first);
  });
  return stream;
}
