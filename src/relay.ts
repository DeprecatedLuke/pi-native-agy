import { ProviderHttpError } from "@oh-my-pi/pi-ai/error";

const origin = "https://daily-cloudcode-pa.googleapis.com";
const generation = "/v1internal:streamGenerateContent";
const bootstrap = new Set(
  [
    "loadCodeAssist",
    "listExperiments",
    "fetchAdminControls",
    "fetchAvailableModels",
    "retrieveUserQuotaSummary",
    "fetchUserInfo",
  ].map((name) => `/v1internal:${name}`),
);

interface AgentEnvelope {
  model: string;
  requestType: string;
  request: {
    contents: unknown[];
    labels?: Record<string, string>;
    sessionId?: string;
    generationConfig?: { thinkingConfig?: Record<string, unknown>; maxOutputTokens?: number };
  };
}

export interface Route {
  envelope: AgentEnvelope;
  headers: Headers;
  url: string;
}

function upstreamHeaders(req: Request) {
  const headers = new Headers(req.headers);
  for (const name of [
    "host",
    "connection",
    "content-length",
    "accept-encoding",
    "transfer-encoding",
  ])
    headers.delete(name);
  return headers;
}

// agy also makes auxiliary title/checkpoint calls containing the marker. They
// must never spend a model call, claim the turn, or see the real completion.
function receipt() {
  const response = {
    candidates: [{ content: { role: "model", parts: [{ text: "OK" }] }, finishReason: "STOP" }],
  };
  return new Response(`data: ${JSON.stringify({ response })}\n\n`, {
    headers: { "content-type": "text/event-stream" },
  });
}

/** Private to one agy process. No global TLS changes or caller-controlled destinations. */
export class Relay {
  readonly #prefix = `/${crypto.randomUUID()}`;
  readonly #lifetime = new AbortController();
  readonly #server = Bun.serve({
    hostname: "127.0.0.1",
    port: 0,
    idleTimeout: 60,
    fetch: (req) =>
      this.#receive(req).catch((error) => {
        this.failure ??= error;
        return new Response(null, { status: 502 });
      }),
  });
  readonly endpoint = this.#server.url.origin + this.#prefix;
  failure?: Error;
  #turn?: { marker: string; route?: Route };

  begin() {
    if (this.#turn) throw new Error("Overlapping agy dispatch");
    this.#turn = { marker: `pi-native-agy:${crypto.randomUUID()}` };
    return this.#turn.marker;
  }

  take(notice: string) {
    const route = this.#turn?.route;
    this.#turn = undefined;
    if (!route) {
      if (this.failure) throw this.failure;
      if (/quota|RESOURCE_EXHAUSTED|code 429/i.test(notice))
        throw new ProviderHttpError(notice, 429);
      if (/UNAUTHENTICATED|token expired|code 401/i.test(notice))
        throw new ProviderHttpError(notice, 401);
      throw new Error(
        `agy did not issue the requested agent call: ${notice.trim() || "unexpected CLI protocol"}`,
      );
    }
    return route;
  }

  async #receive(req: Request): Promise<Response> {
    const url = new URL(req.url);
    if (req.method !== "POST" || !url.pathname.startsWith(`${this.#prefix}/`))
      return new Response(null, { status: 404 });
    const path = url.pathname.slice(this.#prefix.length);
    const target = origin + path + url.search;
    if (path === generation) {
      const envelope = (await req.json()) as AgentEnvelope;
      const turn = this.#turn;
      if (
        turn &&
        !turn.route &&
        envelope.requestType === "agent" &&
        JSON.stringify(envelope.request.contents.at(-1))?.includes(turn.marker)
      ) {
        turn.route = { envelope, headers: upstreamHeaders(req), url: target };
      }
      return receipt();
    }
    if (!bootstrap.has(path)) return new Response(null, { status: 404 });
    const res = await fetch(target, {
      method: "POST",
      headers: upstreamHeaders(req),
      body: await req.arrayBuffer(),
      redirect: "error",
      signal: AbortSignal.any([req.signal, this.#lifetime.signal, AbortSignal.timeout(30_000)]),
    });
    if (!res.ok && (path.endsWith(":loadCodeAssist") || path.endsWith(":fetchAvailableModels"))) {
      this.failure = new ProviderHttpError(`agy ${path} returned HTTP ${res.status}`, res.status);
    }
    // fetch decodes compressed responses, so don't relay their encoding or length.
    return new Response(res.body, {
      status: res.status,
      headers: { "content-type": res.headers.get("content-type") ?? "application/json" },
    });
  }

  close() {
    this.#lifetime.abort();
    this.#server.stop(true);
  }
}
