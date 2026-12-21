import { toPiNativeModelSpec } from "@oh-my-pi/pi-catalog";
import { ProviderHttpError } from "@oh-my-pi/pi-ai/error";
import { encodeStream, parseRequest } from "@oh-my-pi/pi-ai/providers/pi-native-server";
import { AgyPool } from "./agy";
import { models, modelFor } from "./catalog";
import { accessGrant } from "./grant";
import { streamNative } from "./native";

interface Gateway {
  bearer: string;
  resolve(sessionId?: string): Promise<string | undefined>;
}

function errorResponse(status: number, message: string) {
  const type =
    status === 401
      ? "authentication_error"
      : status < 500
        ? "invalid_request_error"
        : "upstream_error";
  return Response.json(
    { error: { type, message } },
    { status, headers: { "cache-control": "no-store" } },
  );
}

export function serve(bind: { unix: string } | { port: number; gateway: Gateway }) {
  const pool = new AgyPool();
  const shutdown = new AbortController();
  const gateway = "gateway" in bind ? bind.gateway : undefined;
  const server = Bun.serve({
    ...("unix" in bind ? { unix: bind.unix } : { port: bind.port, hostname: "127.0.0.1" }),
    development: false,
    idleTimeout: 0,
    maxRequestBodySize: 128 * 1024 * 1024,
    async fetch(req) {
      if (gateway && req.headers.get("authorization") !== `Bearer ${gateway.bearer}`)
        return errorResponse(401, "Invalid pi-native-agy token");
      const path = new URL(req.url).pathname;
      if (path === "/v1/pi/models" && req.method === "GET")
        return Response.json({ models: models.map(toPiNativeModelSpec) });
      if (path !== "/v1/pi/stream" || req.method !== "POST")
        return errorResponse(404, "Unknown pi-native route");
      let parsed;
      try {
        parsed = parseRequest(await req.json());
      } catch (error) {
        return errorResponse(400, error instanceof Error ? error.message : "Invalid JSON request");
      }
      const { modelId, context, options, stream } = parsed;
      const model = modelFor(modelId);
      if (!model) return errorResponse(404, "Unknown Antigravity model");
      const cancel = new AbortController();
      const signal = AbortSignal.any([req.signal, cancel.signal, shutdown.signal]);
      try {
        // A private socket carries just the resolved, short-lived access grant.
        // TCP clients always use server-owned credentials, never request headers.
        const key = gateway
          ? await gateway.resolve(options.sessionId)
          : Buffer.from(req.headers.get("x-agy-grant") ?? "", "base64").toString();
        const events = streamNative(pool, accessGrant(key), model, context, options, signal);
        const headers = { "cache-control": "no-store" };
        if (!stream) return Response.json({ message: await events.result() }, { headers });
        return new Response(
          encodeStream(events, modelId, options, {
            signal,
            onCancel: (reason) => cancel.abort(reason),
          }),
          {
            headers: { ...headers, "content-type": "text/event-stream; charset=utf-8" },
          },
        );
      } catch (error) {
        if (error instanceof ProviderHttpError) return errorResponse(error.status, error.message);
        return errorResponse(502, "Could not start pi-native-agy request");
      }
    },
  });
  return {
    server,
    async close() {
      shutdown.abort();
      await Promise.all([pool.close(), server.stop(true)]);
    },
  };
}
