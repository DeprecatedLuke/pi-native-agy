import { getBundledModels } from "@oh-my-pi/pi-catalog";
import type { Model, SimpleStreamOptions } from "@oh-my-pi/pi-ai";

export const provider = "antigravity-cli";
export const api = "pi-native-agy";

// Keep the login, prices, model routes and effort ladders. Change the API on
// every chat row, not just its stream function: omp branches on model.api.
export const models = getBundledModels(provider)
  .filter((m) => !m.kind || m.kind === "chat")
  .map((m) => ({ ...m, api, baseUrl: "http://localhost" }));

export function modelFor(id: string) {
  const name = id.startsWith(`${provider}/`) ? id.slice(provider.length + 1) : id;
  return models.find((m) => m.id === name);
}

export function effortFor(model: Model, options: SimpleStreamOptions): string | undefined {
  const levels = model.thinking?.efforts;
  if (!levels?.length) return undefined;
  if (options.disableReasoning || options.forceReasoningOff) return levels[0];
  const desired = options.reasoning ?? model.thinking?.defaultLevel;
  if (!desired) return undefined;
  if (levels.some((x) => x === desired)) return desired;
  const ladder = ["minimal", "low", "medium", "high", "xhigh", "max"];
  return levels.findLast((x) => ladder.indexOf(x) <= ladder.indexOf(desired)) ?? levels[0];
}
