import { getBundledModels } from "@oh-my-pi/pi-catalog";

export const provider = "antigravity-cli";
export const api = "pi-native-agy";

// Keep the prices, model routes and effort ladders. Change the API on
// every chat row, not just its stream function: omp branches on model.api.
// The gateway already restricts discovery to its compiled models.json.
export const models = getBundledModels(provider)
  .filter((m) => !m.kind || m.kind === "chat")
  .map((m) => ({ ...m, api, baseUrl: "http://localhost" }));
