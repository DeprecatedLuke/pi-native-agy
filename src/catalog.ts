import { getBundledModels } from "@oh-my-pi/pi-catalog";
import manifest from "../models.json";

export const provider = "antigravity-cli";
export const api = "pi-native-agy";

// Keep the login, prices, model routes and effort ladders. Change the API on
// every chat row, not just its stream function: omp branches on model.api.
const bundled = getBundledModels(provider);
export const models = manifest
  .map(({ id }) => bundled.find((model) => model.id === id))
  .filter((m) => m !== undefined)
  .map((m) => ({ ...m, api, baseUrl: "http://localhost" }));
