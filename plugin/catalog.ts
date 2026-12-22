import type { ModelSpec } from "@oh-my-pi/pi-catalog";

export const provider = "antigravity-cli";
export const api = "pi-native-agy";

export const sessionPolicy = {
  sharesPromptCacheAcrossForks: false,
  supportsLiveHandoff: true,
  omitMaxOutputTokens: true,
} as const;

function validLimit(value: number | null) {
  return value !== null && Number.isSafeInteger(value) && value > 0;
}

// The gateway can be newer than the plugin's bundled catalog. Require the
// fields omp needs for chat, not a second copy of the model in that catalog.
export function isChatModel(
  row: ModelSpec,
): row is ModelSpec & { contextWindow: number; maxTokens: number } {
  const { input, output, cacheRead, cacheWrite } = row.cost;
  return (
    row.api === api &&
    (row.kind === undefined || row.kind === "chat") &&
    row.id.trim().length > 0 &&
    row.name.trim().length > 0 &&
    row.input.includes("text") &&
    row.input.every((kind) => kind === "text" || kind === "image") &&
    validLimit(row.contextWindow) &&
    validLimit(row.maxTokens) &&
    [input, output, cacheRead, cacheWrite].every((n) => Number.isFinite(n) && n >= 0)
  );
}
