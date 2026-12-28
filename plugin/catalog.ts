import type { ModelSpec } from "@oh-my-pi/pi-catalog";

export const provider = "antigravity-cli";
export const api = "pi-native-agy";

export const sessionPolicy = {
  sideTurnCache: "never",
  handoffSession: "live",
  // The pre-19.8.11 omp fork consumed these two booleans.
  sharesPromptCacheAcrossForks: false,
  supportsLiveHandoff: true,
  omitMaxOutputTokens: true,
} as const;

export const providerPolicy = {
  sharesPromptCacheAcrossForks: sessionPolicy.sharesPromptCacheAcrossForks,
  rules: { "omit-max-output-tokens": sessionPolicy.omitMaxOutputTokens },
  // Older releases reject unknown directives in `rules` but ignore this field.
  optionalRules: {
    "side-turn-cache": sessionPolicy.sideTurnCache,
    "handoff-session": sessionPolicy.handoffSession,
  },
};

function validLimit(value: number | null) {
  return value !== null && Number.isSafeInteger(value) && value > 0;
}

type ChatModel = ModelSpec & { contextWindow: number; maxTokens: number };
export type AgyModel = ChatModel & typeof sessionPolicy;

// The addon's catalog can be newer than the plugin's bundled one. Require the
// fields omp needs for chat, not a second copy of the model in that catalog.
export function isChatModel(row: ModelSpec): row is ChatModel {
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
