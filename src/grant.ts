import { ProviderHttpError } from "@oh-my-pi/pi-ai/error";

export interface Grant {
  token: string;
  expiresAt: number;
}

// Never pass a refresh token to the sidecar. Rotation stays with the caller's
// auth storage (including when that storage is backed by the omp broker).
export function accessGrant(apiKey: unknown): Grant {
  if (typeof apiKey === "string") {
    try {
      apiKey = JSON.parse(apiKey);
    } catch {
      apiKey = null;
    }
  }
  const { token, expiresAt } = (apiKey ?? {}) as Partial<Grant>;
  if (
    typeof token !== "string" ||
    !token ||
    typeof expiresAt !== "number" ||
    !Number.isFinite(expiresAt) ||
    expiresAt <= Date.now()
  ) {
    throw new ProviderHttpError("Missing or expired agy login; use /login antigravity-cli", 401);
  }
  return { token, expiresAt };
}
