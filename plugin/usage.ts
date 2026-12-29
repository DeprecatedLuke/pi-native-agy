import type { UsageLimit, UsageProvider, UsageWindow } from "@oh-my-pi/pi-ai";
import { accountHome } from "./accounts";
import { provider } from "./catalog";
import { nativeRequest } from "./native";

const hour = 3_600_000;
const slug = (text: string) => text.toLowerCase().replace(/[^a-z0-9]+/g, "-");

function quotaWindow(label: string): UsageWindow {
  if (/week/i.test(label)) return { id: "7d", label: "Weekly", durationMs: 7 * 24 * hour };
  if (/five hour/i.test(label)) return { id: "5h", label: "5 Hour", durationMs: 5 * hour };
  return { id: slug(label), label };
}

/** Rows of `agy -p /usage`: model group, window, remaining percent and reset time, separated by tabs. */
function parseLimits(output: string): UsageLimit[] {
  return output.split("\n").flatMap((line) => {
    const [group, label, percent, reset] = line.split("\t").map((cell) => cell.trim());
    if (!label || !/^\d+(\.\d+)?%$/.test(percent ?? "")) return [];
    const remainingFraction = Math.min(1, Number.parseFloat(percent) / 100);
    const usedFraction = 1 - remainingFraction;
    const window = quotaWindow(label);
    const resetsAt = Date.parse(reset ?? "");
    if (!Number.isNaN(resetsAt)) window.resetsAt = resetsAt;
    return {
      id: `${provider}:${slug(group)}:${window.id}`,
      label: group,
      scope: { provider, tier: group, windowId: window.id, shared: true },
      window,
      amount: { usedFraction, remainingFraction, unit: "percent" },
      status: usedFraction >= 1 ? "exhausted" : usedFraction >= 0.9 ? "warning" : "ok",
    };
  });
}

/** Reads quota through agy itself. The command answers from the login and starts no conversation. */
export const usage: UsageProvider = {
  id: provider,
  async fetchUsage({ credential, signal }) {
    const home = accountHome(credential.accessToken ?? credential.apiKey);
    const timeout = AbortSignal.timeout(60_000);
    const combined = signal ? AbortSignal.any([signal, timeout]) : timeout;
    const response = await nativeRequest("usage", undefined, combined, home);
    const body = (await response.json().catch(() => null)) as {
      output?: string;
      error?: { message?: string };
    } | null;
    if (!response.ok) {
      throw new Error(body?.error?.message || `agy /usage failed (${response.status})`);
    }
    const limits = parseLimits(body?.output ?? "");
    if (!limits.length) {
      throw new Error("agy /usage returned no quota limits");
    }
    const { email, accountId } = credential;
    return { provider, fetchedAt: Date.now(), limits, metadata: { email, accountId } };
  },
};
