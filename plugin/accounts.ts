import type { CredentialSource, SourcedCredential } from "@oh-my-pi/pi-ai";
import { readdir } from "node:fs/promises";
import { join } from "node:path";

const login = ".gemini/antigravity-cli/antigravity-oauth-token";
const prefix = "agy-account:";
// The handle never expires. agy renews the real tokens in the account's home.
const expires = Date.UTC(2100, 0);

const root = () => process.env.PI_NATIVE_AGY_ACCOUNTS_DIR || undefined;

async function lend(dir: string, name: string): Promise<SourcedCredential | null> {
  if (!(await Bun.file(join(dir, name, login)).exists())) return null;
  const email = name.includes("@") ? name : undefined;
  return { key: name, credential: { access: prefix + name, expires, accountId: name, email } };
}

async function list(dir: string): Promise<SourcedCredential[]> {
  const logins = await Promise.all((await readdir(dir)).sort().map((name) => lend(dir, name)));
  return logins.filter((entry) => entry !== null);
}

/** Lends omp one login per home in `PI_NATIVE_AGY_ACCOUNTS_DIR`, so omp picks and rotates accounts. */
export function accountSource(): CredentialSource | undefined {
  const dir = root();
  if (!dir) return undefined;
  return {
    list: () => list(dir),
    fetch: async (key) => (await lend(dir, key))?.credential ?? null,
  };
}

/** The signed-in agy homes, or `undefined` when agy runs with the process's own login. */
export async function accountHomes(): Promise<string[] | undefined> {
  const dir = root();
  return dir ? (await list(dir)).map(({ key }) => join(dir, key)) : undefined;
}

/** The agy home a request's key names, or `undefined` for the process's own login. */
export function accountHome(apiKey: unknown): string | undefined {
  const dir = root();
  if (!dir) return undefined;
  let token = apiKey;
  // omp passes an antigravity-cli login as a JSON envelope around its token.
  if (typeof apiKey === "string" && apiKey.startsWith("{")) token = JSON.parse(apiKey).token;
  if (typeof token !== "string" || !token.startsWith(prefix))
    throw new Error("This login is not one of the homes in PI_NATIVE_AGY_ACCOUNTS_DIR");
  return join(dir, token.slice(prefix.length));
}
