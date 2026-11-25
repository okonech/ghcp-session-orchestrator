import { randomBytes } from "node:crypto";
import { existsSync, mkdirSync, readFileSync, writeFileSync } from "node:fs";
import { dirname, resolve } from "node:path";
import {
  DEFAULT_MAX_HOP_COUNT,
  DEFAULT_OFFLINE_GRACE_MS,
  DEFAULT_PAIR_RATE_LIMIT_PER_MINUTE,
  DEFAULT_SSE_MAX_DURATION_MS,
  DEFAULT_SSE_PING_INTERVAL_MS,
} from "@ghcp-mesh/shared";

export type HubAuthMode = "github-device" | "dev";

export interface HubConfig {
  host: string;
  port: number;
  publicUrl: string;
  dbPath: string;
  backupPath: string | null;
  backupDebounceMs: number;
  sqliteJournalMode: "WAL" | "DELETE";
  authMode: HubAuthMode;
  githubOAuthClientId: string | null;
  githubApiBaseUrl: string;
  githubOAuthBaseUrl: string;
  allowedGithubUserIds: Set<number>;
  allowedGithubLogins: Set<string>;
  allowGhTokenExchange: boolean;
  signingSecret: string;
  accessTokenTtlSeconds: number;
  refreshTokenTtlDays: number;
  devToken: string | null;
  maxHopCount: number;
  pairRateLimitPerMinute: number;
  offlineGraceMs: number;
  ssePingIntervalMs: number;
  sseMaxDurationMs: number;
  reaperIntervalMs: number;
}

function parseNumber(val: string | undefined, fallback: number): number {
  if (!val) return fallback;
  const parsed = Number(val);
  return Number.isFinite(parsed) && parsed > 0 ? parsed : fallback;
}

function parseBool(val: string | undefined, fallback: boolean): boolean {
  if (val === undefined) return fallback;
  const lower = val.trim().toLowerCase();
  if (lower === "1" || lower === "true" || lower === "yes") return true;
  if (lower === "0" || lower === "false" || lower === "no") return false;
  return fallback;
}

function parseCsvIds(val: string | undefined): Set<number> {
  const result = new Set<number>();
  if (!val) return result;
  for (const part of val.split(",")) {
    const trimmed = part.trim();
    if (!trimmed) continue;
    const n = Number(trimmed);
    if (Number.isInteger(n) && n > 0) result.add(n);
  }
  return result;
}

function parseCsvLogins(val: string | undefined): Set<string> {
  const result = new Set<string>();
  if (!val) return result;
  for (const part of val.split(",")) {
    const trimmed = part.trim().toLowerCase();
    if (trimmed) result.add(trimmed);
  }
  return result;
}

function resolveSigningSecret(envSecret: string | undefined, dbPath: string): string {
  if (envSecret && envSecret.trim().length >= 32) {
    return envSecret.trim();
  }
  if (envSecret && envSecret.trim().length > 0) {
    throw new Error("HUB_SIGNING_SECRET must be at least 32 characters long.");
  }
  if (dbPath === ":memory:") {
    return randomBytes(32).toString("hex");
  }
  const secretPath = resolve(dirname(dbPath), ".hub-signing-secret");
  if (existsSync(secretPath)) {
    const existing = readFileSync(secretPath, "utf8").trim();
    if (existing.length >= 32) return existing;
  }
  mkdirSync(dirname(secretPath), { recursive: true });
  const generated = randomBytes(32).toString("hex");
  writeFileSync(secretPath, `${generated}\n`, { mode: 0o600 });
  return generated;
}

export function loadHubConfig(env: NodeJS.ProcessEnv = process.env): HubConfig {
  const host = env.HUB_HOST?.trim() || env.HOST?.trim() || "0.0.0.0";
  const port = parseNumber(env.HUB_PORT || env.PORT, 8787);
  const publicUrl = (env.HUB_PUBLIC_URL?.trim() || `http://127.0.0.1:${port}`).replace(/\/+$/, "");
  const dbPath = env.HUB_DB_PATH?.trim() || resolve(process.cwd(), "data", "ghcp-mesh.db");
  const backupPath = env.HUB_BACKUP_PATH?.trim() || null;
  const authModeRaw = (env.HUB_AUTH_MODE?.trim() || "github-device").toLowerCase();
  const authMode: HubAuthMode = authModeRaw === "dev" ? "dev" : "github-device";
  const journalModeRaw = (env.HUB_SQLITE_JOURNAL_MODE?.trim() || "WAL").toUpperCase();
  const sqliteJournalMode: "WAL" | "DELETE" = journalModeRaw === "DELETE" ? "DELETE" : "WAL";

  const signingSecret = resolveSigningSecret(env.HUB_SIGNING_SECRET, dbPath);
  const devToken = env.HUB_DEV_TOKEN?.trim() || (authMode === "dev" ? "dev-local-token" : null);

  return {
    host,
    port,
    publicUrl,
    dbPath,
    backupPath,
    backupDebounceMs: parseNumber(env.HUB_BACKUP_DEBOUNCE_MS, 2_000),
    sqliteJournalMode,
    authMode,
    githubOAuthClientId:
      env.HUB_GITHUB_OAUTH_CLIENT_ID?.trim() || env.GITHUB_OAUTH_CLIENT_ID?.trim() || null,
    githubApiBaseUrl: (env.GITHUB_API_BASE_URL?.trim() || "https://api.github.com").replace(
      /\/+$/,
      "",
    ),
    githubOAuthBaseUrl: (env.GITHUB_OAUTH_BASE_URL?.trim() || "https://github.com").replace(
      /\/+$/,
      "",
    ),
    allowedGithubUserIds: parseCsvIds(
      env.HUB_ALLOWED_GITHUB_USER_IDS ?? env.ALLOWED_GITHUB_USER_IDS,
    ),
    allowedGithubLogins: parseCsvLogins(
      env.HUB_ALLOWED_GITHUB_LOGINS ?? env.ALLOWED_GITHUB_LOGINS,
    ),
    allowGhTokenExchange: parseBool(
      env.HUB_ALLOW_GH_TOKEN_EXCHANGE ?? env.ALLOW_GH_TOKEN_EXCHANGE,
      false,
    ),
    signingSecret,
    accessTokenTtlSeconds: parseNumber(env.HUB_ACCESS_TOKEN_TTL_SECONDS, 3600),
    refreshTokenTtlDays: parseNumber(env.HUB_REFRESH_TOKEN_TTL_DAYS, 30),
    devToken,
    maxHopCount: parseNumber(env.HUB_MAX_HOP_COUNT, DEFAULT_MAX_HOP_COUNT),
    pairRateLimitPerMinute: parseNumber(
      env.HUB_PAIR_RATE_LIMIT_PER_MINUTE || env.HUB_PAIR_RATE_LIMIT_PER_MIN,
      DEFAULT_PAIR_RATE_LIMIT_PER_MINUTE,
    ),
    offlineGraceMs: parseNumber(env.HUB_OFFLINE_GRACE_MS, DEFAULT_OFFLINE_GRACE_MS),
    ssePingIntervalMs: parseNumber(env.HUB_SSE_PING_INTERVAL_MS, DEFAULT_SSE_PING_INTERVAL_MS),
    sseMaxDurationMs: parseNumber(env.HUB_SSE_MAX_DURATION_MS, DEFAULT_SSE_MAX_DURATION_MS),
    reaperIntervalMs: parseNumber(env.HUB_REAPER_INTERVAL_MS, 10_000),
  };
}
