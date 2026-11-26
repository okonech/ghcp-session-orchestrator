import { execFileSync } from "node:child_process";
import * as crypto from "node:crypto";
import * as fs from "node:fs";
import * as os from "node:os";
import * as path from "node:path";
import {
  deriveDefaultChannel,
  normalizeChannelName,
  normalizePeerName,
  type AuthTokenResponse,
  type MeshConfig,
  type StoredCredentials,
} from "@ghcp-mesh/shared";
import type { MeshTokenProvider, MeshTokenSnapshot } from "./client.js";

export function getMeshConfigDir(env: NodeJS.ProcessEnv = process.env): string {
  if (env.GHCP_MESH_HOME?.trim()) {
    return path.resolve(env.GHCP_MESH_HOME.trim());
  }
  const xdg = env.XDG_CONFIG_HOME?.trim();
  if (xdg) {
    return path.join(xdg, "ghcp-mesh");
  }
  return path.join(os.homedir(), ".config", "ghcp-mesh");
}

export function getMeshConfigPath(env: NodeJS.ProcessEnv = process.env): string {
  return path.join(getMeshConfigDir(env), "config.json");
}

export function getMeshCredentialsPath(env: NodeJS.ProcessEnv = process.env): string {
  return path.join(getMeshConfigDir(env), "credentials.json");
}

export function getMeshCredentialsLockPath(env: NodeJS.ProcessEnv = process.env): string {
  return `${getMeshCredentialsPath(env)}.lock`;
}

function readJsonFile<T>(filePath: string): T | null {
  try {
    if (!fs.existsSync(filePath)) return null;
    const raw = fs.readFileSync(filePath, "utf8");
    return JSON.parse(raw) as T;
  } catch {
    return null;
  }
}

export function writeSecureJsonFile(filePath: string, data: unknown): void {
  const dir = path.dirname(filePath);
  fs.mkdirSync(dir, { recursive: true, mode: 0o700 });
  const tmpPath = `${filePath}.tmp-${process.pid}-${Date.now()}-${crypto.randomBytes(4).toString("hex")}`;
  try {
    fs.writeFileSync(tmpPath, `${JSON.stringify(data, null, 2)}\n`, { mode: 0o600 });
    fs.renameSync(tmpPath, filePath);
  } catch (err) {
    try {
      fs.unlinkSync(tmpPath);
    } catch {
      // Ignore cleanup failures if tmpPath was never created or already moved.
    }
    throw err;
  }
  try {
    fs.chmodSync(filePath, 0o600);
  } catch {
    // Ignore on platforms where chmod is a no-op.
  }
}

export interface FileLockOptions {
  timeoutMs?: number;
  staleMs?: number;
  emptyGraceMs?: number;
  pollIntervalMs?: number;
}

interface LockFileRecord {
  pid: number;
  token: string;
  createdAt: number;
}

function isProcessAlive(pid: number): boolean {
  if (!Number.isInteger(pid) || pid <= 0) return false;
  try {
    process.kill(pid, 0);
    return true;
  } catch (err) {
    return (err as NodeJS.ErrnoException).code === "EPERM";
  }
}

function isLockStale(
  lockPath: string,
  staleMs: number,
  emptyGraceMs: number,
): boolean {
  let stat: fs.Stats;
  try {
    stat = fs.statSync(lockPath);
  } catch {
    return false;
  }

  const ageMs = Date.now() - stat.mtimeMs;
  let parsed: Partial<LockFileRecord> | null = null;
  try {
    const raw = fs.readFileSync(lockPath, "utf8").trim();
    if (raw) {
      parsed = JSON.parse(raw) as Partial<LockFileRecord>;
    }
  } catch {
    parsed = null;
  }

  if (
    parsed &&
    typeof parsed.pid === "number" &&
    typeof parsed.createdAt === "number" &&
    Number.isFinite(parsed.createdAt)
  ) {
    // Only reclaim a live PID if its heartbeat mtime has gone stale; dead PIDs are reclaimed immediately.
    return !isProcessAlive(parsed.pid) || ageMs >= staleMs;
  }

  // Give newly-created lockfiles a brief grace window before reclaiming empty/unreadable content.
  return ageMs >= emptyGraceMs || ageMs >= staleMs;
}

function tryAcquireReclaimGuard(reclaimPath: string, staleMs: number, emptyGraceMs: number): boolean {
  let fd: number | null = null;
  try {
    fd = fs.openSync(reclaimPath, "wx", 0o600);
    const record: LockFileRecord = {
      pid: process.pid,
      token: crypto.randomBytes(8).toString("hex"),
      createdAt: Date.now(),
    };
    fs.writeSync(fd, `${JSON.stringify(record)}\n`);
    fs.closeSync(fd);
    fd = null;
    return true;
  } catch (err) {
    if (fd !== null) {
      try {
        fs.closeSync(fd);
      } catch {
        // Ignore close error on cleanup path.
      }
      try {
        fs.unlinkSync(reclaimPath);
      } catch {
        // Ignore unlink error on cleanup path.
      }
      throw err;
    }
    if ((err as NodeJS.ErrnoException).code !== "EEXIST") {
      throw err;
    }
    // `.reclaim` is held for <1ms; wait at least emptyGraceMs before reclaiming an abandoned guard.
    if (isLockStale(reclaimPath, staleMs, emptyGraceMs)) {
      try {
        const reclaimStat = fs.statSync(reclaimPath);
        if (Date.now() - reclaimStat.mtimeMs >= emptyGraceMs) {
          fs.unlinkSync(reclaimPath);
        }
      } catch {
        // Another process cleared it first.
      }
    }
    return false;
  }
}

function tryReclaimAndTakeLock(
  lockPath: string,
  ownerToken: string,
  staleMs: number,
  emptyGraceMs: number,
): boolean {
  if (!isLockStale(lockPath, staleMs, emptyGraceMs)) {
    return false;
  }
  const reclaimPath = `${lockPath}.reclaim`;
  if (!tryAcquireReclaimGuard(reclaimPath, staleMs, emptyGraceMs)) {
    return false;
  }
  try {
    // Re-verify staleness after acquiring the exclusive reclaim guard so two reclaimers can never race.
    if (!isLockStale(lockPath, staleMs, emptyGraceMs)) {
      return false;
    }
    const replacementPath = `${lockPath}.take-${process.pid}-${ownerToken}`;
    const record: LockFileRecord = {
      pid: process.pid,
      token: ownerToken,
      createdAt: Date.now(),
    };
    try {
      fs.writeFileSync(replacementPath, `${JSON.stringify(record)}\n`, { mode: 0o600 });
      fs.renameSync(replacementPath, lockPath);
      return true;
    } catch (err) {
      try {
        fs.unlinkSync(replacementPath);
      } catch {
        // Ignore cleanup failure.
      }
      throw err;
    }
  } finally {
    try {
      fs.unlinkSync(reclaimPath);
    } catch {
      // Ignore cleanup failure.
    }
  }
}

function ownsLock(lockPath: string, ownerToken: string): boolean {
  try {
    const raw = fs.readFileSync(lockPath, "utf8");
    const current = JSON.parse(raw) as Partial<LockFileRecord>;
    return current.token === ownerToken;
  } catch {
    return false;
  }
}

export async function withFileLock<T>(
  lockPath: string,
  fn: (stillOwnsLock: () => boolean) => Promise<T> | T,
  opts: FileLockOptions = {},
): Promise<T> {
  const timeoutMs = opts.timeoutMs ?? 15_000;
  const staleMs = opts.staleMs ?? 30_000;
  const emptyGraceMs = opts.emptyGraceMs ?? 2_000;
  const pollIntervalMs = opts.pollIntervalMs ?? 25;

  const dir = path.dirname(lockPath);
  fs.mkdirSync(dir, { recursive: true, mode: 0o700 });

  const ownerToken = crypto.randomBytes(16).toString("hex");
  const deadline = Date.now() + timeoutMs;

  while (true) {
    let fd: number | null = null;
    try {
      fd = fs.openSync(lockPath, "wx", 0o600);
      const record: LockFileRecord = {
        pid: process.pid,
        token: ownerToken,
        createdAt: Date.now(),
      };
      fs.writeSync(fd, `${JSON.stringify(record)}\n`);
      fs.closeSync(fd);
      fd = null;
      break;
    } catch (err) {
      if (fd !== null) {
        try {
          fs.closeSync(fd);
        } catch {
          // Ignore close error on cleanup path.
        }
        try {
          fs.unlinkSync(lockPath);
        } catch {
          // Ignore unlink error on cleanup path.
        }
        throw err;
      }
      if ((err as NodeJS.ErrnoException).code !== "EEXIST") {
        throw err;
      }
      if (tryReclaimAndTakeLock(lockPath, ownerToken, staleMs, emptyGraceMs)) {
        break;
      }
      if (Date.now() >= deadline) {
        throw new Error(`Timed out after ${timeoutMs}ms waiting for lock ${lockPath}`);
      }
      const jitter = Math.floor(Math.random() * Math.max(1, Math.min(25, pollIntervalMs)));
      await new Promise((resolve) => setTimeout(resolve, pollIntervalMs + jitter));
    }
  }

  // Renew lock mtime periodically while a live holder is actively executing so slow operations never lose exclusivity.
  const renewEveryMs = Math.max(10, Math.floor(staleMs / 3));
  const renewTimer = setInterval(() => {
    if (!ownsLock(lockPath, ownerToken)) return;
    const now = new Date();
    try {
      fs.utimesSync(lockPath, now, now);
    } catch {
      // Lock disappeared.
    }
  }, renewEveryMs);
  renewTimer.unref();

  try {
    return await fn(() => ownsLock(lockPath, ownerToken));
  } finally {
    clearInterval(renewTimer);
    const reclaimPath = `${lockPath}.reclaim`;
    let guarded = false;
    const releaseDeadline = Date.now() + 1_000;
    while (!guarded && Date.now() < releaseDeadline) {
      guarded = tryAcquireReclaimGuard(reclaimPath, staleMs, emptyGraceMs);
      if (!guarded) {
        await new Promise((resolve) => setTimeout(resolve, 5));
      }
    }
    try {
      if (guarded && ownsLock(lockPath, ownerToken)) {
        fs.unlinkSync(lockPath);
      }
    } catch {
      // Lock was already removed or replaced; never unlink an unknown owner's lock.
    } finally {
      if (guarded) {
        try {
          fs.unlinkSync(reclaimPath);
        } catch {
          // Ignore cleanup failure.
        }
      }
    }
  }
}

export function withCredentialsLock<T>(
  fn: (stillOwnsLock: () => boolean) => Promise<T> | T,
  env: NodeJS.ProcessEnv = process.env,
  opts: FileLockOptions = {},
): Promise<T> {
  return withFileLock(getMeshCredentialsLockPath(env), fn, opts);
}

export function createFileTokenProvider(
  hubUrl: string,
  env: NodeJS.ProcessEnv = process.env,
  lockOpts: FileLockOptions = {},
): MeshTokenProvider {
  const normalizedHubUrl = hubUrl.replace(/\/+$/, "");
  let verifyLockOwnership: (() => boolean) | null = null;
  return {
    load(): MeshTokenSnapshot | null {
      const fromFile = readJsonFile<StoredCredentials>(getMeshCredentialsPath(env));
      if (!fromFile?.accessToken) return null;
      if ((fromFile.hubUrl || "").replace(/\/+$/, "") !== normalizedHubUrl) return null;
      return {
        accessToken: fromFile.accessToken,
        expiresAt: fromFile.expiresAt,
        refreshToken: fromFile.refreshToken || undefined,
      };
    },
    save(tokens: AuthTokenResponse): void {
      if (verifyLockOwnership && !verifyLockOwnership()) {
        throw new Error("Lost credentials lock ownership before saving rotated tokens.");
      }
      saveMeshCredentials(
        {
          hubUrl: normalizedHubUrl,
          accessToken: tokens.accessToken,
          expiresAt: tokens.expiresAt,
          refreshToken: tokens.refreshToken,
          githubUserId: tokens.user.githubUserId,
          login: tokens.user.login,
          deviceId: tokens.deviceId,
          deviceName: tokens.deviceName,
        },
        env,
      );
    },
    withRefreshLock<T>(fn: () => Promise<T>): Promise<T> {
      return withCredentialsLock(
        async (stillOwnsLock) => {
          verifyLockOwnership = stillOwnsLock;
          try {
            return await fn();
          } finally {
            verifyLockOwnership = null;
          }
        },
        env,
        lockOpts,
      );
    },
  };
}

function parseChannelList(raw?: string): string[] | undefined {
  if (!raw?.trim()) return undefined;
  const list = raw
    .split(",")
    .map((s) => s.trim())
    .filter(Boolean)
    .map((s) => normalizeChannelName(s));
  return list.length > 0 ? [...new Set(list)] : undefined;
}

export function loadMeshClientConfig(env: NodeJS.ProcessEnv = process.env): MeshConfig | null {
  const fromFile = readJsonFile<MeshConfig>(getMeshConfigPath(env));
  const hubUrl = (env.GHCP_MESH_HUB_URL?.trim() || fromFile?.hubUrl || "").replace(/\/+$/, "");
  if (!hubUrl) return null;

  const envChannel = env.GHCP_MESH_CHANNEL?.trim();
  const envChannels = parseChannelList(env.GHCP_MESH_CHANNELS);

  return {
    hubUrl,
    peerName: env.GHCP_MESH_PEER_NAME?.trim() || fromFile?.peerName,
    role: env.GHCP_MESH_ROLE?.trim() || fromFile?.role,
    channel: envChannel ? normalizeChannelName(envChannel) : fromFile?.channel,
    channels: envChannels ?? fromFile?.channels,
    autoWakeup: fromFile?.autoWakeup ?? true,
  };
}

export function resolveDefaultChannels(
  config: MeshConfig | null,
  git: GitWorkspaceInfo,
): { primaryChannel: string; channels: string[] } {
  const primaryChannel = deriveDefaultChannel(git.repo, config?.channel);
  const all = new Set<string>([primaryChannel]);
  if (config?.channels) {
    for (const ch of config.channels) {
      all.add(normalizeChannelName(ch));
    }
  }
  return { primaryChannel, channels: [...all] };
}

export function saveMeshClientConfig(
  config: MeshConfig,
  env: NodeJS.ProcessEnv = process.env,
): void {
  writeSecureJsonFile(getMeshConfigPath(env), config);
}

export function loadMeshCredentials(
  env: NodeJS.ProcessEnv = process.env,
): StoredCredentials | null {
  const envToken = env.GHCP_MESH_TOKEN?.trim();
  const envHubUrl = env.GHCP_MESH_HUB_URL?.trim();
  const fromFile = readJsonFile<StoredCredentials>(getMeshCredentialsPath(env));

  if (envToken) {
    return {
      hubUrl: (envHubUrl || fromFile?.hubUrl || "").replace(/\/+$/, ""),
      accessToken: envToken,
      expiresAt: new Date(Date.now() + 24 * 60 * 60 * 1000).toISOString(),
      refreshToken: "",
      githubUserId: fromFile?.githubUserId ?? 0,
      login: fromFile?.login || "env-token",
      deviceId: fromFile?.deviceId || "env",
      deviceName: fromFile?.deviceName || os.hostname(),
    };
  }

  return fromFile;
}

export function saveMeshCredentials(
  creds: StoredCredentials,
  env: NodeJS.ProcessEnv = process.env,
): void {
  writeSecureJsonFile(getMeshCredentialsPath(env), creds);
}

export interface GitWorkspaceInfo {
  repo: string | null;
  branch: string | null;
  cwd: string;
}

export function detectGitWorkspace(cwd: string = process.cwd()): GitWorkspaceInfo {
  const execOpts = {
    cwd,
    encoding: "utf8" as const,
    timeout: 1500,
    stdio: ["ignore", "pipe", "ignore"] as ["ignore", "pipe", "ignore"],
  };
  let repo: string | null = null;
  let branch: string | null = null;

  try {
    const remote = execFileSync("git", ["remote", "get-url", "origin"], execOpts).trim();
    const match = /[:/]([^/:]+\/[^/]+?)(?:\.git)?$/.exec(remote);
    if (match?.[1]) {
      repo = match[1];
    }
  } catch {
    try {
      const top = execFileSync("git", ["rev-parse", "--show-toplevel"], execOpts).trim();
      if (top) repo = path.basename(top);
    } catch {
      repo = null;
    }
  }

  try {
    branch = execFileSync("git", ["rev-parse", "--abbrev-ref", "HEAD"], execOpts).trim() || null;
  } catch {
    branch = null;
  }

  return { repo, branch, cwd };
}

export function deriveDefaultPeerName(
  sessionId: string,
  config: MeshConfig,
  git: GitWorkspaceInfo,
): string {
  if (config.peerName) {
    return normalizePeerName(config.peerName);
  }
  const hostShort = os.hostname().split(".")[0] || "host";
  const repoShort = git.repo ? git.repo.split("/").pop() : path.basename(git.cwd);
  const suffix = sessionId.replace(/[^a-zA-Z0-9]/g, "").slice(0, 4) || "0000";
  return normalizePeerName(`${hostShort}-${repoShort || "session"}-${suffix}`);
}
