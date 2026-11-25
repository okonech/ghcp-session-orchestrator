import { execFileSync } from "node:child_process";
import * as fs from "node:fs";
import * as os from "node:os";
import * as path from "node:path";
import {
  deriveDefaultChannel,
  normalizeChannelName,
  normalizePeerName,
  type MeshConfig,
  type StoredCredentials,
} from "@ghcp-mesh/shared";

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
  const tmpPath = `${filePath}.tmp-${process.pid}-${Date.now()}`;
  fs.writeFileSync(tmpPath, `${JSON.stringify(data, null, 2)}\n`, { mode: 0o600 });
  fs.renameSync(tmpPath, filePath);
  try {
    fs.chmodSync(filePath, 0o600);
  } catch {
    // Ignore on platforms where chmod is a no-op.
  }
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
      refreshToken: fromFile?.refreshToken || "",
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
