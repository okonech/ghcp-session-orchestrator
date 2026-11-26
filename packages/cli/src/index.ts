#!/usr/bin/env node
import { execFileSync } from "node:child_process";
import * as fs from "node:fs";
import { createRequire } from "node:module";
import * as os from "node:os";
import * as path from "node:path";
import { fileURLToPath } from "node:url";
import {
  MeshClientError,
  MeshHubClient,
  createFileTokenProvider,
  getMeshConfigPath,
  getMeshCredentialsPath,
  loadMeshClientConfig,
  loadMeshCredentials,
  saveMeshClientConfig,
  saveMeshCredentials,
  withCredentialsLock,
} from "@ghcp-mesh/extension";
import type {
  AuthTokenResponse,
  AuthWhoAmI,
  DeviceFlowPollResponse,
  DeviceFlowStartResponse,
  MessageDeliveryMode,
} from "@ghcp-mesh/shared";

interface ParsedFlags {
  positional: string[];
  flags: Record<string, string | boolean>;
}

function parseArgs(argv: string[]): ParsedFlags {
  const positional: string[] = [];
  const flags: Record<string, string | boolean> = {};
  for (let i = 0; i < argv.length; i++) {
    const arg = argv[i]!;
    if (arg === "--") {
      positional.push(...argv.slice(i + 1));
      break;
    }
    if (arg.startsWith("--")) {
      const eqIdx = arg.indexOf("=");
      if (eqIdx !== -1) {
        flags[arg.slice(2, eqIdx)] = arg.slice(eqIdx + 1);
      } else {
        const key = arg.slice(2);
        const next = argv[i + 1];
        if (next && !next.startsWith("--")) {
          flags[key] = next;
          i++;
        } else {
          flags[key] = true;
        }
      }
    } else {
      positional.push(arg);
    }
  }
  return { positional, flags };
}

function flagString(flags: Record<string, string | boolean>, key: string): string | undefined {
  const v = flags[key];
  return typeof v === "string" ? v : undefined;
}

function flagBool(flags: Record<string, string | boolean>, key: string): boolean {
  return flags[key] === true || flags[key] === "true";
}

function buildClient(env: NodeJS.ProcessEnv = process.env): MeshHubClient {
  const cfg = loadMeshClientConfig(env);
  const creds = loadMeshCredentials(env);
  if (!cfg?.hubUrl || !creds?.accessToken) {
    throw new Error(
      "Not logged in. Run `ghcp-mesh login --hub https://<your-hub-url>` first.",
    );
  }
  const useEnvToken = Boolean(env.GHCP_MESH_TOKEN?.trim());
  const credsHubUrl = (creds.hubUrl || "").replace(/\/+$/, "");
  if (!useEnvToken && credsHubUrl && credsHubUrl !== cfg.hubUrl) {
    throw new Error(
      `Stored credentials belong to ${credsHubUrl}, not ${cfg.hubUrl}. Run \`ghcp-mesh login --hub ${cfg.hubUrl}\` first.`,
    );
  }
  return new MeshHubClient(cfg.hubUrl, {
    accessToken: creds.accessToken,
    expiresAt: creds.expiresAt,
    refreshToken: useEnvToken ? undefined : creds.refreshToken,
    ...(useEnvToken ? {} : { tokenProvider: createFileTokenProvider(cfg.hubUrl, env) }),
  });
}

function resolveExtensionBundlePath(): string {
  // Prefer resolving via workspace package export first.
  try {
    const require = createRequire(import.meta.url);
    return require.resolve("@ghcp-mesh/extension/extension.mjs");
  } catch {
    // Fallback relative to built CLI path in monorepo.
    const here = path.dirname(fileURLToPath(import.meta.url));
    const candidate = path.resolve(here, "../../extension/dist/extension.mjs");
    if (fs.existsSync(candidate)) return candidate;
    throw new Error(
      `Could not locate bundled extension.mjs. Run \`npm run build\` in the repository first.`,
    );
  }
}

function getCopilotExtensionsDir(flags: Record<string, string | boolean>): string {
  const explicitDir = flagString(flags, "dir");
  if (explicitDir) return path.resolve(explicitDir);
  if (flagBool(flags, "project")) {
    return path.resolve(process.cwd(), ".github", "extensions", "ghcp-mesh");
  }
  const copilotHome = process.env.COPILOT_HOME?.trim() || path.join(os.homedir(), ".copilot");
  return path.join(copilotHome, "extensions", "ghcp-mesh");
}

function sleep(ms: number): Promise<void> {
  return new Promise((resolve) => setTimeout(resolve, ms));
}

async function fetchJson<T>(url: string, init: RequestInit): Promise<T> {
  const res = await fetch(url, init);
  const body = (await res.json().catch(() => ({}))) as {
    error?: { code?: string; message?: string };
  };
  if (!res.ok) {
    throw new MeshClientError(
      res.status,
      body.error?.code || "HTTP_ERROR",
      body.error?.message || `HTTP ${res.status} from ${url}`,
    );
  }
  return body as T;
}

async function cmdLogin(flags: Record<string, string | boolean>): Promise<void> {
  const existing = loadMeshClientConfig(process.env);
  const hubUrl = (flagString(flags, "hub") || existing?.hubUrl || "").replace(/\/+$/, "");
  if (!hubUrl) {
    throw new Error("Provide --hub <url> (e.g. `ghcp-mesh login --hub https://my-hub.azurecontainerapps.io`).");
  }

  const deviceName = flagString(flags, "device") || os.hostname();
  const peerName = flagString(flags, "name") || existing?.peerName;
  const role = flagString(flags, "role") || existing?.role;
  const channel = flagString(flags, "channel") || existing?.channel;
  const devToken = flagString(flags, "dev-token");
  const fromGh = flagBool(flags, "from-gh");

  let savedCreds: {
    accessToken: string;
    expiresAt: string;
    refreshToken: string;
    githubUserId: number;
    login: string;
    deviceId: string;
    deviceName: string;
  };

  if (devToken) {
    const whoami = await fetchJson<AuthWhoAmI>(`${hubUrl}/auth/whoami`, {
      method: "GET",
      headers: { Authorization: `Bearer ${devToken}` },
    });
    savedCreds = {
      accessToken: devToken,
      expiresAt: whoami.expiresAt,
      refreshToken: "",
      githubUserId: whoami.githubUserId,
      login: whoami.login,
      deviceId: whoami.deviceId,
      deviceName: whoami.deviceName,
    };
  } else if (fromGh) {
    let ghToken: string;
    try {
      ghToken = execFileSync("gh", ["auth", "token"], { encoding: "utf8" }).trim();
    } catch {
      throw new Error("Could not run `gh auth token`. Install and authenticate GitHub CLI first.");
    }
    const tokens = await fetchJson<AuthTokenResponse>(`${hubUrl}/auth/exchange/github`, {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({ githubToken: ghToken, deviceName }),
    });
    savedCreds = {
      accessToken: tokens.accessToken,
      expiresAt: tokens.expiresAt,
      refreshToken: tokens.refreshToken,
      githubUserId: tokens.user.githubUserId,
      login: tokens.user.login,
      deviceId: tokens.deviceId,
      deviceName: tokens.deviceName,
    };
  } else {
    const started = await fetchJson<DeviceFlowStartResponse>(`${hubUrl}/auth/device/start`, {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: "{}",
    });

    console.log(`\nAuthorize this machine (${deviceName}) with your GitHub account:`);
    console.log(`  1. Open:  ${started.verificationUri}`);
    console.log(`  2. Code:  ${started.userCode}\n`);
    console.log(`Waiting for GitHub authorization (expires in ${started.expiresIn}s)...`);

    let intervalMs = Math.max(started.interval, 2) * 1000;
    const deadline = Date.now() + started.expiresIn * 1000;
    let tokens: AuthTokenResponse | null = null;

    while (Date.now() < deadline) {
      await sleep(intervalMs);
      const polled = await fetchJson<DeviceFlowPollResponse>(`${hubUrl}/auth/device/poll`, {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({ deviceCode: started.deviceCode, deviceName }),
      });

      if (polled.status === "authorized" && polled.token) {
        tokens = polled.token;
        break;
      }
      if (polled.status === "slow_down") {
        intervalMs = Math.max((polled.interval ?? intervalMs / 1000 + 5) * 1000, intervalMs + 5000);
        continue;
      }
      if (polled.status === "expired") {
        throw new Error("GitHub device authorization code expired. Run `ghcp-mesh login` again.");
      }
      if (polled.status === "denied") {
        throw new Error(polled.error || "GitHub authorization was denied.");
      }
    }

    if (!tokens) {
      throw new Error("Timed out waiting for GitHub device authorization.");
    }

    savedCreds = {
      accessToken: tokens.accessToken,
      expiresAt: tokens.expiresAt,
      refreshToken: tokens.refreshToken,
      githubUserId: tokens.user.githubUserId,
      login: tokens.user.login,
      deviceId: tokens.deviceId,
      deviceName: tokens.deviceName,
    };
  }

  await withCredentialsLock(() => {
    saveMeshClientConfig(
      {
        hubUrl,
        ...(peerName ? { peerName } : {}),
        ...(role ? { role } : {}),
        ...(channel ? { channel } : {}),
        ...(existing?.channels ? { channels: existing.channels } : {}),
        autoWakeup: true,
      },
      process.env,
    );
    saveMeshCredentials({ hubUrl, ...savedCreds }, process.env);
  }, process.env);

  console.log(`Logged in as @${savedCreds.login} (id=${savedCreds.githubUserId}) on ${hubUrl}`);
  console.log(`Config saved to:      ${getMeshConfigPath(process.env)}`);
  console.log(`Credentials saved to: ${getMeshCredentialsPath(process.env)} (0600)`);
}

async function cmdLogout(): Promise<void> {
  const credPath = getMeshCredentialsPath(process.env);
  if (!fs.existsSync(credPath)) {
    console.log("Already logged out.");
    return;
  }
  const removed = await withCredentialsLock(async (stillOwnsLock) => {
    if (!fs.existsSync(credPath)) return false;
    const creds = loadMeshCredentials({ ...process.env, GHCP_MESH_TOKEN: "" });
    if (creds?.hubUrl && creds.refreshToken) {
      await fetch(`${creds.hubUrl}/auth/token/revoke`, {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({ refreshToken: creds.refreshToken }),
        signal: AbortSignal.timeout(5_000),
      }).catch(() => {});
    }
    if (!stillOwnsLock()) {
      throw new Error(
        "Lost credentials lock ownership during logout (credentials may have been updated concurrently). Re-run `ghcp-mesh logout`.",
      );
    }
    if (!fs.existsSync(credPath)) return false;
    fs.unlinkSync(credPath);
    return true;
  }, process.env);
  if (removed) {
    console.log(`Removed ${credPath}`);
  } else {
    console.log("Already logged out.");
  }
}

function printMcpConfigSnippet(): void {
  const cfg = loadMeshClientConfig(process.env);
  const creds = loadMeshCredentials(process.env);
  const mcpSnippet = {
    mcpServers: {
      "ghcp-mesh": {
        type: "http",
        url: `${cfg?.hubUrl || "https://<your-hub-url>"}/mcp`,
        headers: {
          Authorization: `Bearer ${creds?.accessToken || "<HUB_ACCESS_TOKEN>"}`,
        },
      },
    },
  };
  console.log(JSON.stringify(mcpSnippet, null, 2));
}

function cmdInstall(flags: Record<string, string | boolean>): void {
  if (flagBool(flags, "print-mcp-config") && !flagString(flags, "dir") && !flagBool(flags, "project")) {
    printMcpConfigSnippet();
    return;
  }

  const bundlePath = resolveExtensionBundlePath();
  const destDir = getCopilotExtensionsDir(flags);
  const destFile = path.join(destDir, "extension.mjs");

  fs.mkdirSync(destDir, { recursive: true });
  fs.copyFileSync(bundlePath, destFile);

  console.log(`Installed Copilot CLI extension to:\n  ${destFile}\n`);
  console.log("Next steps:");
  console.log("  1. Ensure you logged in on this machine: ghcp-mesh login --hub https://<your-hub>");
  console.log("  2. Enable Copilot CLI extensions once:   copilot --experimental  (or run `/settings experimental on`)");
  console.log("  3. Inside any Copilot CLI session, run `/mesh status` or ask Copilot to `mesh_list_peers`.");

  if (flagBool(flags, "print-mcp-config")) {
    console.log("\nOptional Streamable HTTP MCP config (~/.copilot/mcp-config.json):");
    printMcpConfigSnippet();
  }
}

function cmdUninstall(flags: Record<string, string | boolean>): void {
  const destDir = getCopilotExtensionsDir(flags);
  if (fs.existsSync(destDir)) {
    fs.rmSync(destDir, { recursive: true, force: true });
    console.log(`Removed ${destDir}`);
  } else {
    console.log(`Extension directory not found at ${destDir}`);
  }
}

async function cmdWhoAmI(): Promise<void> {
  const client = buildClient();
  const me = await client.request<AuthWhoAmI>("GET", "/auth/whoami");
  console.log(JSON.stringify({ hubUrl: client.hubUrl, ...me }, null, 2));
}

async function cmdStatus(flags: Record<string, string | boolean>): Promise<void> {
  const client = buildClient();
  const channel = flagString(flags, "channel");
  const data = await client.getStatus(channel);
  console.log(`Hub: ${client.hubUrl}${channel ? ` (topic: ${channel})` : ""}`);
  console.log(
    `Topics: ${data.channels.length} | Peers: ${data.stats.peersOnline} online / ${data.stats.peersTotal} total (${data.stats.peersBusy} busy) | SSE streams: ${data.connectedStreams}`,
  );
  console.log(
    `Tasks: ${data.stats.tasksOpen} open, ${data.stats.tasksActive} active, ${data.stats.tasksCompleted} completed | Locks: ${data.stats.locksActive}`,
  );
  console.log(`Messages: ${data.stats.messagesQueued} queued / ${data.stats.messagesTotal} total`);
}

async function cmdChannels(): Promise<void> {
  const client = buildClient();
  const { channels } = await client.listChannels();
  if (channels.length === 0) {
    console.log("No active topics/channels.");
    return;
  }
  for (const c of channels) {
    console.log(
      `${c.channel.padEnd(32)} peers=${c.peersOnline}/${c.peersTotal}  tasks_open=${c.tasksOpen}  locks=${c.locksActive}`,
    );
  }
}

async function cmdPeers(flags: Record<string, string | boolean>): Promise<void> {
  const client = buildClient();
  const includeOffline = flagBool(flags, "all");
  const { peers } = await client.listPeers({
    includeOffline,
    channel: flagString(flags, "channel"),
    repo: flagString(flags, "repo"),
    role: flagString(flags, "role"),
  });
  if (peers.length === 0) {
    console.log("No matching peers.");
    return;
  }
  for (const p of peers) {
    console.log(
      `${p.name.padEnd(28)} ${p.status.padEnd(8)} topics=[${p.channels.join(",")}] host=${p.host} repo=${p.repo ?? "-"}${p.branch ? `@${p.branch}` : ""}${p.role ? ` role=${p.role}` : ""}`,
    );
  }
}

async function cmdSend(positional: string[], flags: Record<string, string | boolean>): Promise<void> {
  const [target, ...bodyParts] = positional;
  const body = bodyParts.join(" ").trim();
  if (!target || !body) {
    throw new Error(
      "Usage: ghcp-mesh send <peer-name> <message...> [--channel <topic>] [--immediate] [--no-reply]",
    );
  }
  const client = buildClient();
  let channel = flagString(flags, "channel");
  if (!channel) {
    const { peers } = await client.listPeers({ includeOffline: true });
    const match = peers.find(
      (p) => p.sessionId === target || p.name.toLowerCase() === target.toLowerCase(),
    );
    channel = match?.primaryChannel;
  }

  const cliSessionId = `cli-${os.hostname()}-${process.pid}`;
  await client.registerPeer({
    sessionId: cliSessionId,
    name: flagString(flags, "from") || `cli-${os.hostname().split(".")[0]}`,
    host: os.hostname(),
    ...(channel ? { channel } : {}),
    transport: "mcp-only",
    canPushWakeup: false,
  });
  const mode: MessageDeliveryMode = flagBool(flags, "immediate") ? "immediate" : "enqueue";
  const replyRequested = !flagBool(flags, "no-reply");
  const res = await client.sendMessage({
    fromSessionId: cliSessionId,
    to: target,
    ...(channel ? { channel } : {}),
    body,
    mode,
    replyRequested,
  });
  await client.markOffline(cliSessionId).catch(() => {});
  console.log(
    `Sent ${res.message.id} [${res.message.channel}] -> ${res.message.toName} (mode=${mode}, pushedLive=${res.pushedLive}, recipientOnline=${res.recipientOnline})`,
  );
}

async function cmdTasks(positional: string[], flags: Record<string, string | boolean>): Promise<void> {
  const client = buildClient();
  const sub = positional[0] || "list";

  if (sub === "list") {
    const { tasks } = await client.listTasks({
      channel: flagString(flags, "channel"),
      readyOnly: flagBool(flags, "ready"),
      assignee: flagString(flags, "assignee"),
    });
    if (tasks.length === 0) {
      console.log("No tasks.");
      return;
    }
    for (const t of tasks) {
      console.log(
        `${t.id}  [${t.channel}]  [${t.status.padEnd(11)}]  p=${String(t.priority).padStart(3)}  ${t.title}${t.ownerName ? `  owner=${t.ownerName}` : ""}${t.dependsOn.length ? `  deps=[${t.dependsOn.join(",")}]` : ""}`,
      );
    }
    return;
  }

  if (sub === "create") {
    const title = positional.slice(1).join(" ").trim() || flagString(flags, "title");
    if (!title) {
      throw new Error(
        "Usage: ghcp-mesh tasks create <title> [--channel <topic>] [--desc ...] [--priority 50] [--deps id1,id2]",
      );
    }
    const depsRaw = flagString(flags, "deps");
    const dependsOn = depsRaw
      ? depsRaw
          .split(",")
          .map((s) => s.trim())
          .filter(Boolean)
      : [];
    const { task } = await client.createTask({
      title,
      description: flagString(flags, "desc") || "",
      channel: flagString(flags, "channel"),
      priority: flagString(flags, "priority") ? Number(flagString(flags, "priority")) : 50,
      dependsOn,
      branch: flagString(flags, "branch") ?? null,
    });
    console.log(`Created ${task.id} [${task.channel}]: ${task.title}`);
    return;
  }

  throw new Error(`Unknown tasks subcommand "${sub}". Use: list | create`);
}

async function cmdLocks(flags: Record<string, string | boolean>): Promise<void> {
  const client = buildClient();
  const { locks } = await client.listLocks({ channel: flagString(flags, "channel") });
  if (locks.length === 0) {
    console.log("No active advisory locks.");
    return;
  }
  for (const l of locks) {
    console.log(
      `[${l.channel}] ${l.resource.padEnd(32)} owner=${l.ownerName} expires=${l.leaseExpiresAt}${l.reason ? ` (${l.reason})` : ""}`,
    );
  }
}

function printHelp(): void {
  console.log(`ghcp-mesh — Cross-VM real-time Copilot CLI session orchestrator

Usage:
  ghcp-mesh login --hub <url> [--name <peer>] [--role <role>] [--channel <topic>] [--from-gh | --dev-token <tok>]
  ghcp-mesh logout
  ghcp-mesh install [--project | --dir <path>] [--print-mcp-config]
  ghcp-mesh uninstall [--project | --dir <path>]
  ghcp-mesh whoami
  ghcp-mesh status [--channel <topic>]
  ghcp-mesh channels | topics
  ghcp-mesh peers [--all] [--channel <topic>] [--repo <repo>] [--role <role>]
  ghcp-mesh send <peer> <message...> [--channel <topic>] [--immediate] [--no-reply] [--from <name>]
  ghcp-mesh tasks [list [--channel <topic>] [--ready] | create <title> [--channel <topic>] [--desc <text>] [--priority <n>] [--deps <id1,id2>]]
  ghcp-mesh locks [--channel <topic>]
`);
}

export async function runCli(argv: string[]): Promise<void> {
  const { positional, flags } = parseArgs(argv);
  const cmd = positional[0];
  if (!cmd || cmd === "help" || flagBool(flags, "help")) {
    printHelp();
    return;
  }

  switch (cmd) {
    case "login":
      await cmdLogin(flags);
      return;
    case "logout":
      await cmdLogout();
      return;
    case "install":
      cmdInstall(flags);
      return;
    case "uninstall":
      cmdUninstall(flags);
      return;
    case "whoami":
      await cmdWhoAmI();
      return;
    case "status":
      await cmdStatus(flags);
      return;
    case "channels":
    case "topics":
      await cmdChannels();
      return;
    case "peers":
      await cmdPeers(flags);
      return;
    case "send":
      await cmdSend(positional.slice(1), flags);
      return;
    case "tasks":
      await cmdTasks(positional.slice(1), flags);
      return;
    case "locks":
      await cmdLocks(flags);
      return;
    default:
      throw new Error(`Unknown command "${cmd}". Run \`ghcp-mesh --help\`.`);
  }
}

const isMain = process.argv[1] && fileURLToPath(import.meta.url) === process.argv[1];
if (isMain) {
  runCli(process.argv.slice(2)).catch((err: unknown) => {
    const msg = err instanceof Error ? err.message : String(err);
    console.error(`Error: ${msg}`);
    process.exit(1);
  });
}
