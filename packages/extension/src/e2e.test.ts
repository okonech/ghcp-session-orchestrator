import * as assert from "node:assert/strict";
import { execFile } from "node:child_process";
import * as fs from "node:fs";
import * as os from "node:os";
import * as path from "node:path";
import { fileURLToPath } from "node:url";
import { describe, it } from "node:test";
import { promisify } from "node:util";
import { createHubServer, type HubConfig } from "@ghcp-mesh/hub";
import type { HubPushEvent } from "@ghcp-mesh/shared";
import { MeshHubClient, MeshSseStream } from "./client.js";

const execFileAsync = promisify(execFile);
const THIS_DIR = path.dirname(fileURLToPath(import.meta.url));
const REPO_ROOT = path.resolve(THIS_DIR, "../../..");

function makeTestConfig(dir: string, overrides: Partial<HubConfig> = {}): HubConfig {
  return {
    host: "127.0.0.1",
    port: 0,
    publicUrl: "http://127.0.0.1",
    dbPath: path.join(dir, "hub.db"),
    backupPath: null,
    backupDebounceMs: 2500,
    sqliteJournalMode: "WAL",
    authMode: "dev",
    devToken: "test-dev-secret-token",
    signingSecret: "test-jwt-secret-32-bytes-minimum-value",
    accessTokenTtlSeconds: 3600,
    refreshTokenTtlDays: 30,
    githubOAuthClientId: null,
    githubApiBaseUrl: "https://api.github.com",
    githubOAuthBaseUrl: "https://github.com",
    allowedGithubUserIds: new Set(),
    allowedGithubLogins: new Set(),
    allowGhTokenExchange: false,
    maxHopCount: 8,
    pairRateLimitPerMinute: 20,
    offlineGraceMs: 75_000,
    reaperIntervalMs: 30_000,
    ssePingIntervalMs: 5_000,
    sseMaxDurationMs: 210_000,
    ...overrides,
  };
}

function waitForCondition(check: () => boolean, timeoutMs = 4000): Promise<void> {
  return new Promise((resolve, reject) => {
    const start = Date.now();
    const tick = () => {
      if (check()) return resolve();
      if (Date.now() - start > timeoutMs) {
        return reject(new Error(`Timed out after ${timeoutMs}ms waiting for condition`));
      }
      setTimeout(tick, 15);
    };
    tick();
  });
}

describe("Hub + Extension end-to-end SSE push, ACA rollover, token refresh, and MCP", () => {
  it("pushes inter-session messages in real time and survives planned SSE rotation without drops", async () => {
    const dir = fs.mkdtempSync(path.join(os.tmpdir(), "ghcp-mesh-e2e-"));
    // Short sseMaxDurationMs forces Azure Container Apps-style stream rotation during the test.
    const hub = createHubServer(makeTestConfig(dir, { sseMaxDurationMs: 250 }));
    const { url } = await hub.start();

    const clientA = new MeshHubClient(url, { accessToken: "test-dev-secret-token" });
    const clientB = new MeshHubClient(url, { accessToken: "test-dev-secret-token" });
    const receivedByB: HubPushEvent[] = [];
    let connectCount = 0;

    const streamB = new MeshSseStream({
      client: clientB,
      sessionId: "sess-b",
      onConnected: () => {
        connectCount++;
      },
      onEvent: (ev) => {
        receivedByB.push(ev);
      },
    });

    try {
      await clientA.registerPeer({
        sessionId: "sess-a",
        name: "vm-api",
        host: "vm-1",
        repo: "okonech/app",
        branch: "feat/api",
        role: "backend",
      });
      await clientB.registerPeer({
        sessionId: "sess-b",
        name: "vm-web",
        host: "vm-2",
        repo: "okonech/app",
        branch: "feat/web",
        role: "frontend",
      });

      streamB.start();
      await waitForCondition(() => streamB.isConnected);

      const sent1 = await clientA.sendMessage({
        fromSessionId: "sess-a",
        to: "vm-web",
        body: "OpenAPI spec pushed to feat/api",
        mode: "enqueue",
      });
      assert.equal(sent1.pushedLive, true);

      await waitForCondition(() =>
        receivedByB.some((e) => e.type === "message.created" && e.message.id === sent1.message.id),
      );
      await clientB.markDelivered(sent1.message.id, "sess-b", "rt-1");
      await clientB.ackMessage(sent1.message.id, "sess-b", "Got it");

      // Wait for at least one planned ACA-style SSE rotation & automatic reconnect.
      await waitForCondition(() => connectCount >= 2, 3000);

      const sent2 = await clientA.sendMessage({
        fromSessionId: "sess-a",
        to: "vm-web",
        body: "Integration tests passed on commit deadbeef",
        mode: "immediate",
      });
      await waitForCondition(() =>
        receivedByB.some((e) => e.type === "message.created" && e.message.id === sent2.message.id),
      );

      const receivedIds = receivedByB
        .filter((e) => e.type === "message.created")
        .map((e) => e.message.id);
      assert.deepEqual(receivedIds, [sent1.message.id, sent2.message.id]);
    } finally {
      await streamB.stop();
      await hub.stop();
      fs.rmSync(dir, { recursive: true, force: true });
    }
  });

  it("replays offline queued messages upon reconnect and auto-refreshes expired JWTs", async () => {
    const dir = fs.mkdtempSync(path.join(os.tmpdir(), "ghcp-mesh-offline-"));
    const mockGithubFetch: typeof fetch = async (input) => {
      if (String(input).endsWith("/user")) {
        return new Response(JSON.stringify({ id: 777, login: "okonech" }), { status: 200 });
      }
      throw new Error(`Unexpected fetch: ${String(input)}`);
    };

    const hub = createHubServer(
      makeTestConfig(dir, {
        authMode: "github-device",
        allowGhTokenExchange: true,
        allowedGithubUserIds: new Set([777]),
      }),
      { fetchFn: mockGithubFetch },
    );
    const { url } = await hub.start();

    // Exchange a GitHub token to get a real signed JWT + refresh token.
    const authRes = await fetch(`${url}/auth/exchange/github`, {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({ githubToken: "gho_fake_test_token", deviceName: "vm-1" }),
    });
    assert.equal(authRes.status, 200);
    const issued = (await authRes.json()) as {
      accessToken: string;
      refreshToken: string;
      expiresAt: string;
    };

    let refreshedCount = 0;
    // Give clientA a deliberately bogus accessToken + valid refreshToken so it must auto-refresh on 401.
    const clientA = new MeshHubClient(url, {
      accessToken: "expired.or.invalid.token",
      refreshToken: issued.refreshToken,
      onTokensRefreshed: () => {
        refreshedCount++;
      },
    });
    const clientB = new MeshHubClient(url, { accessToken: issued.accessToken });
    const receivedByB: HubPushEvent[] = [];
    const streamB = new MeshSseStream({
      client: clientB,
      sessionId: "sess-b",
      onEvent: (ev) => {
        receivedByB.push(ev);
      },
    });

    try {
      await clientA.registerPeer({ sessionId: "sess-a", name: "alpha", host: "vm-1" });
      assert.equal(refreshedCount, 1);

      await clientB.registerPeer({ sessionId: "sess-b", name: "beta", host: "vm-2" });
      await clientB.markOffline("sess-b");

      const sent = await clientA.sendMessage({
        fromSessionId: "sess-a",
        to: "beta",
        body: "Wake up when you reconnect!",
      });
      assert.equal(sent.pushedLive, false);
      assert.equal(sent.recipientOnline, false);

      streamB.start();
      await waitForCondition(() =>
        receivedByB.some((e) => e.type === "message.created" && e.message.id === sent.message.id),
      );
    } finally {
      await streamB.stop();
      await hub.stop();
      fs.rmSync(dir, { recursive: true, force: true });
    }
  });

  it("serves Streamable HTTP /mcp tools and wakes mesh_wait_for_messages immediately", async () => {
    const dir = fs.mkdtempSync(path.join(os.tmpdir(), "ghcp-mesh-mcp-"));
    const hub = createHubServer(makeTestConfig(dir));
    const { url } = await hub.start();

    const mcpCall = async (method: string, params: unknown, id: number, sessionHeader?: string) => {
      const res = await fetch(`${url}/mcp`, {
        method: "POST",
        headers: {
          Authorization: "Bearer test-dev-secret-token",
          "Content-Type": "application/json",
          Accept: "application/json, text/event-stream",
          ...(sessionHeader ? { "X-Mesh-Session-Id": sessionHeader } : {}),
        },
        body: JSON.stringify({ jsonrpc: "2.0", id, method, params }),
      });
      assert.equal(res.status, 200);
      return (await res.json()) as {
        result?: {
          tools?: Array<{ name: string }>;
          content?: Array<{ type: string; text: string }>;
          isError?: boolean;
        };
        error?: unknown;
      };
    };

    try {
      const listRes = await mcpCall("tools/list", {}, 1);
      const toolNames = (listRes.result?.tools ?? []).map((t) => t.name);
      assert.ok(toolNames.includes("mesh_send_message"));
      assert.ok(toolNames.includes("mesh_wait_for_messages"));
      assert.ok(toolNames.includes("mesh_claim_task"));
      assert.ok(toolNames.includes("mesh_join_channel"));
      assert.ok(toolNames.includes("mesh_leave_channel"));

      await mcpCall(
        "tools/call",
        { name: "mesh_register_peer", arguments: { name: "mcp-a", host: "vm-a", channel: "magic-app" } },
        2,
        "mcp-sess-a",
      );
      await mcpCall(
        "tools/call",
        { name: "mesh_register_peer", arguments: { name: "mcp-b", host: "vm-b", channel: "magic-app" } },
        3,
        "mcp-sess-b",
      );
      await mcpCall(
        "tools/call",
        { name: "mesh_register_peer", arguments: { name: "mcp-other", host: "vm-c", channel: "other-app" } },
        4,
        "mcp-sess-c",
      );

      // Cross-topic send via MCP fails closed until opted into a shared topic.
      const blocked = await mcpCall(
        "tools/call",
        { name: "mesh_send_message", arguments: { to: "mcp-b", body: "Cross-topic blocked" } },
        5,
        "mcp-sess-c",
      );
      assert.equal(blocked.result?.isError, true);

      // Opt into magic-app via MCP tool, send, then leave.
      await mcpCall(
        "tools/call",
        { name: "mesh_join_channel", arguments: { channel: "magic-app" } },
        6,
        "mcp-sess-c",
      );
      const unblocked = await mcpCall(
        "tools/call",
        { name: "mesh_send_message", arguments: { to: "mcp-b", body: "Bridged via MCP", channel: "magic-app" } },
        7,
        "mcp-sess-c",
      );
      assert.notEqual(unblocked.result?.isError, true);
      await mcpCall(
        "tools/call",
        { name: "mesh_leave_channel", arguments: { channel: "magic-app" } },
        8,
        "mcp-sess-c",
      );
      // Drain the bridged message so the wait test starts with an empty queue.
      await mcpCall(
        "tools/call",
        { name: "mesh_read_inbox", arguments: { unread_only: true } },
        9,
        "mcp-sess-b",
      );
      const inboxAck = JSON.parse(
        (
          await mcpCall(
            "tools/call",
            { name: "mesh_read_inbox", arguments: { unread_only: true } },
            10,
            "mcp-sess-b",
          )
        ).result!.content![0]!.text,
      ) as { messages: Array<{ id: string }> };
      for (const m of inboxAck.messages) {
        await mcpCall(
          "tools/call",
          { name: "mesh_ack_message", arguments: { message_id: m.id } },
          11,
          "mcp-sess-b",
        );
      }

      const startedWait = Date.now();
      const waitPromise = mcpCall(
        "tools/call",
        { name: "mesh_wait_for_messages", arguments: { timeout_seconds: 10 } },
        12,
        "mcp-sess-b",
      );
      await new Promise((r) => setTimeout(r, 50));
      await mcpCall(
        "tools/call",
        { name: "mesh_send_message", arguments: { to: "mcp-b", body: "Ping via MCP" } },
        13,
        "mcp-sess-a",
      );

      const waitResult = await waitPromise;
      const elapsedMs = Date.now() - startedWait;
      assert.ok(elapsedMs < 3000, `Expected immediate wakeup, took ${elapsedMs}ms`);
      const payload = JSON.parse(waitResult.result!.content![0]!.text) as {
        messages: Array<{ body: string }>;
      };
      assert.equal(payload.messages.length, 1);
      assert.equal(payload.messages[0]!.body, "Ping via MCP");
    } finally {
      await hub.stop();
      fs.rmSync(dir, { recursive: true, force: true });
    }
  });

  it("enforces HTTP/SSE topic boundaries and opt-in pub/sub channels end to end", async () => {
    const dir = fs.mkdtempSync(path.join(os.tmpdir(), "ghcp-mesh-topics-"));
    const hub = createHubServer(makeTestConfig(dir));
    const { url } = await hub.start();

    const client = new MeshHubClient(url, { accessToken: "test-dev-secret-token" });
    const magicBReceived: HubPushEvent[] = [];
    const otherAReceived: HubPushEvent[] = [];

    const streamMagicB = new MeshSseStream({
      client,
      sessionId: "magic-b",
      onEvent: (ev) => {
        magicBReceived.push(ev);
      },
    });
    const streamOtherA = new MeshSseStream({
      client,
      sessionId: "other-a",
      onEvent: (ev) => {
        otherAReceived.push(ev);
      },
    });

    try {
      await client.registerPeer({
        sessionId: "magic-a",
        name: "magic-api",
        host: "vm-1",
        repo: "okonech/magic-app",
      });
      await client.registerPeer({
        sessionId: "magic-b",
        name: "magic-web",
        host: "vm-2",
        repo: "okonech/magic-app",
      });
      await client.registerPeer({
        sessionId: "other-a",
        name: "other-worker",
        host: "vm-3",
        repo: "okonech/other-app",
      });

      streamMagicB.start();
      streamOtherA.start();
      await waitForCondition(() => streamMagicB.isConnected && streamOtherA.isConnected);

      // Scoped discovery sees only same-topic peers.
      const magicPeers = await client.listPeers({ forSessionId: "magic-a" });
      assert.deepEqual(
        magicPeers.peers.map((p) => p.name).sort(),
        ["magic-api", "magic-web"],
      );

      // Cross-topic direct send is blocked by HTTP 403 CHANNEL_MISMATCH.
      await assert.rejects(
        () =>
          client.sendMessage({
            fromSessionId: "magic-a",
            to: "other-worker",
            body: "Should be blocked",
          }),
        (err: unknown) =>
          err instanceof Error && err.message.includes("do not share a topic/channel"),
      );

      // Broadcast in magic-app pushes live ONLY to magic-b, never to other-a.
      const bcast = await client.broadcast({
        fromSessionId: "magic-a",
        body: "Magic broadcast",
      });
      assert.equal(bcast.sentCount, 1);
      await waitForCondition(() =>
        magicBReceived.some((e) => e.type === "message.created" && e.message.body === "Magic broadcast"),
      );
      await new Promise((r) => setTimeout(r, 60));
      assert.equal(otherAReceived.length, 0);

      // Both opt into a shared topic ("release-train") -> real-time SSE bridge works!
      await client.joinChannel("magic-a", "release-train");
      await client.joinChannel("other-a", "release-train");

      const bridged = await client.sendMessage({
        fromSessionId: "magic-a",
        to: "other-worker",
        body: "Coordinating shared release",
      });
      assert.equal(bridged.message.channel, "release-train");
      await waitForCondition(() =>
        otherAReceived.some(
          (e) =>
            e.type === "message.created" &&
            e.message.channel === "release-train" &&
            e.message.body === "Coordinating shared release",
        ),
      );

      // Hub channels summary endpoint reflects all three topics.
      const { channels } = await client.listChannels();
      assert.deepEqual(
        channels.map((c) => c.channel).sort(),
        ["okonech/magic-app", "okonech/other-app", "release-train"],
      );
    } finally {
      await streamMagicB.stop();
      await streamOtherA.stop();
      await hub.stop();
      fs.rmSync(dir, { recursive: true, force: true });
    }
  });

  it("completes full CLI onboarding workflow (login, install, status, channels, peers, send, logout)", async () => {
    const dir = fs.mkdtempSync(path.join(os.tmpdir(), "ghcp-mesh-cli-e2e-"));
    const meshHome = path.join(dir, "mesh-home");
    const extInstallDir = path.join(dir, "extensions", "ghcp-mesh");
    const hub = createHubServer(makeTestConfig(dir));
    const { url } = await hub.start();
    const cliEntry = path.join(REPO_ROOT, "packages/cli/dist/index.js");

    const runCli = async (...args: string[]) => {
      const { stdout, stderr } = await execFileAsync(process.execPath, [cliEntry, ...args], {
        env: { ...process.env, GHCP_MESH_HOME: meshHome },
      });
      return { stdout, stderr };
    };

    try {
      // 1. Login with default project topic
      const login = await runCli(
        "login",
        "--hub",
        url,
        "--dev-token",
        "test-dev-secret-token",
        "--channel",
        "magic-app",
      );
      assert.match(login.stdout, /Logged in/i);

      // 2. Install standalone Copilot CLI extension bundle & verify valid ESM syntax
      const installed = await runCli("install", "--dir", extInstallDir);
      assert.match(installed.stdout, /extension\.mjs/);
      const installedBundle = path.join(extInstallDir, "extension.mjs");
      assert.ok(fs.existsSync(installedBundle));
      await execFileAsync(process.execPath, ["--check", installedBundle]);

      // 3. Print MCP fallback config
      const mcpCfg = await runCli("install", "--print-mcp-config");
      const parsedMcp = JSON.parse(mcpCfg.stdout) as {
        mcpServers: { "ghcp-mesh": { url: string; headers: { Authorization: string } } };
      };
      assert.equal(parsedMcp.mcpServers["ghcp-mesh"].url, `${url}/mcp`);
      assert.ok(parsedMcp.mcpServers["ghcp-mesh"].headers.Authorization.startsWith("Bearer "));

      // 4. Register a live peer on magic-app and verify CLI status, channels, peers, and send
      const client = new MeshHubClient(url, { accessToken: "test-dev-secret-token" });
      await client.registerPeer({
        sessionId: "magic-cli-target",
        name: "magic-worker",
        host: "vm-magic",
        channel: "magic-app",
      });

      const status = await runCli("status", "--channel", "magic-app");
      assert.match(status.stdout, /Topics:\s*1/);

      const channels = await runCli("channels");
      assert.match(channels.stdout, /magic-app/);

      const peers = await runCli("peers", "--channel", "magic-app");
      assert.match(peers.stdout, /magic-worker/);

      const sent = await runCli("send", "magic-worker", "Hello from CLI test", "--channel", "magic-app");
      assert.match(sent.stdout, /Sent msg_.*\[magic-app\] -> magic-worker/);

      const inbox = await client.readInbox("magic-cli-target", { status: "pending", channel: "magic-app" });
      assert.equal(inbox.messages.length, 1);
      assert.equal(inbox.messages[0]!.body, "Hello from CLI test");
      assert.equal(inbox.messages[0]!.channel, "magic-app");

      // 5. Logout clears stored credentials cleanly
      const logout = await runCli("logout");
      assert.match(logout.stdout, /Removed .*credentials\.json/);
      assert.ok(!fs.existsSync(path.join(meshHome, "credentials.json")));
    } finally {
      await hub.stop();
      fs.rmSync(dir, { recursive: true, force: true });
    }
  });
});
