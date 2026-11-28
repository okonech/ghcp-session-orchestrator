import * as assert from "node:assert/strict";
import { execFile, fork } from "node:child_process";
import * as fs from "node:fs";
import * as os from "node:os";
import * as path from "node:path";
import { fileURLToPath } from "node:url";
import { describe, it } from "node:test";
import { promisify } from "node:util";
import { createHubServer, type HubConfig } from "@ghcp-mesh/hub";
import type { HubPushEvent } from "@ghcp-mesh/shared";
import { MeshHubClient, MeshSseStream } from "./client.js";
import { saveMeshClientConfig, saveMeshCredentials } from "./config.js";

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

interface QueueSnapshot {
  items: { id: string; messageId?: string; kind: string; displayText: string; source?: string }[];
  sent: { prompt: string; mode?: string }[];
  logs: string[];
  steeringMessages: string[];
  interrupted: boolean;
  toolResult?: { resultType: string; textResultForLlm: string };
  joinSessionSummary?: {
    hasHooks: boolean;
    hasHookHandlers: boolean;
    events: Record<string, unknown> | null;
  };
}

async function queueFixture(
  url: string,
  home: string,
  items: QueueSnapshot["items"] = [],
  noQueue = false,
  opts: { sessionId?: string; peerName?: string; useDiskCreds?: boolean } = {},
) {
  const env: NodeJS.ProcessEnv = {
    ...process.env,
    GHCP_MESH_HOME: home,
    GHCP_MESH_HUB_URL: url,
    GHCP_MESH_CHANNEL: "queue-test",
    GHCP_MESH_TEST_QUEUE: JSON.stringify(items),
    ...(noQueue ? { GHCP_MESH_TEST_NO_QUEUE: "1" } : {}),
    ...(opts.sessionId ? { GHCP_MESH_TEST_SESSION_ID: opts.sessionId } : {}),
    ...(opts.peerName ? { GHCP_MESH_PEER_NAME: opts.peerName } : {}),
  };
  if (opts.useDiskCreds) {
    delete env.GHCP_MESH_TOKEN;
  } else {
    env.GHCP_MESH_TOKEN = "test-dev-secret-token";
  }
  const child = fork(path.join(THIS_DIR, "extension.mjs"), [], {
    execArgv: ["--import", path.join(THIS_DIR, "sdk-fixture.js")],
    env,
    stdio: ["ignore", "pipe", "pipe", "ipc"],
  });
  let stderr = "";
  child.stderr?.on("data", (chunk: Buffer) => { stderr += chunk.toString(); });
  let nextId = 0;
  const call = (
    method: string,
    args?: string,
    toolArgs?: Record<string, unknown>,
  ): Promise<QueueSnapshot> =>
    new Promise((resolve, reject) => {
      const id = ++nextId;
      const timer = setTimeout(() => {
        child.off("message", listener);
        reject(new Error(`Fixture ${method} timed out: ${stderr}`));
      }, 5000);
      const listener = (result: QueueSnapshot & { id: number; error?: string }) => {
        if (result.id !== id) return;
        clearTimeout(timer);
        child.off("message", listener);
        if (result.error) reject(new Error(result.error));
        else resolve(result);
      };
      child.on("message", listener);
      child.send({ id, method, args, toolArgs });
    });
  const stop = async () => {
    if (child.exitCode !== null || child.signalCode !== null) return;
    const exited = new Promise<void>((resolve) => child.once("exit", () => resolve()));
    child.kill("SIGTERM");
    await exited;
  };
  try {
    for (let attempt = 0; attempt < 100; attempt++) {
      const state = await call("snapshot");
      if (state.logs.some((line) => line.includes("Connected as"))) return { call, stop };
      if (state.logs.some((line) => line.includes("Startup connection failed"))) {
        throw new Error(state.logs.join("\n"));
      }
      await new Promise((resolve) => setTimeout(resolve, 20));
    }
    throw new Error(`Extension failed to connect: ${stderr}`);
  } catch (err) {
    await stop();
    throw err;
  }
}

describe("mesh queue recovery", () => {
  it("does not mistake a preserved legacy task notice for an inbox catch-up", async () => {
    const dir = fs.mkdtempSync(path.join(os.tmpdir(), "ghcp-mesh-legacy-task-"));
    const hub = createHubServer(makeTestConfig(dir));
    const { url } = await hub.start();
    const client = new MeshHubClient(url, { accessToken: "test-dev-secret-token" });
    let fixture: Awaited<ReturnType<typeof queueFixture>> | undefined;
    try {
      await client.registerPeer({ sessionId: "queue-sender", name: "sender", host: "vm", channel: "queue-test" });
      await client.registerPeer({ sessionId: "queue-receiver", name: "receiver", host: "vm", channel: "queue-test" });
      await client.sendMessage({ fromSessionId: "queue-sender", to: "queue-receiver", body: "New inbox work" });
      const mixed: QueueSnapshot["items"] = [
        { id: "batch", messageId: "human-batched", kind: "message", displayText: "Keep this human prompt" },
        { id: "batch", messageId: "task-batched", kind: "message", displayText: "[mesh] task old-task unblocked", source: "agent-mesh-hub" },
      ];
      fixture = await queueFixture(url, path.join(dir, "config"), mixed);
      let state = await fixture.call("snapshot");
      assert.equal(state.items.length, 3, "a preserved legacy task notice must not suppress a new inbox catch-up");
      assert.deepEqual(state.items.slice(0, 2), mixed);
      assert.match(state.sent.at(-1)!.prompt, /mesh_read_inbox/);
      await client.sendMessage({ fromSessionId: "queue-sender", to: "queue-receiver", body: "More inbox work" });
      state = await fixture.call("slash", "reconnect");
      assert.equal(state.items.length, 3, "the actual catch-up must still coalesce subsequent activity");
    } finally {
      await fixture?.stop();
      await hub.stop();
      fs.rmSync(dir, { recursive: true, force: true });
    }
  });

  it("flushes 29 retained legacy prompts with an empty Hub inbox without removing unrelated work", async () => {
    const dir = fs.mkdtempSync(path.join(os.tmpdir(), "ghcp-mesh-queue-"));
    const hub = createHubServer(makeTestConfig(dir, { pairRateLimitPerMinute: 1000 }));
    const { url } = await hub.start();
    const client = new MeshHubClient(url, { accessToken: "test-dev-secret-token" });
    let fixture: Awaited<ReturnType<typeof queueFixture>> | undefined;
    try {
      await client.registerPeer({ sessionId: "queue-sender", name: "sender", host: "vm", channel: "queue-test" });
      await client.registerPeer({ sessionId: "queue-receiver", name: "receiver", host: "vm", channel: "queue-test" });
      let archiveThroughSeq = 0;
      for (let index = 0; index < 201; index++) {
        const { message } = await client.sendMessage({
          fromSessionId: "queue-sender", to: "receiver", body: `Already handled ${index}`,
        });
        await client.ackMessage(message.id, "queue-receiver");
        archiveThroughSeq = message.seq;
      }
      const unrelated: QueueSnapshot["items"] = [
        { id: "human", kind: "message", displayText: "Keep running" },
        { id: "command", kind: "command", displayText: "/model another" },
        { id: "other-agent", kind: "message", displayText: "Other agent work", source: "agent-other" },
        { id: "mixed-batch", messageId: "human-batched", kind: "message", displayText: "Human in a batch" },
        { id: "mixed-batch", messageId: "mesh-batched", kind: "message", displayText: "[mesh] Catch-up", source: "agent-ghcp-mesh" },
      ];
      const legacy: QueueSnapshot["items"] = [];
      for (let index = 0; index < 29; index++) {
        const { message } = await client.sendMessage({
          fromSessionId: "queue-sender", to: "receiver", body: `Heartbeat ${index}`,
        });
        await client.markDelivered(message.id, "queue-receiver", `legacy-${index}`);
        await client.ackMessage(message.id, "queue-receiver");
        legacy.push({
          id: `legacy-queue-${index}`, messageId: `legacy-${index}`, kind: "message",
          displayText: "[mesh:queue-test sender (enqueue)] Heartbeat", source: "agent-sender",
        });
      }
      assert.equal((await client.readInbox("queue-receiver", { status: "pending" })).messages.length, 0);
      fixture = await queueFixture(url, path.join(dir, "config"), [...unrelated, ...legacy]);
      const state = await fixture.call("slash", "flush");
      assert.deepEqual(state.items, unrelated, "mesh flush must remove retained runtime prompts even when Hub pending is empty");
      assert.ok(state.logs.some((line) => /wakeups.*paused|muted/i.test(line)));
      assert.equal(state.interrupted, false);
      const history = await client.readInbox("queue-receiver", { status: "acked", afterSeq: archiveThroughSeq });
      assert.equal(history.messages.length, 29);
      assert.ok(history.messages.every((message) => message.status === "acked"));
    } finally {
      await fixture?.stop();
      await hub.stop();
      fs.rmSync(dir, { recursive: true, force: true });
    }
  });

  it("coalesces a busy 29-message burst and preserves the inbox through flush, reconnect and unmute", async () => {
    const dir = fs.mkdtempSync(path.join(os.tmpdir(), "ghcp-mesh-burst-"));
    const hub = createHubServer(makeTestConfig(dir, { pairRateLimitPerMinute: 100 }));
    const { url } = await hub.start();
    const client = new MeshHubClient(url, { accessToken: "test-dev-secret-token" });
    let fixture: Awaited<ReturnType<typeof queueFixture>> | undefined;
    try {
      fixture = await queueFixture(url, path.join(dir, "config"));
      await client.registerPeer({ sessionId: "queue-sender", name: "sender", host: "vm", channel: "queue-test" });
      await fixture.call("event", "assistant.turn_start");
      for (let index = 0; index < 29; index++) {
        await client.sendMessage({
          fromSessionId: "queue-sender", to: "queue-receiver", body: `Progress ${index}`,
        });
      }
      // Reconnect waits for in-flight handlers and reconciles the entire durable backlog.
      let state = await fixture.call("slash", "reconnect");
      state = await fixture.call("snapshot");
      assert.equal(state.items.length, 1, "busy mesh burst must leave only one catch-up prompt");
      assert.match(state.sent.at(-1)!.prompt, /mesh_read_inbox/);
      const before = await client.readInbox("queue-receiver", { status: "pending" });
      assert.equal(before.messages.length, 29);
      state = await fixture.call("slash", "flush");
      assert.equal(state.items.length, 0);
      state = await fixture.call("slash", "reconnect");
      assert.equal(state.items.length, 0, "reconnecting after flush must not refill the queue while muted");
      assert.deepEqual((await client.readInbox("queue-receiver", { status: "pending" })).messages, before.messages);
      state = await fixture.call("slash", "unmute");
      assert.equal(state.items.length, 1, "unmute must recover messages skipped while muted");
      const urgent = await client.sendMessage({
        fromSessionId: "queue-sender", to: "queue-receiver", body: "Urgent correction", mode: "immediate",
      });
      for (let attempt = 0; attempt < 100; attempt++) {
        state = await fixture.call("snapshot");
        if (state.steeringMessages.length > 0) break;
        await new Promise((resolve) => setTimeout(resolve, 15));
      }
      assert.equal(state.steeringMessages.length, 1);
      assert.equal(state.items.length, 1);
      assert.equal(state.interrupted, false);
      assert.equal((await client.readInbox("queue-receiver", { status: "delivered" })).messages.at(-1)?.id, urgent.message.id);
      state = await fixture.call("slash", "queue");
      assert.ok(state.logs.some((line) => /runtime/i.test(line) && /hub/i.test(line)));
    } finally {
      await fixture?.stop();
      await hub.stop();
      fs.rmSync(dir, { recursive: true, force: true });
    }
  });

  it("reports unsupported runtime APIs without discarding the Hub backlog or claiming a flush", async () => {
    const dir = fs.mkdtempSync(path.join(os.tmpdir(), "ghcp-mesh-no-queue-"));
    const hub = createHubServer(makeTestConfig(dir));
    const { url } = await hub.start();
    const client = new MeshHubClient(url, { accessToken: "test-dev-secret-token" });
    let fixture: Awaited<ReturnType<typeof queueFixture>> | undefined;
    try {
      fixture = await queueFixture(url, path.join(dir, "config"), [], true);
      await client.registerPeer({ sessionId: "queue-sender", name: "sender", host: "vm", channel: "queue-test" });
      await client.sendMessage({ fromSessionId: "queue-sender", to: "queue-receiver", body: "Retain this" });
      const flushState = await fixture.call("tool", "mesh_flush_queue");
      assert.equal(flushState.toolResult?.resultType, "failure");
      assert.match(flushState.toolResult!.textResultForLlm, /queue API unavailable/);
      const statusState = await fixture.call("tool", "mesh_queue_status");
      assert.equal(statusState.toolResult?.resultType, "failure");
      assert.match(statusState.toolResult!.textResultForLlm, /queue API unavailable/);
      assert.equal(statusState.sent.length, 0);
      assert.equal((await client.readInbox("queue-receiver", { status: "queued" })).messages.length, 1);
    } finally {
      await fixture?.stop();
      await hub.stop();
      fs.rmSync(dir, { recursive: true, force: true });
    }
  });

  it("surfaces removal and send failures, preserves messages, and allows a safe retry", async () => {
    const dir = fs.mkdtempSync(path.join(os.tmpdir(), "ghcp-mesh-queue-errors-"));
    const hub = createHubServer(makeTestConfig(dir));
    const { url } = await hub.start();
    const client = new MeshHubClient(url, { accessToken: "test-dev-secret-token" });
    let fixture: Awaited<ReturnType<typeof queueFixture>> | undefined;
    let hubStopped = false;
    try {
      fixture = await queueFixture(url, path.join(dir, "config"));
      await client.registerPeer({ sessionId: "queue-sender", name: "sender", host: "vm", channel: "queue-test" });
      await client.sendMessage({ fromSessionId: "queue-sender", to: "queue-receiver", body: "Keep through errors" });
      await fixture.call("slash", "reconnect");
      await fixture.call("remove-failure");
      let state = await fixture.call("tool", "mesh_flush_queue");
      assert.equal(state.toolResult?.resultType, "failure");
      assert.match(state.toolResult!.textResultForLlm, /failed after 0 removals/);
      assert.equal(state.items.length, 1);
      state = await fixture.call("tool", "mesh_queue_status");
      const status = JSON.parse(state.toolResult!.textResultForLlm) as { muted: boolean; hubPending: number; runtimeMeshItems: number };
      assert.equal(status.muted, true);
      assert.equal(status.hubPending, 1);
      assert.equal(status.runtimeMeshItems, 1);
      await fixture.call("clear-failures");
      state = await fixture.call("tool", "mesh_flush_queue");
      assert.equal(state.items.length, 0);
      await fixture.call("send-failure");
      state = await fixture.call("slash", "unmute");
      assert.equal(state.items.length, 0);
      assert.match(state.logs.at(-1)!, /fixture send failure/);
      await fixture.call("clear-failures");
      state = await fixture.call("slash", "unmute");
      assert.equal(state.items.length, 1);
      assert.equal(state.interrupted, false);
      assert.equal((await client.readInbox("queue-receiver", { status: "queued" })).messages.length, 1);
      await hub.stop();
      hubStopped = true;
      state = await fixture.call("tool", "mesh_flush_queue");
      assert.equal(state.toolResult?.resultType, "success", "local queue flush must not require the Hub to be online");
      assert.equal(state.items.length, 0);
      state = await fixture.call("slash", "queue");
      assert.ok(state.logs.some((line) => /Hub: unknown queued \+ unknown delivered\/unacked/i.test(line)));
      assert.ok(state.logs.some((line) => /this runtime reports no pending items/i.test(line)));
    } finally {
      await fixture?.stop();
      if (!hubStopped) await hub.stop();
      fs.rmSync(dir, { recursive: true, force: true });
    }
  });
});

it("retries failed event handlers without consuming their SSE cursor", async () => {
  const requests: number[] = [];
  let attempts = 0;
  const event: HubPushEvent = {
    seq: 5, type: "task.unblocked", targetSessionId: "receiver", createdAt: new Date().toISOString(),
    completedDependencyId: "dependency",
    task: {
      id: "task", channel: "queue-test", title: "Ready task", description: "", status: "open",
      priority: 1, dependsOn: [], unmetDependencies: [], labels: [], branch: null,
      ownerSessionId: null, ownerName: null, leaseExpiresAt: null, progressNote: null,
      resultSummary: null, commitSha: null, prUrl: null, createdBySessionId: null,
      createdByName: null, createdAt: "", updatedAt: "", completedAt: null,
    },
  };
  const fetchFn: typeof fetch = async (input, init) => {
    const after = Number(new URL(String(input)).searchParams.get("after_seq"));
    requests.push(after);
    return new Response(new ReadableStream({
      start(controller) {
        if (after < 5) controller.enqueue(new TextEncoder().encode(
          `data: ${JSON.stringify(event)}\n\ndata: ${JSON.stringify(event)}\n\n`,
        ));
        if (requests.length === 1) controller.close();
        else init?.signal?.addEventListener("abort", () => {
          controller.error(new DOMException("Aborted", "AbortError"));
        }, { once: true });
      },
    }));
  };
  const stream = new MeshSseStream({
    client: new MeshHubClient("http://fixture", { accessToken: "fixture" }, fetchFn),
    sessionId: "receiver",
    onEvent: () => {
      attempts++;
      if (attempts === 1) throw new Error("fixture handler failure");
    },
  });
  try {
    stream.start();
    await waitForCondition(() => requests.length >= 2);
    assert.equal(requests[1], 0, "failed handler must be replayed, not skipped by the reconnect cursor");
    assert.equal(attempts, 2);
  } finally {
    await stream.stop();
  }
});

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
      const sentText = unblocked.result!.content![0]!.text;
      assert.doesNotMatch(sentText, /Bridged via MCP|\n/);
      assert.equal(JSON.parse(sentText).message.toName, "mcp-b");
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
        const ack = await mcpCall(
          "tools/call",
          { name: "mesh_ack_message", arguments: { message_id: m.id } },
          11,
          "mcp-sess-b",
        );
        assert.deepEqual(JSON.parse(ack.result!.content![0]!.text), { ok: true, messageId: m.id, status: "acked" });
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

      const taskInput = { description: "", dependsOn: [], labels: [], channel: "magic-app" };
      const active = hub.store.createTask({ ...taskInput, title: "Active", priority: 40 });
      const terminal = hub.store.createTask({ ...taskInput, title: "Completed", priority: 90 });
      hub.store.claimTask(terminal.id, { sessionId: "mcp-sess-a" });
      hub.store.completeTask(terminal.id, {
        sessionId: "mcp-sess-a", status: "completed", summary: "", notifyPeers: false,
      });
      for (const [filters, expected] of [
        [{}, [active.id]],
        [{ status: "completed" }, [terminal.id]],
        [{ include_terminal: true }, [terminal.id, active.id]],
        [{ include_terminal: true, limit: 1 }, [terminal.id]],
      ] as const) {
        const result = await mcpCall("tools/call", {
          name: "mesh_list_tasks", arguments: filters,
        }, 14, "mcp-sess-a");
        assert.notEqual(result.result?.isError, true);
        const { tasks } = JSON.parse(result.result!.content![0]!.text) as { tasks: { id: string }[] };
        assert.deepEqual(tasks.map((task) => task.id), expected);
      }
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

describe("multi-session shared credentials refresh", () => {
  it("keeps 3 concurrent extension processes connected across single-use refresh token rotations on the same machine", async () => {
    const dir = fs.mkdtempSync(path.join(os.tmpdir(), "ghcp-mesh-shared-creds-"));
    const meshHome = path.join(dir, "mesh-home");
    const hub = createHubServer(
      makeTestConfig(dir, {
        accessTokenTtlSeconds: 122,
        sseMaxDurationMs: 2600,
      }),
    );
    const { url } = await hub.start();
    const fixtures: Array<Awaited<ReturnType<typeof queueFixture>>> = [];
    try {
      const minted = hub.auth.mintTokensForUser({
        githubUserId: 1,
        login: "dev-user",
        deviceName: "torrent",
      });
      const env = { GHCP_MESH_HOME: meshHome };
      saveMeshClientConfig({ hubUrl: url, channel: "shared-host" }, env);
      saveMeshCredentials(
        {
          hubUrl: url,
          accessToken: minted.accessToken,
          expiresAt: minted.expiresAt,
          refreshToken: minted.refreshToken,
          githubUserId: minted.user.githubUserId,
          login: minted.user.login,
          deviceId: minted.deviceId,
          deviceName: minted.deviceName,
        },
        env,
      );

      // Launch 3 concurrent bundled extension processes sharing the exact same credentials.json
      const settled = await Promise.allSettled([
        queueFixture(url, meshHome, [], false, { sessionId: "host-a", peerName: "peer-a", useDiskCreds: true }),
        queueFixture(url, meshHome, [], false, { sessionId: "host-b", peerName: "peer-b", useDiskCreds: true }),
        queueFixture(url, meshHome, [], false, { sessionId: "host-c", peerName: "peer-c", useDiskCreds: true }),
      ]);
      for (const entry of settled) {
        if (entry.status === "fulfilled") fixtures.push(entry.value);
      }
      const rejected = settled.find((entry): entry is PromiseRejectedResult => entry.status === "rejected");
      if (rejected) throw rejected.reason;
      const [extA, extB, extC] = fixtures;

      // Wait until AT1 enters the 120s refresh window (>2s) and SSE rolls over (2.6s).
      await new Promise((r) => setTimeout(r, 3100));

      // Staggered refresh: extA rotates first, then extB and extC must adopt/sync without INVALID_REFRESH_TOKEN.
      const resA = await extA!.call("tool", "mesh_list_peers");
      const [resB, resC] = await Promise.all([
        extB!.call("tool", "mesh_list_peers"),
        extC!.call("tool", "mesh_list_peers"),
      ]);
      const results = [resA, resB, resC];

      for (const state of results) {
        assert.equal(
          state.toolResult?.resultType,
          "success",
          `expected peer call to succeed after shared refresh, got: ${state.toolResult?.textResultForLlm}`,
        );
        const parsed = JSON.parse(state.toolResult!.textResultForLlm) as { peers: Array<{ name: string }> };
        assert.deepEqual(
          parsed.peers.map((p) => p.name).sort(),
          ["peer-a", "peer-b", "peer-c"],
        );
        assert.ok(
          !state.logs.some((line) => /Refresh token is invalid|INVALID_REFRESH_TOKEN/i.test(line)),
          `expected no INVALID_REFRESH_TOKEN errors in logs, saw: ${state.logs.join(" | ")}`,
        );
      }
    } finally {
      await Promise.all(fixtures.map((f) => f.stop()));
      await hub.stop();
      fs.rmSync(dir, { recursive: true, force: true });
    }
  });
});

describe("events.jsonl footprint reduction", () => {
  it("omits hooks and disables subagent streaming in joinSession while preserving graceful offline exit", async () => {
    const dir = fs.mkdtempSync(path.join(os.tmpdir(), "ghcp-mesh-hooks-"));
    const hub = createHubServer(makeTestConfig(dir));
    const handleRequest = hub.server.listeners("request")[0]!;
    let presencePending = false;
    let cancelPresence: (() => void) | undefined;
    let releaseOffline: (() => void) | undefined;
    let offlineRequests = 0;
    hub.server.removeAllListeners("request");
    hub.server.on("request", (req, res) => {
      if (req.method === "PATCH" && req.url === "/api/v1/sessions/footprint-peer") {
        hub.store.updatePeer("footprint-peer", { status: "busy" });
        presencePending = true;
        cancelPresence = () => res.destroy();
      } else if (req.url === "/api/v1/sessions/footprint-peer/offline") {
        offlineRequests++;
        releaseOffline = () => handleRequest(req, res);
      } else {
        handleRequest(req, res);
      }
    });
    const { url } = await hub.start();
    const client = new MeshHubClient(url, { accessToken: "test-dev-secret-token" });
    let ext: Awaited<ReturnType<typeof queueFixture>> | undefined;
    try {
      ext = await queueFixture(url, path.join(dir, "config"), [], false, {
        sessionId: "footprint-peer",
        peerName: "footprint-worker",
      });
      const snap = await ext.call("snapshot");
      assert.equal(
        snap.joinSessionSummary?.hasHooks,
        false,
        "joinSession must not pass hooks (SDK translates any handler to hasHandlers: true)",
      );
      assert.equal(snap.joinSessionSummary?.hasHookHandlers, false);
      assert.equal(
        snap.joinSessionSummary?.events?.includeSubAgentStreamingEvents,
        false,
        "joinSession must pass events.includeSubAgentStreamingEvents = false",
      );

      await ext.call("event", "assistant.turn_start");
      await waitForCondition(() => presencePending);
      await ext.call("event", "session.shutdown");
      await waitForCondition(() => releaseOffline !== undefined);
      let exited = false;
      const stopped = ext.stop().then(() => { exited = true; });
      try {
        await new Promise((resolve) => setTimeout(resolve, 50));
        assert.equal(exited, false, "SIGTERM must wait for the in-flight offline request");
      } finally {
        releaseOffline!();
        await stopped;
      }
      assert.equal(offlineRequests, 1);
      assert.equal(hub.store.getPeer("footprint-peer")?.status, "offline");
      const peer = await client.listPeers({ includeOffline: true, channel: "queue-test" });
      assert.equal(peer.peers.find((p) => p.sessionId === "footprint-peer")?.status, "offline");
    } finally {
      cancelPresence?.();
      await ext?.stop();
      await hub.stop();
      fs.rmSync(dir, { recursive: true, force: true });
    }
  });

  it("emits compact JSON, filters terminal tasks by default with include_terminal/limit, and trims mutation payloads", async () => {
    const dir = fs.mkdtempSync(path.join(os.tmpdir(), "ghcp-mesh-compact-"));
    const hub = createHubServer(makeTestConfig(dir));
    const { url } = await hub.start();
    const client = new MeshHubClient(url, { accessToken: "test-dev-secret-token" });
    let ext: Awaited<ReturnType<typeof queueFixture>> | undefined;
    try {
      await client.registerPeer({
        sessionId: "peer-other",
        name: "other-peer",
        host: "vm-other",
        channel: "queue-test",
      });
      ext = await queueFixture(url, path.join(dir, "config"), [], false, {
        sessionId: "peer-compact",
        peerName: "compact-peer",
      });
      const invoke = async (name: string, args: Record<string, unknown> = {}) => {
        const { toolResult } = await ext!.call("tool", name, args);
        assert.equal(toolResult?.resultType, "success", toolResult?.textResultForLlm);
        return toolResult!.textResultForLlm;
      };

      // Seed active and terminal tasks
      const open1 = (await client.createTask({ title: "Open task 1", description: "Long desc ".repeat(40), channel: "queue-test", priority: 90, createdBySessionId: "peer-compact" })).task;
      const open2 = (await client.createTask({ title: "Open task 2", channel: "queue-test", priority: 80, createdBySessionId: "peer-compact" })).task;
      const doneTask = (await client.createTask({ title: "Done task", description: "Huge historical ".repeat(80), channel: "queue-test", priority: 95, createdBySessionId: "peer-compact" })).task;
      await client.claimTask(doneTask.id, { sessionId: "peer-compact" });
      await client.completeTask(doneTask.id, { sessionId: "peer-compact", status: "completed", summary: "Finished summary ".repeat(40) });
      const failedTask = (await client.createTask({ title: "Failed task", channel: "queue-test", priority: 60, createdBySessionId: "peer-compact" })).task;
      await client.claimTask(failedTask.id, { sessionId: "peer-compact" });
      await client.completeTask(failedTask.id, { sessionId: "peer-compact", status: "failed", summary: "Failed summary" });
      const cancelledTask = (await client.createTask({ title: "Cancelled task", channel: "queue-test", priority: 50, createdBySessionId: "peer-compact" })).task;
      await client.claimTask(cancelledTask.id, { sessionId: "peer-compact" });
      await client.completeTask(cancelledTask.id, { sessionId: "peer-compact", status: "cancelled", summary: "Cancelled summary" });

      // 1. Default mesh_list_tasks({}) omits terminal tasks and emits compact JSON (no pretty indentation)
      const defaultTasksRaw = await invoke("mesh_list_tasks");
      assert.ok(!defaultTasksRaw.includes("\n  "), `expected compact JSON, got: ${defaultTasksRaw.slice(0, 120)}`);
      const defaultTasks = JSON.parse(defaultTasksRaw) as { tasks: Array<{ id: string; status: string }> };
      assert.deepEqual(
        defaultTasks.tasks.map((t) => t.id),
        [open1.id, open2.id],
        "mesh_list_tasks({}) must omit completed/failed/cancelled tasks by default",
      );

      // 2. limit caps returned tasks
      const limitedTasks = JSON.parse(await invoke("mesh_list_tasks", { limit: 1 })) as { tasks: Array<{ id: string }> };
      assert.deepEqual(limitedTasks.tasks.map((t) => t.id), [open1.id]);

      // 3. Explicit status returns terminal tasks even when include_terminal is omitted
      const completedOnly = JSON.parse(await invoke("mesh_list_tasks", { status: "completed" })) as { tasks: Array<{ id: string }> };
      assert.deepEqual(completedOnly.tasks.map((t) => t.id), [doneTask.id]);

      // 4. include_terminal: true returns active + terminal tasks
      const allTasks = JSON.parse(await invoke("mesh_list_tasks", { include_terminal: true })) as { tasks: Array<{ id: string }> };
      assert.equal(allTasks.tasks.length, 5);

      // 5. Hub REST endpoint supports include_terminal=false and limit=1
      const restResp = await fetch(
        `${url}/api/v1/tasks?for_session_id=peer-compact&include_terminal=false&limit=1`,
        { headers: { Authorization: "Bearer test-dev-secret-token" } },
      );
      assert.equal(restResp.status, 200);
      const restJson = (await restResp.json()) as { tasks: Array<{ id: string }> };
      assert.deepEqual(restJson.tasks.map((t) => t.id), [open1.id]);
      assert.equal((await client.listTasks({ forSessionId: "peer-compact" })).tasks.length, 5);
      await assert.rejects(() => client.listTasks({ limit: 0 }), /limit must be an integer/);
      assert.equal((await ext.call("tool", "mesh_list_tasks", { limit: 201 })).toolResult?.resultType, "failure");

      // Older Hubs ignore these two new query parameters.
      hub.server.prependListener("request", (req) => {
        if (!req.url?.startsWith("/api/v1/tasks?")) return;
        const legacyUrl = new URL(req.url, url);
        legacyUrl.searchParams.delete("include_terminal");
        legacyUrl.searchParams.delete("limit");
        req.url = `${legacyUrl.pathname}${legacyUrl.search}`;
      });
      assert.deepEqual(JSON.parse(await invoke("mesh_list_tasks", { limit: 1 })).tasks.map(
        (task: { id: string }) => task.id,
      ), [open1.id]);

      // 6. Mutation tools return minimal confirmation payloads without echoing large body/description/summary
      const bigBody = "PAYLOAD_BODY_MARKER_" + "x".repeat(4000);
      const sendRaw = await invoke("mesh_send_message", {
        to: "other-peer",
        body: bigBody,
        reply_requested: false,
      });
      assert.ok(!sendRaw.includes("\n  "));
      assert.ok(!sendRaw.includes("PAYLOAD_BODY_MARKER_"), "mesh_send_message must not echo full body");
      assert.ok(sendRaw.length < 400, `expected minimal mesh_send_message response, got ${sendRaw.length} bytes`);
      assert.equal(JSON.parse(sendRaw).message.toName, "other-peer");
      assert.equal((await client.readInbox("peer-other")).messages[0]?.body, bigBody);

      const bcastRaw = await invoke("mesh_broadcast", { body: bigBody });
      assert.ok(!bcastRaw.includes("PAYLOAD_BODY_MARKER_"), "mesh_broadcast must not echo full body");
      assert.equal(JSON.parse(bcastRaw).sentCount, 1);

      // Send a large incoming message and verify mesh_ack_message does not echo its body
      const incoming = await client.sendMessage({
        fromSessionId: "peer-other",
        to: "compact-peer",
        body: bigBody,
      });
      const { messages } = JSON.parse(await invoke("mesh_read_inbox"));
      assert.equal(messages[0]?.body, bigBody);
      assert.equal(messages[0]?.threadId, incoming.message.threadId);
      assert.equal(messages[0]?.seq, incoming.message.seq);
      const ackRaw = await invoke("mesh_ack_message", {
        message_id: incoming.message.id,
        note: "handled",
      });
      assert.ok(!ackRaw.includes("\n  "));
      assert.ok(!ackRaw.includes("PAYLOAD_BODY_MARKER_"), "mesh_ack_message must not echo message body");
      const ackParsed = JSON.parse(ackRaw) as { ok?: boolean; messageId?: string; status?: string };
      assert.equal(ackParsed.ok, true);
      assert.equal(ackParsed.messageId, incoming.message.id);
      assert.equal(ackParsed.status, "acked");

      // Create/update/complete task mutations do not echo large descriptions/notes/summaries
      const bigDesc = "DESC_MARKER_" + "y".repeat(3000);
      const createRaw = await invoke("mesh_create_task", {
        title: "Compact mutation check",
        description: bigDesc,
      });
      assert.ok(!createRaw.includes("DESC_MARKER_"), "mesh_create_task must not echo description");
      const { task: created } = JSON.parse(createRaw) as { task: { id: string } };
      assert.ok(created.id);

      const claimRaw = await invoke("mesh_claim_task", { task_id: created.id });
      assert.equal(JSON.parse(claimRaw).task.description, bigDesc);
      assert.equal(JSON.parse(claimRaw).task.createdBySessionId, "peer-compact");
      const updateRaw = await invoke("mesh_update_task", {
        task_id: created.id,
        status: "in_progress",
        progress_note: "NOTE_MARKER_" + "z".repeat(2000),
      });
      assert.ok(!updateRaw.includes("NOTE_MARKER_"));

      const completeRaw = await invoke("mesh_complete_task", {
        task_id: created.id,
        summary: "SUMMARY_MARKER_" + "w".repeat(2000),
      });
      assert.ok(!completeRaw.includes("SUMMARY_MARKER_"));
    } finally {
      await ext?.stop();
      await hub.stop();
      fs.rmSync(dir, { recursive: true, force: true });
    }
  });
});
