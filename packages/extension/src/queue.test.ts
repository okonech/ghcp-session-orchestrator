import { describe, it } from "node:test";
import * as assert from "node:assert/strict";
import type { HubPushEvent, MessageCreatedEvent, MessageRecord, PeerRecord } from "@ghcp-mesh/shared";
import type { JoinedSession, QueuePendingItem } from "@microsoft/copilot-sdk/extension";
import type { MeshHubClient } from "./client.js";
import { MeshQueueRecovery } from "./queue.js";
import { MeshSseStream } from "./client.js";

function makeMessage(overrides: Partial<MessageRecord> = {}): MessageRecord {
  return {
    id: "msg_1",
    seq: 1,
    channel: "okonech/test",
    fromSessionId: "sender-1",
    fromName: "coding-vm",
    fromHost: "vm-1",
    fromBranch: "main",
    toSessionId: "target-1",
    toName: "torrent",
    body: "hello",
    mode: "enqueue",
    replyRequested: true,
    threadId: "thread_1",
    hopCount: 0,
    idempotencyKey: null,
    status: "queued",
    runtimeMessageId: null,
    ackNote: null,
    createdAt: "2026-11-26T00:00:00.000Z",
    deliveredAt: null,
    ackedAt: null,
    expiresAt: null,
    ...overrides,
  };
}

function makeMessageEvent(seq: number, messageOverrides: Partial<MessageRecord> = {}): MessageCreatedEvent {
  return {
    type: "message.created",
    seq,
    targetSessionId: "target-1",
    createdAt: "2026-11-26T00:00:00.000Z",
    message: makeMessage({ seq, ...messageOverrides }),
  };
}

function makePeer(overrides: Partial<PeerRecord> = {}): PeerRecord {
  return {
    sessionId: "p2",
    name: "peer-2",
    host: "h",
    cwd: "/repo",
    repo: "okonech/test",
    branch: "main",
    role: null,
    primaryChannel: "okonech/test",
    channels: ["okonech/test"],
    status: "idle",
    transport: "extension-sse",
    canPushWakeup: true,
    lastSummary: null,
    lastHeartbeatAt: "2026-11-26T00:00:00.000Z",
    registeredAt: "2026-11-26T00:00:00.000Z",
    updatedAt: "2026-11-26T00:00:00.000Z",
    ...overrides,
  };
}

interface HarnessOptions {
  items?: QueuePendingItem[];
  steeringMessages?: string[];
  muted?: boolean;
  hasRpc?: boolean;
  hasQueue?: boolean;
  hasPendingItems?: boolean;
  hasRemoveAt?: boolean;
  removeImpl?: (id: string) => Promise<{ removed: boolean }>;
  readInboxImpl?: (
    sessionId: string,
    opts?: { afterSeq?: number; limit?: number },
  ) => Promise<{ messages: MessageRecord[] }>;
  listTasksImpl?: () => Promise<{ tasks: Array<{ id: string }> }>;
  markDeliveredImpl?: (messageId: string, sessionId: string, runtimeId?: string) => Promise<unknown>;
  sendImpl?: (opts: { prompt: string; displayPrompt?: string; source?: string; mode?: "enqueue" | "immediate" }) => Promise<string>;
}

function makeHarness(opts: HarnessOptions = {}) {
  const items: QueuePendingItem[] = [...(opts.items ?? [])];
  const steeringMessages = [...(opts.steeringMessages ?? [])];
  const logs: Array<{ message: string; level?: string }> = [];
  const sends: Array<{ prompt: string; displayPrompt?: string; source?: string; mode?: string }> = [];
  const markedDelivered: Array<{ messageId: string; sessionId: string; runtimeId?: string }> = [];
  let muted = opts.muted ?? false;
  let seq = 0;

  const queueObj: Record<string, unknown> = {};
  if (opts.hasPendingItems !== false) {
    queueObj.pendingItems = async () => ({
      items: items.map((item) => ({ ...item })),
      steeringMessages: [...steeringMessages],
    });
  }
  if (opts.hasRemoveAt !== false) {
    queueObj.removeAt = async ({ id }: { id: string }) => {
      if (opts.removeImpl) return opts.removeImpl(id);
      const before = items.length;
      for (let i = items.length - 1; i >= 0; i--) {
        if (items[i]!.id === id) items.splice(i, 1);
      }
      return { removed: items.length < before };
    };
  }

  const session = {
    sessionId: "target-1",
    log: async (message: string, logOpts?: { level?: string }) => {
      logs.push({ message, level: logOpts?.level });
    },
    send: async (sendOpts: { prompt: string; displayPrompt?: string; source?: string; mode?: "enqueue" | "immediate" }) => {
      sends.push(sendOpts);
      if (opts.sendImpl) return opts.sendImpl(sendOpts);
      const id = `rt_${++seq}`;
      if (sendOpts.mode === "immediate") {
        steeringMessages.push(sendOpts.displayPrompt ?? sendOpts.prompt);
      } else {
        items.push({
          id,
          kind: "message",
          displayText: sendOpts.displayPrompt ?? sendOpts.prompt,
          source: sendOpts.source,
          messageId: id,
        });
      }
      return id;
    },
    rpc: opts.hasRpc === false ? undefined : {
      queue: opts.hasQueue === false ? undefined : queueObj,
    },
  } as unknown as JoinedSession;

  const client = {
    readInbox: opts.readInboxImpl ?? (async () => ({ messages: [] })),
    listTasks: opts.listTasksImpl ?? (async () => ({ tasks: [] })),
    markDelivered: opts.markDeliveredImpl ?? (async (messageId: string, sessionId: string, runtimeId?: string) => {
      markedDelivered.push({ messageId, sessionId, runtimeId });
      return { message: makeMessage({ id: messageId }) };
    }),
  } as unknown as MeshHubClient;

  const recovery = new MeshQueueRecovery(session, () => client, () => muted);
  return {
    recovery,
    items,
    steeringMessages,
    logs,
    sends,
    markedDelivered,
    setMuted: (next: boolean) => { muted = next; },
  };
}

describe("MeshQueueRecovery unit coverage", () => {
  it("validates runtime queue API availability across all missing shapes", async () => {
    for (const shape of [
      { hasRpc: false },
      { hasQueue: false },
      { hasPendingItems: false },
      { hasRemoveAt: false },
    ]) {
      const { recovery } = makeHarness(shape);
      await assert.rejects(() => recovery.status(), /Runtime queue API unavailable/);
    }
  });

  it("classifies namespaced, legacy, mixed-batch, shell, and unmatched items accurately", async () => {
    const h = makeHarness({
      items: [
        { id: "m1", kind: "message", displayText: "[mesh] Catch up on inbox and current task/peer state", source: "agent-ghcp-mesh", messageId: "m1" },
        { id: "m2", kind: "message", displayText: "Not mesh prefix", source: "agent-ghcp-mesh", messageId: "m2" },
        { id: "m3", kind: "message", displayText: "[mesh] task t1 unblocked: deploy", source: "agent-mesh-hub", messageId: "m3" },
        { id: "m4", kind: "message", displayText: "Non-task hub row", source: "agent-mesh-hub", messageId: "m4" },
        { id: "cmd1", kind: "command", displayText: "/status" },
        { id: "human1", kind: "message", displayText: "Human prompt without source" },
        { id: "legacy-single", kind: "message", displayText: "Old single without messageId", source: "agent-coding-vm" },
        { id: "legacy-msg-id", kind: "message", displayText: "Old row with messageId", source: "agent-coding-vm", messageId: "rt_legacy_2" },
        // Multi-item batch without messageId (runtimeId resolves to "") + mixed human row
        { id: "batch-mixed", kind: "message", displayText: "[mesh] task t2 unblocked: sibling", source: "agent-mesh-hub" },
        { id: "batch-mixed", kind: "message", displayText: "Human sibling in same batch" },
        // Unmatched external agent row
        { id: "other-agent", kind: "message", displayText: "Other agent notice", source: "agent-other", messageId: "rt_other" },
      ],
      steeringMessages: ["Urgent steering"],
      readInboxImpl: async () => ({
        messages: [
          makeMessage({ id: "msg_q", seq: 1, status: "queued", runtimeMessageId: null }),
          makeMessage({ id: "msg_d", seq: 2, status: "delivered", runtimeMessageId: "legacy-single" }),
          makeMessage({ id: "msg_a", seq: 3, status: "acked", runtimeMessageId: "rt_legacy_2" }),
          makeMessage({ id: "msg_unmatched", seq: 4, status: "acked", runtimeMessageId: "rt_absent" }),
        ],
      }),
    });

    const status = await h.recovery.status();
    // Owned batches: m1, m3, legacy-single, legacy-msg-id (batch-mixed excluded due to human sibling).
    assert.equal(status.runtimeMeshItems, 4);
    assert.equal(status.runtimeTotalItems, 11);
    assert.equal(status.runtimeSteeringMessages, 1);
    // Unmatched agent-* rows: m2, m4, batch-mixed(mesh row), other-agent = 4
    assert.equal(status.unmatchedAgentItems, 4);
    assert.equal(status.hubQueued, 1);
    assert.equal(status.hubDelivered, 1);
    assert.equal(status.hubPending, 2);
    assert.equal(status.hubError, null);
    assert.equal(status.muted, false);

    // Cached legacyRuntimeIds allow offline flush() to remove legacy rows too, then prunes removed IDs.
    const flushed = await h.recovery.flush();
    assert.equal(flushed.removed, 4);
    assert.equal(flushed.hubRecordsPreserved, true);
    assert.equal(flushed.hubPending, null);
    assert.equal(flushed.hubError, null);
    assert.equal(h.items.length, 7);

    // Subsequent status sees 0 mesh items (legacyRuntimeIds pruned cleanly).
    const after = await h.recovery.status();
    assert.equal(after.runtimeMeshItems, 0);
  });

  it("paginates full 200-item inbox pages and guards against stalled pagination and Hub errors", async () => {
    const pages: number[] = [];
    const h = makeHarness({
      items: [{ id: "rt_p2", kind: "message", displayText: "Page 2 legacy", source: "agent-peer", messageId: "rt_p2" }],
      readInboxImpl: async (_sid, opts) => {
        pages.push(opts?.afterSeq ?? 0);
        if ((opts?.afterSeq ?? 0) === 0) {
          return {
            messages: Array.from({ length: 200 }, (_, i) =>
              makeMessage({ id: `m_${i + 1}`, seq: i + 1, status: "acked" }),
            ),
          };
        }
        return {
          messages: [makeMessage({ id: "m_201", seq: 201, status: "queued", runtimeMessageId: "rt_p2" })],
        };
      },
    });

    const status = await h.recovery.status();
    assert.deepEqual(pages, [0, 200]);
    assert.equal(status.runtimeMeshItems, 1);
    assert.equal(status.hubQueued, 1);

    // Stalled pagination (nextSeq <= afterSeq) triggers warning + hubError
    const stalled = makeHarness({
      readInboxImpl: async () => ({
        messages: Array.from({ length: 200 }, (_, i) =>
          makeMessage({ id: `s_${i}`, seq: 0, status: "acked" }),
        ),
      }),
    });
    const stalledStatus = await stalled.recovery.status();
    assert.match(stalledStatus.hubError ?? "", /pagination did not advance/);
    assert.equal(stalledStatus.hubQueued, null);
    assert.equal(stalledStatus.hubDelivered, null);
    assert.equal(stalledStatus.hubPending, null);
    assert.equal(stalled.logs.length, 1);
    assert.equal(stalled.logs[0]!.level, "warning");

    // Non-Error rejection from readInbox is stringified cleanly and blocks recover()
    const nonErr = makeHarness({
      readInboxImpl: async () => {
        throw "hub-offline-string";
      },
    });
    await assert.rejects(() => nonErr.recovery.recover(), /Cannot reconcile Hub backlog: hub-offline-string/);
    assert.match(nonErr.logs[0]!.message, /hub-offline-string/);
  });

  it("handles removeAt returning removed=false and Error / non-Error removal failures", async () => {
    const noopRemove = makeHarness({
      items: [{ id: "m1", kind: "message", displayText: "[mesh] stale", source: "agent-ghcp-mesh", messageId: "m1" }],
      removeImpl: async () => ({ removed: false }),
    });
    const res = await noopRemove.recovery.flush();
    assert.equal(res.removed, 0);

    const errRemove = makeHarness({
      items: [{ id: "m1", kind: "message", displayText: "[mesh] stale", source: "agent-ghcp-mesh", messageId: "m1" }],
      removeImpl: async () => {
        throw new Error("boom-err");
      },
    });
    await assert.rejects(() => errRemove.recovery.flush(), /Mesh queue removal failed after 0 removals\. boom-err/);

    const strRemove = makeHarness({
      items: [{ id: "m1", kind: "message", displayText: "[mesh] stale", source: "agent-ghcp-mesh", messageId: "m1" }],
      removeImpl: async () => {
        throw "boom-string";
      },
    });
    await assert.rejects(() => strRemove.recovery.flush(), /Mesh queue removal failed after 0 removals\. boom-string/);
  });

  it("reconciles cleanly across empty backlog, ready-task-only backlog, muted state, and notify race", async () => {
    // 1. Empty inbox + no ready tasks -> removes stale mesh items, does not enqueue catch-up
    const empty = makeHarness({
      items: [{ id: "m1", kind: "message", displayText: "[mesh] stale", source: "agent-ghcp-mesh", messageId: "m1" }],
    });
    await empty.recovery.recover();
    assert.equal(empty.items.length, 0);
    assert.equal(empty.sends.length, 0);

    // 2. Empty inbox + ready task -> enqueues one catch-up prompt
    const withTask = makeHarness({
      listTasksImpl: async () => ({ tasks: [{ id: "task_1" }] }),
    });
    await withTask.recovery.recover();
    assert.equal(withTask.sends.length, 1);

    // 3. Muted during recover -> removes stale items, does not send catch-up even with pending inbox
    const mutedRec = makeHarness({
      muted: true,
      items: [{ id: "m1", kind: "message", displayText: "[mesh] stale", source: "agent-ghcp-mesh", messageId: "m1" }],
      readInboxImpl: async () => ({ messages: [makeMessage({ status: "queued" })] }),
    });
    await mutedRec.recovery.recover();
    assert.equal(mutedRec.items.length, 0);
    assert.equal(mutedRec.sends.length, 0);

    // 4. Muted toggled true right before notify() inside recover() exercises notify()'s own guard
    let flip = false;
    const midMute = makeHarness({
      items: [{ id: "m1", kind: "message", displayText: "[mesh] stale", source: "agent-ghcp-mesh", messageId: "m1" }],
      readInboxImpl: async () => ({ messages: [makeMessage({ status: "queued" })] }),
      removeImpl: async () => {
        flip = true;
        return { removed: true };
      },
    });
    // Use custom harness where isMuted flips after remove()
    const customSession = {
      sessionId: "target-1",
      log: async () => {},
      send: async () => { throw new Error("should not send"); },
      rpc: {
        queue: {
          pendingItems: async () => ({ items: [], steeringMessages: [] }),
          removeAt: async () => ({ removed: true }),
        },
      },
    } as unknown as JoinedSession;
    const customClient = {
      readInbox: async () => ({ messages: [makeMessage({ status: "queued" })] }),
      listTasks: async () => ({ tasks: [] }),
      markDelivered: async () => ({}),
    } as unknown as MeshHubClient;
    let calls = 0;
    const notifyGuard = new MeshQueueRecovery(customSession, () => customClient, () => ++calls >= 2);
    await notifyGuard.recover();
    assert.equal(calls, 2);
    assert.equal(flip, false);
    assert.equal(midMute.sends.length, 0);
  });

  it("handles muted, reconnect, coalesced events, immediate retries, and >1000 immediate cache eviction", async () => {
    let failNextMark = true;
    const h = makeHarness({
      markDeliveredImpl: async (messageId, sessionId, runtimeId) => {
        if (failNextMark) {
          failNextMark = false;
          throw new Error("temporary hub 503");
        }
        h.markedDelivered.push({ messageId, sessionId, runtimeId });
        return {};
      },
    });

    // Reconnect event is ignored
    await h.recovery.handle({ type: "reconnect", seq: 10, reason: "rollover", afterSeq: 10 });
    assert.equal(h.sends.length, 0);

    // Muted ignores all events
    h.setMuted(true);
    await h.recovery.handle(makeMessageEvent(1));
    assert.equal(h.sends.length, 0);
    h.setMuted(false);

    // Non-immediate message + peer.idle coalesce into one catch-up prompt
    await h.recovery.handle(makeMessageEvent(2, { mode: "enqueue" }));
    await h.recovery.handle({
      type: "peer.idle",
      seq: 3,
      targetSessionId: "target-1",
      createdAt: "2026-11-26T00:00:00.000Z",
      previousStatus: "busy",
      peer: makePeer(),
    });
    assert.equal(h.sends.length, 1);

    // Immediate message: fails markDelivered on first try, retries without re-sending session.send
    const urgentEvent: HubPushEvent = makeMessageEvent(4, {
      id: "msg_urgent_1",
      mode: "immediate",
      body: "stop now",
    });
    await assert.rejects(() => h.recovery.handle(urgentEvent), /temporary hub 503/);
    assert.equal(h.sends.length, 2);
    assert.equal(h.markedDelivered.length, 0);

    await h.recovery.handle(urgentEvent);
    assert.equal(h.sends.length, 2); // did NOT duplicate send
    assert.equal(h.markedDelivered.length, 1);
    assert.equal(h.markedDelivered[0]!.runtimeId, "rt_2");

    // Push 1001 additional unique immediate messages to exercise >1000 cache eviction
    for (let i = 0; i < 1001; i++) {
      await h.recovery.handle(
        makeMessageEvent(10 + i, { id: `msg_evict_${i}`, mode: "immediate", body: `u${i}` }),
      );
    }
    assert.equal(h.markedDelivered.length, 1002);
  });
});

describe("MeshSseStream reconnect and cancellation coverage", () => {
  it("cancels unlocked response bodies, respects stop/abort mid-chunk, and skips duplicate seqs", async () => {
    let bodyCancelled = 0;
    let attempt = 0;
    const connectedCalls: Array<{ reconnected: boolean; planned: boolean }> = [];
    const seenSeqs: number[] = [];
    const errors: string[] = [];

    const mockClient = {
      openEventStream: async (_sessionId: string, _afterSeq: number, _signal: AbortSignal) => {
        attempt++;
        if (attempt === 1) {
          // Throw inside onConnected while body is unlocked -> exercises response.body.cancel() in finally
          const body = new ReadableStream<Uint8Array>({
            cancel() {
              bodyCancelled++;
            },
          });
          return { ok: true, status: 200, body } as unknown as Response;
        }
        if (attempt === 2) {
          // Non-Error rejection -> exercises String(err) branch in onError
          throw "network-blip";
        }
        // Attempt 3: deliver duplicate seq, valid seq (which stops stream mid-chunk), and trailing frame
        const encoder = new TextEncoder();
        const ev1 = JSON.stringify({ type: "message.created", seq: 1, message: makeMessage({ seq: 1 }) });
        const ev2 = JSON.stringify({ type: "message.created", seq: 2, message: makeMessage({ seq: 2 }) });
        const ev3 = JSON.stringify({ type: "message.created", seq: 3, message: makeMessage({ seq: 3 }) });
        const body = new ReadableStream<Uint8Array>({
          start(controller) {
            controller.enqueue(encoder.encode(`data: ${ev1}\n\ndata: ${ev1}\n\ndata: ${ev2}\n\ndata: ${ev3}\n\n`));
            controller.close();
          },
        });
        return { ok: true, status: 200, body } as unknown as Response;
      },
    } as unknown as MeshHubClient;

    const stream = new MeshSseStream({
      client: mockClient,
      sessionId: "s1",
      onConnected: async (info) => {
        connectedCalls.push(info);
        if (connectedCalls.length === 1) throw new Error("onConnected failed");
      },
      onEvent: async (ev) => {
        if (ev.type === "message.created") {
          seenSeqs.push(ev.seq);
          if (ev.seq === 2) {
            // Stop while frame 3 is still buffered in the same chunk
            void stream.stop();
          }
        }
      },
      onError: (err) => {
        errors.push(err.message);
      },
    });

    stream.start();
    const deadline = Date.now() + 5000;
    while (seenSeqs.length < 2 && Date.now() < deadline) {
      await new Promise((r) => setTimeout(r, 25));
    }
    await stream.stop();

    assert.equal(bodyCancelled, 1);
    assert.deepEqual(seenSeqs, [1, 2]);
    assert.equal(stream.currentSeq, 2);
    assert.ok(errors.includes("onConnected failed"));
    assert.ok(errors.includes("network-blip"));
    assert.deepEqual(connectedCalls[0], { reconnected: false, planned: false });
    assert.deepEqual(connectedCalls[1], { reconnected: false, planned: false });
  });

  it("handles 404 peer recovery, non-OK HTTP errors, reconnectNow, CRLF framing, and malformed SSE frames", async () => {
    let attempt = 0;
    let peerMissingCalls = 0;
    const errors: string[] = [];
    const seenSeqs: number[] = [];
    const connected: Array<{ reconnected: boolean; planned: boolean }> = [];

    const mockClient = {
      openEventStream: async (_sessionId: string, _afterSeq: number, signal: AbortSignal) => {
        attempt++;
        if (attempt === 1) {
          return { ok: false, status: 404, body: null } as unknown as Response;
        }
        if (attempt === 2) {
          return { ok: false, status: 503, body: null } as unknown as Response;
        }
        const encoder = new TextEncoder();
        if (attempt === 3) {
          // Stay open until reconnectNow() aborts this connection
          const body = new ReadableStream<Uint8Array>({
            start(controller) {
              const ev1 = JSON.stringify(makeMessageEvent(1));
              // CRLF frame + comment-only frame + malformed JSON frame
              controller.enqueue(encoder.encode(`: keepalive\r\n\r\ndata: {not-json}\r\n\r\ndata: ${ev1}\r\n\r\n`));
              signal.addEventListener("abort", () => {
                try { controller.error(Object.assign(new Error("aborted"), { name: "AbortError" })); } catch {}
              });
            },
          });
          return { ok: true, status: 200, body } as unknown as Response;
        }
        const ev2 = JSON.stringify(makeMessageEvent(2));
        const body = new ReadableStream<Uint8Array>({
          start(controller) {
            controller.enqueue(encoder.encode(`data: ${ev2}\n\n`));
            controller.close();
          },
        });
        return { ok: true, status: 200, body } as unknown as Response;
      },
    } as unknown as MeshHubClient;

    const stream = new MeshSseStream({
      client: mockClient,
      sessionId: "s2",
      onPeerMissing: async () => {
        peerMissingCalls++;
      },
      onConnected: (info) => {
        connected.push(info);
      },
      onEvent: (ev) => {
        if (ev.type === "message.created") {
          seenSeqs.push(ev.seq);
          if (ev.seq === 1) stream.reconnectNow();
          if (ev.seq === 2) void stream.stop();
        }
      },
      onError: (err) => {
        errors.push(err.message);
      },
    });

    stream.start();
    const deadline = Date.now() + 5000;
    while (seenSeqs.length < 2 && Date.now() < deadline) {
      await new Promise((r) => setTimeout(r, 25));
    }
    await stream.stop();

    assert.equal(peerMissingCalls, 1);
    assert.ok(errors.some((e) => /HTTP 503/.test(e)));
    assert.deepEqual(seenSeqs, [1, 2]);
    assert.deepEqual(connected, [
      { reconnected: false, planned: false },
      { reconnected: true, planned: false },
    ]);
  });
});
