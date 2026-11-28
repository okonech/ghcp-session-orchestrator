import * as assert from "node:assert/strict";
import * as fs from "node:fs";
import * as os from "node:os";
import * as path from "node:path";
import { DatabaseSync } from "node:sqlite";
import { describe, it } from "node:test";
import { HubError } from "./errors.js";
import { HubStore } from "./store.js";

function tmpDir(): string {
  return fs.mkdtempSync(path.join(os.tmpdir(), "ghcp-mesh-store-test-"));
}

function storeOpts(dir: string, overrides: Partial<ConstructorParameters<typeof HubStore>[0]> = {}) {
  return {
    dbPath: path.join(dir, "hub.db"),
    maxHopCount: 8,
    pairRateLimitPerMinute: 12,
    offlineGraceMs: 75_000,
    ...overrides,
  };
}

describe("HubStore", () => {
  it("registers peers with unique names, enforces rename conflicts, and fires idle subscriptions", () => {
    const dir = tmpDir();
    const store = new HubStore(storeOpts(dir));
    try {
      const a = store.registerPeer({ sessionId: "sess-a", name: "worker", host: "vm-1", repo: "org/app" });
      const b = store.registerPeer({ sessionId: "sess-b", name: "worker", host: "vm-2", repo: "org/app" });
      assert.equal(a.name, "worker");
      assert.notEqual(b.name, "worker");

      assert.throws(
        () => store.updatePeer("sess-b", { name: "worker" }),
        (err: unknown) => err instanceof HubError && err.code === "NAME_CONFLICT",
      );

      store.updatePeer("sess-a", { status: "busy" });
      const sub = store.subscribePeerIdle({
        watcherSessionId: "sess-b",
        target: "worker",
        oneShot: true,
        notifyOnOffline: true,
      });
      assert.equal(sub.subscription.targetSessionId, "sess-a");

      const transitioned = store.updatePeer("sess-a", { status: "idle", lastSummary: "Tests green" });
      assert.equal(transitioned.events.length, 1);
      const ev = transitioned.events[0]!;
      assert.equal(ev.type, "peer.idle");
      assert.equal(ev.targetSessionId, "sess-b");
      assert.equal(ev.previousStatus, "busy");
      assert.equal(ev.peer.lastSummary, "Tests green");

      // One-shot subscription should not fire a second time.
      store.updatePeer("sess-a", { status: "busy" });
      const second = store.updatePeer("sess-a", { status: "idle" });
      assert.equal(second.events.length, 0);
    } finally {
      store.close();
      fs.rmSync(dir, { recursive: true, force: true });
    }
  });

  it("enforces message idempotency, hop-count loop protection, and per-pair rate limits", () => {
    const dir = tmpDir();
    const store = new HubStore(
      storeOpts(dir, {
        maxHopCount: 3,
        pairRateLimitPerMinute: 2,
      }),
    );
    try {
      store.registerPeer({ sessionId: "s1", name: "alpha", host: "vm-1" });
      store.registerPeer({ sessionId: "s2", name: "beta", host: "vm-2" });

      const first = store.sendMessage({
        fromSessionId: "s1",
        to: "beta",
        body: "API schema committed",
        mode: "enqueue",
        replyRequested: true,
        idempotencyKey: "k-1",
      });
      assert.equal(first.deduplicated, false);

      const dup = store.sendMessage({
        fromSessionId: "s1",
        to: "beta",
        body: "API schema committed",
        mode: "enqueue",
        replyRequested: true,
        idempotencyKey: "k-1",
      });
      assert.equal(dup.deduplicated, true);
      assert.equal(dup.message.id, first.message.id);
      assert.equal(dup.event, null);

      // Hop-count guard rejects runaway agent ping-pong loops.
      assert.throws(
        () =>
          store.sendMessage({
            fromSessionId: "s1",
            to: "beta",
            body: "looping",
            mode: "enqueue",
            replyRequested: true,
            hopCount: 4,
          }),
        (err: unknown) => err instanceof HubError && err.code === "LOOP_LIMIT_REACHED",
      );

      // Second real message succeeds; third within 1 minute hits pair rate limit.
      store.sendMessage({
        fromSessionId: "s1",
        to: "beta",
        body: "msg 2",
        mode: "enqueue",
        replyRequested: false,
      });
      assert.throws(
        () =>
          store.sendMessage({
            fromSessionId: "s1",
            to: "beta",
            body: "msg 3",
            mode: "enqueue",
            replyRequested: false,
          }),
        (err: unknown) => err instanceof HubError && err.code === "RATE_LIMITED",
      );

      // Delivery & ack lifecycle.
      const delivered = store.markMessageDelivered(first.message.id, "s2", "rt-123");
      assert.equal(delivered.status, "delivered");
      assert.equal(delivered.runtimeMessageId, "rt-123");
      const acked = store.ackMessage(first.message.id, "s2", "Pulled changes");
      assert.equal(acked.status, "acked");
      assert.equal(acked.ackNote, "Pulled changes");
    } finally {
      store.close();
      fs.rmSync(dir, { recursive: true, force: true });
    }
  });

  it("handles atomic task claims, dependency unblocking, advisory locks, and lease reaping", () => {
    const dir = tmpDir();
    const store = new HubStore(storeOpts(dir));
    try {
      store.registerPeer({ sessionId: "s1", name: "api", host: "vm-1" });
      store.registerPeer({ sessionId: "s2", name: "web", host: "vm-2" });

      const t1 = store.createTask({
        title: "Add API endpoint",
        description: "",
        priority: 80,
        dependsOn: [],
        labels: [],
        createdBySessionId: "s1",
      });
      const t2 = store.createTask({
        title: "Wire UI to endpoint",
        description: "",
        priority: 70,
        dependsOn: [t1.id],
        labels: [],
        createdBySessionId: "s1",
      });

      // t2 cannot be claimed while t1 is incomplete.
      assert.throws(
        () => store.claimTask(t2.id, { sessionId: "s2" }),
        (err: unknown) => err instanceof HubError && err.code === "DEPENDENCIES_UNMET",
      );

      const readyBefore = store.listTasks({ readyOnly: true });
      assert.deepEqual(
        readyBefore.map((t) => t.id),
        [t1.id],
      );

      // Atomic claim: s1 wins, s2 gets 409 conflict.
      const claimed = store.claimTask(t1.id, { sessionId: "s1", branch: "feat/api" });
      assert.equal(claimed.status, "claimed");
      assert.equal(claimed.ownerSessionId, "s1");

      assert.throws(
        () => store.claimTask(t1.id, { sessionId: "s2" }),
        (err: unknown) => err instanceof HubError && err.code === "TASK_ALREADY_CLAIMED",
      );

      // Advisory lock conflict & owner renewal.
      const lock = store.acquireLock({ sessionId: "s1", resource: "branch:main", reason: "merge" });
      assert.equal(lock.ownerSessionId, "s1");
      assert.throws(
        () => store.acquireLock({ sessionId: "s2", resource: "branch:main" }),
        (err: unknown) => err instanceof HubError && err.code === "LOCK_HELD",
      );
      store.releaseLock({ sessionId: "s1", resource: "branch:main", force: false });

      // Completing t1 unblocks t2 and notifies idle peer s2.
      const completed = store.completeTask(t1.id, {
        sessionId: "s1",
        status: "completed",
        summary: "Merged endpoint",
        commitSha: "abc1234",
        notifyPeers: true,
      });
      assert.equal(completed.task.status, "completed");
      assert.equal(completed.unblockedTasks.length, 1);
      assert.equal(completed.unblockedTasks[0]!.id, t2.id);
      assert.ok(
        completed.events.some(
          (ev) => ev.type === "task.unblocked" && ev.targetSessionId === "s2" && ev.task.id === t2.id,
        ),
      );

      // Now s2 can claim t2.
      const claimedT2 = store.claimTask(t2.id, { sessionId: "s2", leaseSeconds: 30 });
      assert.equal(claimedT2.ownerSessionId, "s2");

      // Reaping with future timestamp reclaims expired task lease and marks stale peers offline.
      const reaped = store.reapExpired(Date.now() + 120_000);
      assert.deepEqual(reaped.releasedTasks, [t2.id]);
      assert.equal(reaped.offlinedPeers.length, 2);
      const t2After = store.getTask(t2.id);
      assert.equal(t2After?.status, "open");
      assert.equal(t2After?.ownerSessionId, null);
    } finally {
      store.close();
      fs.rmSync(dir, { recursive: true, force: true });
    }
  });

  it("snapshots SQLite via VACUUM INTO backupPath and restores state on cold container start", () => {
    const dir = tmpDir();
    const backupPath = path.join(dir, "mnt-azure-files", "ghcp-mesh.db");
    const ephemeralDb1 = path.join(dir, "tmp-container-1", "hub.db");
    const ephemeralDb2 = path.join(dir, "tmp-container-2", "hub.db");

    try {
      const store1 = new HubStore(
        storeOpts(dir, {
          dbPath: ephemeralDb1,
          backupPath,
          backupDebounceMs: 60_000,
        }),
      );
      store1.registerPeer({ sessionId: "p1", name: "vm-one", host: "host-1" });
      store1.createTask({
        title: "Survive ACA scale-to-zero",
        description: "",
        priority: 50,
        dependsOn: [],
        labels: [],
      });
      // close() forces an immediate atomic VACUUM INTO flush to backupPath.
      store1.close();
      assert.ok(fs.existsSync(backupPath));

      // Simulate brand-new Azure Container Apps replica booting with empty /tmp.
      const store2 = new HubStore(
        storeOpts(dir, {
          dbPath: ephemeralDb2,
          backupPath,
        }),
      );
      try {
        const peer = store2.getPeer("vm-one");
        assert.equal(peer?.sessionId, "p1");
        assert.deepEqual(peer?.channels, ["default"]);
        const tasks = store2.listTasks();
        assert.equal(tasks.length, 1);
        assert.equal(tasks[0]!.title, "Survive ACA scale-to-zero");
      } finally {
        store2.close();
      }
    } finally {
      fs.rmSync(dir, { recursive: true, force: true });
    }
  });

  it("enforces pub/sub topic isolation across peers, messages, broadcasts, tasks, locks, and opt-in bridging", () => {
    const dir = tmpDir();
    const store = new HubStore(storeOpts(dir));
    try {
      // Group 1: 3 sessions in magic-app (auto-derived or explicit topic)
      const m1 = store.registerPeer({ sessionId: "m1", name: "magic-api", host: "vm-1", channel: "magic-app" });
      const m2 = store.registerPeer({ sessionId: "m2", name: "magic-web", host: "vm-2", channel: "magic-app" });
      store.registerPeer({ sessionId: "m3", name: "magic-tests", host: "vm-3", channel: "magic-app" });

      // Group 2: 2 sessions in another project (auto-derived from repo slug)
      const o1 = store.registerPeer({ sessionId: "o1", name: "billing-api", host: "vm-4", repo: "okonech/billing" });
      store.registerPeer({ sessionId: "o2", name: "billing-ui", host: "vm-5", repo: "okonech/billing" });

      assert.equal(m1.primaryChannel, "magic-app");
      assert.equal(o1.primaryChannel, "okonech/billing");

      // Peer discovery is strictly scoped to shared topics.
      const magicVisible = store.listPeers({ forSessionId: m1.sessionId }).map((p) => p.name).sort();
      assert.deepEqual(magicVisible, ["magic-api", "magic-tests", "magic-web"]);

      const billingVisible = store.listPeers({ forSessionId: o1.sessionId }).map((p) => p.name).sort();
      assert.deepEqual(billingVisible, ["billing-api", "billing-ui"]);

      // Direct cross-topic messaging & idle watch are rejected.
      assert.throws(
        () =>
          store.sendMessage({
            fromSessionId: m1.sessionId,
            to: "billing-api",
            body: "Should not cross boundary",
            mode: "enqueue",
            replyRequested: true,
          }),
        (err: unknown) => err instanceof HubError && err.code === "CHANNEL_MISMATCH",
      );
      assert.throws(
        () =>
          store.subscribePeerIdle({
            watcherSessionId: m1.sessionId,
            target: "billing-api",
            oneShot: true,
            notifyOnOffline: true,
          }),
        (err: unknown) => err instanceof HubError && err.code === "CHANNEL_MISMATCH",
      );

      // Broadcast stays strictly inside magic-app (2 other peers, zero billing peers).
      const bcast = store.broadcastMessage({
        fromSessionId: m1.sessionId,
        body: "Magic API v2 ready",
        mode: "enqueue",
        replyRequested: false,
        includeOffline: false,
      });
      assert.deepEqual(
        bcast.map((r) => r.message.toName).sort(),
        ["magic-tests", "magic-web"],
      );
      assert.ok(bcast.every((r) => r.message.channel === "magic-app"));

      // Tasks & task dependencies are isolated per topic; unblocking only notifies peers in that topic.
      const magicTask1 = store.createTask({
        title: "Magic backend schema",
        description: "",
        priority: 80,
        dependsOn: [],
        labels: [],
        createdBySessionId: m1.sessionId,
      });
      const magicTask2 = store.createTask({
        title: "Magic UI wiring",
        description: "",
        priority: 70,
        dependsOn: [magicTask1.id],
        labels: [],
        createdBySessionId: m1.sessionId,
      });
      assert.equal(store.listTasks({ forSessionId: o1.sessionId }).length, 0);
      assert.throws(
        () => store.claimTask(magicTask1.id, { sessionId: o1.sessionId }),
        (err: unknown) => err instanceof HubError && err.code === "CHANNEL_NOT_JOINED",
      );
      assert.throws(
        () =>
          store.createTask({
            title: "Invalid cross-topic dep",
            description: "",
            priority: 50,
            dependsOn: [magicTask1.id],
            labels: [],
            createdBySessionId: o1.sessionId,
          }),
        (err: unknown) => err instanceof HubError && err.code === "CROSS_CHANNEL_DEPENDENCY",
      );

      store.claimTask(magicTask1.id, { sessionId: m1.sessionId });
      const completed = store.completeTask(magicTask1.id, {
        sessionId: m1.sessionId,
        status: "completed",
        summary: "Done",
        notifyPeers: true,
      });
      const notifiedSessions = completed.events
        .filter((e) => e.type === "task.unblocked")
        .map((e) => e.targetSessionId)
        .sort();
      assert.deepEqual(notifiedSessions, ["m2", "m3"]);

      // Advisory locks are scoped per (channel, resource) so branch:main never collides across projects.
      const magicLock = store.acquireLock({ sessionId: m1.sessionId, resource: "branch:main" });
      const billingLock = store.acquireLock({ sessionId: o1.sessionId, resource: "branch:main" });
      assert.equal(magicLock.channel, "magic-app");
      assert.equal(billingLock.channel, "okonech/billing");
      assert.equal(store.listLocks({ forSessionId: m1.sessionId }).length, 1);
      assert.equal(store.listLocks({ forSessionId: o1.sessionId }).length, 1);

      // Opt-in pub/sub bridging: m1 and o1 join "shared-infra" and can now talk on that topic.
      store.joinChannel(m1.sessionId, "shared-infra");
      store.joinChannel(o1.sessionId, "shared-infra");
      const bridgeMsg = store.sendMessage({
        fromSessionId: m1.sessionId,
        to: "billing-api",
        body: "Shared auth package bumped to 2.0",
        mode: "enqueue",
        replyRequested: true,
      });
      assert.equal(bridgeMsg.message.channel, "shared-infra");

      // Un-bridged peers (m2, o2) still cannot see each other.
      assert.ok(
        !store.listPeers({ forSessionId: m2.sessionId }).some((p) => p.sessionId === "o2"),
      );

      // Cannot leave last channel; leaving shared-infra re-isolates m1 from o1.
      assert.throws(
        () => store.leaveChannel(m2.sessionId, "magic-app"),
        (err: unknown) => err instanceof HubError && err.code === "CANNOT_LEAVE_LAST_CHANNEL",
      );
      store.leaveChannel(m1.sessionId, "shared-infra");
      assert.throws(
        () =>
          store.sendMessage({
            fromSessionId: m1.sessionId,
            to: "billing-api",
            body: "Should fail again after leaving shared-infra",
            mode: "enqueue",
            replyRequested: false,
          }),
        (err: unknown) => err instanceof HubError && err.code === "CHANNEL_MISMATCH",
      );

      // Clean up magicTask2 reference lint
      assert.equal(magicTask2.channel, "magic-app");
    } finally {
      store.close();
      fs.rmSync(dir, { recursive: true, force: true });
    }
  });

  it("migrates a legacy pre-channel SQLite database without losing peers, tasks, or locks", () => {
    const dir = tmpDir();
    const dbPath = path.join(dir, "hub.db");
    const now = new Date().toISOString();
    const future = new Date(Date.now() + 60_000).toISOString();

    // Seed the exact pre-channel schema (no peer_channels, no channel columns, single-PK locks).
    const raw = new DatabaseSync(dbPath);
    raw.exec(`
      CREATE TABLE peers (
        session_id TEXT PRIMARY KEY,
        name TEXT NOT NULL UNIQUE COLLATE NOCASE,
        host TEXT NOT NULL,
        cwd TEXT,
        repo TEXT,
        branch TEXT,
        role TEXT,
        status TEXT NOT NULL DEFAULT 'idle',
        transport TEXT NOT NULL DEFAULT 'extension-sse',
        can_push_wakeup INTEGER NOT NULL DEFAULT 1,
        last_summary TEXT,
        last_heartbeat_at TEXT NOT NULL,
        registered_at TEXT NOT NULL,
        updated_at TEXT NOT NULL
      );
      CREATE TABLE messages (
        id TEXT PRIMARY KEY,
        seq INTEGER NOT NULL UNIQUE,
        from_session_id TEXT NOT NULL,
        from_name TEXT NOT NULL,
        from_host TEXT,
        from_branch TEXT,
        to_session_id TEXT NOT NULL,
        to_name TEXT NOT NULL,
        body TEXT NOT NULL,
        mode TEXT NOT NULL DEFAULT 'enqueue',
        reply_requested INTEGER NOT NULL DEFAULT 1,
        thread_id TEXT NOT NULL,
        hop_count INTEGER NOT NULL DEFAULT 0,
        idempotency_key TEXT,
        status TEXT NOT NULL DEFAULT 'queued',
        runtime_message_id TEXT,
        ack_note TEXT,
        created_at TEXT NOT NULL,
        delivered_at TEXT,
        acked_at TEXT,
        expires_at TEXT
      );
      CREATE TABLE idle_subscriptions (
        id TEXT PRIMARY KEY,
        watcher_session_id TEXT NOT NULL,
        target_session_id TEXT NOT NULL,
        one_shot INTEGER NOT NULL DEFAULT 1,
        notify_on_offline INTEGER NOT NULL DEFAULT 1,
        created_at TEXT NOT NULL,
        UNIQUE(watcher_session_id, target_session_id)
      );
      CREATE TABLE tasks (
        id TEXT PRIMARY KEY,
        title TEXT NOT NULL,
        description TEXT NOT NULL DEFAULT '',
        status TEXT NOT NULL DEFAULT 'open',
        priority INTEGER NOT NULL DEFAULT 50,
        owner_session_id TEXT,
        owner_name TEXT,
        lease_expires_at TEXT,
        depends_on_json TEXT NOT NULL DEFAULT '[]',
        labels_json TEXT NOT NULL DEFAULT '[]',
        branch TEXT,
        commit_sha TEXT,
        summary TEXT,
        created_by_session_id TEXT,
        created_at TEXT NOT NULL,
        updated_at TEXT NOT NULL
      );
      CREATE TABLE locks (
        resource TEXT PRIMARY KEY,
        owner_session_id TEXT NOT NULL,
        owner_name TEXT NOT NULL,
        reason TEXT,
        lease_expires_at TEXT NOT NULL,
        acquired_at TEXT NOT NULL,
        updated_at TEXT NOT NULL
      );
    `);
    raw
      .prepare(
        `INSERT INTO peers (session_id, name, host, status, registered_at, last_heartbeat_at, updated_at)
         VALUES ('legacy-1', 'old-worker', 'vm-old', 'idle', ?, ?, ?)`,
      )
      .run(now, now, now);
    raw
      .prepare(
        `INSERT INTO tasks (id, title, status, created_at, updated_at)
         VALUES ('task-legacy', 'Pre-migration task', 'open', ?, ?)`,
      )
      .run(now, now);
    raw
      .prepare(
        `INSERT INTO locks (resource, owner_session_id, owner_name, lease_expires_at, acquired_at, updated_at)
         VALUES ('branch:main', 'legacy-1', 'old-worker', ?, ?, ?)`,
      )
      .run(future, now, now);
    raw.close();

    const store = new HubStore(storeOpts(dir));
    try {
      const peer = store.getPeer("legacy-1");
      assert.ok(peer);
      assert.equal(peer.primaryChannel, "default");
      assert.deepEqual(peer.channels, ["default"]);

      const task = store.getTask("task-legacy");
      assert.equal(task?.channel, "default");

      const locks = store.listLocks({ channel: "default" });
      assert.equal(locks.length, 1);
      assert.equal(locks[0]!.resource, "branch:main");

      // Composite PK migration allows the same resource name on a separate topic without collision.
      const magicPeer = store.registerPeer({
        sessionId: "new-magic",
        name: "magic-worker",
        host: "vm-new",
        channel: "magic-app",
      });
      const magicLock = store.acquireLock({
        sessionId: magicPeer.sessionId,
        resource: "branch:main",
      });
      assert.equal(magicLock.channel, "magic-app");
    } finally {
      store.close();
      fs.rmSync(dir, { recursive: true, force: true });
    }
  });

  it("filters terminal tasks when includeTerminal=false and applies limit after readyOnly filtering", () => {
    const dir = fs.mkdtempSync(path.join(os.tmpdir(), "ghcp-mesh-task-filter-"));
    const store = new HubStore(storeOpts(dir));
    try {
      const peer = store.registerPeer({ sessionId: "s-filter", name: "worker", host: "vm", channel: "proj" });
      const createTask = (title: string, priority: number, dependsOn: string[] = []) =>
        store.createTask({
          title, priority, dependsOn, description: "", labels: [], channel: "proj",
          createdBySessionId: peer.sessionId,
        });
      const dep = createTask("Prereq", 50);
      const blockedHigh = createTask("High priority blocked", 99, [dep.id]);
      const readyMid = createTask("Ready mid", 60);
      const done = createTask("Done", 80);
      for (const [task, status] of [
        [done, "completed"], [createTask("Failed", 70), "failed"], [createTask("Cancelled", 65), "cancelled"],
      ] as const) {
        store.claimTask(task.id, { sessionId: peer.sessionId });
        store.completeTask(task.id, { sessionId: peer.sessionId, status, summary: "", notifyPeers: false });
      }

      // Default REST/store behavior preserves all tasks when includeTerminal is omitted
      assert.equal(store.listTasks({ channel: "proj" }).length, 6);

      // includeTerminal: false omits completed/failed/cancelled
      const active = store.listTasks({ channel: "proj", includeTerminal: false });
      assert.deepEqual(
        active.map((t) => t.id),
        [blockedHigh.id, readyMid.id, dep.id],
      );

      // Explicit status overrides includeTerminal: false
      const completedOnly = store.listTasks({ channel: "proj", status: "completed", includeTerminal: false });
      assert.deepEqual(completedOnly.map((t) => t.id), [done.id]);

      // limit is applied AFTER readyOnly filtering (so blockedHigh at priority 99 does not consume limit=1)
      const readyLimited = store.listTasks({ channel: "proj", readyOnly: true, limit: 1 });
      assert.deepEqual(readyLimited.map((t) => t.id), [readyMid.id]);
    } finally {
      store.close();
      fs.rmSync(dir, { recursive: true, force: true });
    }
  });
});
