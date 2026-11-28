import * as assert from "node:assert/strict";
import * as fs from "node:fs";
import * as os from "node:os";
import * as path from "node:path";
import { describe, it } from "node:test";
import { createHubServer, type HubConfig } from "@ghcp-mesh/hub";
import type { AuthTokenResponse } from "@ghcp-mesh/shared";
import { MeshClientError, MeshHubClient, type MeshTokenProvider } from "./client.js";
import {
  createFileTokenProvider,
  getMeshCredentialsLockPath,
  getMeshCredentialsPath,
  loadMeshCredentials,
  saveMeshCredentials,
  withCredentialsLock,
  withFileLock,
  writeSecureJsonFile,
} from "./config.js";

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

function makeAuthResponse(
  accessToken: string,
  refreshToken: string,
  expiresAt: string,
): AuthTokenResponse {
  return {
    tokenType: "Bearer",
    accessToken,
    expiresIn: 3600,
    expiresAt,
    refreshToken,
    deviceId: "dev-1",
    deviceName: "torrent",
    user: { githubUserId: 1, login: "okonech" },
  };
}

it("marks a shutting-down peer offline without rotating a still-valid access token", async () => {
  const expiresAt = new Date(Date.now() + 60_000).toISOString();
  const calls: string[] = [];
  const client = new MeshHubClient("http://hub.test", { accessToken: "at-1", refreshToken: "rt-1", expiresAt },
    async (url, opts) => {
      calls.push(new URL(String(url)).pathname);
      if (String(url).endsWith("/auth/token/refresh")) {
        return Response.json(makeAuthResponse("at-2", "rt-2", expiresAt));
      }
      assert.equal(new Headers(opts?.headers).get("Authorization"), "Bearer at-1");
      return Response.json({ peer: { status: "offline" } });
    });
  assert.equal(client.beginShutdown(), null);
  await client.markOfflineOnShutdown("test", AbortSignal.timeout(750));
  assert.deepEqual(calls, ["/api/v1/sessions/test/offline"]);
});

it("allows a refresh already sent to the Hub to persist during shutdown", async () => {
  const expiresAt = new Date(Date.now() + 60_000).toISOString();
  const refreshResponse = Promise.withResolvers<Response>();
  const refreshSent = Promise.withResolvers<void>();
  let stored = makeAuthResponse("at-1", "rt-1", expiresAt);
  const client = new MeshHubClient("http://hub.test", {
    ...stored,
    tokenProvider: {
      load: () => stored,
      save: (tokens) => { stored = tokens; },
      withRefreshLock: (operation) => operation(),
    },
  }, async () => {
    refreshSent.resolve();
    return refreshResponse.promise;
  });

  const refresh = client.ensureValidAccessToken();
  await refreshSent.promise;
  const pending = client.beginShutdown();
  refreshResponse.resolve(Response.json(makeAuthResponse("at-2", "rt-2", expiresAt)));
  assert.equal(await pending, "at-2");
  assert.equal(await refresh, "at-2");
  assert.equal(stored.refreshToken, "rt-2");
  await assert.rejects(() => client.ensureValidAccessToken(true), /shutting down/);
});

describe("cross-process file locking and secure writes", () => {
  it("serializes concurrent lock holders and cleans up lockfile on release", async () => {
    const dir = fs.mkdtempSync(path.join(os.tmpdir(), "ghcp-mesh-lock-serial-"));
    const lockPath = path.join(dir, "credentials.json.lock");
    try {
      let active = 0;
      let maxActive = 0;
      const order: number[] = [];
      await Promise.all(
        [1, 2, 3, 4, 5].map((id) =>
          withFileLock(
            lockPath,
            async () => {
              active++;
              maxActive = Math.max(maxActive, active);
              order.push(id);
              await new Promise((r) => setTimeout(r, 15));
              active--;
              return id;
            },
            { pollIntervalMs: 5, timeoutMs: 5000 },
          ),
        ),
      );
      assert.equal(maxActive, 1);
      assert.equal(order.length, 5);
      assert.equal(fs.existsSync(lockPath), false);
    } finally {
      fs.rmSync(dir, { recursive: true, force: true });
    }
  });

  it("reclaims locks owned by dead PIDs and respects owner tokens when stale locks are reclaimed", async () => {
    const dir = fs.mkdtempSync(path.join(os.tmpdir(), "ghcp-mesh-lock-stale-"));
    const lockPath = path.join(dir, "credentials.json.lock");
    try {
      // 1. Dead PID and invalid PID (<= 0) locks are reclaimed immediately
      fs.writeFileSync(
        lockPath,
        JSON.stringify({ pid: 999999999, token: "dead-owner", createdAt: Date.now() }),
        { mode: 0o600 },
      );
      const ranDead = await withFileLock(lockPath, () => "reclaimed-dead", {
        staleMs: 60_000,
        pollIntervalMs: 5,
      });
      assert.equal(ranDead, "reclaimed-dead");
      assert.equal(fs.existsSync(lockPath), false);

      fs.writeFileSync(
        lockPath,
        JSON.stringify({ pid: 0, token: "invalid-pid", createdAt: Date.now() }),
        { mode: 0o600 },
      );
      assert.equal(
        await withFileLock(lockPath, () => "reclaimed-zero-pid", { staleMs: 60_000, pollIntervalMs: 5 }),
        "reclaimed-zero-pid",
      );

      // Missing lockfile on release (e.g., externally unlinked while held) does not throw in finally
      await withFileLock(lockPath, () => {
        fs.unlinkSync(lockPath);
      });

      // 2. Heartbeat renewal keeps a live slow holder exclusive past staleMs (never reclaimed while active)
      let activeHolders = 0;
      let maxActiveHolders = 0;
      await Promise.all([
        withFileLock(
          lockPath,
          async (stillOwns) => {
            activeHolders++;
            maxActiveHolders = Math.max(maxActiveHolders, activeHolders);
            await new Promise((r) => setTimeout(r, 90));
            assert.equal(stillOwns(), true);
            activeHolders--;
          },
          { staleMs: 40, pollIntervalMs: 5, timeoutMs: 2_000 },
        ),
        (async () => {
          await new Promise((r) => setTimeout(r, 20));
          await withFileLock(
            lockPath,
            async () => {
              activeHolders++;
              maxActiveHolders = Math.max(maxActiveHolders, activeHolders);
              activeHolders--;
            },
            { staleMs: 40, pollIntervalMs: 5, timeoutMs: 2_000 },
          );
        })(),
      ]);
      assert.equal(maxActiveHolders, 1);
      assert.equal(fs.existsSync(lockPath), false);

      // 3. Stale unrenewed lock (mtime aged past staleMs) IS atomically replaced via .reclaim guard,
      // and concurrent reclaimers do not delete each other's lock
      fs.writeFileSync(
        lockPath,
        JSON.stringify({ pid: process.pid, token: "frozen-holder", createdAt: Date.now() - 60_000 }),
        { mode: 0o600 },
      );
      const staleTime = new Date(Date.now() - 60_000);
      fs.utimesSync(lockPath, staleTime, staleTime);
      let reclaimActive = 0;
      let reclaimMax = 0;
      await Promise.all(
        [1, 2, 3].map(() =>
          withFileLock(
            lockPath,
            async (stillOwns) => {
              reclaimActive++;
              reclaimMax = Math.max(reclaimMax, reclaimActive);
              assert.equal(stillOwns(), true);
              await new Promise((r) => setTimeout(r, 15));
              reclaimActive--;
            },
            { staleMs: 500, pollIntervalMs: 5, timeoutMs: 2_000 },
          ),
        ),
      );
      assert.equal(reclaimMax, 1);
      assert.equal(fs.existsSync(lockPath), false);
      assert.equal(fs.existsSync(`${lockPath}.reclaim`), false);
    } finally {
      fs.rmSync(dir, { recursive: true, force: true });
    }
  });

  it("applies the grace window to empty/unparseable lockfiles before reclaiming them", async () => {
    const dir = fs.mkdtempSync(path.join(os.tmpdir(), "ghcp-mesh-lock-empty-"));
    const lockPath = path.join(dir, "credentials.json.lock");
    try {
      // Fresh empty lockfile is NOT reclaimed before emptyGraceMs, causing short timeout to expire
      fs.writeFileSync(lockPath, "", { mode: 0o600 });
      await assert.rejects(
        () =>
          withFileLock(lockPath, () => "should-not-run", {
            timeoutMs: 35,
            emptyGraceMs: 500,
            staleMs: 5000,
            pollIntervalMs: 10,
          }),
        /Timed out after 35ms waiting for lock/,
      );

      // Once older than emptyGraceMs, an empty or corrupt JSON lockfile IS reclaimed cleanly
      fs.writeFileSync(lockPath, "{not-valid-json", { mode: 0o600 });
      const oldTime = new Date(Date.now() - 5_000);
      fs.utimesSync(lockPath, oldTime, oldTime);
      const result = await withFileLock(lockPath, () => "reclaimed-empty", {
        timeoutMs: 500,
        emptyGraceMs: 1_000,
        staleMs: 30_000,
        pollIntervalMs: 5,
      });
      assert.equal(result, "reclaimed-empty");
      assert.equal(fs.existsSync(lockPath), false);
    } finally {
      fs.rmSync(dir, { recursive: true, force: true });
    }
  });

  it("times out on active live lock and fails fast on non-EEXIST lock errors", async () => {
    const dir = fs.mkdtempSync(path.join(os.tmpdir(), "ghcp-mesh-lock-err-"));
    const lockPath = path.join(dir, "credentials.json.lock");
    try {
      fs.writeFileSync(
        lockPath,
        JSON.stringify({ pid: process.pid, token: "active-owner", createdAt: Date.now() }),
        { mode: 0o600 },
      );
      await assert.rejects(
        () =>
          withFileLock(lockPath, () => "never", {
            timeoutMs: 35,
            staleMs: 30_000,
            pollIntervalMs: 10,
          }),
        /Timed out after 35ms waiting for lock/,
      );

      // Fail fast on non-EEXIST (e.g., lock path cannot be created under a regular file)
      const regularFile = path.join(dir, "not-a-dir");
      fs.writeFileSync(regularFile, "x");
      await assert.rejects(
        () => withFileLock(path.join(regularFile, "credentials.json.lock"), () => "never"),
        (err: NodeJS.ErrnoException) => err.code === "ENOTDIR" || err.code === "EEXIST",
      );

      // writeSecureJsonFile cleans up its temporary file when renameSync fails (target is a directory)
      const targetDir = path.join(dir, "dir-as-target");
      fs.mkdirSync(targetDir);
      assert.throws(() => writeSecureJsonFile(targetDir, { ok: true }));
      const leftovers = fs.readdirSync(dir).filter((f) => f.includes(".tmp-"));
      assert.deepEqual(leftovers, []);
    } finally {
      fs.rmSync(dir, { recursive: true, force: true });
    }
  });

  it("createFileTokenProvider reads/saves normalized hubUrl credentials and ignores GHCP_MESH_TOKEN", async () => {
    const dir = fs.mkdtempSync(path.join(os.tmpdir(), "ghcp-mesh-provider-"));
    const env = { GHCP_MESH_HOME: dir, GHCP_MESH_TOKEN: "static-env-override" };
    try {
      const provider = createFileTokenProvider("https://hub.example.test///", env);
      assert.equal(provider.load(), null);

      const saved = makeAuthResponse(
        "disk-at-1",
        "disk-rt-1",
        new Date(Date.now() + 3600_000).toISOString(),
      );
      provider.save(saved);

      // Provider reads disk credentials (ignoring GHCP_MESH_TOKEN), while loadMeshCredentials returns GHCP_MESH_TOKEN with NO disk refreshToken
      const loaded = provider.load();
      assert.equal(loaded?.accessToken, "disk-at-1");
      assert.equal(loaded?.refreshToken, "disk-rt-1");
      const envLoaded = loadMeshCredentials(env);
      assert.equal(envLoaded?.accessToken, "static-env-override");
      assert.equal(envLoaded?.refreshToken, "");

      // Fencing: if lock ownership is lost before save(), provider refuses to overwrite disk
      await assert.rejects(
        () =>
          provider.withRefreshLock(async () => {
            fs.writeFileSync(
              getMeshCredentialsLockPath(env),
              JSON.stringify({ pid: process.pid, token: "new-owner", createdAt: Date.now() }),
            );
            provider.save(makeAuthResponse("clobber-at", "clobber-rt", new Date(Date.now() + 3600_000).toISOString()));
          }),
        /Lost credentials lock ownership/,
      );
      // Disk still retains original disk-rt-1, and new owner's lock was NOT unlinked by superseded holder
      assert.equal(provider.load()?.refreshToken, "disk-rt-1");
      assert.equal(fs.existsSync(getMeshCredentialsLockPath(env)), true);
      fs.unlinkSync(getMeshCredentialsLockPath(env));

      // Different Hub URL returns null so credentials never leak across Hubs
      const otherHub = createFileTokenProvider("https://other-hub.example.test", env);
      assert.equal(otherHub.load(), null);

      // Lock path helper resolves alongside credentials.json
      assert.equal(
        getMeshCredentialsLockPath(env),
        `${getMeshCredentialsPath(env)}.lock`,
      );
      const lockedVal = await withCredentialsLock(() => "locked-ok", env);
      assert.equal(lockedVal, "locked-ok");
    } finally {
      fs.rmSync(dir, { recursive: true, force: true });
    }
  });
});

describe("MeshHubClient shared credentials refresh coordination", () => {
  it("coordinates staggered, multi-rotation, and simultaneous 4-client thundering-herd refreshes against a real Hub", async () => {
    const dir = fs.mkdtempSync(path.join(os.tmpdir(), "ghcp-mesh-client-sync-"));
    const meshHome = path.join(dir, "mesh-home");
    const env = { GHCP_MESH_HOME: meshHome };
    const hub = createHubServer(makeTestConfig(dir, { accessTokenTtlSeconds: 3600 }));
    const { url } = await hub.start();
    try {
      const minted = hub.auth.mintTokensForUser({
        githubUserId: 1,
        login: "okonech",
        deviceName: "torrent",
      });
      const expiringSoon = new Date(Date.now() + 10_000).toISOString();
      saveMeshCredentials(
        {
          hubUrl: url,
          accessToken: minted.accessToken,
          expiresAt: expiringSoon,
          refreshToken: minted.refreshToken,
          githubUserId: minted.user.githubUserId,
          login: minted.user.login,
          deviceId: minted.deviceId,
          deviceName: minted.deviceName,
        },
        env,
      );

      let refreshCalls = 0;
      const countingFetch: typeof fetch = (input, init) => {
        if (String(input).endsWith("/auth/token/refresh")) refreshCalls++;
        return globalThis.fetch(input, init);
      };

      const makeClient = () =>
        new MeshHubClient(
          url,
          {
            accessToken: minted.accessToken,
            expiresAt: expiringSoon,
            refreshToken: minted.refreshToken,
            tokenProvider: createFileTokenProvider(url, env),
          },
          countingFetch,
        );

      // 1. Simultaneous 4-client thundering herd: exactly 1 Hub refresh RPC, all 4 get the same fresh token
      const clients = [makeClient(), makeClient(), makeClient(), makeClient()];
      const tokens = await Promise.all(clients.map((c) => c.ensureValidAccessToken(false)));
      assert.equal(refreshCalls, 1, "expected exactly 1 Hub refresh RPC across 4 simultaneous clients");
      assert.equal(new Set(tokens).size, 1);
      const diskAfterFirstRotation = loadMeshCredentials(env)!;
      assert.notEqual(diskAfterFirstRotation.refreshToken, minted.refreshToken);
      assert.ok(Date.parse(diskAfterFirstRotation.expiresAt) > Date.parse(expiringSoon));

      // 2. Staggered client still holding old (AT1, RT1) adopts fresh AT2 from disk with 0 Hub refresh RPCs
      const staggeredClient = makeClient();
      const adoptedToken = await staggeredClient.ensureValidAccessToken(false);
      assert.equal(adoptedToken, tokens[0]);
      assert.equal(refreshCalls, 1);

      // 3. Multi-rotation catch-up: disk has RT3 with expired AT3, stale client still holds RT1 -> adopts RT3 and rotates to RT4
      await clients[0]!.ensureValidAccessToken(true); // RT2 -> RT3
      assert.equal(refreshCalls, 2);
      const diskAfterRt3 = loadMeshCredentials(env)!;
      assert.notEqual(diskAfterRt3.refreshToken, diskAfterFirstRotation.refreshToken);
      saveMeshCredentials(
        {
          ...diskAfterRt3,
          expiresAt: new Date(Date.now() - 5_000).toISOString(),
        },
        env,
      );
      const staleClientFromRt1 = makeClient();
      await staleClientFromRt1.ensureValidAccessToken(false);
      assert.equal(refreshCalls, 3);
      const diskAfterRt4 = loadMeshCredentials(env)!;
      assert.notEqual(diskAfterRt4.refreshToken, diskAfterRt3.refreshToken);

      // Verify the newly rotated token works against the live Hub API
      const status = await staleClientFromRt1.getStatus();
      assert.ok(Array.isArray(status.peers));
    } finally {
      await hub.stop();
      fs.rmSync(dir, { recursive: true, force: true });
    }
  });

  it("recovers from out-of-band INVALID_REFRESH_TOKEN (both fresh disk token and newer expired disk refreshToken) and surfaces genuine revocation", async () => {
    const futureIso = new Date(Date.now() + 3600_000).toISOString();
    const expiredIso = new Date(Date.now() - 5_000).toISOString();

    // Case A: Out-of-band writer writes fresh (AT2, RT2) while client's refresh(RT1) fails with 401 INVALID_REFRESH_TOKEN
    let disk: { accessToken: string; expiresAt?: string; refreshToken?: string } | null = {
      accessToken: "at-1",
      expiresAt: expiredIso,
      refreshToken: "rt-1",
    };
    const savedHistory: AuthTokenResponse[] = [];
    const provider: MeshTokenProvider = {
      load: () => (disk ? { ...disk } : null),
      save: (tokens) => {
        savedHistory.push(tokens);
        disk = {
          accessToken: tokens.accessToken,
          expiresAt: tokens.expiresAt,
          refreshToken: tokens.refreshToken,
        };
      },
      withRefreshLock: async (fn) => fn(),
    };

    const clientA = new MeshHubClient(
      "https://hub.example.test",
      {
        accessToken: "at-1",
        expiresAt: expiredIso,
        refreshToken: "rt-1",
        tokenProvider: provider,
      },
      async (input, init) => {
        assert.equal(String(input), "https://hub.example.test/auth/token/refresh");
        const body = JSON.parse(String(init?.body)) as { refreshToken: string };
        assert.equal(body.refreshToken, "rt-1");
        // Simulate uncoordinated process updating disk right before 401 arrives
        disk = { accessToken: "at-2-oob", expiresAt: futureIso, refreshToken: "rt-2-oob" };
        return new Response(
          JSON.stringify({
            error: {
              code: "INVALID_REFRESH_TOKEN",
              message: "Refresh token is invalid, expired, or already revoked.",
            },
          }),
          { status: 401, headers: { "Content-Type": "application/json" } },
        );
      },
    );
    assert.equal(await clientA.ensureValidAccessToken(false), "at-2-oob");

    // Case B: Out-of-band writer wrote expired AT2 + newer RT2 -> client retries refresh once with RT2 and persists AT3/RT3
    disk = { accessToken: "at-1", expiresAt: expiredIso, refreshToken: "rt-1" };
    let seenRefreshTokens: string[] = [];
    const clientB = new MeshHubClient(
      "https://hub.example.test",
      {
        accessToken: "at-1",
        expiresAt: expiredIso,
        refreshToken: "rt-1",
        tokenProvider: provider,
      },
      async (_input, init) => {
        const body = JSON.parse(String(init?.body)) as { refreshToken: string };
        seenRefreshTokens.push(body.refreshToken);
        if (body.refreshToken === "rt-1") {
          disk = { accessToken: "at-2-expired", expiresAt: expiredIso, refreshToken: "rt-2-newer" };
          return new Response(
            JSON.stringify({ error: { code: "INVALID_REFRESH_TOKEN", message: "revoked" } }),
            { status: 401, headers: { "Content-Type": "application/json" } },
          );
        }
        return new Response(
          JSON.stringify(makeAuthResponse("at-3-fresh", "rt-3-fresh", futureIso)),
          { status: 200, headers: { "Content-Type": "application/json" } },
        );
      },
    );
    assert.equal(await clientB.ensureValidAccessToken(false), "at-3-fresh");
    assert.deepEqual(seenRefreshTokens, ["rt-1", "rt-2-newer"]);
    assert.equal(savedHistory.at(-1)?.refreshToken, "rt-3-fresh");

    // Case C: Genuine Hub revocation (disk still has same rt-dead) -> rethrows MeshClientError(401, INVALID_REFRESH_TOKEN)
    disk = { accessToken: "at-dead", expiresAt: expiredIso, refreshToken: "rt-dead" };
    const clientC = new MeshHubClient(
      "https://hub.example.test",
      {
        accessToken: "at-dead",
        expiresAt: expiredIso,
        refreshToken: "rt-dead",
        tokenProvider: provider,
      },
      async () =>
        new Response(
          JSON.stringify({ error: { code: "INVALID_REFRESH_TOKEN", message: "revoked" } }),
          { status: 401, headers: { "Content-Type": "application/json" } },
        ),
    );
    await assert.rejects(
      () => clientC.ensureValidAccessToken(false),
      (err: unknown) =>
        err instanceof MeshClientError &&
        err.status === 401 &&
        err.code === "INVALID_REFRESH_TOKEN",
    );
  });

  it("handles 401 rejectedAccessToken guard, in-flight race, malformed expiresAt, SSE 401 retry, and static token mode", async () => {
    const futureIso = new Date(Date.now() + 3600_000).toISOString();

    // 1. Static token without refreshToken or tokenProvider returns unchanged
    const staticClient = new MeshHubClient("https://hub.example.test", {
      accessToken: "static-dev-token",
    });
    assert.equal(await staticClient.ensureValidAccessToken(true, "static-dev-token"), "static-dev-token");

    // 2. Malformed expiresAt on disk when refreshToken is present is NOT treated as infinitely fresh
    let disk: { accessToken: string; expiresAt?: string; refreshToken?: string } | null = {
      accessToken: "at-bad-date",
      expiresAt: "not-a-valid-date",
      refreshToken: "rt-bad-date",
    };
    const provider: MeshTokenProvider = {
      load: () => (disk ? { ...disk } : null),
      save: (tokens) => {
        disk = {
          accessToken: tokens.accessToken,
          expiresAt: tokens.expiresAt,
          refreshToken: tokens.refreshToken,
        };
      },
      withRefreshLock: async (fn) => fn(),
    };

    let refreshCount = 0;
    const client = new MeshHubClient(
      "https://hub.example.test",
      {
        accessToken: "at-1",
        expiresAt: futureIso,
        refreshToken: "rt-1",
        tokenProvider: provider,
        refreshWindowMs: 60_000,
      },
      async (input, init) => {
        const urlStr = String(input);
        if (urlStr.endsWith("/auth/token/refresh")) {
          refreshCount++;
          return new Response(
            JSON.stringify(makeAuthResponse(`at-refreshed-${refreshCount}`, `rt-${refreshCount}`, futureIso)),
            { status: 200, headers: { "Content-Type": "application/json" } },
          );
        }
        const auth = (init?.headers as Record<string, string>)?.Authorization;
        if (auth === "Bearer at-1") {
          return new Response(JSON.stringify({ error: { code: "UNAUTHORIZED" } }), { status: 401 });
        }
        if (urlStr.includes("/api/v1/events")) {
          return new Response("event: ready\ndata: {}\n\n", { status: 200 });
        }
        return new Response(JSON.stringify({ ok: true }), { status: 200 });
      },
    );

    // 401 on request() triggers forceRefresh with rejectedAccessToken="at-1"; disk has invalid expiresAt so Hub refresh runs
    const res = await client.request<{ ok: boolean }>("GET", "/api/v1/status");
    assert.equal(res.ok, true);
    assert.equal(refreshCount, 1);

    // 3. In-flight refresh returning rejectedAccessToken deduplicates multiple waiting callers (single follow-up rotation)
    let releaseFirstRefresh!: () => void;
    const gate = new Promise<void>((resolve) => {
      releaseFirstRefresh = resolve;
    });
    const sentRefreshTokens: string[] = [];
    const racingClient = new MeshHubClient(
      "https://hub.example.test",
      {
        accessToken: "at-old",
        expiresAt: new Date(Date.now() - 1000).toISOString(),
        refreshToken: "rt-old",
      },
      async (_input, init) => {
        const body = JSON.parse(String(init?.body)) as { refreshToken: string };
        sentRefreshTokens.push(body.refreshToken);
        if (sentRefreshTokens.length === 1) {
          await gate;
          return new Response(
            JSON.stringify(makeAuthResponse("at-rejected", "rt-2", futureIso)),
            { status: 200, headers: { "Content-Type": "application/json" } },
          );
        }
        return new Response(
          JSON.stringify(makeAuthResponse("at-brand-new", "rt-3", futureIso)),
          { status: 200, headers: { "Content-Type": "application/json" } },
        );
      },
    );
    const first = racingClient.ensureValidAccessToken(false);
    const second = racingClient.ensureValidAccessToken(true, "at-rejected");
    const third = racingClient.ensureValidAccessToken(true, "at-rejected");
    releaseFirstRefresh();
    assert.equal(await first, "at-rejected");
    assert.equal(await second, "at-brand-new");
    assert.equal(await third, "at-brand-new");
    assert.deepEqual(sentRefreshTokens, ["rt-old", "rt-2"]);

    // 4. openEventStream() retries on HTTP 401 via tokenProvider even when in-memory refreshToken started empty (e.g., out-of-band login)
    let sseDisk: { accessToken: string; expiresAt?: string; refreshToken?: string } | null = {
      accessToken: "at-from-new-login",
      expiresAt: futureIso,
      refreshToken: "rt-from-new-login",
    };
    const sseClient = new MeshHubClient(
      "https://hub.example.test",
      {
        accessToken: "at-stale-no-rt",
        tokenProvider: {
          load: () => (sseDisk ? { ...sseDisk } : null),
          save: () => {},
          withRefreshLock: async (fn) => fn(),
        },
      },
      async (_input, init) => {
        const auth = (init?.headers as Record<string, string>)?.Authorization;
        if (auth === "Bearer at-stale-no-rt") {
          return new Response("unauthorized", { status: 401 });
        }
        assert.equal(auth, "Bearer at-from-new-login");
        return new Response("ok", { status: 200 });
      },
    );
    const sseRes = await sseClient.openEventStream("sess-1", 0, new AbortController().signal);
    assert.equal(sseRes.status, 200);

    // 5. When stored credentials were removed (logout) or switched to another Hub, provider returns null -> throws CREDENTIALS_UNAVAILABLE and NEVER overwrites disk
    let hubASaved = false;
    let hubARefreshAttempted = false;
    const hubAClient = new MeshHubClient(
      "https://hub-a.example.test",
      {
        accessToken: "at-hub-a",
        expiresAt: new Date(Date.now() - 1000).toISOString(),
        refreshToken: "rt-hub-a",
        tokenProvider: {
          load: () => null,
          save: () => {
            hubASaved = true;
          },
          withRefreshLock: async (fn) => fn(),
        },
      },
      async () => {
        hubARefreshAttempted = true;
        return new Response(JSON.stringify(makeAuthResponse("at-new", "rt-new", futureIso)), { status: 200 });
      },
    );
    await assert.rejects(
      () => hubAClient.ensureValidAccessToken(false),
      (err: unknown) =>
        err instanceof MeshClientError &&
        err.status === 401 &&
        err.code === "CREDENTIALS_UNAVAILABLE",
    );
    assert.equal(hubARefreshAttempted, false);
    assert.equal(hubASaved, false);

    // 6. Disk credentials without refreshToken adopt snapshot and return without refreshing
    const noRtOnDiskClient = new MeshHubClient("https://hub.example.test", {
      accessToken: "old-at",
      expiresAt: new Date(Date.now() - 1000).toISOString(),
      refreshToken: "old-rt",
      tokenProvider: {
        load: () => ({ accessToken: "old-at", expiresAt: new Date(Date.now() - 1000).toISOString() }),
        save: () => {},
        withRefreshLock: async (fn) => fn(),
      },
    });
    assert.equal(await noRtOnDiskClient.ensureValidAccessToken(false), "old-at");
  });
});
