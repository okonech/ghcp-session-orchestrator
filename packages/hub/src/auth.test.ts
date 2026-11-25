import * as assert from "node:assert/strict";
import * as fs from "node:fs";
import * as os from "node:os";
import * as path from "node:path";
import { describe, it } from "node:test";
import { HubAuthService } from "./auth.js";
import { loadHubConfig, type HubConfig } from "./config.js";
import { HubError } from "./errors.js";
import { HubStore } from "./store.js";

function makeConfig(dir: string, overrides: Partial<HubConfig> = {}): HubConfig {
  return {
    host: "127.0.0.1",
    port: 0,
    publicUrl: "https://mesh.example.test",
    dbPath: path.join(dir, "hub.db"),
    backupPath: null,
    backupDebounceMs: 2500,
    sqliteJournalMode: "WAL",
    authMode: "github-device",
    devToken: null,
    signingSecret: "test-signing-secret-32-bytes-minimum-value",
    accessTokenTtlSeconds: 3600,
    refreshTokenTtlDays: 30,
    githubOAuthClientId: "Ov23liTestClientId",
    githubApiBaseUrl: "https://api.github.com",
    githubOAuthBaseUrl: "https://github.com",
    allowedGithubUserIds: new Set([424242]),
    allowedGithubLogins: new Set(),
    allowGhTokenExchange: false,
    maxHopCount: 8,
    pairRateLimitPerMinute: 12,
    offlineGraceMs: 75_000,
    reaperIntervalMs: 30_000,
    ssePingIntervalMs: 15_000,
    sseMaxDurationMs: 210_000,
    ...overrides,
  };
}

function makeStore(cfg: HubConfig): HubStore {
  return new HubStore({
    dbPath: cfg.dbPath,
    maxHopCount: cfg.maxHopCount,
    pairRateLimitPerMinute: cfg.pairRateLimitPerMinute,
    offlineGraceMs: cfg.offlineGraceMs,
  });
}

describe("HubAuthService", () => {
  it("completes GitHub OAuth Device Flow, enforces user allowlist, and rotates refresh tokens", async () => {
    const dir = fs.mkdtempSync(path.join(os.tmpdir(), "ghcp-mesh-auth-test-"));
    const cfg = makeConfig(dir);
    const store = makeStore(cfg);

    let pollCount = 0;
    const mockFetch: typeof fetch = async (input) => {
      const url = String(input);
      if (url.endsWith("/login/device/code")) {
        return new Response(
          JSON.stringify({
            device_code: "dev-code-1",
            user_code: "ABCD-1234",
            verification_uri: "https://github.com/login/device",
            expires_in: 900,
            interval: 5,
          }),
          { status: 200, headers: { "Content-Type": "application/json" } },
        );
      }
      if (url.endsWith("/login/oauth/access_token")) {
        pollCount++;
        if (pollCount === 1) {
          return new Response(JSON.stringify({ error: "authorization_pending" }), { status: 200 });
        }
        return new Response(JSON.stringify({ access_token: "gho_allowed_user_token" }), {
          status: 200,
        });
      }
      if (url.endsWith("/user")) {
        return new Response(JSON.stringify({ id: 424242, login: "okonech" }), { status: 200 });
      }
      throw new Error(`Unexpected fetch URL: ${url}`);
    };

    try {
      const auth = new HubAuthService(cfg, store, mockFetch);

      const started = await auth.startDeviceFlow();
      assert.equal(started.userCode, "ABCD-1234");
      assert.equal(started.deviceCode, "dev-code-1");

      const firstPoll = await auth.pollDeviceFlow("dev-code-1", "vm-1");
      assert.equal(firstPoll.status, "pending");

      const secondPoll = await auth.pollDeviceFlow("dev-code-1", "vm-1");
      assert.equal(secondPoll.status, "authorized");
      assert.ok(secondPoll.token);
      assert.equal(secondPoll.token.user.login, "okonech");

      const verified = auth.verifyAccessToken(secondPoll.token.accessToken);
      assert.equal(verified.githubUserId, 424242);
      assert.equal(verified.login, "okonech");

      // Tampered JWT fails verification.
      assert.throws(
        () => auth.verifyAccessToken(`${secondPoll.token!.accessToken}x`),
        (err: unknown) => err instanceof HubError && err.code === "INVALID_TOKEN",
      );

      // Refresh rotates token and invalidates the old refresh token.
      const refreshed = auth.refreshAccessToken(secondPoll.token.refreshToken);
      assert.notEqual(refreshed.refreshToken, secondPoll.token.refreshToken);
      assert.throws(
        () => auth.refreshAccessToken(secondPoll.token!.refreshToken),
        (err: unknown) => err instanceof HubError && err.code === "INVALID_REFRESH_TOKEN",
      );

      // Revoking the active refresh token blocks future refreshes.
      assert.equal(auth.revokeRefreshToken(refreshed.refreshToken), true);
      assert.throws(
        () => auth.refreshAccessToken(refreshed.refreshToken),
        (err: unknown) => err instanceof HubError && err.code === "INVALID_REFRESH_TOKEN",
      );
    } finally {
      store.close();
      fs.rmSync(dir, { recursive: true, force: true });
    }
  });

  it("fails closed for non-allowlisted GitHub accounts and disables gh token exchange by default", async () => {
    const dir = fs.mkdtempSync(path.join(os.tmpdir(), "ghcp-mesh-auth-deny-"));
    const cfg = makeConfig(dir, { allowGhTokenExchange: false });
    const store = makeStore(cfg);

    const mockFetch: typeof fetch = async (input) => {
      const url = String(input);
      if (url.endsWith("/user")) {
        return new Response(JSON.stringify({ id: 999999, login: "intruder" }), { status: 200 });
      }
      throw new Error(`Unexpected URL: ${url}`);
    };

    try {
      const auth = new HubAuthService(cfg, store, mockFetch);

      await assert.rejects(
        () => auth.exchangeGithubToken("gho_any", "vm-x"),
        (err: unknown) => err instanceof HubError && err.code === "EXCHANGE_DISABLED",
      );

      const authEnabled = new HubAuthService(
        makeConfig(dir, { allowGhTokenExchange: true }),
        store,
        mockFetch,
      );
      await assert.rejects(
        () => authEnabled.exchangeGithubToken("gho_intruder", "vm-x"),
        (err: unknown) => err instanceof HubError && err.code === "GITHUB_USER_NOT_ALLOWED",
      );
    } finally {
      store.close();
      fs.rmSync(dir, { recursive: true, force: true });
    }
  });

  it("loads HUB_-prefixed and legacy GitHub OAuth environment variables consistently", () => {
    const cfg = loadHubConfig({
      HUB_HOST: "0.0.0.0",
      HUB_PORT: "8080",
      HUB_DB_PATH: ":memory:",
      HUB_AUTH_MODE: "github-device",
      HUB_GITHUB_OAUTH_CLIENT_ID: "Ov23liFromAzureBicep",
      HUB_ALLOWED_GITHUB_USER_IDS: "12345,67890",
      HUB_ALLOWED_GITHUB_LOGINS: "Okonech",
      HUB_ALLOW_GH_TOKEN_EXCHANGE: "true",
      HUB_PAIR_RATE_LIMIT_PER_MINUTE: "25",
    });
    assert.equal(cfg.host, "0.0.0.0");
    assert.equal(cfg.port, 8080);
    assert.equal(cfg.githubOAuthClientId, "Ov23liFromAzureBicep");
    assert.deepEqual([...cfg.allowedGithubUserIds], [12345, 67890]);
    assert.deepEqual([...cfg.allowedGithubLogins], ["okonech"]);
    assert.equal(cfg.allowGhTokenExchange, true);
    assert.equal(cfg.pairRateLimitPerMinute, 25);
  });
});
