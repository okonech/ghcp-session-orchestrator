import { createHmac, randomBytes, timingSafeEqual } from "node:crypto";
import type {
  AuthTokenResponse,
  AuthWhoAmI,
  DeviceFlowPollResponse,
  DeviceFlowStartResponse,
} from "@ghcp-mesh/shared";
import type { HubConfig } from "./config.js";
import { HubError } from "./errors.js";
import type { HubStore } from "./store.js";

const DEFAULT_SCOPES = ["mesh:sessions", "mesh:messages", "mesh:tasks", "mesh:locks", "mcp:tools"];

interface JwtPayload {
  iss: string;
  aud: string;
  sub: string;
  githubUserId: number;
  login: string;
  deviceId: string;
  deviceName: string;
  scopes: string[];
  iat: number;
  exp: number;
}

function b64urlEncode(input: Buffer | string): string {
  return Buffer.from(input).toString("base64url");
}

function b64urlDecode(input: string): string {
  return Buffer.from(input, "base64url").toString("utf8");
}

export class HubAuthService {
  private readonly config: HubConfig;
  private readonly store: HubStore;
  private readonly fetchFn: typeof fetch;

  constructor(config: HubConfig, store: HubStore, fetchFn: typeof fetch = fetch) {
    this.config = config;
    this.store = store;
    this.fetchFn = fetchFn;
  }

  private signJwt(payload: JwtPayload): string {
    const header = b64urlEncode(JSON.stringify({ alg: "HS256", typ: "JWT" }));
    const body = b64urlEncode(JSON.stringify(payload));
    const sig = createHmac("sha256", this.config.signingSecret)
      .update(`${header}.${body}`)
      .digest("base64url");
    return `${header}.${body}.${sig}`;
  }

  verifyAccessToken(token: string): AuthWhoAmI {
    if (this.config.authMode === "dev" && this.config.devToken) {
      const expected = Buffer.from(this.config.devToken, "utf8");
      const provided = Buffer.from(token, "utf8");
      if (expected.length === provided.length && timingSafeEqual(expected, provided)) {
        return {
          githubUserId: 1,
          login: "dev-user",
          deviceId: "dev-device",
          deviceName: "dev-local",
          scopes: DEFAULT_SCOPES,
          expiresAt: new Date(Date.now() + 86_400_000).toISOString(),
        };
      }
    }

    const parts = token.split(".");
    if (parts.length !== 3) {
      throw new HubError(401, "INVALID_TOKEN", "Malformed bearer token.");
    }
    const [headerB64, payloadB64, sigB64] = parts as [string, string, string];
    const expectedSig = createHmac("sha256", this.config.signingSecret)
      .update(`${headerB64}.${payloadB64}`)
      .digest();
    let providedSig: Buffer;
    try {
      providedSig = Buffer.from(sigB64, "base64url");
    } catch {
      throw new HubError(401, "INVALID_TOKEN", "Invalid token signature encoding.");
    }
    if (expectedSig.length !== providedSig.length || !timingSafeEqual(expectedSig, providedSig)) {
      throw new HubError(401, "INVALID_TOKEN", "Invalid token signature.");
    }

    let payload: JwtPayload;
    try {
      const header = JSON.parse(b64urlDecode(headerB64)) as { alg?: string; typ?: string };
      if (header.alg !== "HS256") {
        throw new Error("Unexpected alg");
      }
      payload = JSON.parse(b64urlDecode(payloadB64)) as JwtPayload;
    } catch {
      throw new HubError(401, "INVALID_TOKEN", "Invalid token payload.");
    }

    const nowSec = Math.floor(Date.now() / 1000);
    if (payload.iss !== "ghcp-mesh-hub") {
      throw new HubError(401, "INVALID_TOKEN", "Invalid token issuer.");
    }
    if (payload.aud !== this.config.publicUrl) {
      throw new HubError(401, "INVALID_AUDIENCE", "Token audience does not match this hub.");
    }
    if (typeof payload.exp !== "number" || payload.exp <= nowSec) {
      throw new HubError(401, "TOKEN_EXPIRED", "Access token has expired. Refresh your session.");
    }

    return {
      githubUserId: payload.githubUserId,
      login: payload.login,
      deviceId: payload.deviceId,
      deviceName: payload.deviceName,
      scopes: payload.scopes,
      expiresAt: new Date(payload.exp * 1000).toISOString(),
    };
  }

  private assertGithubUserAllowed(user: { id: number; login: string }): void {
    const hasIdAllowlist = this.config.allowedGithubUserIds.size > 0;
    const hasLoginAllowlist = this.config.allowedGithubLogins.size > 0;

    if (!hasIdAllowlist && !hasLoginAllowlist) {
      throw new HubError(
        503,
        "ALLOWLIST_NOT_CONFIGURED",
        "Hub has no ALLOWED_GITHUB_USER_IDS or ALLOWED_GITHUB_LOGINS configured; failing closed.",
      );
    }

    const idAllowed = this.config.allowedGithubUserIds.has(user.id);
    const loginAllowed = this.config.allowedGithubLogins.has(user.login.toLowerCase());
    if (!idAllowed && !loginAllowed) {
      throw new HubError(
        403,
        "GITHUB_USER_NOT_ALLOWED",
        `GitHub user "${user.login}" (id=${user.id}) is not authorized for this hub.`,
      );
    }
  }

  private async fetchGithubUser(githubAccessToken: string): Promise<{ id: number; login: string }> {
    const res = await this.fetchFn(`${this.config.githubApiBaseUrl}/user`, {
      method: "GET",
      headers: {
        Authorization: `Bearer ${githubAccessToken}`,
        Accept: "application/vnd.github+json",
        "User-Agent": "ghcp-mesh-hub/0.1.0",
        "X-GitHub-Api-Version": "2022-11-28",
      },
    });
    if (!res.ok) {
      throw new HubError(
        401,
        "GITHUB_AUTH_FAILED",
        `GitHub rejected the credential (HTTP ${res.status}).`,
      );
    }
    const data = (await res.json()) as { id?: unknown; login?: unknown };
    if (typeof data.id !== "number" || typeof data.login !== "string") {
      throw new HubError(502, "GITHUB_API_INVALID", "GitHub /user response missing id or login.");
    }
    return { id: data.id, login: data.login };
  }

  mintTokensForUser(input: {
    githubUserId: number;
    login: string;
    deviceId?: string;
    deviceName?: string;
    scopes?: string[];
  }): AuthTokenResponse {
    const deviceId = input.deviceId || this.store.generateDeviceId();
    const deviceName = input.deviceName || "unnamed-vm";
    const scopes = input.scopes ?? DEFAULT_SCOPES;
    const nowSec = Math.floor(Date.now() / 1000);
    const expSec = nowSec + this.config.accessTokenTtlSeconds;

    const accessToken = this.signJwt({
      iss: "ghcp-mesh-hub",
      aud: this.config.publicUrl,
      sub: `github:${input.githubUserId}`,
      githubUserId: input.githubUserId,
      login: input.login,
      deviceId,
      deviceName,
      scopes,
      iat: nowSec,
      exp: expSec,
    });

    const refreshToken = `ghm_rt_${randomBytes(32).toString("base64url")}`;
    const refreshExpiresAt = new Date(
      Date.now() + this.config.refreshTokenTtlDays * 86_400_000,
    ).toISOString();

    this.store.saveRefreshToken({
      rawToken: refreshToken,
      deviceId,
      deviceName,
      githubUserId: input.githubUserId,
      githubLogin: input.login,
      scopes,
      expiresAt: refreshExpiresAt,
    });

    return {
      accessToken,
      tokenType: "Bearer",
      expiresIn: this.config.accessTokenTtlSeconds,
      expiresAt: new Date(expSec * 1000).toISOString(),
      refreshToken,
      user: {
        githubUserId: input.githubUserId,
        login: input.login,
      },
      deviceId,
      deviceName,
    };
  }

  async startDeviceFlow(): Promise<DeviceFlowStartResponse> {
    if (!this.config.githubOAuthClientId) {
      throw new HubError(
        503,
        "GITHUB_OAUTH_NOT_CONFIGURED",
        "GITHUB_OAUTH_CLIENT_ID is not configured on this hub.",
      );
    }

    const body = new URLSearchParams({
      client_id: this.config.githubOAuthClientId,
      scope: "read:user",
    });

    const res = await this.fetchFn(`${this.config.githubOAuthBaseUrl}/login/device/code`, {
      method: "POST",
      headers: {
        Accept: "application/json",
        "Content-Type": "application/x-www-form-urlencoded",
        "User-Agent": "ghcp-mesh-hub/0.1.0",
      },
      body: body.toString(),
    });
    if (!res.ok) {
      throw new HubError(
        502,
        "GITHUB_DEVICE_FLOW_FAILED",
        `GitHub device code request failed (HTTP ${res.status}).`,
      );
    }

    const data = (await res.json()) as {
      device_code?: string;
      user_code?: string;
      verification_uri?: string;
      expires_in?: number;
      interval?: number;
      error?: string;
      error_description?: string;
    };
    if (data.error || !data.device_code || !data.user_code || !data.verification_uri) {
      throw new HubError(
        502,
        "GITHUB_DEVICE_FLOW_FAILED",
        data.error_description || data.error || "Invalid response from GitHub device flow.",
      );
    }

    return {
      deviceCode: data.device_code,
      userCode: data.user_code,
      verificationUri: data.verification_uri,
      expiresIn: data.expires_in ?? 900,
      interval: data.interval ?? 5,
    };
  }

  async pollDeviceFlow(
    deviceCode: string,
    deviceName?: string,
  ): Promise<DeviceFlowPollResponse> {
    if (!this.config.githubOAuthClientId) {
      throw new HubError(
        503,
        "GITHUB_OAUTH_NOT_CONFIGURED",
        "GITHUB_OAUTH_CLIENT_ID is not configured on this hub.",
      );
    }

    const body = new URLSearchParams({
      client_id: this.config.githubOAuthClientId,
      device_code: deviceCode,
      grant_type: "urn:ietf:params:oauth:grant-type:device_code",
    });

    const res = await this.fetchFn(`${this.config.githubOAuthBaseUrl}/login/oauth/access_token`, {
      method: "POST",
      headers: {
        Accept: "application/json",
        "Content-Type": "application/x-www-form-urlencoded",
        "User-Agent": "ghcp-mesh-hub/0.1.0",
      },
      body: body.toString(),
    });

    if (!res.ok) {
      throw new HubError(
        502,
        "GITHUB_DEVICE_POLL_FAILED",
        `GitHub device poll failed (HTTP ${res.status}).`,
      );
    }

    const data = (await res.json()) as {
      access_token?: string;
      error?: string;
      error_description?: string;
      interval?: number;
    };

    if (data.error === "authorization_pending") {
      return { status: "pending", interval: data.interval };
    }
    if (data.error === "slow_down") {
      return { status: "slow_down", interval: data.interval ?? 10 };
    }
    if (data.error === "expired_token") {
      return { status: "expired", error: data.error_description || "Device code expired." };
    }
    if (data.error === "access_denied") {
      return { status: "denied", error: data.error_description || "Authorization denied by user." };
    }
    if (data.error || !data.access_token) {
      throw new HubError(
        502,
        "GITHUB_DEVICE_POLL_FAILED",
        data.error_description || data.error || "Unexpected response from GitHub.",
      );
    }

    // Verify GitHub identity and immediately discard the upstream GitHub access token.
    const ghUser = await this.fetchGithubUser(data.access_token);
    this.assertGithubUserAllowed(ghUser);

    const token = this.mintTokensForUser({
      githubUserId: ghUser.id,
      login: ghUser.login,
      deviceName,
    });
    return { status: "authorized", token };
  }

  async exchangeGithubToken(
    githubToken: string,
    deviceName?: string,
  ): Promise<AuthTokenResponse> {
    if (!this.config.allowGhTokenExchange) {
      throw new HubError(
        403,
        "EXCHANGE_DISABLED",
        "One-time GitHub token exchange is disabled on this hub. Use GitHub Device Flow (/auth/device/start) or set ALLOW_GH_TOKEN_EXCHANGE=true.",
      );
    }
    const ghUser = await this.fetchGithubUser(githubToken);
    this.assertGithubUserAllowed(ghUser);
    // Upstream githubToken is never stored; mint hub-scoped JWT + refresh token.
    return this.mintTokensForUser({
      githubUserId: ghUser.id,
      login: ghUser.login,
      deviceName,
    });
  }

  refreshAccessToken(rawRefreshToken: string): AuthTokenResponse {
    const nextRefreshToken = `ghm_rt_${randomBytes(32).toString("base64url")}`;
    const nextRefreshExpiresAt = new Date(
      Date.now() + this.config.refreshTokenTtlDays * 86_400_000,
    ).toISOString();

    const record = this.store.consumeRefreshToken(
      rawRefreshToken,
      nextRefreshToken,
      nextRefreshExpiresAt,
    );
    if (!record) {
      throw new HubError(
        401,
        "INVALID_REFRESH_TOKEN",
        "Refresh token is invalid, expired, or already revoked.",
      );
    }

    // Re-check allowlist on refresh so removing a user takes effect immediately on next refresh.
    if (this.config.authMode !== "dev") {
      try {
        this.assertGithubUserAllowed({ id: record.githubUserId, login: record.githubLogin });
      } catch (err) {
        this.store.revokeRefreshToken(nextRefreshToken);
        throw err;
      }
    }

    const nowSec = Math.floor(Date.now() / 1000);
    const expSec = nowSec + this.config.accessTokenTtlSeconds;

    const accessToken = this.signJwt({
      iss: "ghcp-mesh-hub",
      aud: this.config.publicUrl,
      sub: `github:${record.githubUserId}`,
      githubUserId: record.githubUserId,
      login: record.githubLogin,
      deviceId: record.deviceId,
      deviceName: record.deviceName,
      scopes: record.scopes,
      iat: nowSec,
      exp: expSec,
    });

    return {
      accessToken,
      tokenType: "Bearer",
      expiresIn: this.config.accessTokenTtlSeconds,
      expiresAt: new Date(expSec * 1000).toISOString(),
      refreshToken: nextRefreshToken,
      user: {
        githubUserId: record.githubUserId,
        login: record.githubLogin,
      },
      deviceId: record.deviceId,
      deviceName: record.deviceName,
    };
  }

  revokeRefreshToken(rawRefreshToken: string): boolean {
    return this.store.revokeRefreshToken(rawRefreshToken);
  }
}
