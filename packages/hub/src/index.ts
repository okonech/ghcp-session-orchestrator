#!/usr/bin/env node
import { fileURLToPath } from "node:url";
import { loadHubConfig } from "./config.js";
import { createHubServer } from "./server.js";

export { loadHubConfig, type HubConfig, type HubAuthMode } from "./config.js";
export { HubAuthService } from "./auth.js";
export { HubEventBus } from "./eventBus.js";
export { HubError } from "./errors.js";
export { HubStore, type HubStoreOptions } from "./store.js";
export { createHubServer, type HubServerHandle } from "./server.js";

const isMain = process.argv[1] && fileURLToPath(import.meta.url) === process.argv[1];

if (isMain) {
  const config = loadHubConfig(process.env);
  const hub = createHubServer(config);

  const shutdown = async (signal: string) => {
    console.log(`[ghcp-mesh-hub] received ${signal}, flushing snapshot and shutting down...`);
    try {
      await hub.stop();
    } finally {
      process.exit(0);
    }
  };

  process.on("SIGTERM", () => void shutdown("SIGTERM"));
  process.on("SIGINT", () => void shutdown("SIGINT"));

  hub
    .start()
    .then(({ url }) => {
      console.log(
        `[ghcp-mesh-hub] listening on ${url} (authMode=${config.authMode}, db=${config.dbPath}${
          config.backupPath ? `, backup=${config.backupPath}` : ""
        })`,
      );
      if (config.authMode === "github-device") {
        if (!config.githubOAuthClientId) {
          console.warn(
            "[ghcp-mesh-hub] WARNING: HUB_GITHUB_OAUTH_CLIENT_ID is not set; /auth/device/* will return 503.",
          );
        }
        if (config.allowedGithubUserIds.size === 0 && config.allowedGithubLogins.size === 0) {
          console.warn(
            "[ghcp-mesh-hub] WARNING: HUB_ALLOWED_GITHUB_USER_IDS is empty; hub will fail closed for all GitHub logins.",
          );
        }
      }
    })
    .catch((err) => {
      console.error("[ghcp-mesh-hub] startup failed:", err);
      process.exit(1);
    });
}
