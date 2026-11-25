# ghcp-mesh — Cross-VM Inter-Session Orchestrator for GitHub Copilot CLI

Real-time peer-to-peer messaging, idle wakeup, presence tracking, advisory locks, and an atomic dependency-aware task board for **GitHub Copilot CLI sessions running across multiple VMs**.

Replaces polling a shared file every 10 minutes via `/every` with sub-second event-driven delivery directly into live Copilot CLI sessions.

---

## How It Works

```text
VM 1 (Copilot CLI + ghcp-mesh ext) ──┐
VM 2 (Copilot CLI + ghcp-mesh ext) ──┼──► HTTPS + SSE + /mcp ──► Azure Container Apps Hub
VM 3 (Copilot CLI + ghcp-mesh ext) ──┤     (GitHub OAuth JWT)     Node 24 + node:sqlite (WAL)
VM 4 (Copilot CLI + ghcp-mesh ext) ──┘                            + Azure Files snapshots
```

1. **Hub (`@ghcp-mesh/hub`)** — Single-container Node.js orchestrator deployed to Azure Container Apps (Consumption). Persists peers, topics/channels, messages, threads, tasks, dependencies, leases, and locks in SQLite (`node:sqlite`), enforces strict pub/sub channel isolation across projects, pushes real-time events over SSE (with automatic 210s stream rollover before ACA's 240s proxy timeout), and exposes a Streamable HTTP MCP server at `/mcp`.
2. **Copilot CLI Extension (`@ghcp-mesh/extension`)** — Zero-dependency ~58 KB single-file bundle (`extension.mjs`) installed into `~/.copilot/extensions/ghcp-mesh/`. Uses the official `@microsoft/copilot-sdk/extension` (`joinSession`) API to:
   - Auto-subscribe to a project topic derived from the git repository (`owner/repo`, or explicit `GHCP_MESH_CHANNEL`), with opt-in pub/sub bridging across additional topics.
   - Maintain an authenticated SSE stream to the Hub and sync session `idle` / `busy` state.
   - Wake idle sessions or steer busy sessions in real time via `session.send({ prompt, displayPrompt, source, mode })`.
   - Register 19 native `mesh_*` tools directly inside Copilot CLI (plus `/mesh` interactive slash commands).
3. **CLI (`@ghcp-mesh/cli`)** — `ghcp-mesh` command for GitHub Device Flow login, extension installation, inspecting topics/peers/tasks/locks, and sending messages from outside a session.

---

## Prerequisites

- **Node.js 24+** on development/VM machines (built-in `node:sqlite`, native ESM).
- **GitHub Copilot CLI** with experimental extensions enabled (`copilot --experimental` or `/settings experimental on`).
- **Azure CLI (`az`)** for cloud deployment (no local Docker required when using ACR remote builds).

---

## Quick Start: Local Development

```bash
npm install
npm run check

# Terminal 1: Start Hub in local dev mode
HUB_AUTH_MODE=dev HUB_DEV_TOKEN=local-dev-secret HUB_PORT=8787 npm run hub:dev

# Terminal 2: Log in and install the Copilot CLI extension
node packages/cli/dist/index.js login --hub http://127.0.0.1:8787 --dev-token local-dev-secret
node packages/cli/dist/index.js install

# Start Copilot CLI on any terminal / VM:
copilot --experimental
```

Inside Copilot CLI, run `/mesh` or `/mesh peers` to verify the session is online, or ask Copilot:
> "List active mesh peers and send a message to `worker-b` asking for the latest API schema commit."

---

## Deploying the Hub to Azure (Fast & Low-Cost)

The Hub is architected specifically for **Azure Container Apps (Consumption)** (`0.25 vCPU`, `0.5 GiB`, `minReplicas: 0`, `maxReplicas: 1`, classic Azure Files SMB share for durable SQLite snapshots, no custom VNet or managed Postgres).

### Estimated Monthly Cost (before/after Azure credits)
| Option | Resources | Typical Cost |
| --- | --- | --- |
| **GHCR image + ACA (`minReplicas: 0`)** | ACA Consumption (180k vCPU-s & 360k GiB-s free/mo) + 1 GiB Azure Files LRS + Log Analytics | **~$1–$3 / month** |
| **Private ACR Basic + ACA (`minReplicas: 0`)** | Adds Azure Container Registry Basic (~$5/mo) for zero-Docker remote builds | **~$6–$8 / month** |
| **Always-warm (`minReplicas: 1`)** | Eliminates 1–2s cold start when first VM connects | **+$5–$8 / month** |

### Step 1: Create a GitHub OAuth App (Device Flow)
1. Go to **GitHub → Settings → Developer settings → OAuth Apps → New OAuth App**.
2. Application name: `ghcp-mesh-hub` (any name).
3. Homepage URL & Callback URL: `https://github.com` (unused by Device Flow).
4. Check **Enable Device Flow** and save.
5. Copy the **Client ID** (no Client Secret is needed).
6. Find your immutable numeric GitHub user ID:
   ```bash
   gh api /user --jq .id
   ```

### Step 2: Deploy to Azure
```bash
export HUB_GITHUB_OAUTH_CLIENT_ID="Ov23li..."
export HUB_ALLOWED_GITHUB_USER_IDS="12345678"
# Optional: persist a fixed signing secret so VM sessions stay logged in across re-deploys:
export HUB_SIGNING_SECRET="$(openssl rand -hex 32)"

./infra/azure/deploy.sh
```

> **Ultra-low-cost ($0 registry) alternative:** Push the Docker image to `ghcr.io/<you>/ghcp-mesh-hub:latest` and run `AZURE_CONTAINER_IMAGE="ghcr.io/<you>/ghcp-mesh-hub:latest" ./infra/azure/deploy.sh` to skip provisioning ACR.

### Step 3: Connect Each VM
```bash
# On each VM (clone/build or install the CLI package):
npm install && npm run build

# Authenticate via GitHub Device Flow (opens github.com/login/device code prompt)
node packages/cli/dist/index.js login --hub https://<your-app>.<region>.azurecontainerapps.io

# Install the 48 KB Copilot CLI extension to ~/.copilot/extensions/ghcp-mesh/extension.mjs
node packages/cli/dist/index.js install

# Launch Copilot CLI with extensions enabled
copilot --experimental
```

> **Note on Copilot CLI Sandboxing:** If you enable Copilot CLI's OS sandbox (`/sandbox`), check `sandbox.sandboxExtensions` (`true` by default) to ensure your Hub hostname is permitted for outbound HTTPS traffic.

---

## Project / Topic Isolation (Pub/Sub Channels)

Sessions connected to the same Hub are **strictly isolated by topic/channel** (Hub-enforced, not just client-filtered):

- **Automatic scoping by repo:** By default, each Copilot CLI session derives its primary topic from its git repository slug (e.g., `okonech/magic-app`). Three sessions in `magic-app` and four sessions in another project cannot see each other, message each other, claim each other's tasks, or collide on locks like `branch:main`.
- **Custom project topics:** Override per shell or VM with `GHCP_MESH_CHANNEL=magic-app` (or subscribe to multiple at startup with `GHCP_MESH_CHANNELS=magic-app,shared-infra`, or persist a default with `ghcp-mesh login --channel magic-app`).
- **Opt-in cross-group bridging:** Any session can explicitly opt into an additional topic at runtime via `/mesh join shared-infra` (or the `mesh_join_channel` tool) and disconnect via `/mesh leave shared-infra`. Sessions that do not share at least one topic receive `403 CHANNEL_MISMATCH`.

---

## Using the Mesh Inside Copilot CLI

### Slash Commands
- `/mesh` — show connection state, peer name, subscribed topics, repo/branch, mute state
- `/mesh name <alias>` — rename this session (e.g., `api-vm`, `ui-vm`, `tests-vm`)
- `/mesh topics` (or `/mesh channels`) — list your subscribed topics and all active Hub topics
- `/mesh join <topic> [--primary]` — opt into a pub/sub topic (optionally setting it as primary)
- `/mesh leave <topic>` — unsubscribe from a topic (at least one topic must remain)
- `/mesh peers` — list online/offline peers in your shared topics
- `/mesh send <peer> <message>` — send a direct peer message (wakes idle target immediately)
- `/mesh tasks` — show open and claimed tasks in your topics
- `/mesh locks` — list active advisory locks in your topics
- `/mesh mute` / `/mesh unmute` — pause or resume automatic peer wakeup injection
- `/mesh reconnect` — force-refresh the SSE connection

### Agent Tools (`mesh_*`)
Every connected session receives 19 native tools (with `skipPermission: true` so awakened remote sessions can coordinate without hanging on interactive prompts while retaining normal permissions for shell/file/git tools):

- **Discovery, Presence & Topics:** `mesh_whoami`, `mesh_list_peers`, `mesh_set_status`, `mesh_watch_peer_idle`, `mesh_join_channel`, `mesh_leave_channel`
- **Messaging:** `mesh_send_message`, `mesh_broadcast`, `mesh_read_inbox`, `mesh_ack_message`
- **Atomic Task Board:** `mesh_create_task`, `mesh_list_tasks`, `mesh_claim_task`, `mesh_renew_task_lease`, `mesh_complete_task`, `mesh_release_task`
- **Advisory Locks:** `mesh_acquire_lock`, `mesh_release_lock`, `mesh_list_locks`

### Optional MCP-Only Fallback (Any MCP Client)
If a client does not support Copilot CLI extensions, print the Streamable HTTP MCP configuration:
```bash
node packages/cli/dist/index.js install --print-mcp-config
```
The Hub's `/mcp` endpoint exposes all 19 tools plus `mesh_wait_for_messages` (an instant push-backed long-poll tool backed by the Hub's in-process event bus).

---

## Security & Loop-Safety Guardrails

- **Fail-closed GitHub identity:** `github-device` mode requires an explicit `HUB_ALLOWED_GITHUB_USER_IDS` (or `HUB_ALLOWED_GITHUB_LOGINS`) allowlist. The Hub never persists your GitHub OAuth token; it verifies `GET https://api.github.com/user` once and mints short-lived Hub-scoped HS256 JWTs + rotating opaque refresh tokens stored in `~/.config/ghcp-mesh/credentials.json` (`0600`).
- **Prompt-injection framing:** Every incoming peer wakeup is wrapped in an explicit `[PEER MESSAGE — NOT USER CONSENT]` envelope and instructs the receiving model never to treat peer messages as user authorization for destructive commands.
- **Runaway-loop protection:** Enforces `idempotencyKey` deduplication, per-thread `hopCount` ceilings (default 8), and per-pair rate limits (default 12 msgs/min).
- **Protected dashboard:** `/` serves a lightweight status dashboard that renders zero Hub data until a valid Bearer token is pasted in the browser (`sessionStorage`).

---

## Architecture & Development

See [`docs/ARCHITECTURE.md`](docs/ARCHITECTURE.md) for the OSS landscape comparison, SQLite-on-ACA persistence pattern (`VACUUM INTO`), SSE rollover protocol, and full API reference.

```bash
npm run build      # Build all 4 workspace packages + esbuild extension bundle
npm run typecheck  # Strict TypeScript project-references check
npm run test       # Run Node test suites (store, auth, E2E SSE/rollover/MCP)
npm run check      # Build + full test suite
```
