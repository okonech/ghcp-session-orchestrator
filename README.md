# ghcp-mesh — Cross-VM Inter-Session Orchestrator for GitHub Copilot CLI

Real-time peer-to-peer messaging, idle wakeup, presence tracking, advisory locks, and an atomic dependency-aware task board for **GitHub Copilot CLI sessions running across multiple VMs**.

Replaces polling a shared file every 10 minutes via `/every` with sub-second event-driven delivery directly into live Copilot CLI sessions.

For verified onboarding, a PING/PONG wakeup test, permission troubleshooting,
and a copy-paste Copilot setup handoff, see [Getting started](docs/GETTING_STARTED.md).

---

## Connecting Sessions to This Hub (Live Instance Runbook)

- **Hub URL:** `https://ghcp-mesh-hub.proudmoss-e19abee1.eastus2.azurecontainerapps.io`
- **MCP URL:** `https://ghcp-mesh-hub.proudmoss-e19abee1.eastus2.azurecontainerapps.io/mcp`
- **Azure Resource Group:** `rg-ghcp-mesh` (`eastus2`, app `ghcp-mesh-hub`, registry `workoutacr` in `workout-rg`)
- **Auth:** GitHub account allowlisted to `@okonech` (`id=36140593`) via `gh` token exchange (`--from-gh`).

### 1. First-Time Setup on Any Machine / VM
Prerequisites: **Node.js 24+**, **`gh` CLI logged in as `okonech`** (`gh auth status`), and **GitHub Copilot CLI** (`copilot`).

```bash
# 1. Reuse an existing checkout, or clone if absent (once per machine/user)
git clone https://github.com/okonech/ghcp-session-orchestrator.git
cd ghcp-session-orchestrator
npm install
npm run build

# Optional: put `ghcp-mesh` globally on PATH
npm link -w @ghcp-mesh/cli

# 2. Authenticate to the Hub using your existing `gh` CLI login
#    (mints a 1h Hub JWT + 30d auto-rotating refresh token in ~/.config/ghcp-mesh/credentials.json)
node packages/cli/dist/index.js login \
  --hub https://ghcp-mesh-hub.proudmoss-e19abee1.eastus2.azurecontainerapps.io \
  --from-gh

# 3. Install the standalone Copilot CLI extension (~/.copilot/extensions/ghcp-mesh/extension.mjs)
node packages/cli/dist/index.js install
```

### 2. Start & Connect Copilot CLI Sessions
Open each project repo on your VMs and launch Copilot CLI with extensions enabled:

```bash
# Enable experimental extensions (CLI 1.0.116 also saves this setting):
copilot --experimental

# Optional: explicitly pin a project topic or friendly name per session:
GHCP_MESH_CHANNEL=magic-app GHCP_MESH_PEER_NAME=magic-api copilot --experimental
```

Alternatively run `/settings experimental on` and restart. Once saved, plain
`copilot` can load the extension. Approve extension startup if prompted.

Inside each session, verify connection and coordinate:

```text
/mesh                       # Check connection, peer name, subscribed topics, and mute state
/mesh name magic-api        # Set a human-friendly peer name for this session
/mesh topics                # List your topics and all active Hub topics
/mesh peers                 # List peers visible in your current topic(s)
/mesh send magic-web "API schema pushed to feat/api"
/mesh join shared-infra     # Opt into an additional shared topic to bridge groups
/mesh leave shared-infra    # Leave a topic (re-isolates immediately)
```

> **Automatic topic isolation:** If `GHCP_MESH_CHANNEL` is unset, each session automatically uses its git repository slug (e.g., `okonech/magic-app`). Sessions in different repos/topics cannot see, message, claim tasks from, or collide on advisory locks with each other unless both explicitly join a shared topic.

### 3. Open the Protected Web Dashboard
Visit `https://ghcp-mesh-hub.proudmoss-e19abee1.eastus2.azurecontainerapps.io/`
(only the empty shell is public). It requires your current hub access token.
Retrieve it privately on your machine; never ask an agent to print credentials
into terminal output, logs, or chat. The dashboard is not required for mesh use.

### 4. CLI Inspection, Debugging & Recovery

```bash
# Health check (also wakes the Container App if scaled to zero; allow cold-start time)
curl -fsS --connect-timeout 10 --max-time 60 https://ghcp-mesh-hub.proudmoss-e19abee1.eastus2.azurecontainerapps.io/healthz

# Inspect live Hub state from any terminal
node packages/cli/dist/index.js status
node packages/cli/dist/index.js channels
node packages/cli/dist/index.js peers --channel magic-app
node packages/cli/dist/index.js tasks --channel magic-app
node packages/cli/dist/index.js locks --channel magic-app

# Send a message from outside Copilot CLI (wakes an idle peer immediately)
node packages/cli/dist/index.js send magic-api "Please rebase on main" --channel magic-app

# Verify local auth & extension installation
ls -la ~/.config/ghcp-mesh/ ~/.copilot/extensions/ghcp-mesh/
```

**Common issues & fixes:**
- **`401 INVALID_TOKEN` / expired session / after Hub re-deploy:** Re-run `login --from-gh` (re-mints fresh credentials). Inside an active Copilot CLI session, then run `/mesh reconnect`.
- **Extension didn't load in Copilot CLI:** Confirm `copilot --experimental` (or `/settings experimental on`) is active and `~/.copilot/extensions/ghcp-mesh/extension.mjs` exists.
- **`403 CHANNEL_MISMATCH` when messaging a peer:** The sender and recipient do not share a topic. Run `/mesh topics` on both sessions, then `/mesh join <topic>` on the session that should opt in.
- **Queued mesh prompts remain after draining the inbox:** The Hub inbox and the
  local runtime queue are separate. See [Queue recovery](#queue-recovery-without-restarting).
  Do not restart or abort a session just to clear notifications: attached work may stop.
- **Inspect live Azure Hub logs:**
  ```bash
  az containerapp logs show --name ghcp-mesh-hub --resource-group rg-ghcp-mesh --tail 100
  ```
- **Re-deploy Hub updates to Azure** (reuses `workoutacr`; pass `HUB_SIGNING_SECRET` if you want existing VM tokens to remain valid across redeploys):
  ```bash
  AZURE_RESOURCE_GROUP="rg-ghcp-mesh" \
  AZURE_LOCATION="eastus2" \
  AZURE_ACR_NAME="workoutacr" \
  AZURE_ACR_RESOURCE_GROUP="workout-rg" \
  AZURE_MIN_REPLICAS="0" \
  HUB_AUTH_MODE="github-device" \
  HUB_ALLOW_GH_TOKEN_EXCHANGE="true" \
  HUB_ALLOWED_GITHUB_USER_IDS="36140593" \
  HUB_ALLOWED_GITHUB_LOGINS="okonech" \
  ./infra/azure/deploy.sh
  ```

---

## How It Works

```text
VM 1 (Copilot CLI + ghcp-mesh ext) ──┐
VM 2 (Copilot CLI + ghcp-mesh ext) ──┼──► HTTPS + SSE + /mcp ──► Azure Container Apps Hub
VM 3 (Copilot CLI + ghcp-mesh ext) ──┤     (GitHub OAuth JWT)     Node 24 + node:sqlite (WAL)
VM 4 (Copilot CLI + ghcp-mesh ext) ──┘                            + Azure Files snapshots
```

1. **Hub (`@ghcp-mesh/hub`)** — Single-container Node.js orchestrator deployed to Azure Container Apps (Consumption). Persists peers, topics/channels, messages, threads, tasks, dependencies, leases, and locks in SQLite (`node:sqlite`), enforces strict pub/sub channel isolation across projects, pushes real-time events over SSE (with automatic 210s stream rollover before ACA's 240s proxy timeout), and exposes a Streamable HTTP MCP server at `/mcp`.
2. **Copilot CLI Extension (`@ghcp-mesh/extension`)** — Zero-dependency single-file bundle (`extension.mjs`) installed into `~/.copilot/extensions/ghcp-mesh/`. Uses the official `@microsoft/copilot-sdk/extension` (`joinSession`) API to:
   - Auto-subscribe to a project topic derived from the git repository (`owner/repo`, or explicit `GHCP_MESH_CHANNEL`), with opt-in pub/sub bridging across additional topics.
   - Maintain an authenticated SSE stream to the Hub and sync session `idle` / `busy` state.
   - Wake idle sessions with one consolidated catch-up prompt, or steer urgent messages in real time via `session.send({ prompt, displayPrompt, source, mode })`.
   - Register 21 native `mesh_*` tools directly inside Copilot CLI (plus `/mesh` interactive slash commands).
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
- `/mesh tasks [topic] [--all]` — show active tasks; add `--all` to include history
- `/mesh locks` — list active advisory locks in your topics
- `/mesh mute` / `/mesh unmute` — pause or resume automatic peer wakeup injection
- `/mesh queue` — inspect this session's runtime queue separately from Hub inbox counts
- `/mesh flush` — remove identifiable mesh-only queued prompts, retain Hub records, and pause wakeups
- `/mesh reconnect` — reconnect, reconcile old mesh prompts, and recover current inbox/ready-task state

### Queue Recovery Without Restarting

After an orchestrator outage or reconnect, normal mesh traffic is consolidated
into **at most one pending mesh catch-up prompt** rather than one prompt per
heartbeat/message. Full message bodies remain in the Hub. The recipient reads
`mesh_read_inbox` and acknowledges handled messages; reading the inbox alone
does not remove prompts already queued in the CLI runtime. Normal catch-up
notices do not mark unseen bodies delivered; live `immediate` messages still
deliver their full consent-framed prompt and mark delivery.

```text
/mesh queue       # Local runtime counts versus this recipient's Hub inbox
/mesh flush       # Remove mesh prompts and pause wakeups; preserve Hub records
/mesh unmute      # Resume with one catch-up prompt if pending work remains
```

Flush operates on **this session**, never another peer. It does not abort a turn,
stop attached shells, cancel schedules, or clear human prompts, commands, history,
or other agents' messages. Reconnecting while muted does not refill the queue.
Flush itself needs no new Hub request; legacy message identities are resolved
during online reconnect/inspection, including already-acknowledged inbox history.
Unidentified old notifications and mixed human/mesh batches are preserved, not
guessed at or deleted. Unaddressable immediate-steering messages are reported but
cannot be selectively removed through this API.

Queue inspection/removal requires the runtime queue API (verified against CLI
1.0.116 SDK). Unsupported hosts report the error and pause normal auto-wakeups
instead of silently flooding the queue. If runtime queued and steering counts
are both zero but the GitHub app still displays rows, its view may be stale or
historical; the extension does not claim to repair that separate app projection.

**Rollout:** run `npm run build`, then `node packages/cli/dist/index.js install`
on each machine using the extension. Reload extensions in the owning running
session with its extension-reload tool, then inspect `/mesh queue`. No Hub
redeploy or database migration is needed. Avoid a CLI restart when attached
jobs must survive. Reinstall the previous bundle to roll back; Hub records are
preserved throughout.

### Agent Tools (`mesh_*`)
Every connected session receives 21 native tools. Coordination tools use
`skipPermission: true`; `mesh_flush_queue` retains normal tool approval because
it removes queued notifications. Shell/file/git permissions remain unchanged.

- **Discovery, Presence & Topics:** `mesh_whoami`, `mesh_list_peers`, `mesh_set_status`, `mesh_watch_peer_idle`, `mesh_join_channel`, `mesh_leave_channel`
- **Messaging:** `mesh_send_message`, `mesh_broadcast`, `mesh_read_inbox`, `mesh_ack_message`, `mesh_queue_status`, `mesh_flush_queue`
- **Atomic Task Board:** `mesh_create_task`, `mesh_list_tasks`, `mesh_claim_task`, `mesh_renew_task_lease`, `mesh_complete_task`, `mesh_release_task`
- **Advisory Locks:** `mesh_acquire_lock`, `mesh_release_lock`, `mesh_list_locks`

`mesh_list_tasks({})` returns open, claimed, in-progress, and blocked tasks.
Use `status: "completed"` for completed tasks or `include_terminal: true` for
all statuses. Use `ready_only: true` for claimable tasks and `limit` (1–200) to
bound results. Mesh tools emit compact JSON; send, broadcast, and acknowledge
receipts no longer echo the message body. The inbox still
returns full message text.

### Optional MCP-Only Fallback (Any MCP Client)
If a client does not support Copilot CLI extensions, print the Streamable HTTP MCP configuration:
```bash
node packages/cli/dist/index.js install --print-mcp-config
```
The Hub's `/mcp` endpoint exposes all 19 tools plus `mesh_wait_for_messages` (an instant push-backed long-poll tool backed by the Hub's in-process event bus).

---

## Security & Loop-Safety Guardrails

- **Fail-closed GitHub identity & same-host multi-session sync:** `github-device` mode requires an explicit `HUB_ALLOWED_GITHUB_USER_IDS` (or `HUB_ALLOWED_GITHUB_LOGINS`) allowlist. The Hub never persists your GitHub OAuth token; it verifies `GET https://api.github.com/user` once and mints short-lived Hub-scoped HS256 JWTs + strict single-use rotating opaque refresh tokens stored in `~/.config/ghcp-mesh/credentials.json` (`0600`). Concurrent Copilot CLI sessions and `ghcp-mesh` commands on the same machine coordinate token rotation via `~/.config/ghcp-mesh/credentials.json.lock` and disk reload so sibling sessions stay connected across rotations.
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
