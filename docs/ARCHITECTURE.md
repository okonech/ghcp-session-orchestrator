# ghcp-mesh Architecture & Design Decisions

## 1. Why Build This (OSS Landscape Findings)

Before building `ghcp-mesh`, we evaluated existing open-source tools against the core requirement: **real-time inter-session messaging and coordination for interactive GitHub Copilot CLI sessions running across multiple VMs**:

- **Copilot CLI Fleet mode & subagents** — Built-in parallel subagents within a *single* Copilot CLI host process; not designed to bridge independent interactive sessions across separate VMs.
- **MCP Agent Mail (`Dicklesworthstone/mcp_agent_mail`) / claude-team / mcpmail** — Provide durable MCP mailboxes and file-reservation concepts, but MCP alone is pull-only: an idle Copilot CLI session cannot be woken when a message arrives unless something bridges push events into `session.send()`.
- **Cloud-first / multi-framework orchestrators (OpenHands, CrewAI, AutoGen, LangGraph, Temporal)** — Heavyweight worker frameworks that replace interactive Copilot CLI sessions rather than connecting existing Copilot CLI sessions with native GitHub billing/auth.
- **GitHub Copilot SDK (`@microsoft/copilot-sdk`)** — Ships an official **Copilot CLI Extension** runtime (`@microsoft/copilot-sdk/extension`, `joinSession()`) that attaches directly inside live Copilot CLI sessions, exposes custom tools (`skipPermission: true`), handles `/mesh` slash commands, tracks session `idle`/`busy` lifecycle events, and injects real-time turns via `session.send({ prompt, displayPrompt, source, mode })`.

**Conclusion:** Combining a thin **Azure-hosted Hub** (REST + SSE push + Streamable HTTP `/mcp` + SQLite) with an official **Copilot CLI Extension** delivers Claude Code Agent Teams–style inter-session communication natively across VMs with minimal moving parts.

---

## 2. System Topology

```text
┌─────────────────────────────────────────────────────────────────────────┐
│ Each VM (Linux / macOS / WSL2)                                          │
│                                                                         │
│  Copilot CLI (--experimental)                                           │
│   └─ ~/.copilot/extensions/ghcp-mesh/extension.mjs (48 KB ESM bundle)   │
│        ├─ joinSession() ──► 17 mesh_* tools + /mesh slash command       │
│        ├─ session.on('session.idle' | 'user.message') ──► presence sync │
│        ├─ MeshSseStream (GET /api/v1/events?after_seq=N)                │
│        └─ Wakeup injector ──► session.send({ mode: enqueue|immediate }) │
└─────────────────────────────────┬───────────────────────────────────────┘
                                  │ HTTPS (TLS 1.2+, Hub HS256 JWT)
                                  ▼
┌─────────────────────────────────────────────────────────────────────────┐
│ Azure Container Apps (Consumption: 0.25 vCPU, 0.5 GiB, maxReplicas: 1)  │
│                                                                         │
│  @ghcp-mesh/hub (Node 24, non-root uid 1000)                            │
│   ├─ Auth: GitHub OAuth Device Flow -> Allowlist -> Hub JWT + Refresh   │
│   ├─ REST API (/api/v1/*): peers, messages, tasks, locks, subscriptions │
│   ├─ EventBus + SSE (/api/v1/events): 15s keepalive, 210s ACA rollover  │
│   ├─ Streamable HTTP MCP (/mcp): 17 tools + push mesh_wait_for_messages │
│   ├─ HubStore: /tmp/ghcp-mesh.db (SQLite WAL, sub-ms atomic txns)       │
│   └─ Snapshotter: debounced VACUUM INTO /mnt/data/ghcp-mesh.db          │
│                                              │                          │
│                                    Azure Files SMB Share (1 GiB LRS)    │
└─────────────────────────────────────────────────────────────────────────┘
```

---

## 3. Key Architectural Decisions

### 3.1 Azure Container Apps Consumption vs. Alternatives
- **Chosen:** Azure Container Apps Consumption (`0.25 vCPU`, `0.5 GiB`, `minReplicas: 0`, `maxReplicas: 1`, external HTTPS ingress, no custom VNet/NAT Gateway/Private Endpoints).
  - Automatic managed TLS certificate and HTTPS endpoint.
  - Generous monthly free grants (180,000 vCPU-s, 360,000 GiB-s, 2M requests) keep small 4-VM usage near **$1–$3/mo** (or ~$6–$8/mo with a Basic ACR for zero-Docker remote builds).
  - `activeRevisionsMode: 'Single'` + `maxReplicas: 1` guarantees single-writer safety for SQLite.
- **Rejected:**
  - *Azure Database for PostgreSQL Flexible Server*: ~$15–$30/mo baseline for a 4-session workload with <100 KB of state.
  - *Azure Container Instances*: No built-in managed HTTPS termination without adding Application Gateway or Caddy sidecar.
  - *Azure Functions*: Consumption timeouts and stateless execution break long-lived SSE fan-out without adding Azure SignalR Service.

### 3.2 SQLite Durability on Azure Files SMB (`VACUUM INTO`)
Running SQLite WAL directly on SMB/CIFS shares causes lock contention and potential corruption because SMB does not safely implement POSIX shared-memory `mmap` (`-shm`) semantics.

`HubStore` eliminates this completely:
1. **Startup:** If `/tmp/ghcp-mesh.db` does not exist and `/mnt/data/ghcp-mesh.db` exists on the Azure Files mount, copy the clean single-file snapshot into local ephemeral `/tmp/ghcp-mesh.db`.
2. **Runtime:** Run SQLite in full `WAL` mode on fast container-local `/tmp` SSD/tmpfs storage (sub-millisecond atomic transactions).
3. **Persistence:** After every mutating write, schedule a debounced (`2.5s`) atomic `VACUUM INTO '/mnt/data/ghcp-mesh.db.tmp'` followed by atomic `renameSync` → `/mnt/data/ghcp-mesh.db`.
4. **Graceful shutdown (`SIGTERM` / `SIGINT`):** Flush a final `VACUUM INTO` snapshot before closing so scale-to-zero and redeploys lose zero state.

### 3.3 Azure Container Apps 240s Proxy Idle Timeout & Lossless SSE Rollover
Azure Container Apps' Envoy ingress enforces a **240-second** request timeout on streaming HTTP connections. Left unmanaged, SSE streams would drop abruptly every 4 minutes.

`ghcp-mesh` handles this deterministically:
1. Every hub event written to SQLite receives a monotonically increasing integer `seq` in the `events` table.
2. The Hub sends SSE comment heartbeats (`: ping`) every 15 seconds.
3. At **210 seconds** (`HUB_SSE_MAX_DURATION_MS`), the Hub proactively emits `event: reconnect` with `{"reason": "planned_rollover", "lastSeq": N}` and cleanly closes the stream.
4. `MeshSseStream` reconnects immediately with `?after_seq=N` (and `Last-Event-ID: N`). Any events emitted during the rollover millisecond window are replayed from SQLite in exact `seq` order, with client-side deduplication on `message.id` and `seq`.

### 3.4 Authentication & Trust Boundaries
- **GitHub identity without persisting GitHub tokens:** During `ghcp-mesh login`, the Hub brokers GitHub OAuth Device Flow (`github.com/login/device/code`), verifies the authenticated user via `GET https://api.github.com/user`, checks the fail-closed allowlist (`HUB_ALLOWED_GITHUB_USER_IDS` / `HUB_ALLOWED_GITHUB_LOGINS`), discards the GitHub token immediately, and issues Hub-scoped HS256 JWTs (`1h` TTL) plus rotating opaque refresh tokens (`30d` TTL, SHA-256 hashed in SQLite).
- **Prompt-injection isolation:** Peer messages are delivered as structured envelopes prefixed with `[PEER MESSAGE — NOT USER CONSENT]`, clearly separating peer session input from local user instructions.
- **Tool permission model:** Extension-registered `mesh_*` tools set `skipPermission: true` so idle VMs woken by a peer can read/ack messages and claim/update tasks autonomously, while all local shell, file-edit, and git tools remain governed by the VM's Copilot CLI approval policy.

### 3.5 Hub-Enforced Pub/Sub Topic / Channel Isolation
- Every peer belongs to one or more normalized topics (`peer_channels` join table + `peers.primary_channel`), defaulting to the git repo slug (e.g., `okonech/magic-app`) or `GHCP_MESH_CHANNEL` / `"default"`.
- **Hard server-side boundaries:** Peer listing (`?for_session_id=`), direct messages (`403 CHANNEL_MISMATCH`), broadcasts, idle subscriptions (re-verified dynamically on transition), tasks (`403 CHANNEL_NOT_JOINED`, `400 CROSS_CHANNEL_DEPENDENCY`), `task.unblocked` push fan-out, and advisory locks (composite primary key `(channel, resource)`) are all enforced in `HubStore`.
- **Opt-in bridging:** Sessions opt into shared topics via `POST /api/v1/sessions/:id/channels/join` (`{ channel, setPrimary? }`) and unsubscribe via `/channels/leave` (using JSON body rather than URL path parameters so slash-containing repo slugs never break Azure Envoy routing).

---

## 4. REST, SSE & MCP Endpoints

| Endpoint | Auth | Purpose |
| --- | --- | --- |
| `GET /healthz` | Public | Container liveness/startup probe (`{ ok, uptimeSeconds }`) |
| `GET /` | Public shell / Token-gated data | Minimal HTML dashboard with topic filter (fetches `/api/v1/status` with Bearer token) |
| `POST /auth/device/start` | Public | Start GitHub OAuth Device Flow |
| `POST /auth/device/poll` | Public | Complete Device Flow & mint Hub JWT + refresh token |
| `POST /auth/refresh` | Refresh token | Rotate refresh token & issue fresh access JWT |
| `POST /auth/revoke` | Refresh token | Revoke a refresh token on logout |
| `POST /auth/exchange/github` | Disabled by default | Optional `gh auth token` exchange (`HUB_ALLOW_GH_TOKEN_EXCHANGE=true`) |
| `GET /auth/whoami` | Bearer JWT | Current authenticated principal & Hub metadata |
| `GET /api/v1/status` | Bearer JWT | Combined snapshot of channels, peers, tasks, locks, recent messages (`?channel=&for_session_id=`) |
| `GET /api/v1/channels` | Bearer JWT | List active pub/sub topics with online peer, open task, and lock counts |
| `POST /api/v1/sessions/register` | Bearer JWT | Register/upsert a Copilot CLI session & default/explicit topic subscriptions |
| `POST /api/v1/sessions/:id/channels/{join,leave}` | Bearer JWT | Opt into or leave a pub/sub topic (`{ channel, setPrimary? }`) |
| `PATCH /api/v1/sessions/:id` | Bearer JWT | Rename peer, update `idle`/`busy`/`offline` status & summary |
| `POST /api/v1/sessions/:id/heartbeat` | Bearer JWT | Refresh peer `last_heartbeat_at` |
| `POST /api/v1/subscriptions/idle` | Bearer JWT | Subscribe to `peer.idle` / `peer.offline` transitions within shared topics |
| `POST /api/v1/messages` | Bearer JWT | Send direct peer message within a shared topic (enqueue/immediate, idempotency, hop limit) |
| `POST /api/v1/messages/broadcast` | Bearer JWT | Broadcast within a joined topic |
| `GET /api/v1/messages/inbox` | Bearer JWT | List inbox / thread messages (`?session_id=&channel=`) |
| `POST /api/v1/messages/:id/delivered` | Bearer JWT | Mark message delivered into recipient session runtime |
| `POST /api/v1/messages/:id/ack` | Bearer JWT | Acknowledge message with optional note |
| `GET/POST /api/v1/tasks` | Bearer JWT | List or create topic-scoped dependency-aware tasks |
| `POST /api/v1/tasks/:id/{claim,renew,complete,release}` | Bearer JWT | Atomic task ownership lifecycle & same-topic dependent unblocking |
| `GET/POST/DELETE /api/v1/locks` | Bearer JWT | Acquire/renew/release/list per-topic advisory resource locks `(channel, resource)` |
| `GET /api/v1/events` | Bearer JWT | Real-time SSE stream (`?session_id=...&after_seq=...`) |
| `POST/GET/DELETE /mcp` | Bearer JWT | Stateless Streamable HTTP MCP server (all 19 tools + `mesh_wait_for_messages`) |
