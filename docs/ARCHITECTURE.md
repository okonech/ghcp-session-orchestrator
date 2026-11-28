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
│        ├─ joinSession() ──► 21 mesh_* tools + /mesh slash command       │
│        ├─ assistant.turn_start / session.idle ──► presence sync         │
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
- **GitHub identity without persisting GitHub tokens:** During `ghcp-mesh login`, the Hub brokers GitHub OAuth Device Flow (`github.com/login/device/code`), verifies the authenticated user via `GET https://api.github.com/user`, checks the fail-closed allowlist (`HUB_ALLOWED_GITHUB_USER_IDS` / `HUB_ALLOWED_GITHUB_LOGINS`), discards the GitHub token immediately, and issues Hub-scoped HS256 JWTs (`1h` TTL) plus strict single-use rotating opaque refresh tokens (`30d` TTL, SHA-256 hashed in SQLite).
- **Same-host multi-session credential refresh coordination:** Multiple concurrent Copilot CLI sessions and `ghcp-mesh` CLI processes on the same machine share `~/.config/ghcp-mesh/credentials.json` (`0600`) without weakening Hub single-use refresh rotation. `MeshHubClient` uses `createFileTokenProvider` (`packages/extension/src/config.ts`) to serialize refreshes, logins, and logouts under an advisory POSIX lockfile (`credentials.json.lock`, `O_CREAT|O_EXCL`, heartbeat-renewed while live, dead-PID/stale-reclaimed with fencing before writes). Before calling `POST /auth/token/refresh`, each process reloads `credentials.json` under the lock: if a sibling session already rotated the pair, it adopts the fresh access/refresh tokens with zero extra Hub RPCs; if disk holds a newer refresh token whose access token also expired, it rotates from the disk token; if an uncoordinated external writer raced it (`401 INVALID_REFRESH_TOKEN`), it reloads disk once under the lock before failing. Logout or Hub switching (`credentials.json` missing or bound to another Hub URL) fails closed (`CREDENTIALS_UNAVAILABLE`) so stale processes never recreate deleted credentials or overwrite another Hub's login. Static `GHCP_MESH_TOKEN` overrides remain isolated from file-backed refresh tokens.
- **Prompt-injection isolation:** Peer messages are delivered as structured envelopes prefixed with `[PEER MESSAGE — NOT USER CONSENT]`, clearly separating peer session input from local user instructions.
- **Tool permission model:** Extension coordination tools set `skipPermission: true` so idle VMs woken by a peer can read/ack messages and claim/update tasks autonomously. `mesh_flush_queue` retains normal approval. All local shell, file-edit, and git tools remain governed by the VM's Copilot CLI approval policy.

### 3.5 Hub-Enforced Pub/Sub Topic / Channel Isolation
- Every peer belongs to one or more normalized topics (`peer_channels` join table + `peers.primary_channel`), defaulting to the git repo slug (e.g., `okonech/magic-app`) or `GHCP_MESH_CHANNEL` / `"default"`.
- **Hard server-side boundaries:** Peer listing (`?for_session_id=`), direct messages (`403 CHANNEL_MISMATCH`), broadcasts, idle subscriptions (re-verified dynamically on transition), tasks (`403 CHANNEL_NOT_JOINED`, `400 CROSS_CHANNEL_DEPENDENCY`), `task.unblocked` push fan-out, and advisory locks (composite primary key `(channel, resource)`) are all enforced in `HubStore`.
- **Opt-in bridging:** Sessions opt into shared topics via `POST /api/v1/sessions/:id/channels/join` (`{ channel, setPrimary? }`) and unsubscribe via `/channels/leave` (using JSON body rather than URL path parameters so slash-containing repo slugs never break Azure Envoy routing).

### 3.6 Runtime Queue Recovery and Backpressure

The Hub inbox (`queued` / `delivered` / `acked`) and Copilot's pending runtime
queue are independent. Delivery or acknowledgment on the Hub cannot clear a
runtime queue row. A busy extension must not enqueue one turn per heartbeat.

- Normal messages, subscribed peer transitions and task-unblocked events share
  one pending catch-up prompt. Full message bodies stay in the durable inbox;
  the prompt directs the agent to read pending pages (`after_seq` pagination),
  acknowledge handled messages, and inspect current tasks/peers. A notice is
  not delivery of unseen message bodies and does not change their Hub status.
- Live urgent `immediate` messages retain full peer-consent framing and immediate
  steering semantics. Successful runtime IDs are retained for delivery-mark
  retries within the extension process. A process crash between runtime acceptance
  and Hub marking is not an exactly-once transaction.
- On fresh attach or explicit reconnect, capture registration's `latestSeq`,
  reconcile old runtime entries against inbox history, and recover from current
  pending inbox and open/ready tasks. Start SSE at the captured watermark;
  intervening arrivals replay, while obsolete historical status notices do not.
  Unexpected transport reconnects reconcile again; routine planned ACA rollovers
  do not enqueue extra catch-up turns.
- The raw SSE client retains cursor replay. It ignores duplicate sequences and
  advances its cursor only after the event handler succeeds; rejected handlers
  retry rather than silently losing notifications. Readers are cancelled on exit.
- All delivery/recovery/removal shares one serialized controller lane.
  `/mesh flush` (or approved `mesh_flush_queue`) mutes first, then removes only
  safely identifiable mesh-owned pending queue IDs via
  `session.rpc.queue.removeAt`. It never aborts a running turn or pauses the
  entire runtime drain. Hub records/statuses and schedules remain unchanged.
- New entries use a dedicated `agent-ghcp-mesh` source and mesh display prefix.
  This is a routing namespace, **not authenticated authorship or authorization**.
  Legacy direct messages are identified by their Hub `runtimeMessageId`,
  including acked history, not by guessing that every `agent-*` source is mesh.
  Legacy task notices have the existing dedicated Hub source. Mixed batches
  sharing one queue ID are preserved unless every row is positively mesh-owned.
  Unidentifiable legacy notices are also preserved and reported.
  Ownership and coalescing are distinct: a preserved old task notice or urgent
  message is not an inbox catch-up and must not suppress a new catch-up prompt.
- Flush uses local runtime state plus previously verified legacy identities,
  without a new Hub query. Reconnect while muted does not refill the queue;
  `/mesh unmute` explicitly recovers pending work. Partial removal failures are
  errors and keep flush muted. Unsupported queue APIs pause auto-wakeups and
  report the compatibility failure; the Hub remains readable manually.
- `/mesh queue` and `mesh_queue_status` distinguish local runtime items, total
  unaddressable steering messages, unmatched agent entries, and Hub pending
  counts. Hub inspection failures return unknown counts plus an explicit error,
  not misleading zeroes. Pending steering strings have no removal IDs in this
  API. A UI showing rows when both runtime counts are zero is a separate
  unverified stale/historical projection, not evidence of unread Hub messages.

The retained regressions are in `packages/extension/src/e2e.test.ts` with a
test-only SDK fixture in `sdk-fixture.ts`. They run the actual bundled extension
against disposable loopback Hubs and prove the reported 29-row/empty-inbox
scenario, burst backpressure, preservation, error recovery and cursor retry:

```bash
npm run build
node --test --test-concurrency=1 \
  --test-name-pattern='mesh queue recovery|retries failed event handlers' \
  packages/extension/dist/e2e.test.js
```

Local conformance (2026-11-26): the pre-fix bundle retained all 29 runtime prompts
with an empty pending inbox, queued 29 prompts for a busy burst, and advanced past
a rejected event handler. Those regressions now pass: identifiable old prompts
are removed, normal bursts leave one catch-up, and rejected handlers retry.
Independent review also exposed a preserved legacy-task batch suppressing inbox
wakeups; its added red/green regression now passes. All **six recovery
regressions** and the complete **20-test suite** pass, as do
`npm run typecheck` and `git diff --check`.

This is actual-bundle/SDK-fixture conformance proof, not a claim that the affected
remote session or GitHub app has been upgraded or repaired. Rollout requires
installing the rebuilt extension and reloading it on each owning session; no
Hub deployment or DB migration is required. Rollback reinstalls the earlier
extension bundle.

### 3.7 Copilot CLI Session Log Footprint

The extension does not register SDK hooks. Copilot CLI 1.0.117's SDK sends one
`hasHandlers` flag for all hook types; registering only `onSessionEnd` caused
the runtime to log unrelated hook starts/ends, including duplicated tool input.
Mesh also opts out of subagent streaming events on its SDK connection. This
does not disable subagent logging in the CLI itself or hooks owned by others.

The shutdown event, parent transport EOF, and process signals share one
best-effort offline update. Cleanup stops heartbeats and SSE, gives in-flight
presence requests up to 200 ms to drain, and cancels outstanding requests
before marking the peer offline within a 750 ms total budget. The offline
request uses an existing access token without rotating it. An already-started
rotation can finish persisting within the same budget. The Hub's heartbeat
expiry covers hard crashes and missed updates.

The extension and MCP tools emit compact JSON and use short mutation receipts.
Inbox reads keep full bodies and message/thread identifiers. Task claims keep
the description and other work context, including the creator's stable session
ID; other task mutations return references rather than echoing descriptions,
progress notes, or summaries. No persisted records are shortened. The catch-up
prompt remains explicitly separate from user consent and directs the agent to
page and acknowledge the durable inbox.

`mesh_list_tasks` defaults to active statuses: `open`, `claimed`, `in_progress`,
and `blocked`. An explicit `status` overrides `include_terminal`; `ready_only`
still requires open tasks with all dependencies complete. The optional integer
`limit` (1–200) is applied after filtering in priority order (oldest first on
equal priority). REST continues to include all statuses by default and return
full records. The extension also filters/limits results from older Hubs that
ignore the new REST parameters.

Local conformance (Copilot CLI 1.0.117): against a disposable loopback Hub,
fresh sessions each ran `bash`, `view`, `mesh_whoami`, two task listings and
`mesh_send_message`. The previous bundle produced 32 hook events (16,336
bytes) in a 111,041-byte log; the updated bundle produced zero in an
81,894-byte log and zero again in a 63,757-byte rerun after review. The logs
confirmed compact task results with one active task by default and two with
history enabled. Separate `/exit` and `SIGTERM` checks left both peers offline
on the Hub. Regressions are retained in `packages/extension/src/e2e.test.ts`,
`packages/extension/src/auth-sync.test.ts`, and `packages/hub/src/store.test.ts`.
All 42 tests passed with `npm run check`, along with `npm run typecheck`.

Roll out by rebuilding and reinstalling the extension, then reloading it in
each owning session. The Hub upgrade adds server-side task filtering and the
MCP response changes; the native extension does not depend on upgrade order.
No database migration is needed. This reduces newly written events; it does
not rewrite old logs. Rollback restores the previous bundle and Hub image.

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
| `GET/POST /api/v1/tasks` | Bearer JWT | List or create topic-scoped dependency-aware tasks; GET supports `include_terminal=false` and `limit=1..200` |
| `POST /api/v1/tasks/:id/{claim,renew,complete,release}` | Bearer JWT | Atomic task ownership lifecycle & same-topic dependent unblocking |
| `GET/POST/DELETE /api/v1/locks` | Bearer JWT | Acquire/renew/release/list per-topic advisory resource locks `(channel, resource)` |
| `GET /api/v1/events` | Bearer JWT | Real-time SSE stream (`?session_id=...&after_seq=...`) |
| `POST/GET/DELETE /mcp` | Bearer JWT | Stateless Streamable HTTP MCP server (all 19 tools + `mesh_wait_for_messages`) |
