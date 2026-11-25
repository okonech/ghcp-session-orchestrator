export type PeerStatus = "idle" | "busy" | "offline";

export type PeerTransport = "extension-sse" | "mcp-only" | "sdk-worker" | "cli";

export interface PeerRecord {
  sessionId: string;
  name: string;
  host: string;
  cwd: string | null;
  repo: string | null;
  branch: string | null;
  role: string | null;
  primaryChannel: string;
  channels: string[];
  status: PeerStatus;
  transport: PeerTransport;
  canPushWakeup: boolean;
  lastSummary: string | null;
  lastHeartbeatAt: string;
  registeredAt: string;
  updatedAt: string;
}

export type MessageDeliveryMode = "enqueue" | "immediate";

export type MessageStatus = "queued" | "delivered" | "acked" | "failed" | "expired";

export interface MessageRecord {
  seq: number;
  id: string;
  channel: string;
  fromSessionId: string;
  fromName: string;
  fromHost: string | null;
  fromBranch: string | null;
  toSessionId: string;
  toName: string;
  body: string;
  mode: MessageDeliveryMode;
  replyRequested: boolean;
  threadId: string;
  hopCount: number;
  idempotencyKey: string | null;
  status: MessageStatus;
  runtimeMessageId: string | null;
  ackNote: string | null;
  createdAt: string;
  deliveredAt: string | null;
  ackedAt: string | null;
  expiresAt: string | null;
}

export type TaskStatus =
  | "open"
  | "claimed"
  | "in_progress"
  | "blocked"
  | "completed"
  | "failed"
  | "cancelled";

export interface TaskRecord {
  id: string;
  channel: string;
  title: string;
  description: string;
  status: TaskStatus;
  priority: number;
  dependsOn: string[];
  unmetDependencies: string[];
  labels: string[];
  branch: string | null;
  ownerSessionId: string | null;
  ownerName: string | null;
  leaseExpiresAt: string | null;
  progressNote: string | null;
  resultSummary: string | null;
  commitSha: string | null;
  prUrl: string | null;
  createdBySessionId: string | null;
  createdByName: string | null;
  createdAt: string;
  updatedAt: string;
  completedAt: string | null;
}

export interface LockRecord {
  channel: string;
  resource: string;
  ownerSessionId: string;
  ownerName: string;
  reason: string | null;
  leaseExpiresAt: string;
  acquiredAt: string;
  updatedAt: string;
}

export interface IdleSubscriptionRecord {
  id: string;
  channel: string;
  watcherSessionId: string;
  targetSessionId: string;
  targetName: string;
  oneShot: boolean;
  notifyOnOffline: boolean;
  createdAt: string;
}

export interface MessageCreatedEvent {
  seq: number;
  type: "message.created";
  targetSessionId: string;
  createdAt: string;
  message: MessageRecord;
}

export interface PeerIdleEvent {
  seq: number;
  type: "peer.idle";
  targetSessionId: string;
  createdAt: string;
  peer: PeerRecord;
  previousStatus: PeerStatus;
}

export interface TaskUnblockedEvent {
  seq: number;
  type: "task.unblocked";
  targetSessionId: string;
  createdAt: string;
  task: TaskRecord;
  completedDependencyId: string;
}

export interface ReconnectEvent {
  seq: number;
  type: "reconnect";
  afterSeq: number;
  reason: string;
}

export type HubPushEvent =
  | MessageCreatedEvent
  | PeerIdleEvent
  | TaskUnblockedEvent
  | ReconnectEvent;

export interface AuthTokenResponse {
  accessToken: string;
  tokenType: "Bearer";
  expiresIn: number;
  expiresAt: string;
  refreshToken: string;
  user: {
    githubUserId: number;
    login: string;
  };
  deviceId: string;
  deviceName: string;
}

export interface AuthWhoAmI {
  githubUserId: number;
  login: string;
  deviceId: string;
  deviceName: string;
  scopes: string[];
  expiresAt: string;
}

export interface DeviceFlowStartResponse {
  deviceCode: string;
  userCode: string;
  verificationUri: string;
  expiresIn: number;
  interval: number;
}

export interface DeviceFlowPollResponse {
  status: "pending" | "slow_down" | "authorized" | "expired" | "denied";
  interval?: number;
  token?: AuthTokenResponse;
  error?: string;
}

export interface StoredCredentials {
  hubUrl: string;
  accessToken: string;
  expiresAt: string;
  refreshToken: string;
  githubUserId: number;
  login: string;
  deviceId: string;
  deviceName: string;
}

export interface MeshConfig {
  hubUrl: string;
  peerName?: string;
  role?: string;
  channel?: string;
  channels?: string[];
  autoWakeup?: boolean;
}

export interface HubErrorBody {
  error: {
    code: string;
    message: string;
    details?: Record<string, unknown>;
  };
}
