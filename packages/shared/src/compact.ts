import type {
  IdleSubscriptionRecord,
  LockRecord,
  MessageRecord,
  PeerRecord,
  TaskRecord,
  TaskStatus,
} from "./types.js";

export const TERMINAL_TASK_STATUSES: readonly TaskStatus[] = [
  "completed",
  "failed",
  "cancelled",
];

export const MAX_TASK_LIST_LIMIT = 200;

export function isTaskListLimit(limit: number): boolean {
  return Number.isInteger(limit) && limit >= 1 && limit <= MAX_TASK_LIST_LIMIT;
}

export function filterTasksForTool(
  tasks: TaskRecord[],
  opts: {
    status?: TaskStatus;
    includeTerminal?: boolean;
    limit?: number;
  },
): TaskRecord[] {
  let result = tasks;
  if (!opts.status && !opts.includeTerminal) {
    result = result.filter((t) => !TERMINAL_TASK_STATUSES.includes(t.status));
  }
  return opts.limit === undefined ? result : result.slice(0, opts.limit);
}

export function compactPeer(peer: PeerRecord) {
  return {
    sessionId: peer.sessionId,
    name: peer.name,
    status: peer.status,
    transport: peer.transport,
    canPushWakeup: peer.canPushWakeup,
    host: peer.host,
    primaryChannel: peer.primaryChannel,
    channels: peer.channels,
    ...(peer.repo ? { repo: peer.repo } : {}),
    ...(peer.branch ? { branch: peer.branch } : {}),
    ...(peer.role ? { role: peer.role } : {}),
    ...(peer.cwd ? { cwd: peer.cwd } : {}),
    ...(peer.lastSummary ? { lastSummary: peer.lastSummary } : {}),
    lastHeartbeatAt: peer.lastHeartbeatAt,
  };
}

export function compactPeerAck(peer: PeerRecord) {
  const { sessionId, name, primaryChannel, channels, role } = peer;
  return { peer: { sessionId, name, primaryChannel, channels, ...(role ? { role } : {}) } };
}

export function compactSendMessageResult(res: {
  message: MessageRecord;
  deduplicated: boolean;
  recipientOnline: boolean;
  pushedLive: boolean;
}) {
  const { id, seq, channel, toSessionId, toName, status, mode, threadId, hopCount } = res.message;
  return {
    message: { id, seq, channel, toSessionId, toName, status, mode, threadId, hopCount },
    deduplicated: res.deduplicated,
    recipientOnline: res.recipientOnline,
    pushedLive: res.pushedLive,
  };
}

export function compactBroadcastResult(res: {
  sentCount: number;
  messages: MessageRecord[];
}) {
  return {
    sentCount: res.sentCount,
    messages: res.messages.map(({ id, toSessionId, toName, channel, status }) =>
      ({ id, toSessionId, toName, channel, status })),
  };
}

export function compactInboxMessage(m: MessageRecord) {
  return {
    seq: m.seq,
    id: m.id,
    channel: m.channel,
    fromName: m.fromName,
    fromSessionId: m.fromSessionId,
    ...(m.fromHost ? { fromHost: m.fromHost } : {}),
    ...(m.fromBranch ? { fromBranch: m.fromBranch } : {}),
    body: m.body,
    mode: m.mode,
    replyRequested: m.replyRequested,
    threadId: m.threadId,
    hopCount: m.hopCount,
    status: m.status,
    createdAt: m.createdAt,
    ...(m.deliveredAt ? { deliveredAt: m.deliveredAt } : {}),
    ...(m.ackNote ? { ackNote: m.ackNote } : {}),
    ...(m.ackedAt ? { ackedAt: m.ackedAt } : {}),
  };
}

export function compactAckMessageResult(message: MessageRecord) {
  return {
    ok: true,
    messageId: message.id,
    status: message.status,
  };
}

export function compactWatchPeerResult(res: {
  subscription: Pick<IdleSubscriptionRecord, "id" | "channel">;
  targetPeer: PeerRecord;
}) {
  const { id, channel } = res.subscription;
  const { sessionId, name, status } = res.targetPeer;
  return { subscription: { id, channel }, targetPeer: { sessionId, name, status } };
}

export function compactTask(task: TaskRecord) {
  return {
    id: task.id,
    channel: task.channel,
    title: task.title,
    status: task.status,
    priority: task.priority,
    ...(task.description ? { description: task.description } : {}),
    ...(task.dependsOn.length > 0 ? { dependsOn: task.dependsOn } : {}),
    ...(task.unmetDependencies.length > 0 ? { unmetDependencies: task.unmetDependencies } : {}),
    ...(task.labels.length > 0 ? { labels: task.labels } : {}),
    ...(task.branch ? { branch: task.branch } : {}),
    ...(task.ownerName ? { ownerName: task.ownerName } : {}),
    ...(task.ownerSessionId ? { ownerSessionId: task.ownerSessionId } : {}),
    ...(task.leaseExpiresAt ? { leaseExpiresAt: task.leaseExpiresAt } : {}),
    ...(task.progressNote ? { progressNote: task.progressNote } : {}),
    ...(task.resultSummary ? { resultSummary: task.resultSummary } : {}),
    ...(task.commitSha ? { commitSha: task.commitSha } : {}),
    ...(task.prUrl ? { prUrl: task.prUrl } : {}),
    ...(task.createdBySessionId ? { createdBySessionId: task.createdBySessionId } : {}),
    ...(task.createdByName ? { createdByName: task.createdByName } : {}),
    updatedAt: task.updatedAt,
    ...(task.completedAt ? { completedAt: task.completedAt } : {}),
  };
}

export function compactTaskRef(task: TaskRecord) {
  const { id, channel, title, status, branch, ownerName, leaseExpiresAt } = task;
  return {
    id, channel, title, status,
    ...(branch ? { branch } : {}),
    ...(ownerName ? { ownerName } : {}),
    ...(leaseExpiresAt ? { leaseExpiresAt } : {}),
  };
}

export function compactTaskCompleted(res: {
  task: TaskRecord;
  unblockedTasks: TaskRecord[];
}) {
  return {
    task: compactTaskRef(res.task),
    unblockedTasks: res.unblockedTasks.map(compactTaskRef),
  };
}

export function compactLock(lock: LockRecord) {
  return {
    channel: lock.channel,
    resource: lock.resource,
    ownerName: lock.ownerName,
    ownerSessionId: lock.ownerSessionId,
    leaseExpiresAt: lock.leaseExpiresAt,
    ...(lock.reason ? { reason: lock.reason } : {}),
  };
}

export function compactLockAcquired(lock: LockRecord) {
  const { channel, resource, ownerSessionId, ownerName, leaseExpiresAt } = lock;
  return { lock: { channel, resource, ownerSessionId, ownerName, leaseExpiresAt } };
}
