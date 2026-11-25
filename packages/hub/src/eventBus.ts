import type { ServerResponse } from "node:http";
import type { HubPushEvent } from "@ghcp-mesh/shared";

interface SseClient {
  sessionId: string;
  res: ServerResponse;
  lastSentSeq: number;
  pingTimer: ReturnType<typeof setInterval>;
  rotateTimer: ReturnType<typeof setTimeout>;
  closed: boolean;
}

interface Waiter {
  resolve: (event: HubPushEvent | null) => void;
  timer: ReturnType<typeof setTimeout>;
}

export interface EventBusOptions {
  pingIntervalMs: number;
  maxStreamDurationMs: number;
}

export class HubEventBus {
  private readonly clients = new Map<string, Set<SseClient>>();
  private readonly waiters = new Map<string, Set<Waiter>>();
  private readonly options: EventBusOptions;

  constructor(options: EventBusOptions) {
    this.options = options;
  }

  attachSse(
    sessionId: string,
    res: ServerResponse,
    replayEvents: HubPushEvent[],
    initialSeq: number,
  ): void {
    res.writeHead(200, {
      "Content-Type": "text/event-stream; charset=utf-8",
      "Cache-Control": "no-cache, no-transform",
      Connection: "keep-alive",
      "X-Accel-Buffering": "no",
    });

    const client: SseClient = {
      sessionId,
      res,
      lastSentSeq: initialSeq,
      closed: false,
      pingTimer: setInterval(() => {
        if (client.closed || res.writableEnded) return;
        try {
          res.write(`: ping ${Date.now()}\n\n`);
        } catch {
          this.detachClient(client);
        }
      }, this.options.pingIntervalMs),
      rotateTimer: setTimeout(() => {
        if (client.closed || res.writableEnded) return;
        try {
          const reconnectPayload = {
            seq: client.lastSentSeq,
            type: "reconnect",
            afterSeq: client.lastSentSeq,
            reason: "stream_rotation",
          };
          res.write(`event: reconnect\ndata: ${JSON.stringify(reconnectPayload)}\n\n`);
          res.end();
        } catch {
          // Ignore write errors during rotation.
        }
        this.detachClient(client);
      }, this.options.maxStreamDurationMs),
    };
    client.pingTimer.unref();
    client.rotateTimer.unref();

    let bucket = this.clients.get(sessionId);
    if (!bucket) {
      bucket = new Set();
      this.clients.set(sessionId, bucket);
    }
    bucket.add(client);

    res.on("close", () => this.detachClient(client));
    res.on("error", () => this.detachClient(client));

    // Send connected banner so proxies flush headers immediately.
    res.write(`: connected session=${sessionId}\n\n`);

    for (const ev of replayEvents) {
      this.writeEventToClient(client, ev);
    }
  }

  private detachClient(client: SseClient): void {
    if (client.closed) return;
    client.closed = true;
    clearInterval(client.pingTimer);
    clearTimeout(client.rotateTimer);
    const bucket = this.clients.get(client.sessionId);
    if (bucket) {
      bucket.delete(client);
      if (bucket.size === 0) this.clients.delete(client.sessionId);
    }
  }

  private writeEventToClient(client: SseClient, event: HubPushEvent): void {
    if (client.closed || client.res.writableEnded) return;
    if (event.type !== "reconnect" && event.seq <= client.lastSentSeq) {
      return;
    }
    try {
      const idLine = event.type !== "reconnect" ? `id: ${event.seq}\n` : "";
      client.res.write(`${idLine}event: ${event.type}\ndata: ${JSON.stringify(event)}\n\n`);
      if (event.type !== "reconnect" && event.seq > client.lastSentSeq) {
        client.lastSentSeq = event.seq;
      }
    } catch {
      this.detachClient(client);
    }
  }

  publish(events: HubPushEvent | HubPushEvent[] | null): void {
    if (!events) return;
    const list = Array.isArray(events) ? events : [events];
    for (const event of list) {
      if (event.type === "reconnect") continue;
      const sessionId = event.targetSessionId;

      const bucket = this.clients.get(sessionId);
      if (bucket) {
        for (const client of [...bucket]) {
          this.writeEventToClient(client, event);
        }
      }

      const sessionWaiters = this.waiters.get(sessionId);
      if (sessionWaiters && sessionWaiters.size > 0) {
        this.waiters.delete(sessionId);
        for (const waiter of sessionWaiters) {
          clearTimeout(waiter.timer);
          waiter.resolve(event);
        }
      }
    }
  }

  waitForEvent(sessionId: string, timeoutMs: number): Promise<HubPushEvent | null> {
    return new Promise((resolve) => {
      const waiter: Waiter = {
        resolve,
        timer: setTimeout(() => {
          const set = this.waiters.get(sessionId);
          if (set) {
            set.delete(waiter);
            if (set.size === 0) this.waiters.delete(sessionId);
          }
          resolve(null);
        }, timeoutMs),
      };
      waiter.timer.unref();

      let set = this.waiters.get(sessionId);
      if (!set) {
        set = new Set();
        this.waiters.set(sessionId, set);
      }
      set.add(waiter);
    });
  }

  getConnectedSessionCount(): number {
    return this.clients.size;
  }

  isSessionConnected(sessionId: string): boolean {
    const bucket = this.clients.get(sessionId);
    return Boolean(bucket && bucket.size > 0);
  }

  closeAll(): void {
    for (const bucket of this.clients.values()) {
      for (const client of [...bucket]) {
        try {
          client.res.end();
        } catch {
          // Ignore close errors.
        }
        this.detachClient(client);
      }
    }
    for (const set of this.waiters.values()) {
      for (const waiter of set) {
        clearTimeout(waiter.timer);
        waiter.resolve(null);
      }
    }
    this.waiters.clear();
  }
}
