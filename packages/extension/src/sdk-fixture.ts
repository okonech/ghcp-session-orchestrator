import { registerHooks } from "node:module";
import type { JoinSessionOptions, MessageOptions, SessionEvent } from "@microsoft/copilot-sdk/extension";

registerHooks({
  resolve(specifier, context, nextResolve) {
    if (specifier === "@microsoft/copilot-sdk/extension") {
      return { url: import.meta.url, shortCircuit: true };
    }
    return nextResolve(specifier, context);
  },
});

interface QueueItem {
  id: string;
  messageId?: string;
  kind: "message" | "command";
  displayText: string;
  source?: string;
}

export async function joinSession(options: JoinSessionOptions = {}) {
  const items = JSON.parse(process.env.GHCP_MESH_TEST_QUEUE ?? "[]") as QueueItem[];
  const sent: MessageOptions[] = [];
  const logs: string[] = [];
  const steeringMessages: string[] = [];
  const handlers = new Map<string, ((event: SessionEvent) => void)[]>();
  const rawOptions = options as Record<string, unknown>;
  const rawHooks = rawOptions.hooks as { handlers?: Record<string, unknown> } | undefined;
  const joinSessionSummary = {
    hasHooks: Boolean(rawHooks),
    hasHookHandlers: Boolean(rawHooks?.handlers && Object.values(rawHooks.handlers).some(Boolean)),
    events: (rawOptions.events as Record<string, unknown> | undefined) ?? null,
  };
  let counter = 0;
  let removeFailure = false;
  let sendFailure = false;
  let interrupted = false;

  const session = {
    sessionId: process.env.GHCP_MESH_TEST_SESSION_ID || "queue-receiver",
    send: async (message: MessageOptions) => {
      if (sendFailure) throw new Error("fixture send failure");
      sent.push(message);
      const messageId = `runtime-${++counter}`;
      if (message.mode === "immediate") {
        steeringMessages.push(message.displayPrompt ?? message.prompt);
      } else {
        items.push({
          id: `queue-${counter}`,
          messageId,
          kind: "message",
          displayText: message.displayPrompt ?? message.prompt,
          source: message.source,
        });
      }
      return messageId;
    },
    log: async (message: string) => {
      logs.push(message);
    },
    on: (type: string, handler: (event: SessionEvent) => void) => {
      const list = handlers.get(type) ?? [];
      list.push(handler);
      handlers.set(type, list);
      return () => {};
    },
    disconnect: async () => {},
    abort: async () => { interrupted = true; },
    rpc: process.env.GHCP_MESH_TEST_NO_QUEUE ? undefined : {
      queue: {
        pendingItems: async () => ({ items: [...items], steeringMessages: [...steeringMessages] }),
        removeAt: async ({ id }: { id: string }) => {
          if (removeFailure) throw new Error("fixture remove failure");
          const removed = items.some((item) => item.id === id);
          for (let index = items.length - 1; index >= 0; index--) {
            if (items[index]!.id === id) items.splice(index, 1);
          }
          return { removed };
        },
      },
    },
  };

  process.on(
    "message",
    (request: { id: number; method: string; args?: string; toolArgs?: Record<string, unknown> }) => {
    void (async () => {
      let toolResult: unknown;
      switch (request.method) {
        case "slash":
          await options.interaction?.commands?.[0]?.handler({
            sessionId: session.sessionId,
            command: `/mesh ${request.args ?? ""}`,
            commandName: "mesh",
            args: request.args ?? "",
          });
          break;
        case "event":
          for (const handler of handlers.get(request.args ?? "") ?? []) {
            handler({ type: request.args ?? "" });
          }
          break;
        case "consume":
          items.splice(0);
          break;
        case "remove-failure":
          removeFailure = true;
          break;
        case "send-failure":
          sendFailure = true;
          break;
        case "clear-failures":
          removeFailure = false;
          sendFailure = false;
          break;
        case "tool": {
          const tool = options.tools?.definitions?.find((definition) => definition.name === request.args);
          if (!tool?.handler) throw new Error(`Unknown fixture tool ${request.args}`);
          const toolArgs = request.toolArgs ?? {};
          toolResult = await tool.handler(toolArgs, {
            sessionId: session.sessionId,
            toolCallId: "fixture-call",
            toolName: tool.name,
            arguments: toolArgs,
          });
          break;
        }
      }
      process.send?.({
        id: request.id,
        items,
        sent,
        logs,
        steeringMessages,
        interrupted,
        toolResult,
        joinSessionSummary,
      });
    })().catch((err: Error) => {
      process.send?.({ id: request.id, error: err.message });
    });
  });
  return session;
}
