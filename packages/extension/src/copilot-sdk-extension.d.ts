declare module "@microsoft/copilot-sdk/extension" {
  export interface ToolInvocation {
    sessionId: string;
    toolCallId: string;
    toolName: string;
    arguments: unknown;
    signal?: AbortSignal;
    reportProgress?: (message: string) => Promise<void>;
  }

  export interface ToolResultObject {
    textResultForLlm: string;
    resultType: "success" | "failure" | "rejected" | "denied" | "timeout";
    error?: string;
    sessionLog?: string;
  }

  export type ToolResult = string | ToolResultObject;

  export interface ToolDefinition<TArgs = any> {
    name: string;
    title?: string;
    description?: string;
    parameters?: Record<string, unknown>;
    skipPermission?: boolean;
    handler?: (args: TArgs, invocation: ToolInvocation) => Promise<unknown> | unknown;
  }

  export interface CommandContext {
    sessionId: string;
    command: string;
    commandName: string;
    args: string;
  }

  export interface CommandDefinition {
    name: string;
    description?: string;
    handler: (context: CommandContext) => Promise<void> | void;
  }

  export interface MessageOptions {
    prompt: string;
    displayPrompt?: string;
    source?: string;
    mode?: "enqueue" | "immediate";
  }

  export interface SessionEvent {
    type: string;
    data?: Record<string, unknown>;
  }

  export interface QueuePendingItem {
    id: string;
    messageId?: string;
    kind: "message" | "command";
    displayText: string;
    source?: string;
  }

  export interface JoinedSession {
    readonly sessionId: string;
    readonly workspacePath?: string;
    readonly rpc?: {
      queue?: {
        pendingItems(): Promise<{ items: QueuePendingItem[]; steeringMessages: string[] }>;
        removeAt(input: { id: string }): Promise<{ removed: boolean }>;
      };
    };
    send(options: MessageOptions | string): Promise<string>;
    on(eventType: string, handler: (event: SessionEvent) => void): () => void;
    on(handler: (event: SessionEvent) => void): () => void;
    log(
      message: string,
      options?: { level?: "info" | "warning" | "error"; ephemeral?: boolean },
    ): Promise<void>;
    disconnect(): Promise<void>;
  }

  export interface JoinSessionOptions {
    tools?: {
      definitions?: ToolDefinition<any>[];
    };
    hooks?: {
      handlers?: {
        onSessionStart?: (input: unknown, invocation: { sessionId: string }) => Promise<unknown> | unknown;
        onSessionEnd?: (input: unknown, invocation: { sessionId: string }) => Promise<unknown> | unknown;
      };
    };
    interaction?: {
      commands?: CommandDefinition[];
    };
    events?: {
      streaming?: boolean;
      includeSubAgentStreamingEvents?: boolean;
    };
    requestedEnvironmentVariables?: string[];
    suppressResumeEvent?: boolean;
  }

  export function joinSession(config?: JoinSessionOptions): Promise<JoinedSession>;
}
