import { describe, expect, it } from "vitest";
import type { UIMessageChunk } from "ai";
import { ReplayChunkBuffer } from "../replay-buffer";
import {
  WebSocketChatTransport,
  type AgentConnection
} from "../ws-chat-transport";

/**
 * Replay-burst batching on resumed streams (#1913).
 *
 * On reconnect the server re-sends the whole buffered turn as a burst of
 * `replay: true` frames. Forwarding each one into the UI-message stream
 * rebuilds chat state per chunk; a long turn's replay outpaces React's
 * commit loop and trips "Maximum update depth exceeded". The transport must
 * hold the burst back and deliver it as one compact batch when the server
 * signals the replay boundary (`replayComplete`, `done`, or the first live
 * chunk).
 */

const RESPONSE_TYPE = "cf_agent_use_chat_response";

class FakeAgent implements AgentConnection {
  sent: Record<string, unknown>[] = [];
  private listeners = new Map<string, Set<(event: MessageEvent) => void>>();

  send = (data: string) => {
    this.sent.push(JSON.parse(data) as Record<string, unknown>);
  };

  addEventListener = (
    type: string,
    listener: (event: MessageEvent) => void,
    options?: { signal?: AbortSignal }
  ) => {
    let set = this.listeners.get(type);
    if (!set) {
      set = new Set();
      this.listeners.set(type, set);
    }
    set.add(listener);
    options?.signal?.addEventListener("abort", () => {
      this.listeners.get(type)?.delete(listener);
    });
  };

  removeEventListener = (
    type: string,
    listener: (event: MessageEvent) => void
  ) => {
    this.listeners.get(type)?.delete(listener);
  };

  emit(frame: Record<string, unknown>) {
    const event = { data: JSON.stringify(frame) } as MessageEvent;
    for (const listener of this.listeners.get("message") ?? []) {
      listener(event);
    }
  }
}

function replayFrame(requestId: string, chunk: UIMessageChunk) {
  return {
    body: JSON.stringify(chunk),
    done: false,
    id: requestId,
    replay: true,
    type: RESPONSE_TYPE
  };
}

function replayCompleteFrame(requestId: string) {
  return {
    body: "",
    done: false,
    id: requestId,
    replay: true,
    replayComplete: true,
    type: RESPONSE_TYPE
  };
}

function liveFrame(requestId: string, chunk: UIMessageChunk) {
  return {
    body: JSON.stringify(chunk),
    done: false,
    id: requestId,
    type: RESPONSE_TYPE
  };
}

function doneFrame(requestId: string, replay = false) {
  return {
    body: "",
    done: true,
    id: requestId,
    ...(replay ? { replay: true } : {}),
    type: RESPONSE_TYPE
  };
}

/** Terminal error frame per `_replayTerminalOnAck`: no `replay` flag (#1575). */
function errorFrame(requestId: string, body: string) {
  return {
    body,
    done: true,
    error: true,
    id: requestId,
    type: RESPONSE_TYPE
  };
}

/** Resolve a resumed stream via the STREAM_RESUMING handshake. */
async function openResumeStream(agent: FakeAgent, requestId: string) {
  const transport = new WebSocketChatTransport({
    agent,
    activeRequestIds: new Set<string>()
  });
  const streamPromise = transport.reconnectToStream({ chatId: "chat" });
  expect(transport.handleStreamResuming({ id: requestId })).toBe(true);
  const stream = await streamPromise;
  expect(stream).not.toBeNull();
  return stream as ReadableStream<UIMessageChunk>;
}

/** Continuously read the stream into an inspectable sink. */
function collect(stream: ReadableStream<UIMessageChunk>) {
  const sink = {
    chunks: [] as UIMessageChunk[],
    closed: false,
    error: undefined as unknown
  };
  void (async () => {
    const reader = stream.getReader();
    try {
      for (;;) {
        const { done, value } = await reader.read();
        if (done) {
          sink.closed = true;
          return;
        }
        sink.chunks.push(value);
      }
    } catch (error) {
      sink.error = error;
    }
  })();
  return sink;
}

/** Let queued stream reads and their microtasks drain. */
function settle() {
  return new Promise((resolve) => setTimeout(resolve, 0));
}

describe("resumed stream replay batching", () => {
  it("holds replayed chunks until replayComplete, then delivers one compact batch", async () => {
    const agent = new FakeAgent();
    const stream = await openResumeStream(agent, "req1");
    const sink = collect(stream);

    agent.emit(replayFrame("req1", { type: "text-start", id: "t1" }));
    for (let i = 0; i < 500; i++) {
      agent.emit(
        replayFrame("req1", { type: "text-delta", id: "t1", delta: "x" })
      );
    }

    // Nothing may surface mid-replay — that per-chunk delivery is the #1913 loop.
    await settle();
    expect(sink.chunks).toEqual([]);

    agent.emit(replayCompleteFrame("req1"));

    await settle();
    expect(sink.closed).toBe(false);
    expect(sink.chunks).toEqual([
      { type: "text-start", id: "t1" },
      { type: "text-delta", id: "t1", delta: "x".repeat(500) }
    ]);
  });

  it("flushes the batch before a live chunk when the server omits replayComplete", async () => {
    const agent = new FakeAgent();
    const stream = await openResumeStream(agent, "req1");
    const sink = collect(stream);

    agent.emit(replayFrame("req1", { type: "text-start", id: "t1" }));
    agent.emit(
      replayFrame("req1", { type: "text-delta", id: "t1", delta: "replayed" })
    );
    agent.emit(
      liveFrame("req1", { type: "text-delta", id: "t1", delta: " live" })
    );

    await settle();
    expect(sink.chunks).toEqual([
      { type: "text-start", id: "t1" },
      { type: "text-delta", id: "t1", delta: "replayed" },
      { type: "text-delta", id: "t1", delta: " live" }
    ]);
  });

  it("flushes the batch before closing on a replayed done (orphaned stream)", async () => {
    const agent = new FakeAgent();
    const stream = await openResumeStream(agent, "req1");
    const sink = collect(stream);

    agent.emit(replayFrame("req1", { type: "text-start", id: "t1" }));
    agent.emit(
      replayFrame("req1", { type: "text-delta", id: "t1", delta: "partial" })
    );
    agent.emit(doneFrame("req1", true));

    await settle();
    expect(sink.closed).toBe(true);
    expect(sink.chunks).toEqual([
      { type: "text-start", id: "t1" },
      { type: "text-delta", id: "t1", delta: "partial" }
    ]);
  });

  it("delivers replayed partial content before a terminal error (errored-turn resume)", async () => {
    const agent = new FakeAgent();
    const stream = await openResumeStream(agent, "req1");
    const sink = collect(stream);

    agent.emit(replayFrame("req1", { type: "text-start", id: "t1" }));
    agent.emit(
      replayFrame("req1", { type: "text-delta", id: "t1", delta: "partial" })
    );
    agent.emit(errorFrame("req1", "boom"));

    await settle();
    expect(sink.chunks).toEqual([
      { type: "text-start", id: "t1" },
      { type: "text-delta", id: "t1", delta: "partial" },
      { type: "error", errorText: "boom" }
    ]);
    expect(sink.closed).toBe(true);
  });

  it("errors the stream directly when a terminal error arrives with nothing buffered", async () => {
    const agent = new FakeAgent();
    const stream = await openResumeStream(agent, "req1");
    const sink = collect(stream);

    agent.emit(errorFrame("req1", "boom"));

    await settle();
    expect(sink.chunks).toEqual([]);
    expect(sink.closed).toBe(false);
    expect(sink.error).toBeInstanceOf(Error);
    expect((sink.error as Error).message).toBe("boom");
  });

  it("passes live chunks through immediately after the replay boundary", async () => {
    const agent = new FakeAgent();
    const stream = await openResumeStream(agent, "req1");
    const sink = collect(stream);

    agent.emit(replayCompleteFrame("req1"));
    agent.emit(liveFrame("req1", { type: "text-delta", id: "t1", delta: "a" }));

    await settle();
    expect(sink.chunks).toEqual([{ type: "text-delta", id: "t1", delta: "a" }]);

    agent.emit(liveFrame("req1", { type: "text-delta", id: "t1", delta: "b" }));

    await settle();
    expect(sink.chunks).toEqual([
      { type: "text-delta", id: "t1", delta: "a" },
      { type: "text-delta", id: "t1", delta: "b" }
    ]);
  });
});

describe("ReplayChunkBuffer compaction", () => {
  function flushed(buffer: ReplayChunkBuffer) {
    const out: UIMessageChunk[] = [];
    buffer.flush({
      enqueue: (chunk: UIMessageChunk) => out.push(chunk)
    } as unknown as ReadableStreamDefaultController<UIMessageChunk>);
    return out;
  }

  it("merges consecutive deltas per part and preserves cross-part order", () => {
    const buffer = new ReplayChunkBuffer();
    buffer.push({ type: "text-start", id: "t1" });
    buffer.push({ type: "text-delta", id: "t1", delta: "he" });
    buffer.push({ type: "text-delta", id: "t1", delta: "llo" });
    buffer.push({ type: "text-end", id: "t1" });
    buffer.push({ type: "reasoning-start", id: "r1" });
    buffer.push({ type: "reasoning-delta", id: "r1", delta: "th" });
    buffer.push({ type: "reasoning-delta", id: "r1", delta: "ink" });
    buffer.push({
      type: "tool-input-delta",
      toolCallId: "call1",
      inputTextDelta: '{"a":'
    });
    buffer.push({
      type: "tool-input-delta",
      toolCallId: "call1",
      inputTextDelta: "1}"
    });

    expect(flushed(buffer)).toEqual([
      { type: "text-start", id: "t1" },
      { type: "text-delta", id: "t1", delta: "hello" },
      { type: "text-end", id: "t1" },
      { type: "reasoning-start", id: "r1" },
      { type: "reasoning-delta", id: "r1", delta: "think" },
      {
        type: "tool-input-delta",
        toolCallId: "call1",
        inputTextDelta: '{"a":1}'
      }
    ]);
  });

  it("does not merge across different part ids or delta kinds", () => {
    const buffer = new ReplayChunkBuffer();
    buffer.push({ type: "text-delta", id: "t1", delta: "a" });
    buffer.push({ type: "text-delta", id: "t2", delta: "b" });
    buffer.push({ type: "reasoning-delta", id: "t2", delta: "c" });
    buffer.push({
      type: "tool-input-delta",
      toolCallId: "call1",
      inputTextDelta: "x"
    });
    buffer.push({
      type: "tool-input-delta",
      toolCallId: "call2",
      inputTextDelta: "y"
    });

    expect(flushed(buffer)).toHaveLength(5);
  });

  it("keeps deltas carrying providerMetadata whole", () => {
    const buffer = new ReplayChunkBuffer();
    buffer.push({ type: "text-delta", id: "t1", delta: "a" });
    buffer.push({
      type: "text-delta",
      id: "t1",
      delta: "b",
      providerMetadata: { anthropic: { signature: "s" } }
    });
    buffer.push({ type: "text-delta", id: "t1", delta: "c" });

    expect(flushed(buffer)).toEqual([
      { type: "text-delta", id: "t1", delta: "a" },
      {
        type: "text-delta",
        id: "t1",
        delta: "b",
        providerMetadata: { anthropic: { signature: "s" } }
      },
      { type: "text-delta", id: "t1", delta: "c" }
    ]);
  });

  it("flush is a no-op when empty and resets after delivering", () => {
    const buffer = new ReplayChunkBuffer();
    expect(flushed(buffer)).toEqual([]);
    buffer.push({ type: "text-delta", id: "t1", delta: "a" });
    expect(flushed(buffer)).toHaveLength(1);
    expect(flushed(buffer)).toEqual([]);
  });
});
