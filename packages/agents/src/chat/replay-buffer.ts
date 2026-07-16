import type { UIMessageChunk } from "ai";

/**
 * Coalesces a resumed stream's replayed chunk burst into one compact batch.
 *
 * On reconnect the server re-sends every stored chunk of the active turn
 * back-to-back, each frame marked `replay: true`, and closes the burst with
 * `replayComplete` (stream still live) or `done` (stream finalized). If the
 * transport forwards each replayed chunk to the UI-message stream
 * individually, chat state is rebuilt per chunk; a long turn's replay
 * outpaces React's commit loop and trips its nested-update guard —
 * "Maximum update depth exceeded" (#1913) — and the already-streamed text
 * visibly re-types.
 *
 * Buffering the burst and merging consecutive deltas reduces the replayed
 * prefix to roughly one chunk per message part, so applying it is O(parts)
 * rather than O(chunks). Only adjacent deltas of the same part are merged —
 * ordering across parts is preserved exactly — and deltas carrying
 * `providerMetadata` are kept whole so no metadata is dropped.
 */
export class ReplayChunkBuffer {
  private chunks: UIMessageChunk[] = [];

  get isEmpty(): boolean {
    return this.chunks.length === 0;
  }

  push(chunk: UIMessageChunk): void {
    const prev = this.chunks[this.chunks.length - 1];
    if (prev) {
      if (
        chunk.type === "tool-input-delta" &&
        prev.type === "tool-input-delta" &&
        prev.toolCallId === chunk.toolCallId
      ) {
        prev.inputTextDelta += chunk.inputTextDelta;
        return;
      }
      if (
        chunk.type === "text-delta" &&
        prev.type === "text-delta" &&
        prev.id === chunk.id &&
        prev.providerMetadata === undefined &&
        chunk.providerMetadata === undefined
      ) {
        prev.delta += chunk.delta;
        return;
      }
      if (
        chunk.type === "reasoning-delta" &&
        prev.type === "reasoning-delta" &&
        prev.id === chunk.id &&
        prev.providerMetadata === undefined &&
        chunk.providerMetadata === undefined
      ) {
        prev.delta += chunk.delta;
        return;
      }
    }
    this.chunks.push(chunk);
  }

  /** Enqueue the buffered batch in order and reset the buffer. */
  flush(controller: ReadableStreamDefaultController<UIMessageChunk>): void {
    if (this.chunks.length === 0) return;
    const batch = this.chunks;
    this.chunks = [];
    for (const chunk of batch) {
      controller.enqueue(chunk);
    }
  }
}
