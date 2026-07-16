---
"agents": patch
---

fix(chat): batch resumed-stream replay bursts instead of re-streaming them chunk-by-chunk (#1913). On reconnect the server replays every stored chunk of the active turn back-to-back; forwarding each replayed chunk into the UI-message stream rebuilds chat state per chunk, and a long turn's replay outpaces React's commit loop until it throws "Maximum update depth exceeded" — surfacing a false terminal error mid-turn while the server-side turn is healthy. The WebSocket transport's resume and tool-continuation streams now buffer `replay: true` chunks, merge consecutive text/reasoning/tool-input deltas per part, and deliver the compacted batch once at the replay boundary (`replayComplete`, `done`, or the first live chunk). This also stops the already-streamed text from visibly re-typing after a reconnect.
