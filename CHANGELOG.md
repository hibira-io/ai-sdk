# Changelog

## 0.1.1

- Fixed: a page reloaded just as an answer finished could show that answer twice. The README's server sample saved the answer without a message id, so the reloaded page could not match the last events from the channel to the saved copy. The sample now passes `generateMessageId`. If you copied the earlier sample, add it to `toUIMessageStream()` and keep the ids in your storage.
- Fixed: a page that loaded its messages just before the answer was saved, and reconnected just after the run ended, missed the answer until the next reload. `reconnectToStream` now also replays a run that ended in the last 15 seconds (`finishedSeconds`), when the run names its message.

## 0.1.0

- `HibiraChatTransport`: a `ChatTransport` for `useChat()` (AI SDK 5, 6 and 7) that reads answers from a Hibira channel. Answers stream to every tab and device on the chat, a dropped connection catches up from channel history, and `useChat({ resume: true })` picks up an answer that is still being written after a reload.
- `publishUIMessageStream()` (`@hibira-io/ai-sdk/server`): sends a UI message stream to the chat's channel. It merges text and reasoning deltas, so 126 chunks went out as 26 events in the end-to-end test, and it keeps every event under the plan's message size limit by splitting large chunks.
