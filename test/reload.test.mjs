// A page reloaded just as an answer finishes. The server saves the message
// (onFinish) a moment before the run's end event goes out, and the page
// loads its messages a moment before it reconnects, so a reload can fall
// between any two of those steps. These tests drive the AI SDK's own chat
// class, as useChat does, and check that the answer shows exactly once.
import { test } from 'node:test';
import assert from 'node:assert/strict';
import { AbstractChat, streamText, simulateReadableStream } from 'ai';
import * as aiTest from 'ai/test';
import { HibiraChatTransport } from '../index.js';
import { publishUIMessageStream } from '../server.js';
import { createBus } from './bus.mjs';

const MockModel = aiTest.MockLanguageModelV4 ?? aiTest.MockLanguageModelV3 ?? aiTest.MockLanguageModelV2;
const finish = aiTest.MockLanguageModelV2 && !aiTest.MockLanguageModelV3
  ? { type: 'finish', finishReason: 'stop', usage: { inputTokens: 1, outputTokens: 1, totalTokens: 2 } }
  : { type: 'finish', finishReason: { unified: 'stop', raw: 'stop' }, usage: { inputTokens: { total: 1 }, outputTokens: { total: 1 } } };

const words = Array.from({ length: 12 }, (_, i) => `word${i} `);
const answer = words.join('');
const sleep = (ms) => new Promise((r) => setTimeout(r, ms));

function model() {
  return new MockModel({
    doStream: async () => ({
      stream: simulateReadableStream({
        chunkDelayInMs: 2,
        chunks: [{ type: 'text-start', id: 't1' }, ...words.map((w) => ({ type: 'text-delta', id: 't1', delta: w })), { type: 'text-end', id: 't1' }, finish],
      }),
    }),
  });
}

// What useChat keeps: the message list, as the framework bindings do.
class Chat extends AbstractChat {
  constructor(init) {
    const state = {
      status: 'ready',
      error: undefined,
      messages: init.messages ?? [],
      pushMessage: (m) => void (state.messages = [...state.messages, m]),
      popMessage: () => void (state.messages = state.messages.slice(0, -1)),
      replaceMessage: (i, m) => void (state.messages = [...state.messages.slice(0, i), m, ...state.messages.slice(i + 1)]),
      snapshot: (v) => structuredClone(v),
    };
    super({ ...init, state });
  }
}

const textOf = (m) => m.parts.filter((p) => p.type === 'text').map((p) => p.text).join('');
const shape = (chat) => chat.messages.map((m) => `${m.role}:${m.role === 'assistant' ? textOf(m) : ''}`);

// The README's server: the route answers at once, the run is published in
// the background, and onFinish saves the chat. `ids: false` leaves out
// generateMessageId, as the 0.1.0 README did.
function app({ ids = true } = {}) {
  const bus = createBus();
  const storage = new Map();
  const runs = [];
  let saved;
  const whenSaved = new Promise((r) => (saved = r));
  let n = 0;
  const fetch = async (_url, init) => {
    const { id, messages, runId } = JSON.parse(init.body);
    const result = streamText({ model: model(), prompt: 'hi' });
    runs.push(
      publishUIMessageStream(bus.server, {
        chatId: id,
        runId,
        stream: result.toUIMessageStream({
          originalMessages: messages,
          ...(ids ? { generateMessageId: () => `answer-${++n}` } : {}),
          onFinish: async ({ messages }) => {
            storage.set(id, structuredClone(messages));
            saved();
          },
        }),
      }),
    );
    return new Response(JSON.stringify({ runId }), { status: 202 });
  };
  const open = (id, messages, options) => new Chat({ id, messages: structuredClone(messages ?? []), transport: new HibiraChatTransport({ pusher: bus.client(), fetch, ...options }) });
  return { bus, storage, runs, whenSaved, open };
}

// Hold the run's end event back until release() is called.
function holdEnd(bus) {
  let release;
  const held = new Promise((r) => (release = r));
  bus.server.gate = (_channel, _event, data) => (data.d ? held : undefined);
  return release;
}

test('reload after the save but before the end event: the answer shows once', async () => {
  const { bus, storage, runs, whenSaved, open } = app();
  const release = holdEnd(bus);
  const first = open('c1');
  const sending = first.sendMessage({ text: 'hi' });
  await whenSaved;

  const reloaded = open('c1', storage.get('c1'));
  assert.deepEqual(shape(reloaded), ['user:', `assistant:${answer}`]);
  const resuming = reloaded.resumeStream();
  await sleep(30);
  release();
  await Promise.all([resuming, sending, ...runs]);
  assert.deepEqual(shape(reloaded), ['user:', `assistant:${answer}`]);
  assert.equal(reloaded.messages[1].id, 'answer-1');
  assert.equal(reloaded.status, 'ready');
});

test('messages loaded before the save, reconnect after the end event: the answer is not missing', async () => {
  const { runs, storage, open } = app();
  const first = open('c2');
  const sending = first.sendMessage({ text: 'hi' });
  await sleep(5);
  const loadedEarly = structuredClone(first.messages.filter((m) => m.role === 'user'));
  await sending;
  await Promise.all(runs);
  assert.equal(storage.get('c2').length, 2);

  const reloaded = open('c2', loadedEarly);
  await reloaded.resumeStream();
  assert.deepEqual(shape(reloaded), ['user:', `assistant:${answer}`]);
  assert.equal(reloaded.messages[1].id, 'answer-1');
});

test('reload right after the end event, with the saved answer: still once', async () => {
  const { runs, storage, open } = app();
  const first = open('c3');
  await first.sendMessage({ text: 'hi' });
  await Promise.all(runs);

  const reloaded = open('c3', storage.get('c3'));
  await reloaded.resumeStream();
  assert.deepEqual(shape(reloaded), ['user:', `assistant:${answer}`]);
  assert.equal(reloaded.status, 'ready');
});

test('a finished run is replayed only when it names its message and ended a moment ago', async () => {
  const noIds = app({ ids: false });
  const a = noIds.open('c4');
  await a.sendMessage({ text: 'hi' });
  await Promise.all(noIds.runs);
  const t = new HibiraChatTransport({ pusher: noIds.bus.client() });
  assert.equal(await t.reconnectToStream({ chatId: 'c4' }), null, 'no message id: a replay could not be matched to the saved answer');

  const withIds = app();
  const b = withIds.open('c5');
  await b.sendMessage({ text: 'hi' });
  await Promise.all(withIds.runs);
  const off = new HibiraChatTransport({ pusher: withIds.bus.client(), finishedSeconds: 0 });
  assert.equal(await off.reconnectToStream({ chatId: 'c5' }), null, 'finishedSeconds: 0 turns the replay off');
  await sleep(1100);
  const late = new HibiraChatTransport({ pusher: withIds.bus.client(), finishedSeconds: 1 });
  assert.equal(await late.reconnectToStream({ chatId: 'c5' }), null, 'ended longer ago than finishedSeconds');
  const soon = new HibiraChatTransport({ pusher: withIds.bus.client(), finishedSeconds: 30 });
  const stream = await soon.reconnectToStream({ chatId: 'c5' });
  assert.ok(stream, 'ended within finishedSeconds');
  await stream.cancel();
});
