/**
 * Tests the WS connect-time snapshot for CLIP_STATE (epic #206, issue #278,
 * spec docs/specs/clip-story-playback.md §3): a client attaching to
 * /ws/productions/:id/controller receives one CLIP_STATE per clip source
 * (mixerInput present in clipPlayerBlockIds), before SNAPSHOT_END, so a
 * reconnecting operator/automation client learns the current clip state without
 * a REST round-trip.
 *
 * Uses the REAL controller plugin against a listening Fastify server with a live
 * `ws` client — the connect handler lives in the plugin, not handleMessage, so
 * it can only be exercised over an actual socket. CouchDB is mocked; a throwaway
 * HTTP server stands in for Strom so the cold-registry restore path
 * (player.getState) is driven deterministically.
 */

import { describe, it, expect, vi, beforeEach, afterEach, afterAll } from 'vitest';
import { WebSocket } from 'ws';
import { createServer, type Server } from 'node:http';
import type { AddressInfo } from 'node:net';
import type { FastifyInstance } from 'fastify';

const productionDocs = new Map<string, Record<string, unknown>>();
const sourceDocs = new Map<string, Record<string, unknown>>();

vi.mock('../db/index.js', () => ({
  getDb: () => ({
    get: vi.fn(async (id: string) => {
      const doc = productionDocs.get(id);
      if (!doc) throw new Error('not_found');
      return doc;
    }),
    insert: vi.fn().mockResolvedValue({ ok: true }),
    find: vi.fn().mockResolvedValue({ docs: [] }),
  }),
  getSourcesDb: () => ({
    get: vi.fn(async (id: string) => {
      const doc = sourceDocs.get(id);
      if (!doc) throw new Error('not_found');
      return doc;
    }),
    insert: vi.fn(),
    find: vi.fn().mockResolvedValue({ docs: [] }),
  }),
  getOutputsDb: () => ({ get: vi.fn(), find: vi.fn().mockResolvedValue({ docs: [] }) }),
  connectDb: vi.fn().mockResolvedValue(undefined),
  isDbReady: vi.fn().mockResolvedValue(true),
  isDbConnected: vi.fn().mockReturnValue(true),
}));

vi.mock('../lib/flow-generator.js', () => ({
  activateStromFlow: vi.fn(),
  deactivateStromFlow: vi.fn(),
}));

vi.mock('../lib/strom-token.js', () => ({
  getStromToken: vi.fn().mockResolvedValue(undefined),
}));

// ---------------------------------------------------------------------------
// Throwaway Strom (drives the cold-registry player.getState restore path)
// ---------------------------------------------------------------------------
let playerState: Record<string, unknown> = { state: 'stopped' };
let playerStatus = 200;
const stromWrites: string[] = [];
const playlistBodies: string[] = [];
const stromServer: Server = createServer((req, res) => {
  const chunks: Buffer[] = [];
  req.on('data', (c: Buffer) => chunks.push(c));
  req.on('end', () => {
    if (req.method !== 'GET') stromWrites.push(`${req.method} ${req.url}`);
    if ((req.url ?? '').endsWith('/player/playlist')) playlistBodies.push(Buffer.concat(chunks).toString('utf8'));
    const isState = (req.url ?? '').endsWith('/player/state');
    res.writeHead(isState ? playerStatus : 200, { 'content-type': 'application/json' });
    if ((req.url ?? '').endsWith('/player/state')) res.end(JSON.stringify(playerState));
    else res.end(JSON.stringify({ success: true }));
  });
});
await new Promise<void>((resolve) => stromServer.listen(0, '127.0.0.1', () => resolve()));
process.env['STROM_URL'] = `http://127.0.0.1:${(stromServer.address() as AddressInfo).port}`;
afterAll(() => stromServer.close());

// Clip URL preflight (issue #351): cueClip now does a real HEAD/GET fetch
// against the clip's resolved URL before touching Strom. Intercept fetch ONLY
// for the fixture clip URL below; everything else (real StromClient traffic
// to the throwaway server above) passes through to the real fetch untouched.
const CLIP_URL = 'https://media.example.com/story-a.mp4';
const CLIP_URL_B = 'https://media.example.com/story-b.mp4';
const realFetch = globalThis.fetch;
vi.spyOn(globalThis, 'fetch').mockImplementation(((input: RequestInfo | URL, init?: RequestInit) => {
  const url = typeof input === 'string' ? input : input instanceof URL ? input.href : input.url;
  if (url === CLIP_URL || url === CLIP_URL_B) return Promise.resolve(new Response(null, { status: 200 }));
  return realFetch(input as never, init);
}) as typeof fetch);
afterAll(() => { globalThis.fetch = realFetch; });

const { buildServer } = await import('../server.js');
const { handleMessage, clearClipStateForProduction } = await import('../ws/controller.js');

const PROD = 'prod-clip-connect';
const FLOW = 'flow-clip-connect';
const BLOCK = 'b-clip-0-connect';

function makeProductionDoc(overrides: Record<string, unknown> = {}) {
  return {
    _id: PROD,
    _rev: '1-abc',
    type: 'production',
    name: 'Clip Connect Test',
    status: 'active',
    stromFlowId: FLOW,
    clipPlayerBlockIds: { video_in_0: BLOCK },
    sources: [{ sourceId: 'src-clip', mixerInput: 'video_in_0' }],
    pipeline: { stromConfig: null, status: 'running' },
    graphics: [],
    macros: [],
    tally: { pgm: null, pvw: null },
    createdAt: '2026-01-01T00:00:00.000Z',
    updatedAt: '2026-01-01T00:00:00.000Z',
    ...overrides,
  };
}

let app: FastifyInstance;

async function connectAndCollect(productionId: string, timeoutMs = 400, query = ''): Promise<Array<Record<string, unknown>>> {
  const { port } = app.server.address() as AddressInfo;
  const ws = new WebSocket(`ws://127.0.0.1:${port}/ws/productions/${productionId}/controller${query}`);
  const messages: Array<Record<string, unknown>> = [];
  await new Promise<void>((resolve, reject) => {
    ws.on('message', (data) => {
      try { messages.push(JSON.parse(data.toString())); } catch { /* ignore */ }
    });
    ws.on('error', reject);
    // Resolve on SNAPSHOT_END (all sync frames sent) or a hard timeout.
    ws.on('message', (data) => {
      try { if ((JSON.parse(data.toString()) as { type?: string }).type === 'SNAPSHOT_END') resolve(); } catch { /* ignore */ }
    });
    ws.on('open', () => setTimeout(resolve, timeoutMs));
  });
  ws.close();
  return messages;
}

beforeEach(async () => {
  vi.clearAllMocks();
  clearClipStateForProduction(PROD);
  playerState = { state: 'stopped' };
  playerStatus = 200;
  stromWrites.length = 0;
  playlistBodies.length = 0;
  productionDocs.clear();
  sourceDocs.clear();
  productionDocs.set(PROD, makeProductionDoc());
  sourceDocs.set('src-clip', {
    _id: 'src-clip',
    type: 'source',
    name: 'Story A',
    address: JSON.stringify({ type: 'url', url: 'https://media.example.com/story-a.mp4' }),
    streamType: 'clip',
    status: 'active',
    createdAt: '2026-01-01T00:00:00.000Z',
    updatedAt: '2026-01-01T00:00:00.000Z',
  });
  app = await buildServer();
  await app.listen({ port: 0, host: '127.0.0.1' });
});

afterEach(async () => {
  await app.close();
});

describe('WS connect snapshot — CLIP_STATE (spec §3)', () => {
  it('restores CLIP_STATE from Strom player.getState on a cold registry', async () => {
    playerState = { state: 'paused', position_ns: 5_000_000_000, duration_ns: 12_000_000_000 };

    const messages = await connectAndCollect(PROD);
    const clip = messages.find((m) => m.type === 'CLIP_STATE');
    const snapshotEnd = messages.find((m) => m.type === 'SNAPSHOT_END');

    expect(clip).toBeDefined();
    expect(clip).toMatchObject({
      type: 'CLIP_STATE',
      mixerInput: 'video_in_0',
      state: 'paused',
      positionMs: 5000,
      durationMs: 12000,
    });
    // CLIP_STATE must be part of the connect snapshot, before SNAPSHOT_END.
    expect(snapshotEnd).toBeDefined();
    expect(messages.indexOf(clip!)).toBeLessThan(messages.indexOf(snapshotEnd!));
  });

  it('reflects a stopped player as CLIP_STATE stopped', async () => {
    playerState = { state: 'stopped', position_ns: 0 };

    const messages = await connectAndCollect(PROD);
    const clip = messages.find((m) => m.type === 'CLIP_STATE');

    expect(clip).toBeDefined();
    expect(clip).toMatchObject({ mixerInput: 'video_in_0', state: 'stopped' });
  });

  it('prefers the in-memory registry (authoritative cued state) over Strom', async () => {
    // Drive the registry to `cued` via a real CLIP_CUE, which Strom's player
    // state (paused/stopped) cannot itself represent. The connect snapshot must
    // echo the tracked `cued`.
    const cueWs = { send: vi.fn() } as unknown as import('@fastify/websocket').WebSocket;
    playerState = { state: 'paused', duration_ns: 8_000_000_000, position_ns: 0 };
    await handleMessage(PROD, cueWs, JSON.stringify({ type: 'CLIP_CUE', mixerInput: 'video_in_0' }), {});

    const messages = await connectAndCollect(PROD);
    const clip = messages.find((m) => m.type === 'CLIP_STATE');

    expect(clip).toBeDefined();
    expect(clip).toMatchObject({ mixerInput: 'video_in_0', state: 'cued' });
  });

  it('restores a persisted cue to CLIP_STATE cued without auto-playing (issue #307 / OQ3)', async () => {
    // A cued clip survives a restart: the cold registry restore path must prefer
    // the persisted cue (ProductionDoc.clipCues) and put it back to `cued` at the
    // cue point, never `playing`.
    productionDocs.set(PROD, makeProductionDoc({
      clipCues: { video_in_0: { clipId: 'src-clip', positionMs: 4000, durationMs: 12000 } },
    }));
    // Strom would report the re-cued player as paused/ready; the restore must
    // still surface `cued`, not the raw Strom state.
    playerState = { state: 'paused', position_ns: 4_000_000_000, duration_ns: 12_000_000_000 };

    const messages = await connectAndCollect(PROD);
    const clip = messages.find((m) => m.type === 'CLIP_STATE');

    expect(clip).toBeDefined();
    expect(clip).toMatchObject({ mixerInput: 'video_in_0', state: 'cued', clipId: 'src-clip', positionMs: 4000 });
    expect(clip!.state).not.toBe('playing');
  });

  it('restore re-cues the persisted clip source, not the assignment (OL-19)', async () => {
    sourceDocs.set('src-clip-b', { ...sourceDocs.get('src-clip'), _id: 'src-clip-b', address: JSON.stringify({ type: 'url', url: CLIP_URL_B }) });
    productionDocs.set(PROD, makeProductionDoc({
      clipCues: { video_in_0: { clipId: 'src-clip-b', positionMs: 0, durationMs: 12000 } },
    }));
    playerState = { state: 'paused', position_ns: 0, duration_ns: 12_000_000_000 };

    const messages = await connectAndCollect(PROD);
    expect(messages.find((m) => m.type === 'CLIP_STATE')).toMatchObject({ state: 'cued', clipId: 'src-clip-b' });
    expect(JSON.parse(playlistBodies[0]!)).toEqual({ files: [CLIP_URL_B] });
  });

  it('restore falls back to the assigned default when the persisted source was deleted (OL-19)', async () => {
    productionDocs.set(PROD, makeProductionDoc({
      clipCues: { video_in_0: { clipId: 'src-deleted', positionMs: 0, durationMs: 12000 } },
    }));
    playerState = { state: 'paused', position_ns: 0, duration_ns: 12_000_000_000 };

    const messages = await connectAndCollect(PROD);
    expect(messages.find((m) => m.type === 'CLIP_STATE')).toMatchObject({ state: 'cued', clipId: 'src-clip' });
    expect(JSON.parse(playlistBodies[0]!)).toEqual({ files: [CLIP_URL] });
  });

  it('a watch-only connection reports live state and leaves the persisted cue for the operator', async () => {
    productionDocs.set(PROD, makeProductionDoc({
      clipCues: { video_in_0: { clipId: 'src-clip', positionMs: 4000, durationMs: 12000 } },
    }));
    playerState = { state: 'paused', position_ns: 4_000_000_000, duration_ns: 12_000_000_000 };

    const watcher = await connectAndCollect(PROD, 400, '?mode=watch');
    expect(watcher.find((m) => m.type === 'CLIP_STATE')).toMatchObject({ mixerInput: 'video_in_0', state: 'paused' });
    expect(stromWrites).toEqual([]);

    const operator = await connectAndCollect(PROD);
    expect(operator.find((m) => m.type === 'CLIP_STATE')).toMatchObject({ mixerInput: 'video_in_0', state: 'cued', clipId: 'src-clip' });
    expect(stromWrites.length).toBeGreaterThan(0);
  });

  it('emits no CLIP_STATE for a production with no clip sources', async () => {
    productionDocs.set(PROD, makeProductionDoc({ clipPlayerBlockIds: undefined }));

    const messages = await connectAndCollect(PROD);
    expect(messages.find((m) => m.type === 'CLIP_STATE')).toBeUndefined();
    expect(messages.find((m) => m.type === 'SNAPSHOT_END')).toBeDefined();
  });
});

describe('reconnect re-cue beside operator commands', () => {
  const ws = { send: vi.fn() } as unknown as import('@fastify/websocket').WebSocket;
  let release: () => void;
  let interceptor: typeof fetch;

  /** Holds the preflight of `url` open until `release` is called. */
  function hold(url: string) {
    interceptor = globalThis.fetch;
    const answer = new Promise<void>((resolve) => { release = resolve; });
    const held = vi.fn();
    globalThis.fetch = (async (input: RequestInfo | URL, init?: RequestInit) => {
      if (String(input) === url) { held(); await answer; }
      return interceptor(input, init);
    }) as typeof fetch;
    return held;
  }
  afterEach(() => { globalThis.fetch = interceptor; });

  beforeEach(() => {
    productionDocs.set(PROD, makeProductionDoc({ clipCues: { video_in_0: { clipId: 'src-clip' } } }));
    sourceDocs.set('src-b', { ...sourceDocs.get('src-clip')!, _id: 'src-b', address: JSON.stringify({ type: 'url', url: CLIP_URL_B }) });
    playerState = { state: 'paused', duration_ns: 12_000_000_000, position_ns: 0 };
  });

  it('does not drop an operator cue that is still waiting', async () => {
    const held = hold(CLIP_URL_B);
    const cue = handleMessage(PROD, ws, JSON.stringify({ type: 'CLIP_CUE', mixerInput: 'video_in_0', clipId: 'src-b' }), {});
    await vi.waitFor(() => expect(held).toHaveBeenCalled());
    await connectAndCollect(PROD);
    release();
    await cue;
    expect(playlistBodies.at(-1)).toContain(CLIP_URL_B);
  });

  it('gives way to an operator command sent while it waits', async () => {
    const held = hold(CLIP_URL);
    const connected = connectAndCollect(PROD, 2000);
    await vi.waitFor(() => expect(held).toHaveBeenCalled());
    await handleMessage(PROD, ws, JSON.stringify({ type: 'CLIP_STOP', mixerInput: 'video_in_0' }), {});
    stromWrites.length = 0;
    release();
    const messages = await connected;
    expect(playlistBodies).toEqual([]);
    expect(messages.filter((m) => m.type === 'CLIP_STATE' && m.state === 'error')).toEqual([]);
    // The socket still learns the slot's state.
    expect(messages.some((m) => m.type === 'CLIP_STATE')).toBe(true);
    expect(messages.some((m) => m.type === 'SNAPSHOT_END')).toBe(true);
  });

  it('sends the socket what a REST cue recorded while the re-cue waited', async () => {
    const held = hold(CLIP_URL);
    const connected = connectAndCollect(PROD, 2000);
    await vi.waitFor(() => expect(held).toHaveBeenCalled());
    const res = await app.inject({ method: 'POST', url: `/api/v1/productions/${PROD}/clips/video_in_0/cue`, payload: { clipId: 'src-b' } });
    expect(res.statusCode).toBe(200);
    release();
    const messages = await connected;
    expect(messages.filter((m) => m.type === 'CLIP_STATE').at(-1)).toMatchObject({ state: 'cued', clipId: 'src-b' });
  });

  it('waits at most 5 s for the clip URL whatever the operator limit is', async () => {
    const { config } = await import('../config.js');
    const was = config.clipPreflightTimeoutMs;
    Object.assign(config, { clipPreflightTimeoutMs: 60_000 });
    const timeout = vi.spyOn(AbortSignal, 'timeout');
    interceptor = globalThis.fetch;
    try {
      await connectAndCollect(PROD);
      expect(timeout).toHaveBeenCalledWith(5000);
      expect(timeout).not.toHaveBeenCalledWith(60_000);
      await handleMessage(PROD, ws, JSON.stringify({ type: 'CLIP_CUE', mixerInput: 'video_in_0' }), {});
      expect(timeout).toHaveBeenCalledWith(60_000);
    } finally {
      timeout.mockRestore();
      Object.assign(config, { clipPreflightTimeoutMs: was });
    }
  });
});

describe('first operator connect with a persisted cue (server restart or new pipeline)', () => {
  const cue = { video_in_0: { clipId: 'src-clip', positionMs: 2000, durationMs: 12_000 } };
  const loaded = (state: string, positionMs: number) => ({
    state,
    position_ns: positionMs * 1e6,
    duration_ns: 12_000_000_000,
    current_file: CLIP_URL,
    playlist: [CLIP_URL],
  });
  const clipState = async () =>
    (await connectAndCollect(PROD)).find((m) => m.type === 'CLIP_STATE');

  beforeEach(() => {
    productionDocs.set(PROD, makeProductionDoc({ clipCues: cue }));
  });

  it.each([
    ['playing', 8000, true, 'playing'],
    ['paused', 8000, true, 'paused'],
    ['paused', 2700, false, 'cued'],
    ['stopped', 12_000, true, 'completed'],
  ])('leaves a loaded player alone: %s at %i ms, played %s, reads as %s', async (state, positionMs, played, expected) => {
    if (played) productionDocs.set(PROD, makeProductionDoc({ clipCues: { video_in_0: { ...cue.video_in_0, played } } }));
    playerState = loaded(state, positionMs);
    expect(await clipState()).toMatchObject({ state: expected, clipId: 'src-clip', positionMs });
    expect(stromWrites.filter((w) => w.includes('/player/'))).toEqual([]);
  });

  it('cues an empty player, without playing it', async () => {
    playerState = { state: 'stopped', duration_ns: 12_000_000_000, playlist: [] };
    // The player reports a duration once the cue has loaded it.
    expect(await clipState()).toMatchObject({ state: 'cued', clipId: 'src-clip', positionMs: 2000 });
    expect(playlistBodies).toEqual([JSON.stringify({ files: [CLIP_URL] })]);
    expect(stromWrites.some((w) => w.endsWith('/player/control') || w.endsWith('/player/seek'))).toBe(true);
  });

  it('writes nothing when the player cannot be read, and tries again on the next connect', async () => {
    playerStatus = 500;
    // Waits out the retries: a connect during them leaves the slot to the first socket.
    expect((await connectAndCollect(PROD, 3000)).find((m) => m.type === 'CLIP_STATE')).toBeUndefined();
    expect(stromWrites.filter((w) => w.includes('/player/'))).toEqual([]);
    playerStatus = 200;
    playerState = loaded('playing', 8000);
    expect(await clipState()).toMatchObject({ state: 'playing' });
  });
});
