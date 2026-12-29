/**
 * Clip restore on connect where the player is not in the state the persisted cue
 * suggests: it holds another or an unloaded file, two sockets connect during one
 * re-cue, or a read fails. The fake Strom player derives its state as Strom's does.
 */
import { describe, it, expect, vi, beforeEach, afterEach, afterAll } from 'vitest';
import { WebSocket } from 'ws';
import { createServer } from 'node:http';
import type { AddressInfo } from 'node:net';
import type { FastifyInstance } from 'fastify';

const db = vi.hoisted(() => ({ docs: new Map<string, any>(), sources: new Map<string, any>(), failInserts: false }));
vi.mock('../db/index.js', () => {
  const store = (m: Map<string, any>) => () => ({
    get: async (id: string) => { const d = m.get(id); if (!d) throw new Error('not_found'); return structuredClone(d); },
    insert: async (d: any) => {
      if (db.failInserts) throw new Error('db down');
      if (m.get(d._id)?._rev !== d._rev) throw Object.assign(new Error('conflict'), { statusCode: 409 });
      const rev = `${parseInt(d._rev, 10) + 1}-x`; m.set(d._id, structuredClone({ ...d, _rev: rev })); return { ok: true, rev };
    },
    find: async () => ({ docs: [] }),
  });
  return { getDb: store(db.docs), getSourcesDb: store(db.sources), getOutputsDb: store(new Map()), getGuestSessionsDb: store(new Map()), getGuestInvitesDb: store(new Map()),
    connectDb: vi.fn(), isDbReady: vi.fn().mockResolvedValue(true), isDbConnected: vi.fn().mockReturnValue(true) };
});
vi.mock('../lib/flow-generator.js', () => ({ activateStromFlow: vi.fn(), deactivateStromFlow: vi.fn() }));
vi.mock('../lib/strom-token.js', () => ({ getStromToken: vi.fn().mockResolvedValue(undefined) }));

// mediaplayer/state.rs state(): paused, else stopped if ended or empty, else playing.
const p = { files: [] as string[], paused: false, ended: false, pos: 0, broken: '' };
const st = () => (p.paused ? 'paused' : p.ended || !p.files.length ? 'stopped' : 'playing');
let failReads = 0; let gotoMs = 0; const writes: string[] = [];
const strom = createServer((req, res) => {
  let b = ''; req.on('data', (c) => (b += c)); req.on('end', async () => {
    const url = req.url ?? ''; const json = (s: number, j: unknown) => { res.writeHead(s, { 'content-type': 'application/json' }); res.end(JSON.stringify(j)); };
    if (url.endsWith('/player/state')) {
      if (failReads > 0) { failReads--; return json(500, { error: 'busy' }); }
      const loaded = p.files.length && p.files[0] !== p.broken;
      return json(200, { state: st(), playlist: p.files, current_file: p.files[0], ...(loaded ? { position_ns: p.pos * 1e6, duration_ns: 12e9 } : {}) });
    }
    if (req.method !== 'GET' && url.includes('/player/')) {
      const body = b ? JSON.parse(b) : {}; writes.push(`${url.split('/player/')[1]} ${b}`);
      if (url.endsWith('/playlist')) { p.files = body.files; p.ended = false; }
      if (url.endsWith('/goto')) { p.paused = false; p.ended = false; p.pos = 700; await new Promise((r) => setTimeout(r, gotoMs)); }
      if (url.endsWith('/control')) { if (body.action === 'play') { p.paused = false; p.ended = false; } else { p.paused = true; if (body.action === 'stop') p.pos = 0; } }
      if (url.endsWith('/seek')) p.pos = body.position_ns / 1e6;
    }
    return json(200, { success: true });
  });
});
await new Promise<void>((r) => strom.listen(0, '127.0.0.1', () => r()));
process.env['STROM_URL'] = `http://127.0.0.1:${(strom.address() as AddressInfo).port}`;
process.env['CLIP_CUE_READY_TIMEOUT_MS'] = '300';
afterAll(() => { strom.close(); });
const A = 'https://media.example.com/a.mp4', B = 'https://media.example.com/b.mp4';
const real = globalThis.fetch;
globalThis.fetch = (async (i: any, o: any) => (String(i?.url ?? i).startsWith('https://media.example.com') ? new Response(null, { status: 200 }) : real(i, o))) as typeof fetch;
afterAll(() => { globalThis.fetch = real; });
const { buildServer } = await import('../server.js');
const { clearClipStateForProduction } = await import('../ws/controller.js');

let app: FastifyInstance; let n = 0; let P = ''; const socks: WebSocket[] = [];
const sleep = (ms: number) => new Promise((r) => setTimeout(r, ms));
async function connect() {
  const ws = new WebSocket(`ws://127.0.0.1:${(app.server.address() as AddressInfo).port}/ws/productions/${P}/controller`); socks.push(ws);
  const frames: any[] = []; let ready!: () => void; const done = new Promise<void>((r) => { ready = r; });
  ws.on('message', (d) => { const f = JSON.parse(String(d)); frames.push(f); if (f.type === 'SNAPSHOT_END') ready(); });
  await new Promise((r, j) => { ws.on('open', r); ws.on('error', j); });
  const say = async (m: object) => { const cmdId = `c${++n}`; ws.send(JSON.stringify({ ...m, cmdId }));
    for (let i = 0; i < 400; i++) { const a = frames.find((f) => f.cmdId === cmdId && (f.type === 'NACK' || f.phase === 'executed')); if (a) return a; await sleep(5); } throw new Error('no answer'); };
  return { ws, frames, done, say, clip: () => frames.filter((f) => f.type === 'CLIP_STATE').at(-1) };
}
const restart = async () => { for (const s of socks.splice(0)) s.close(); await sleep(50); clearClipStateForProduction(P); };
const setCue = (cue?: object) => db.docs.set(P, { ...db.docs.get(P), clipCues: cue ? { video_in_0: cue } : {} });
beforeEach(async () => {
  P = `clip-edge-${++n}`; Object.assign(p, { files: [], paused: false, ended: false, pos: 0, broken: '' }); failReads = 0; gotoMs = 0; writes.length = 0; db.failInserts = false;
  db.docs.set(P, { _id: P, _rev: '1-x', type: 'production', name: 'p', status: 'active', stromFlowId: 'f1', clipPlayerBlockIds: { video_in_0: 'b0' }, sources: [{ sourceId: 'a', mixerInput: 'video_in_0' }], graphics: [], macros: [], tally: { pgm: null, pvw: null }, pipeline: { status: 'running' } });
  for (const [id, url] of [['a', A], ['b', B]]) db.sources.set(id!, { _id: id, _rev: '1-x', type: 'source', name: id, streamType: 'clip', status: 'active', address: JSON.stringify({ type: 'url', url }) });
  vi.spyOn(console, 'warn').mockImplementation(() => {});
  app = await buildServer(); await app.listen({ port: 0, host: '127.0.0.1' });
});
afterEach(async () => { for (const s of socks.splice(0)) s.close(); clearClipStateForProduction(P); await app.close(); vi.restoreAllMocks(); });

const deployed = { clipId: 'a', positionMs: 0, durationMs: 12000 };

describe('what the player holds is not what the cue names', () => {
  it('after a cue of B that timed out, a restart does not offer B under the name A', async () => {
    const op = await connect(); await op.done;
    expect((await op.say({ type: 'CLIP_CUE', mixerInput: 'video_in_0', clipId: 'a' })).type).toBe('ACK');
    p.broken = B;
    expect((await op.say({ type: 'CLIP_CUE', mixerInput: 'video_in_0', clipId: 'b' })).type).toBe('NACK');
    p.broken = ''; // B finished loading after the limit
    await restart();
    const again = await connect(); await again.done;
    expect({ named: again.clip()?.clipId, holds: p.files[0] }).toEqual({ named: 'a', holds: A });
  });
  it('after a cue of B whose save failed, a restart does not offer B under the name A', async () => {
    const op = await connect(); await op.done;
    await op.say({ type: 'CLIP_CUE', mixerInput: 'video_in_0', clipId: 'a' });
    db.failInserts = true;
    await op.say({ type: 'CLIP_CUE', mixerInput: 'video_in_0', clipId: 'b' });
    db.failInserts = false;
    await restart();
    const again = await connect(); await again.done;
    expect({ named: again.clip()?.clipId, holds: p.files[0] }).toEqual({ named: 'a', holds: A });
  });
  it('does not call a clip that never loaded ready', async () => {
    setCue(deployed); p.files = [A]; p.paused = true; p.broken = A;
    const op = await connect(); await op.done;
    expect(op.clip()?.state).not.toBe('cued');
  });
});

describe('two operators connecting while an empty player is cued', () => {
  it.each([[100, false], [500, false], [100, true]])('second connects %i ms in, played %s', async (at, played) => {
    setCue({ ...deployed, ...(played && { played }) }); gotoMs = 300;
    const one = await connect(); await sleep(at); const two = await connect();
    await Promise.all([one.done, two.done]); await sleep(700);
    expect(st()).toBe('paused');
    expect([one.clip()?.state, two.clip()?.state]).toEqual(['cued', 'cued']);
    expect(db.docs.get(P).clipCues.video_in_0).toBeDefined();
  });
});

describe('one failed player read at connect', () => {
  it.each([['paused'], ['playing']])('leaves the operator a %s clip that can be driven', async (state) => {
    setCue({ ...deployed, played: true }); p.files = [A]; p.paused = state === 'paused'; p.pos = 5000; failReads = 1;
    const op = await connect(); await op.done;
    const play = await op.say({ type: 'CLIP_PLAY', mixerInput: 'video_in_0' });
    const later = await connect(); await later.done;
    expect(play.type).toBe('ACK');
    expect(later.clip()?.state).toBe('playing');
  });
});

describe('the cued source cannot be looked up', () => {
  it('reports a playing clip as it is, without writing to the player or dropping the cue', async () => {
    setCue({ ...deployed, played: true }); p.files = [A]; p.pos = 5000; db.sources.clear();
    const op = await connect(); await op.done;
    expect(op.clip()?.state).toBe('playing');
    expect(writes).toEqual([]);
    expect(db.docs.get(P).clipCues.video_in_0).toBeDefined();
  });
});
