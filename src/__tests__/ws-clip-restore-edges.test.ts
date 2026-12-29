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
let failReads = 0; let hold = ''; let held: Array<() => void> = []; const reads: string[] = []; let gotoMs = 0; const writes: string[] = [];
const strom = createServer((req, res) => {
  let b = ''; req.on('data', (c) => (b += c)); req.on('end', async () => {
    const url = req.url ?? ''; const json = (s: number, j: unknown) => { res.writeHead(s, { 'content-type': 'application/json' }); res.end(JSON.stringify(j)); };
    if (url.includes('/player/')) reads.push(`${req.method} ${url.split('/player/')[1]}`);
    if (hold && url.endsWith(hold)) { hold = ''; await new Promise<void>((r) => held.push(r)); }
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
async function connect(query = '') {
  const ws = new WebSocket(`ws://127.0.0.1:${(app.server.address() as AddressInfo).port}/ws/productions/${P}/controller${query}`); socks.push(ws);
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
  P = `clip-edge-${++n}`; Object.assign(p, { files: [], paused: false, ended: false, pos: 0, broken: '' }); failReads = 0; hold = ''; held = []; reads.length = 0; gotoMs = 0; writes.length = 0; db.failInserts = false;
  db.docs.set(P, { _id: P, _rev: '1-x', type: 'production', name: 'p', status: 'active', stromFlowId: 'f1', clipPlayerBlockIds: { video_in_0: 'b0' }, sources: [{ sourceId: 'a', mixerInput: 'video_in_0' }], graphics: [], macros: [], tally: { pgm: null, pvw: null }, pipeline: { status: 'running' } });
  for (const [id, url] of [['a', A], ['b', B]]) db.sources.set(id!, { _id: id, _rev: '1-x', type: 'source', name: id, streamType: 'clip', status: 'active', address: JSON.stringify({ type: 'url', url }) });
  vi.spyOn(console, 'warn').mockImplementation(() => {});
  app = await buildServer(); await app.listen({ port: 0, host: '127.0.0.1' });
});
afterEach(async () => {
  hold = ''; for (const release of held) release(); await sleep(1200);
  for (const s of socks.splice(0)) s.close(); clearClipStateForProduction(P); await app.close(); vi.restoreAllMocks(); });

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
    // Neither was told of the load's passing `playing`, and the player was loaded once.
    expect([...one.frames, ...two.frames].filter((f) => f.type === 'CLIP_STATE' && f.state === 'playing')).toEqual([]);
    expect(writes.filter((w) => w.startsWith('playlist'))).toHaveLength(1);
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

const until = async (c: () => boolean, ms = 3000) => { const t = Date.now(); while (!c()) { if (Date.now() - t > ms) return false; await sleep(5); } return true; };

describe('an operator command overtakes the restore while it reads the player', () => {
  // The operator, or an automatic switcher, cues B while the first read is refused.
  it.each([['empty', []], ['holding A parked', [A]]])('one failed read, player %s: a Cue of B is kept', async (_n, files) => {
    setCue(deployed); p.files = files as string[]; p.paused = files.length > 0; failReads = 1;
    const op = await connect();
    expect(await until(() => reads.some((r) => r.endsWith('state')))).toBe(true);
    const cue = await op.say({ type: 'CLIP_CUE', mixerInput: 'video_in_0', clipId: 'b' });
    expect(cue.type).toBe('ACK');
    await op.done; await sleep(700);
    const later = await connect(); await later.done;
    expect({ holds: p.files[0], saved: db.docs.get(P).clipCues.video_in_0.clipId, shown: later.clip()?.clipId }).toEqual({ holds: B, saved: 'b', shown: 'b' });
  });
  it('no failure, B still loading when the read answers late: a Cue of B is kept', async () => {
    setCue(deployed); p.files = [A]; p.paused = true; hold = '/player/state';
    const op = await connect();
    await until(() => held.length > 0);
    expect((await op.say({ type: 'CLIP_CUE', mixerInput: 'video_in_0', clipId: 'b' })).type).toBe('ACK');
    held.splice(0).forEach((r) => r());
    await op.done; await sleep(700);
    expect({ holds: p.files[0], saved: db.docs.get(P).clipCues.video_in_0.clipId }).toEqual({ holds: B, saved: 'b' });
  });
});

describe('Cue B then Play during the restore', () => {
  it('one failed read: the clip that plays is B', async () => {
    setCue(deployed); failReads = 1;
    const op = await connect(); await until(() => reads.some((r) => r.endsWith('state')));
    expect((await op.say({ type: 'CLIP_CUE', mixerInput: 'video_in_0', clipId: 'b' })).type).toBe('ACK');
    await sleep(400); // the operator presses Play a moment later
    expect((await op.say({ type: 'CLIP_PLAY', mixerInput: 'video_in_0' })).type).toBe('ACK');
    await op.done; await sleep(300);
    expect({ state: st(), holds: p.files[0] }).toEqual({ state: 'playing', holds: B });
  });
});

describe('a restore that is slow or stuck', () => {
  it('a watcher connecting while an operator restore loads the clip (2.5 s) is not held', async () => {
    setCue(deployed); gotoMs = 2500;
    await connect(); await until(() => reads.some((r) => r.endsWith('goto')));
    const w = await connect('?mode=watch');
    expect(await until(() => w.frames.some((f) => f.type === 'SNAPSHOT_END'), 1000)).toBe(true);
  });
  it('a Strom call that never answers for the first socket does not hold up a second operator', async () => {
    setCue(deployed); hold = '/goto';
    const one = await connect(); expect(await until(() => held.length > 0)).toBe(true);
    one.ws.close(); await sleep(50); // the operator reloads the page
    const two = await connect();
    expect(await until(() => two.frames.some((f) => f.type === 'SNAPSHOT_END'), 4000)).toBe(true);
  });
  it('with no cue, the same for the live read', async () => {
    setCue(); hold = '/player/state';
    const one = await connect(); expect(await until(() => held.length > 0)).toBe(true);
    one.ws.close(); await sleep(50);
    const two = await connect();
    expect(await until(() => two.frames.some((f) => f.type === 'SNAPSHOT_END'), 4000)).toBe(true);
  });
  it('a watcher whose read hangs does not hold up an operator', async () => {
    setCue(deployed); hold = '/player/state';
    const one = await connect('?mode=watch'); expect(await until(() => held.length > 0)).toBe(true);
    const two = await connect();
    expect(await until(() => two.frames.some((f) => f.type === 'SNAPSHOT_END'), 4000)).toBe(true);
  });
  it('a failed restore holds up neither of two operators', async () => {
    setCue(deployed); p.broken = A;
    const one = await connect(); const two = await connect();
    expect(await until(() => [one, two].every((c) => c.frames.some((f) => f.type === 'SNAPSHOT_END')), 4000)).toBe(true);
  });
  it('a deactivation during a failed read, then a new pipeline: the clip is cued in the new player', async () => {
    setCue(deployed); p.files = [A]; p.paused = true; failReads = 1;
    const one = await connect(); await until(() => reads.length > 0);
    clearClipStateForProduction(P); // what deactivation calls
    await one.done; await sleep(700); one.ws.close(); await sleep(50);
    Object.assign(p, { files: [], paused: false, ended: false, pos: 0 }); // the next activation's player
    db.docs.set(P, { ...db.docs.get(P), stromFlowId: 'f2' });
    const two = await connect(); await two.done;
    expect(p.files).toEqual([A]);
  });
});
