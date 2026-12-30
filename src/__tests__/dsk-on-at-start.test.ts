/**
 * Graphics marked `onAtStart` are turned on right after the flow starts.
 *
 * Strom client and CouchDB are mocked — no real services required.
 */

import { describe, it, expect, vi, beforeEach } from 'vitest';
import { buildServer } from '../server.js';
import { activateStromFlow } from '../lib/flow-generator.js';

const graphicDocs = vi.hoisted(() => new Map<string, Record<string, unknown>>());
const mockGet = vi.hoisted(() => vi.fn());
const mockInsert = vi.hoisted(() => vi.fn());

vi.mock('../db/index.js', () => ({
  getDb: () => ({ get: mockGet, insert: mockInsert, find: vi.fn().mockResolvedValue({ docs: [] }) }),
  getSourcesDb: () => ({ get: vi.fn().mockRejectedValue(Object.assign(new Error('missing'), { statusCode: 404 })) }),
  getOutputsDb: () => ({ get: vi.fn() }),
  getGraphicsDb: () => ({
    get: vi.fn().mockImplementation(async (id: string) => {
      const doc = graphicDocs.get(id);
      if (!doc) throw Object.assign(new Error('missing'), { statusCode: 404 });
      return { ...doc };
    }),
  }),
  connectDb: vi.fn().mockResolvedValue(undefined),
  isDbReady: vi.fn().mockResolvedValue(true),
  isDbConnected: vi.fn().mockReturnValue(true),
}));

vi.mock('../ws/controller.js', () => ({
  default: async () => {},
  clearAudioState: vi.fn(),
  clearPipState: vi.fn(),
  clearFxState: vi.fn(),
}));

function makeStromClient() {
  const flows: Record<string, unknown>[] = [];
  const calls: string[] = [];
  return {
    flows: {
      create: vi.fn().mockImplementation(async (flow: Record<string, unknown>) => {
        flows.push(flow);
        return { flow: { id: 'flow-1' } };
      }),
      start: vi.fn().mockImplementation(async () => { calls.push('start'); }),
      delete: vi.fn().mockResolvedValue({}),
    },
    mixer: {
      toggleDsk: vi.fn().mockImplementation(async (_f: string, _b: string, body: { dsk: number }) => {
        calls.push(`dsk ${body.dsk}`);
        return { dsk: body.dsk, enabled: true, message: '' };
      }),
    },
    captured: flows,
    calls,
  };
}

function makeProduction(overrides: Record<string, unknown> = {}) {
  return {
    _id: 'prod-covered',
    _rev: '1-a',
    type: 'production',
    name: 'Covered',
    status: 'inactive',
    sources: [],
    graphicAssignments: [],
    values: {},
    pipeline: { stromConfig: null, status: 'stopped' },
    graphics: [],
    macros: [],
    tally: { pgm: null, pvw: null },
    createdAt: '2026-01-01T00:00:00.000Z',
    updatedAt: '2026-01-01T00:00:00.000Z',
    ...overrides,
  };
}

beforeEach(() => {
  vi.clearAllMocks();
  graphicDocs.clear();
  graphicDocs.set('gfx', { _id: 'gfx', type: 'graphic', name: 'Slate', url: 'https://example.com/slate.html' });
  mockGet.mockReset();
  mockInsert.mockReset().mockResolvedValue({ ok: true, rev: '2-b' });
});

describe('activateStromFlow — onAtStart', () => {
  it('turns on only the marked layers, after the flow has started', async () => {
    const strom = makeStromClient();
    const result = await activateStromFlow(makeProduction({
      graphicAssignments: [
        { graphicId: 'gfx', dskInput: 'dsk_in_0' },
        { graphicId: 'gfx', dskInput: 'dsk_in_2', onAtStart: true },
        { graphicId: 'gfx', dskInput: 'dsk_in_1', onAtStart: false },
        { graphicId: 'deleted', dskInput: 'dsk_in_3', onAtStart: true },
      ],
    }) as never, strom as never);

    expect(strom.calls).toEqual(['start', 'dsk 3']);
    expect(strom.mixer.toggleDsk).toHaveBeenCalledWith('flow-1', result.mixerBlockId, { dsk: 3, enabled: true });
    expect(result.dskLayersOnAtStart).toEqual([2]);
    expect(result.warnings).toContainEqual(expect.objectContaining({ type: 'graphic-not-on-at-start', dskInput: 'dsk_in_3' }));
  });

  it('stays on air with a warning when Strom refuses the layer', async () => {
    const strom = makeStromClient();
    strom.mixer.toggleDsk.mockRejectedValue(new Error('boom'));
    const result = await activateStromFlow(makeProduction({
      graphicAssignments: [{ graphicId: 'gfx', dskInput: 'dsk_in_0', onAtStart: true }],
    }) as never, strom as never);

    expect(result.flowId).toBe('flow-1');
    expect(result.dskLayersOnAtStart).toBeUndefined();
    expect(result.warnings).toContainEqual(expect.objectContaining({ type: 'graphic-not-on-at-start', dskInput: 'dsk_in_0' }));
    expect(strom.flows.delete).not.toHaveBeenCalled();
  });
});

describe('onAtStart — stored settings', () => {
  it('saves onAtStart on a graphic assignment', async () => {
    mockGet.mockResolvedValue(makeProduction());
    const app = await buildServer();
    const res = await app.inject({
      method: 'POST',
      url: '/api/v1/productions/prod-covered/graphics',
      payload: { graphicId: 'gfx', dskInput: 'dsk_in_0', onAtStart: true },
    });
    expect(res.statusCode).toBe(201);
    expect(mockInsert.mock.calls[0]![0].graphicAssignments).toEqual([{ graphicId: 'gfx', dskInput: 'dsk_in_0', onAtStart: true }]);
  });
});
