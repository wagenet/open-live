/**
 * `values.start_muted` builds the audio mixer with MAIN muted.
 *
 * Strom client and CouchDB are mocked — no real services required.
 */

import { describe, it, expect, vi } from 'vitest';
import { buildServer } from '../server.js';
import { activateStromFlow } from '../lib/flow-generator.js';

const mockGet = vi.hoisted(() => vi.fn());
const mockInsert = vi.hoisted(() => vi.fn());

vi.mock('../db/index.js', () => ({
  getDb: () => ({ get: mockGet, insert: mockInsert, find: vi.fn().mockResolvedValue({ docs: [] }) }),
  getSourcesDb: () => ({ get: vi.fn() }),
  getOutputsDb: () => ({ get: vi.fn() }),
  getGraphicsDb: () => ({ get: vi.fn() }),
  connectDb: vi.fn().mockResolvedValue(undefined),
  isDbReady: vi.fn().mockResolvedValue(true),
  isDbConnected: vi.fn().mockReturnValue(true),
}));

const production = (values: Record<string, unknown>) => ({
  _id: 'prod-muted', _rev: '1-a', type: 'production', name: 'Muted', status: 'inactive', sources: [], values,
  pipeline: { stromConfig: null, status: 'stopped' }, graphics: [], macros: [], tally: { pgm: null, pvw: null },
  createdAt: '2026-01-01T00:00:00.000Z', updatedAt: '2026-01-01T00:00:00.000Z',
});

async function builtMainMute(values: Record<string, unknown>): Promise<unknown> {
  let flow: Record<string, unknown> = {};
  const strom = {
    flows: {
      create: vi.fn().mockImplementation(async (f: Record<string, unknown>) => { flow = f; return { flow: { id: 'flow-1' } }; }),
      start: vi.fn().mockResolvedValue({}),
      delete: vi.fn().mockResolvedValue({}),
    },
  };
  await activateStromFlow(production(values) as never, strom as never);
  const mixer = (flow['blocks'] as Array<Record<string, unknown>>)
    .find((b) => b['block_definition_id'] === 'builtin.mixer')!;
  return (mixer['properties'] as Record<string, unknown>)['main_mute'];
}

describe('values.start_muted', () => {
  it('builds the audio mixer with MAIN muted, from a boolean or an imported string', async () => {
    expect(await builtMainMute({ start_muted: true })).toBe(true);
    expect(await builtMainMute({ start_muted: 'true' })).toBe(true);
  });

  it('leaves MAIN as the template has it otherwise', async () => {
    expect(await builtMainMute({})).toBeUndefined();
    expect(await builtMainMute({ start_muted: false })).toBeUndefined();
  });

  it('refuses a start_muted that is not a boolean on update', async () => {
    mockGet.mockResolvedValue(production({}));
    const app = await buildServer();
    const res = await app.inject({ method: 'PATCH', url: '/api/v1/productions/prod-muted', payload: { values: { start_muted: 'yes' } } });
    expect(res.statusCode).toBe(400);
    expect(mockInsert).not.toHaveBeenCalled();
  });
});
