// The maker's cancel (src/venue/agara.ts AgaraVenue.cancel) and a 404 reply. A 404 on DELETE /order/v1/orders/{id} is
// not proof the order is gone (docs/AGARA.md, the adapter's conformance table in src/venue-api/agara.ts): the maker
// reads the order and closes it only when the venue shows it terminal. Before this, every 404 was reported as gone,
// so the machine re-planned the market at once and could place a second quote next to one still resting.
// Fake fetch only; no network.
import { test } from 'node:test';
import assert from 'node:assert/strict';
import { mkdtempSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { venueEnv } from '../../../src/mm/run.ts';
import { AgaraVenue } from '../../../src/venue/agara.ts';
import { ENV, opLines } from './helpers.ts';

const ID = '11111111-2222-3333-4444-555555555555';
type Reply = { status: number; body: unknown };
const json = (r: Reply) => new Response(JSON.stringify(r.body), { status: r.status, headers: { 'content-type': 'application/json' } });
const NOT_FOUND: Reply = { status: 404, body: { code: 'ORDER_NOT_FOUND', message: 'not found' } };

/**
 * A venue whose DELETE and GET on /order/v1/orders/{ID} answer from two scripts, one reply per call (the last one
 * repeats). Returns what `cancel([ID])` reports as gone and the calls made.
 */
async function cancelWith(deletes: Reply[], gets: Reply[]): Promise<{ gone: string[]; calls: string[] }> {
  const calls: string[] = [];
  let d = 0, g = 0;
  const original = globalThis.fetch;
  globalThis.fetch = (async (u: string | URL | Request, init?: RequestInit) => {
    const url = new URL(String(u instanceof Request ? u.url : u));
    const m = (init?.method ?? 'GET').toUpperCase();
    calls.push(`${m} ${url.pathname}`);
    if (url.pathname !== `/order/v1/orders/${ID}`) return json({ status: 404, body: { message: 'no route' } });
    if (m === 'DELETE') return json(deletes[Math.min(d++, deletes.length - 1)]);
    if (m === 'GET') return json(gets[Math.min(g++, gets.length - 1)]);
    return json({ status: 405, body: {} });
  }) as typeof fetch;
  try {
    const dir = mkdtempSync(join(tmpdir(), 'mm-cancel404-'));
    writeFileSync(join(dir, 'markets.json'), JSON.stringify({ markets: [] }));
    const venue = new AgaraVenue({ env: venueEnv('live', 'sandbox', ENV), marketsFile: join(dir, 'markets.json'), cancelIntervalMs: 1 });
    return { gone: await venue.cancel([ID]), calls };
  } finally {
    globalThis.fetch = original;
  }
}

test('maker cancel: a 404 is not proof the order is gone (the order may still rest)', async () => {
  const r = await cancelWith([NOT_FOUND], [NOT_FOUND]);
  assert.deepEqual(r.gone, [], 'unresolved: the next account read settles it');
  assert.deepEqual(r.calls, [`DELETE /order/v1/orders/${ID}`, `GET /order/v1/orders/${ID}`], 'read once, never a blind second cancel');
  assert.ok(opLines.some((l) => l.includes('cancel_404_lookup_failed')), 'the failed read is logged');
});

test('maker cancel: a 404 then a read showing CANCELLED is gone', async () => {
  const r = await cancelWith([NOT_FOUND], [{ status: 200, body: { order_id: ID, status: 'CANCELLED' } }]);
  assert.deepEqual(r.gone, [ID]);
});

test('maker cancel: a 404 then a read showing FILLED is gone (it can never fill again)', async () => {
  const r = await cancelWith([NOT_FOUND], [{ status: 200, body: { order: { internal_id: ID, status: 'FILLED' } } }]);
  assert.deepEqual(r.gone, [ID]);
});

test('maker cancel: a 404 then a read showing OPEN cancels again, and is gone once that cancel succeeds', async () => {
  const r = await cancelWith([NOT_FOUND, { status: 200, body: { order_id: ID, status: 'CANCELLED' } }], [{ status: 200, body: { order_id: ID, status: 'OPEN' } }]);
  assert.deepEqual(r.gone, [ID]);
  assert.deepEqual(r.calls, [`DELETE /order/v1/orders/${ID}`, `GET /order/v1/orders/${ID}`, `DELETE /order/v1/orders/${ID}`]);
});

test('maker cancel: a 404 then a read with a submit still pending stays unresolved', async () => {
  const r = await cancelWith([NOT_FOUND], [{ status: 200, body: { order_id: ID, status: 'OPEN', pending_operation: 'SUBMIT' } }]);
  assert.deepEqual(r.gone, []);
});

test('maker cancel: an order that stays OPEN through every attempt is not reported gone', async () => {
  const r = await cancelWith([NOT_FOUND], [{ status: 200, body: { order_id: ID, status: 'OPEN' } }]);
  assert.deepEqual(r.gone, []);
  assert.equal(r.calls.filter((c) => c.startsWith('DELETE')).length, 3, 'the existing three-attempt bound holds');
});

test('maker cancel: a plain 200 CANCELLED is still gone without a read (unchanged)', async () => {
  const r = await cancelWith([{ status: 200, body: { order_id: ID, status: 'CANCELLED' } }], [NOT_FOUND]);
  assert.deepEqual(r.gone, [ID]);
  assert.deepEqual(r.calls, [`DELETE /order/v1/orders/${ID}`]);
});
