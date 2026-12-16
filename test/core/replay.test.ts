import { test } from 'node:test';
import assert from 'node:assert/strict';
import { mkdirSync, mkdtempSync, readFileSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { spawnSync } from 'node:child_process';
import { fileURLToPath } from 'node:url';
import { gzipSync } from 'node:zlib';
import { EventLog, listLogFiles, readEvents, type EventInput } from '../../src/core/log.ts';
import { replay } from '../../src/core/replay.ts';
import { MidPrinter } from '../../src/core/machines/mid-printer.ts';
import type { Action, Event, Machine } from '../../src/core/events.ts';

const T0 = Date.UTC(2026, 10, 14, 7, 0, 0, 0);
const sub = (op: string, token: string) => JSON.stringify({ op, channels: [{ name: 'orderbook', token_id: token }, { name: 'trades', condition_id: '0xc' + token }] });
const book = (kind: string, token: string, seq: number, bids: number[][], asks: number[][]) =>
  JSON.stringify({ op: 'update', channel: 'orderbook', token_id: token, sequence: seq, data: { kind, bids, asks, tick_size: 10, price_scale: 1000, size_scale: 1000 } });

/** A synthetic session; `run` plays it the way capture does (append, then the machine sees it). */
function session(): EventInput[] {
  return [
    { k: 'boot', v: 1, cfg: {} },
    { k: 'open', c: 'agara-mkt-0', url: 'wss://x/trade/v1/market-stream' },
    { k: 'out', c: 'agara-mkt-0', d: sub('subscribe', '7') },
    { k: 'out', c: 'agara-mkt-0', d: sub('subscribe', '99999999999999999999999999') },
    { k: 'in', c: 'agara-mkt-0', d: book('snapshot', '7', 1, [[450, 1000], [440, 5]], [[470, 2000]]) },
    { k: 'in', c: 'bybit', d: '{"topic":"orderbook.1.BTCUSDT"}' },
    { k: 'timer' },
    { k: 'in', c: 'agara-mkt-0', d: book('delta', '7', 2, [[450, 0]], [[460, 10]]) },
    { k: 'in', c: 'agara-mkt-0', d: book('snapshot', '99999999999999999999999999', 18446744073709551615, [[120, 1]], []) },
    { k: 'timer' },
    { k: 'close', c: 'agara-mkt-0', code: 1006 },
    { k: 'timer' },
    { k: 'open', c: 'agara-mkt-0', url: 'wss://x/trade/v1/market-stream' },
    { k: 'out', c: 'agara-mkt-0', d: sub('subscribe', '7') }, // reconnect replays the subscription set
    { k: 'out', c: 'agara-mkt-0', d: sub('subscribe', '99999999999999999999999999') },
    { k: 'timer' },
    { k: 'in', c: 'agara-mkt-0', d: book('snapshot', '7', 3, [[300, 1]], [[310, 1]]) },
    { k: 'out', c: 'agara-mkt-0', d: sub('unsubscribe', '99999999999999999999999999') },
    { k: 'timer' },
  ];
}

/** Places one order per timer; its cid depends only on event data. */
class TimerMachine implements Machine {
  update(e: Event): Action[] {
    return e.k === 'timer' ? [{ type: 'place', cid: `c${e.n}`, market: 'm', token: '7', side: 'BUY', price: 45, size: 5, tif: 'FAK', tag: 'timer' }] : [];
  }
}

async function live(dir: string, machine: Machine): Promise<void> {
  const log = new EventLog(dir);
  const queue: Event[] = [];
  let t = T0;
  for (const body of session()) {
    queue.push(log.append(body, (t += 0.25 + Math.random())));
    for (let e = queue.shift(); e; e = queue.shift()) for (const a of machine.update(e)) queue.push(log.append({ k: 'act', a }, (t += 0.001)));
  }
  await log.close();
}

test('replaying the log reproduces the live machine output byte for byte', async () => {
  const dir = mkdtempSync(join(tmpdir(), 'replay-'));
  let liveOut = '';
  await live(dir, new MidPrinter((l) => (liveOut += l + '\n')));
  let replayOut = '';
  const r = replay(readEvents(dir), new MidPrinter((l) => (replayOut += l + '\n')));
  assert.equal(replayOut, liveOut);
  assert.equal(r.mismatches, 0);
  const lines = liveOut.trim().split('\n').map((l) => l.split(' ').slice(1));
  assert.deepEqual(lines, [
    ['7', '0.45', '0.47', '0.46'],
    ['99999999999999999999999999', '-', '-', '-'],
    ['7', '0.44', '0.46', '0.45'],
    ['99999999999999999999999999', '0.12', '-', '-'],
    // connection closed: nothing followed until the reconnect resubscribes, then no book yet
    ['7', '-', '-', '-'],
    ['99999999999999999999999999', '-', '-', '-'],
    ['7', '0.3', '0.31', '0.305'],
  ]);
});

test('logged actions are checked against the replayed machine', async () => {
  const dir = mkdtempSync(join(tmpdir(), 'replay-'));
  await live(dir, new TimerMachine());
  const ok = replay(readEvents(dir), new TimerMachine());
  assert.deepEqual(ok, { events: session().length + 5, acts: 5, mismatches: 0 });
  const other = replay(readEvents(dir), { update: (e) => (e.k === 'timer' ? [{ type: 'cancel', cid: 'x' }] : []) });
  assert.equal(other.mismatches, 5);
  // the right action at the wrong event: logged at the 1st timer, produced at the boot instead
  const evs = [...readEvents(dir)];
  const firstAct = evs.find((e) => e.k === 'act') as Extract<Event, { k: 'act' }>;
  let done = false;
  const early = replay(evs, { update: (e) => (e.k === 'boot' && !done ? ((done = true), [firstAct.a]) : []) });
  assert.ok(early.mismatches >= 1);
});

test('replay CLI reports truncated files as gaps and exits 1 only for a closed file', async () => {
  const dir = mkdtempSync(join(tmpdir(), 'replay-gap-'));
  const log = new EventLog(dir);
  for (let i = 0; i < 100; i++) log.append({ k: 'timer' }, T0 + i);
  for (let i = 0; i < 100; i++) log.append({ k: 'timer' }, T0 + 3_600_000 + i);
  await log.close();
  const files = listLogFiles(dir).map((f) => f.path);
  assert.equal(files.length, 2);
  const cli = fileURLToPath(new URL('../../src/core/replay.ts', import.meta.url));
  const newest = readFileSync(files[1]);
  writeFileSync(files[1], newest.subarray(0, Math.floor(newest.length / 2)));
  // a crash tail on the newest file is expected: reported, but replay still exits 0
  const tail = spawnSync(process.execPath, [cli, dir], { encoding: 'utf8' });
  assert.equal(tail.status, 0, tail.stderr);
  assert.match(tail.stderr, /replayed \d+ events, 0 logged actions, 0 mismatches \[1 truncated file \([^)]*08\.jsonl\.gz\)\]/);
  // a truncated closed file is a gap in the data: replay says so and exits 1
  const older = readFileSync(files[0]);
  writeFileSync(files[0], older.subarray(0, Math.floor(older.length / 2)));
  const closed = spawnSync(process.execPath, [cli, dir], { encoding: 'utf8' });
  assert.equal(closed.status, 1, closed.stderr);
  assert.match(closed.stderr, /\[2 truncated files \([^)]*07\.jsonl\.gz, [^)]*08\.jsonl\.gz\)\]/);
  assert.match(closed.stderr, /truncated closed log file: .*07\.jsonl\.gz/);
});

test('replay CLI accepts a crash tail before a restarted boot and counts real gaps', () => {
  const cli = fileURLToPath(new URL('../../src/core/replay.ts', import.meta.url));
  const line = (n: number, t: number, k = 'timer') => JSON.stringify(k === 'boot' ? { n, t, k, v: 1, cfg: {} } : { n, t, k });
  // A crash leaves a cut gzip file; the restarted process writes the next part with a boot first.
  const crashDir = mkdtempSync(join(tmpdir(), 'replay-crash-'));
  const crashDay = join(crashDir, '2026-11-14');
  mkdirSync(crashDay, { recursive: true });
  const cut = gzipSync([line(1, T0, 'boot'), line(2, T0 + 1), line(3, T0 + 2)].join('\n') + '\n');
  writeFileSync(join(crashDay, '05.jsonl.gz'), cut.subarray(0, Math.floor(cut.length / 2)));
  writeFileSync(join(crashDay, '05.1.jsonl.gz'), gzipSync([line(1, T0 + 4, 'boot'), line(2, T0 + 5)].join('\n') + '\n'));
  const crash = spawnSync(process.execPath, [cli, crashDir], { encoding: 'utf8' });
  assert.equal(crash.status, 0, crash.stderr);
  assert.match(crash.stderr, /\[1 truncated file \([^)]*05\.jsonl\.gz\)\]/);
  assert.doesNotMatch(crash.stderr, /truncated closed log file|missing \d+ events?/);
  // A non-boot file after a cut file is a real gap: next.n - last.n - 1.
  const gapDir = mkdtempSync(join(tmpdir(), 'replay-gap-count-'));
  const gapDay = join(gapDir, '2026-11-14');
  mkdirSync(gapDay, { recursive: true });
  writeFileSync(join(gapDay, '05.jsonl.gz'), gzipSync([line(1, T0), line(2, T0 + 1), line(3, T0 + 2)].join('\n') + '\n'));
  writeFileSync(join(gapDay, '06.jsonl.gz'), gzipSync([line(8, T0 + 3), line(9, T0 + 4)].join('\n') + '\n'));
  const gap = spawnSync(process.execPath, [cli, gapDir], { encoding: 'utf8' });
  assert.equal(gap.status, 1, gap.stderr);
  assert.match(gap.stderr, /missing 4 events before .*06\.jsonl\.gz/);
});

test('replay CLI prints unparseable lines next to the mismatch count', () => {
  const dir = mkdtempSync(join(tmpdir(), 'replay-bad-'));
  mkdirSync(join(dir, '2026-11-14'), { recursive: true });
  writeFileSync(join(dir, '2026-11-14', '05.jsonl.gz'), gzipSync('{"n":1,"t":1,"k":"timer"}\nnot json\n{"n":2,"t":2,"k":"timer"}\n'));
  const cli = fileURLToPath(new URL('../../src/core/replay.ts', import.meta.url));
  const r = spawnSync(process.execPath, [cli, dir], { encoding: 'utf8' });
  assert.equal(r.status, 0, r.stderr);
  assert.match(r.stderr, /replayed 2 events, 0 logged actions, 0 mismatches \[1 unparsable line\]/);
});
