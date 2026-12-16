// Replay: feed a logged session to the same machine, with no network and no clock.
//   node src/core/replay.ts <log file or dir> [--machine <module>] [--out <file>] [--from <ms>] [--to <ms>]
// The machine module's default export is a factory `(out: (line) => void) => Machine`; the default
// is the MidPrinter. Machine output goes to --out (or stdout). Every action the machine returns is
// compared with the `act` events that follow it in the log; mismatches are counted on stderr.
import { closeSync, openSync, statSync, writeSync } from 'node:fs';
import { relative, resolve } from 'node:path';
import { fileURLToPath, pathToFileURL } from 'node:url';
import type { Action, Event, Machine } from './events.ts';
import { readEvents, type LogGaps } from './log.ts';

export type MachineFactory = (out: (line: string) => void) => Machine;

export async function loadMachine(module?: string): Promise<MachineFactory> {
  const url = module ? pathToFileURL(resolve(module)).href : new URL('./machines/mid-printer.ts', import.meta.url).href;
  return (await import(url)).default as MachineFactory;
}

/** Run `machine` over `events`; returns counts. Pure apart from what the machine writes. */
export function replay(events: Iterable<Event>, machine: Machine): { events: number; acts: number; mismatches: number } {
  const expected: string[] = [];
  let n = 0, acts = 0, mismatches = 0;
  for (const e of events) {
    n++;
    // Actions are logged during the drain of the event that caused them, before the next network
    // event; any still owed when one arrives were produced at the wrong place (or never logged).
    if (e.k === 'boot' || e.k === 'in' || e.k === 'timer' || e.k === 'open' || e.k === 'close' || e.k === 'res') { mismatches += expected.length; expected.length = 0; }
    if (e.k === 'act') {
      acts++;
      if (expected.shift() !== JSON.stringify(e.a)) mismatches++;
    }
    // Edge frames an action causes (out/req) may sit between actions, so they agree as a FIFO.
    const out: Action[] = machine.update(e);
    for (const a of out) expected.push(JSON.stringify(a));
  }
  machine.finish?.();
  return { events: n, acts, mismatches: mismatches + expected.length };
}

if (process.argv[1] && resolve(process.argv[1]) === fileURLToPath(import.meta.url)) { // run directly (not imported)
  const args = process.argv.slice(2);
  const opt = (name: string) => { const i = args.indexOf(name); return i >= 0 ? args.splice(i, 2)[1] : undefined; };
  const module = opt('--machine'), outPath = opt('--out'), from = opt('--from'), to = opt('--to');
  const path = args[0];
  if (!path) { console.error('usage: node src/core/replay.ts <log path> [--machine <module>] [--out <file>] [--from <ms>] [--to <ms>]'); process.exit(2); }
  const fd = outPath ? openSync(outPath, 'w') : 1;
  let buf: string[] = [], size = 0;
  const flush = () => { if (buf.length) writeSync(fd, buf.join('')); buf = []; size = 0; };
  const machine = (await loadMachine(module))((line) => { buf.push(line + '\n'); if ((size += line.length) > 1 << 20) flush(); });
  const gaps: LogGaps = { truncatedFiles: [], unparsableLines: 0 };
  const r = replay(readEvents(path, { from: from ? Number(from) : undefined, to: to ? Number(to) : undefined, gaps }), machine);
  flush();
  if (outPath) closeSync(fd);
  // A crash tail is accepted when the next file starts with a boot (or it is the newest file);
  // a truncated closed file or missing events is a real gap in the log.
  const isDir = statSync(path).isDirectory();
  const closedTruncated = gaps.closedTruncatedFiles ?? [];
  const missing = Object.entries(gaps.missingEvents ?? {});
  const notes: string[] = [];
  if (gaps.truncatedFiles.length) {
    const names = gaps.truncatedFiles.map((f) => (isDir ? relative(path, f) : f));
    notes.push(`${gaps.truncatedFiles.length} truncated ${gaps.truncatedFiles.length === 1 ? 'file' : 'files'} (${names.join(', ')})`);
  }
  if (gaps.unparsableLines) notes.push(`${gaps.unparsableLines} unparsable ${gaps.unparsableLines === 1 ? 'line' : 'lines'}`);
  const suffix = notes.length ? ` [${notes.join('; ')}]` : '';
  console.error(`replayed ${r.events} events, ${r.acts} logged actions, ${r.mismatches} mismatches${suffix}`);
  if (closedTruncated.length) console.error(`truncated closed log file: ${closedTruncated.map((f) => (isDir ? relative(path, f) : f)).join(', ')}`);
  for (const [f, count] of missing) console.error(`missing ${count} ${count === 1 ? 'event' : 'events'} before ${isDir ? relative(path, f) : f}`);
  process.exitCode = r.mismatches || closedTruncated.length || missing.length ? 1 : 0;
}
