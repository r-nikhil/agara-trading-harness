// The append-only event log (see events.ts). One JSON object per line in gzip files
// <dir>/YYYY-MM-DD/HH.jsonl.gz (UTC hour of the event's `t`). A process that starts inside an hour
// that already has a file writes HH.1.jsonl.gz, HH.2... instead of appending: a crash leaves the
// previous gzip member without its trailer, and a second member behind it would not be readable.
// `n` restarts at 1 with every process (each run begins with a `boot` event).
import { closeSync, createWriteStream, existsSync, mkdirSync, openSync, readdirSync, readSync, rmdirSync, rmSync, statSync, type WriteStream } from 'node:fs';
import { join } from 'node:path';
import { StringDecoder } from 'node:string_decoder';
import { constants, createGunzip, createGzip, type Gzip } from 'node:zlib';
import type { Event } from './events.ts';

type Body<E> = E extends unknown ? Omit<E, 'n' | 't'> : never;
/** An event before the log assigns `n` and `t`. */
export type EventInput = Body<Event>;

/** Local wall-clock time in ms with sub-ms resolution; monotonic within the process. */
export const now = (): number => performance.timeOrigin + performance.now();

const pad = (n: number) => String(n).padStart(2, '0');
const FILE = /^(\d\d)(?:\.(\d+))?\.jsonl\.gz$/;

interface LogFile { path: string; start: number; part: number }

/** Every log file under `dir`, oldest first (by hour, then part). */
export function listLogFiles(dir: string): LogFile[] {
  const out: LogFile[] = [];
  for (const day of readdirSync(dir)) {
    if (!/^\d{4}-\d\d-\d\d$/.test(day)) continue;
    for (const f of readdirSync(join(dir, day))) {
      const m = FILE.exec(f);
      if (m) out.push({ path: join(dir, day, f), start: Date.parse(`${day}T${m[1]}:00:00Z`), part: Number(m[2] ?? 0) });
    }
  }
  return out.sort((a, b) => a.start - b.start || a.part - b.part);
}

export class EventLog {
  readonly #dir: string;
  readonly #maxBytes: number;
  readonly #flush: ReturnType<typeof setInterval>;
  #n = 0;
  #hour = -1;
  #path = '';
  #gz: Gzip | null = null;
  #file: WriteStream | null = null;
  #ending: Promise<void>[] = []; // files still finishing after rotation
  #closed = false;
  #ticks = 0;

  constructor(dir: string, opts: { maxGb?: number } = {}) {
    this.#dir = dir;
    this.#maxBytes = (opts.maxGb ?? 20) * 1e9;
    mkdirSync(dir, { recursive: true });
    this.#flush = setInterval(() => {
      this.#gz?.flush(constants.Z_SYNC_FLUSH);
      if (++this.#ticks % 60 === 0) this.#prune(); // the current hour grows too
    }, 1_000);
    this.#flush.unref();
  }

  append(e: EventInput, t: number = now()): Event {
    const ev: Record<string, unknown> = { n: ++this.#n, t: Math.round(t * 1000) / 1000, ...e };
    for (const k in ev) if (ev[k] === undefined) delete ev[k]; // live object == what replay parses
    const line = JSON.stringify(ev);
    if (!this.#closed) {
      this.#rotate(ev.t as number);
      this.#gz!.write(line + '\n');
    }
    // Nested objects (boot cfg, actions) are returned as replay will parse them (undefined, NaN, ...).
    return (e.k === 'boot' || e.k === 'act' ? JSON.parse(line) : ev) as Event;
  }

  async close(): Promise<void> {
    clearInterval(this.#flush);
    this.#closed = true; // late events (e.g. an HTTP response in flight) are dropped, not crashed on
    this.#ending.push(this.#end());
    await Promise.all(this.#ending);
  }

  #end(): Promise<void> {
    const gz = this.#gz, file = this.#file;
    this.#gz = this.#file = null;
    if (!gz || !file) return Promise.resolve();
    return new Promise((done) => { file.once('close', () => done()); gz.end(); });
  }

  #rotate(t: number): void {
    const hour = Math.floor(t / 3_600_000);
    if (hour === this.#hour) return;
    const ending = this.#end();
    this.#ending.push(ending);
    void ending.then(() => { this.#ending = this.#ending.filter((p) => p !== ending); this.#prune(); });
    this.#hour = hour;
    const d = new Date(hour * 3_600_000);
    const day = join(this.#dir, `${d.getUTCFullYear()}-${pad(d.getUTCMonth() + 1)}-${pad(d.getUTCDate())}`);
    mkdirSync(day, { recursive: true });
    let part = 0, path: string;
    do path = join(day, `${pad(d.getUTCHours())}${part ? `.${part}` : ''}.jsonl.gz`), part++; while (existsSync(path));
    this.#path = path;
    this.#gz = createGzip({ level: 6 });
    this.#file = createWriteStream(path, { flags: 'wx' });
    this.#gz.pipe(this.#file);
    this.#prune();
  }

  /** Delete the oldest files while the total is above maxGb; never the file being written. */
  #prune(): void {
    try {
      const files = listLogFiles(this.#dir).map((f) => ({ ...f, size: statSync(f.path).size }));
      let total = files.reduce((a, f) => a + f.size, 0);
      for (const f of files) {
        if (total <= this.#maxBytes || f.path === this.#path) break;
        rmSync(f.path);
        total -= f.size;
        const day = join(f.path, '..');
        if (day !== join(this.#path, '..')) try { rmdirSync(day); } catch { /* day directory not empty yet */ }
      }
    } catch { /* pruning must never stop the capture */ }
  }
}

/**
 * Synchronous streaming gunzip. Node's public zlib API is either async or one-shot; the one-shot
 * path (`_processChunk` without a callback) closes its handle after each call, so we keep the
 * handle open across calls. Covered by test/core/log.test.ts: if a Node upgrade breaks it, that
 * test fails rather than silently losing data. Multi-member files are handled by zlib itself.
 */
function inflater(): (chunk: Buffer, flush?: number) => Buffer {
  const inf = createGunzip() as any;
  const handle = inf._handle;
  handle.close = () => {};
  const ignoreError = () => {}; // errors are thrown by _processChunk; a late async emit must not crash
  return (chunk, flush = constants.Z_SYNC_FLUSH) => {
    try { return inf._processChunk(chunk, flush); } finally { inf._handle = handle; inf.removeAllListeners('error'); inf.on('error', ignoreError); }
  };
}

/** What a read lost: files whose gzip stream did not end cleanly, and lines that were not JSON. */
export interface LogGaps {
  truncatedFiles: string[];
  unparsableLines: number;
  /** Truncated files followed by a file whose first event is not `boot` (a real gap). */
  closedTruncatedFiles?: string[];
  /** Missing events before a file that does not start with `boot`, keyed by that file. */
  missingEvents?: Record<string, number>;
}

function recordMissing(gaps: LogGaps | undefined, file: string, count: number): void {
  if (!gaps || count <= 0) return;
  if (!gaps.missingEvents) gaps.missingEvents = {};
  gaps.missingEvents[file] = (gaps.missingEvents[file] ?? 0) + count;
}

function recordClosedTruncated(gaps: LogGaps | undefined, file: string): void {
  if (!gaps) return;
  if (!gaps.closedTruncatedFiles) gaps.closedTruncatedFiles = [];
  gaps.closedTruncatedFiles.push(file);
}

/** Complete lines of one gzip file; stops at a truncated or corrupt tail and calls `onTruncated` for it. */
export function* gzLines(path: string, onTruncated?: () => void): Generator<string> {
  const fd = openSync(path, 'r');
  const buf = Buffer.allocUnsafe(256 * 1024);
  const inflate = inflater();
  const text = new StringDecoder('utf8');
  let rest = '';
  try {
    for (;;) {
      const got = readSync(fd, buf, 0, buf.length, null);
      if (!got) break; // a partial last line (no newline) is dropped
      let out: Buffer;
      try { out = inflate(buf.subarray(0, got)); } catch { onTruncated?.(); return; }
      const lines = (rest + text.write(out)).split('\n');
      rest = lines.pop()!;
      yield* lines;
    }
    // EOF: finish the stream. Z_SYNC_FLUSH accepted a file cut before its gzip trailer without an
    // error, so only Z_FINISH tells a complete file from a truncated or corrupt one.
    let tail: Buffer;
    try { tail = inflate(Buffer.alloc(0), constants.Z_FINISH); } catch { onTruncated?.(); return; }
    const lines = (rest + text.write(tail) + text.end()).split('\n');
    rest = lines.pop()!;
    yield* lines;
  } finally {
    closeSync(fd);
  }
}

/** Events of one file or a whole log directory in log order; `from` <= t < `to` when given.
 *  If `gaps` is given, truncated files, missing events and lines that are not JSON are
 *  recorded there. A process restart starts the next file with a `boot` event; a truncated
 *  file before a `boot` is only a crash tail, while a truncated file before another event
 *  is a closed gap. Missing event numbers between adjacent files are gaps too. */
export function* readEvents(path: string, opts: { from?: number; to?: number; gaps?: LogGaps } = {}): Generator<Event> {
  const from = opts.from ?? -Infinity, to = opts.to ?? Infinity;
  const gaps = opts.gaps;
  const isDir = statSync(path).isDirectory();
  const files = isDir
    ? listLogFiles(path).filter((f) => f.start + 3_600_000 > from && f.start < to).map((f) => f.path)
    : [path];
  let prev: { path: string; lastN?: number; truncated: boolean } | null = null;
  for (const f of files) {
    let truncated = false;
    let first: Event | undefined;
    let lastN: number | undefined;
    for (const line of gzLines(f, () => { truncated = true; gaps?.truncatedFiles.push(f); })) {
      if (!line) continue;
      let e: Event;
      try { e = JSON.parse(line); } catch { if (gaps) gaps.unparsableLines++; continue; }
      if (first === undefined) {
        first = e;
        if (prev) {
          if (prev.truncated && e.k !== 'boot') recordClosedTruncated(gaps, prev.path);
          if (e.k !== 'boot' && prev.lastN !== undefined) recordMissing(gaps, f, e.n - prev.lastN - 1);
        }
      }
      if (e.t >= from && e.t < to) yield e;
      lastN = e.n;
    }
    if (prev && prev.truncated && first === undefined) recordClosedTruncated(gaps, prev.path);
    prev = { path: f, lastN, truncated };
  }
}
