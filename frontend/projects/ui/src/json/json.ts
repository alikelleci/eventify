import { Signal, computed, effect, signal } from '@angular/core';
import { Payload, prettyPayload, readAnswer } from './json-text';

/** Up to this size JSON is handled at once; larger in a Web Worker, so the page never freezes. */
const INLINE = 100_000;
/** A worker that takes longer is given up on, so nothing keeps loading for ever. */
const TIMEOUT_MS = 10_000;

export type Task = { kind: 'read'; text: string } | { kind: 'pretty'; payload: Payload };

/** Reads an answer of the console, see {@link readAnswer}. */
export async function readJson<T>(text: string): Promise<T> {
  return (text.length <= INLINE ? readAnswer(text) : await inWorker({ kind: 'read', text }, () => readAnswer(text))) as T;
}

/**
 * A payload as indented JSON; null while a large one is being prepared, empty without one to show.
 * To be called where effect() can be: in a component's field or constructor.
 */
export function prettyJson(payload: () => Payload | null): Signal<string | null> {
  const input = computed(payload);
  const large = signal<{ input: Payload; output: string } | null>(null);
  effect(() => {
    const current = input();
    large.set(null);
    if (!current || isSmall(current)) return;
    void inWorker({ kind: 'pretty', payload: current }, () => prettyPayload(current))
      .then(output => { if (input() === current) large.set({ input: current, output: output as string }); });
  });
  return computed(() => {
    const current = input();
    if (!current) return '';
    if (isSmall(current)) return prettyPayload(current);
    const ready = large();
    return ready?.input === current ? ready.output : null;
  });
}

function isSmall({ text = '', comparedWith = '' }: Payload): boolean {
  return text.length + comparedWith.length <= INLINE;
}

let worker: Worker | null = null;
let lastId = 0;
const waiting = new Map<number, (output: unknown) => void>();

/** One worker, made on first use. When it fails or takes too long the work is done here after all. */
function inWorker(task: Task, fallback: () => unknown): Promise<unknown> {
  return new Promise((resolve, reject) => {
    const id = ++lastId;
    const here = () => { try { resolve(fallback()); } catch (e) { reject(e); } };
    const timer = setTimeout(() => { waiting.delete(id); here(); }, TIMEOUT_MS);
    waiting.set(id, output => { clearTimeout(timer); if (output === FAILED) here(); else resolve(output); });
    try {
      worker ??= startWorker();
      worker.postMessage({ id, task });
    } catch {
      failAll();
    }
  });
}

const FAILED = Symbol();

function startWorker(): Worker {
  const started = new Worker(new URL('./json.worker', import.meta.url), { type: 'module' });
  started.onmessage = ({ data }: MessageEvent<{ id: number; output: unknown }>) => {
    waiting.get(data.id)?.(data.output);
    waiting.delete(data.id);
  };
  started.onerror = started.onmessageerror = failAll;
  return started;
}

/** The next task tries a new worker. */
function failAll() {
  worker?.terminate();
  worker = null;
  const tasks = [...waiting.values()];
  waiting.clear();
  tasks.forEach(done => done(FAILED));
}
