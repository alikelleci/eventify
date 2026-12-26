/// <reference lib="webworker" />
import { prettyPayload, readAnswer } from './json-text';
import type { Task } from './json';

addEventListener('message', ({ data: { id, task } }: MessageEvent<{ id: number; task: Task }>) =>
  postMessage({ id, output: task.kind === 'read' ? readAnswer(task.text) : prettyPayload(task.payload) }));
