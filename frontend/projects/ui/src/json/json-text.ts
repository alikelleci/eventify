/** Marks a number JavaScript would change, kept as text in a parsed value. A character without a meaning of its own. */
const EXACT = '\uE000';
const STRING_OR_NUMBER = /"[^"\\]*(?:\\.[^"\\]*)*"|-?\d[\d.eE+-]*/g;
const EXACT_NUMBER = new RegExp(`"${EXACT}(-?\\d[\\d.eE+-]*)"`, 'g');

/** Reads JSON without changing its numbers, where JSON.parse makes 10.00 into 10 and rounds a large id; see {@link write}. */
function parse(text: string): any {
  return JSON.parse(text.replace(STRING_OR_NUMBER, token =>
    token[0] === '"' || String(Number(token)) === token ? token : `"${EXACT}${token}"`));
}

/** Writes what {@link parse} read, its numbers as they were. */
function write(value: unknown, indent?: number): string {
  return JSON.stringify(value, null, indent).replace(EXACT_NUMBER, '$1');
}

/** An answer of the console, with each message's and state's payload as JSON text, as the models have it. */
export function readAnswer(text: string): unknown {
  const answer = parse(text);
  for (const item of [answer, answer.event, answer.state, answer.previousState, ...(answer.events ?? []), ...(answer.commands ?? [])]) {
    if (item?.payload !== undefined) item.payload = write(item.payload);
  }
  return answer;
}

export interface Payload {
  /** The payload as JSON text; undefined when there is none. */
  text: string | undefined;
  /** To compare with this one: its fields in the same order, so only values show as changed. */
  comparedWith?: string;
}

/** A payload as indented JSON, for display and copying, without the Java type name, which is noise in the console. */
export function prettyPayload({ text, comparedWith }: Payload): string {
  // No payload is an empty object: a diff is then all green or all red.
  let payload = text === undefined ? {} : parse(text);
  if (isObject(payload)) delete payload['@class'];
  if (comparedWith !== undefined) payload = inOrderOf(payload, parse(comparedWith));
  const pretty = write(payload, 2);
  // Over two lines as any other object, so a diff has both braces unchanged.
  return text === undefined ? '{\n}' : pretty;
}

function inOrderOf(value: unknown, other: unknown): unknown {
  if (Array.isArray(value)) return value.map((item, i) => inOrderOf(item, Array.isArray(other) ? other[i] : undefined));
  if (!isObject(value) || !isObject(other)) return value;
  const keys = new Set([...Object.keys(other).filter(key => Object.hasOwn(value, key)), ...Object.keys(value)]);
  return Object.fromEntries([...keys].map(key => [key, inOrderOf(value[key], other[key])]));
}

function isObject(value: unknown): value is Record<string, unknown> {
  return typeof value === 'object' && value !== null && !Array.isArray(value);
}
