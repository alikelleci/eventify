/** A number JavaScript can't hold as written: it goes back into JSON as this text. Not in TypeScript's own types yet. */
interface RawJson { rawJSON: string }
const json = JSON as unknown as { rawJSON?(text: string): RawJson; isRawJSON?(value: unknown): value is RawJson };

/**
 * Reads JSON without changing its numbers: 10.00 stays 10.00 and a large id isn't rounded, on the screen and when a
 * command is sent again. In a browser that can't do this yet they are read as usual.
 */
function parse(text: string): any {
  if (!json.rawJSON) return JSON.parse(text);
  return JSON.parse(text, (_key, value, context?: { source?: string }) =>
    typeof value === 'number' && context?.source && context.source !== String(value) ? json.rawJSON!(context.source) : value);
}

/** An answer of the console, with each message's and state's payload as JSON text, as the models have it. */
export function readAnswer(text: string): unknown {
  const answer = parse(text);
  for (const item of [answer, answer.event, answer.state, answer.previousState, ...(answer.events ?? []), ...(answer.commands ?? [])]) {
    if (item?.payload !== undefined) item.payload = JSON.stringify(item.payload);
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
  const pretty = JSON.stringify(payload, null, 2);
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
  return typeof value === 'object' && value !== null && !Array.isArray(value) && !json.isRawJSON?.(value);
}
