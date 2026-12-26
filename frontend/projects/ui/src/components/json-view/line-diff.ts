import { Change, diff, presentableDiff } from '@codemirror/merge';

/**
 * What changed between two JSON texts, line by line, for CodeMirror's merge view. A line that only got or lost its
 * trailing comma, because a field was added or removed after it, didn't change.
 */
export function lineDiff(a: string, b: string): readonly Change[] {
  const known = new Map<string, number>();
  const before = byLine(a, known);
  const after = byLine(b, known);
  // More different lines than there are characters to stand for them.
  if (known.size > 0xffff) return diff(a, b, { scanLimit: 500 });

  return diff(before.codes, after.codes, { scanLimit: 5000, timeout: 200 }).flatMap(changed => {
    const [fromA, toA] = [before.starts[changed.fromA], before.starts[changed.toA]];
    const [fromB, toB] = [after.starts[changed.fromB], after.starts[changed.toB]];
    // Whole lines added or removed: nothing to compare within them.
    if (fromA === toA || fromB === toB) return [new Change(fromA, toA, fromB, toB)];
    return presentableDiff(a.slice(fromA, toA), b.slice(fromB, toB), { scanLimit: 500 })
      .map(c => new Change(fromA + c.fromA, fromA + c.toA, fromB + c.fromB, fromB + c.toB));
  });
}

/** The text with each line as one character, equal lines as the same one, and where each line starts. */
function byLine(text: string, known: Map<string, number>) {
  const starts = [0];
  let codes = '';
  for (const line of text.match(/[^\n]*\n|[^\n]+$/g) ?? []) {
    starts.push(starts[starts.length - 1] + line.length);
    const key = line.replace(/,?\n?$/, '');
    if (!known.has(key)) known.set(key, known.size);
    codes += String.fromCharCode(known.get(key)!);
  }
  return { codes, starts };
}
