/** Same value for a store reader's purposes: identical, or a plain object or array whose
 * entries are identical. Lets a reader build a fresh snapshot object each run
 * without an update when nothing in it moved. */
export function sameSnapshot(a: unknown, b: unknown): boolean {
  if (Object.is(a, b)) return true;
  if (!isPlain(a) || !isPlain(b)) return false;
  const left = Object.entries(a);
  return (
    Array.isArray(a) === Array.isArray(b) &&
    left.length === Object.keys(b).length &&
    left.every(([k, v]) => Object.is(v, b[k]))
  );
}

/** Not a Map or a Set: they have no own entries, so any two would look the same. */
const isPlain = (value: unknown): value is Record<string, unknown> =>
  Array.isArray(value) ||
  (value !== null &&
    typeof value === "object" &&
    Object.getPrototypeOf(value) === Object.prototype);
