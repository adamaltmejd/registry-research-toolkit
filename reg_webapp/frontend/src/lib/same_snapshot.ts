/** Same value for a store reader's purposes: identical, or a plain object or array whose
 * entries are identical. Lets a reader build a fresh snapshot object each run
 * without an update when nothing in it moved. */
export function sameSnapshot(a: unknown, b: unknown): boolean {
  if (Object.is(a, b)) return true;
  if (typeof a !== "object" || typeof b !== "object" || !a || !b) return false;
  const left = Object.entries(a);
  const right = b as Record<string, unknown>;
  return (
    Array.isArray(a) === Array.isArray(b) &&
    left.length === Object.keys(b).length &&
    left.every(([k, v]) => Object.is(v, right[k]))
  );
}
