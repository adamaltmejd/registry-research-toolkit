/** After a confirmed removal, focus the first element that exists among
 * `candidates`, in order. The removed row (and
 * the dialog's opener with it) is gone, so the dialog has nothing to return focus
 * to. */
export function focusAfterRemoval(
  candidates: readonly (() => HTMLElement | null | undefined)[],
): void {
  requestAnimationFrame(() => {
    for (const candidate of candidates) {
      const target = candidate();
      if (target) {
        target.focus();
        return;
      }
    }
  });
}
