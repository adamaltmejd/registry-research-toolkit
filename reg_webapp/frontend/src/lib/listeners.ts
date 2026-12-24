/** A plain store's subscribers. */
export function listeners() {
  const all = new Set<() => void>();
  return {
    /** Register a change listener; returns its removal. */
    subscribe: (listener: () => void): (() => void) => {
      all.add(listener);
      return () => {
        all.delete(listener);
      };
    },
    notify(): void {
      for (const listener of all) listener();
    },
  };
}
