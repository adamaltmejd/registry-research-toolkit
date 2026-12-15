// Spike instrumentation: the change reasons UI SDK reports, read from the
// browser with `window.__spikeLog`.
const entries: { at: string; data: unknown }[] = [];
(globalThis as { __spikeLog?: unknown }).__spikeLog = entries;

export function spikeLog(at: string, data: unknown): void {
  entries.push({ at, data });
}
