import {
  type Accessor,
  createEffect,
  createMemo,
  createSignal,
  onCleanup,
  untrack,
} from "solid-js";
import { ApiError, errMessage, type RegisterShow } from "./api";
import {
  catalogNameRead,
  catalogNames,
  type Read,
  subscribeCatalogNames,
} from "./catalog_names";
import { type ProjectSnapshot, projectStore } from "./project_store";
import {
  type Lens,
  lensTables,
  lensYearsReads,
  registerLens,
  registerLensKeys,
  subscribeRegisterLens,
} from "./register_lens";
import { type Route, router } from "./router";

/** Same value for a store reader's purposes: identical, or a plain object or array whose
 * entries are identical. Lets a reader build a fresh snapshot object each run
 * without an update when nothing in it moved. */
function sameSnapshot(a: unknown, b: unknown): boolean {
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

/** A read of a plain store as a memo: run again when the store notifies or a
 * signal `read` uses changes, and equal while no entry of its result moved. */
function fromStore<T>(
  subscribe: (listener: () => void) => () => void,
  read: () => T,
): Accessor<T> {
  const [version, setVersion] = createSignal(0);
  onCleanup(subscribe(() => setVersion((n) => n + 1)));
  return createMemo(
    () => {
      version();
      return read();
    },
    { equals: sameSnapshot },
  );
}

/** Read from the catalog display-name cache (`catalog_names.ts`), starting the
 * read on first ask. */
export const createCatalogRead = <T>(read: () => T): Accessor<T> =>
  fromStore(subscribeCatalogNames, read);

/** The current route; the same object across a query-only navigation. */
export const createRoute = (): Accessor<Route> =>
  fromStore(router.subscribe, () => router.route);

export const createProject = (): Accessor<ProjectSnapshot> =>
  fromStore(projectStore.subscribe, projectStore.getSnapshot);

/** Run `reset` whenever another tab's draft replaces this one: for what the
 * component asked or staged about the old one. */
export function createReloadReset(reset: () => void): void {
  onCleanup(projectStore.onReload(reset));
}

/** The catalog's names for `refs`, as far as they have landed. */
export function createCatalogNames(
  refs: Accessor<readonly string[]>,
): Accessor<ReadonlyMap<string, string>> {
  // Compared as a plain object: a Map is a new one on every notification.
  const names = createCatalogRead(() =>
    Object.fromEntries(catalogNames(distinct(refs()))),
  );
  return createMemo(() => new Map(Object.entries(names())));
}

export const createCatalogName = (
  ref: Accessor<string | null>,
): Accessor<Read<string>> => createCatalogRead(() => catalogNameRead(ref()));

/** What `keys` leave of `node`'s variables (`register_lens.ts`), reading the
 * selected tables' years on first selection. */
export function createRegisterLens(
  node: Accessor<RegisterShow | null>,
  keys: Accessor<ReadonlySet<string>>,
): Accessor<Lens> {
  const reads = createCatalogRead(() => {
    const at = node();
    return at ? lensYearsReads(lensTables(at, keys())) : {};
  });
  return createMemo((): Lens => {
    const at = node();
    return at ? registerLens(at.variables, keys(), reads()) : { state: "off" };
  });
}

/** The table filter of the register page while it shows `register`. */
export const createRegisterLensKeys = (
  register: Accessor<string | null>,
): Accessor<ReadonlySet<string>> =>
  fromStore(subscribeRegisterLens, () => registerLensKeys(register()));

/** `items` without repeats or blanks. */
export const distinct = (items: readonly string[]): readonly string[] => [
  ...new Set(items.filter(Boolean)),
];

/** One request's outcome. `loading` is true from the moment `key` names a request
 * until that request settles; `data`, `error` and `status` belong to the request
 * `key` names now, never to an earlier one. */
export interface Resource<T> {
  readonly data: T | null;
  readonly error: string | null;
  readonly status: number | null;
  readonly loading: boolean;
}

/**
 * The SPA's fetch-on-input. `load` runs for each new `key` and no other change, with its own
 * `AbortController`; a response that arrives after its abort is dropped. A `null`
 * key asks for nothing.
 *
 * Not an async memo under `<Loading>`: that holds the last page on screen until the
 * next one lands, and the design shows the new page's skeleton at once.
 */
export function createResource<T>(
  key: Accessor<string | null>,
  load: (signal: AbortSignal, key: string) => Promise<T>,
): Accessor<Resource<T>> {
  type Settled = Omit<Resource<T>, "loading"> & { key: string };
  const [settled, setSettled] = createSignal<Settled | null>(null);
  const asked = createMemo(key);
  createEffect(asked, (current) => {
    if (current === null) return;
    const controller = new AbortController();
    const settle = (outcome: Omit<Settled, "key">) => {
      if (!controller.signal.aborted) setSettled({ key: current, ...outcome });
    };
    untrack(() => load(controller.signal, current)).then(
      (data) => settle({ data, error: null, status: null }),
      (e: unknown) =>
        settle({
          data: null,
          error: errMessage(e),
          status: e instanceof ApiError ? e.status : null,
        }),
    );
    return () => controller.abort();
  });
  return createMemo(() => {
    const at = asked();
    const last = settled();
    const current = last !== null && last.key === at ? last : null;
    return {
      data: current?.data ?? null,
      error: current?.error ?? null,
      status: current?.status ?? null,
      loading: at !== null && current === null,
    };
  });
}
