import {
  type Accessor,
  createEffect,
  createMemo,
  createSignal,
  onCleanup,
} from "solid-js";
import { ApiError, errMessage } from "../../src/lib/api";
import { subscribeCatalogNames } from "../../src/lib/catalog_names";
import {
  type ProjectSnapshot,
  projectStore,
} from "../../src/lib/project_store";
import { type Route, router } from "../../src/lib/router";
import { sameSnapshot } from "../../src/lib/same_snapshot";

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
 * The SPA's fetch-on-input. `load` runs for each new `key`, with its own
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
      if (!controller.signal.aborted)
        setSettled({ key: current, ...outcome });
    };
    load(controller.signal, current).then(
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
