/**
 * Tiny, dependency-free typed fetch wrapper for the Rust server (`reg-meta
 * serve`): the SPA only talks HTTP/JSON to it — no domain coupling.
 *
 * Every response type is the codegen'd `components["schemas"][...]` from
 * `./api-types-rust` (generated from `crates/reg-meta/openapi.json`), so the
 * client carries the exact API contract with no hand-maintained mirror.
 */
import type {
  components as RustComponents,
  operations as RustOperations,
} from "./api-types-rust";

type RustSchemas = RustComponents["schemas"];

/** The `/api` base. Same-origin in production (Cloudflare fronts both the SPA
 * and the API); the Vite dev server proxies it to the Rust server
 * (`vite.config.ts`). */
const API_BASE = "/api";

/**
 * A non-2xx response, thrown by the GET helpers. `status` is the HTTP status;
 * `body` is the parsed JSON error body when present (the Rust server's
 * `{error, meta}`) or `null` when the body wasn't JSON; `message` is a
 * human-readable summary suitable for an error banner.
 */
export class ApiError extends Error {
  readonly status: number;
  readonly body: unknown;
  /** The error document's `code` and `fields`, where the body is one. */
  readonly code: unknown;
  readonly fields: Record<string, unknown> | undefined;

  constructor(status: number, body: unknown, message: string) {
    super(message);
    this.name = "ApiError";
    this.status = status;
    this.body = body;
    const { error } = (body ?? {}) as {
      error?: { code?: unknown; fields?: Record<string, unknown> } | null;
    };
    this.code = error?.code;
    this.fields = error?.fields;
  }
}

/** Pull a human-readable message out of a parsed error body: the Rust server's
 * error document is `{error: {message, ...}, meta}`. Falls back to the status
 * line. */
function messageFromBody(status: number, body: unknown): string {
  if (body && typeof body === "object" && "error" in body) {
    const error = (body as { error: unknown }).error;
    if (error && typeof error === "object" && "message" in error) {
      return String((error as { message: unknown }).message);
    }
  }
  return `Request failed (HTTP ${status})`;
}

/** Normalize a caught `unknown` into a banner-ready message: an `Error`'s
 * `message` (covers `ApiError`, whose `message` is already human-readable), else
 * `String(e)`. Shared by the catch arms in the store + App shell. */
export function errMessage(e: unknown): string {
  return e instanceof Error ? e.message : String(e);
}

/**
 * Fetch `path` (relative to `/api`) and return the parsed JSON typed as `T`.
 * Throws `ApiError` on any non-2xx response, parsing a JSON error body when it
 * can. `path` must already be URL-safe (segments are slug-validated server-side;
 * callers building catalog paths encode each segment). An `init.signal` cancels
 * the in-flight request; a `fetch` abort throws an `AbortError`/`TimeoutError`,
 * NOT an `ApiError` — callers map it as they see fit.
 */
async function apiFetch<T>(path: string, init: RequestInit): Promise<T> {
  const resp = await fetch(`${API_BASE}${path}`, init);
  if (!resp.ok) {
    let body: unknown = null;
    try {
      body = await resp.json();
    } catch {
      // Non-JSON error body (e.g. a proxy 502) — leave `body` null.
    }
    throw new ApiError(resp.status, body, messageFromBody(resp.status, body));
  }
  return (await resp.json()) as T;
}

/** GET `path`. */
const apiGet = <T>(path: string, options?: { signal?: AbortSignal }) =>
  apiFetch<T>(path, {
    signal: options?.signal,
    headers: { Accept: "application/json" },
  });

/** POST `body` as JSON to `path`; `checkProjectOrder` reads a blocked order out
 * of the `ApiError` a refusal throws. */
const apiPostJson = <T>(
  path: string,
  body: unknown,
  options?: { signal?: AbortSignal },
) =>
  apiFetch<T>(path, {
    method: "POST",
    signal: options?.signal,
    headers: { "Content-Type": "application/json", Accept: "application/json" },
    body: JSON.stringify(body),
  });

/**
 * Report the variables one add put in the project: the usage statistics' pick beacon,
 * one request per add (`reg_webapp/DESIGN.md` → "Usage recording"), answered at the
 * edge and never forwarded. Fire and forget: the variable ids only (at most 100),
 * nothing from the project, and a failure (no edge in local dev, an old browser)
 * changes nothing on the page.
 */
export function reportPicks(fqids: string[]): void {
  if (!fqids.length) return;
  try {
    navigator.sendBeacon?.(
      `${API_BASE}/event`,
      new Blob([JSON.stringify({ fqids: fqids.slice(0, 100) })], {
        type: "application/json",
      }),
    );
  } catch {
    // A beacon is best-effort.
  }
}

/** Save `blob` to the user's filesystem under `filename` via a transient
 * `<a download>` + an object URL (revoked after the click). */
export function triggerDownload(blob: Blob, filename: string): void {
  const url = URL.createObjectURL(blob);
  const anchor = document.createElement("a");
  anchor.href = url;
  anchor.download = filename;
  document.body.appendChild(anchor);
  anchor.click();
  anchor.remove();
  URL.revokeObjectURL(url);
}

// ── Catalog surface (the Rust server) ──────────────────────────────────────────
// Every catalog read answers `{data, meta}`; the helpers below return `data`.
// `show` summarizes any ref (no ref is the catalog root).

/** The Rust server's `context`: the period span, server version and steward
 * presentation the shell shows, with the answer's `meta.catalog_version`, which
 * a report of a problem names. */
export type Context = RustSchemas["Context"] &
  Pick<RustSchemas["Meta"], "catalog_version">;

/** The steward's presentation and logo; present in paired mode only. */
export type StewardConfig = RustSchemas["StewardConfig"];

export function stewardConfig(context: Context | null): StewardConfig | null {
  return context?.steward_config ?? null;
}

/** The deployment's name: the steward's, or the toolkit's where no steward is
 * configured. `null` while `/api/context` is loading or has failed, so a steward
 * site never shows the toolkit's name in its place (#2345). */
export function brandName(context: Context | null): string | null {
  if (context === null) return null;
  const presentation = stewardConfig(context)?.presentation;
  return (
    presentation?.long_name ?? presentation?.name ?? "Register Research Toolkit"
  );
}

/** `show`'s `kind`-tagged summary of a ref. */
export type ShowNode = RustSchemas["Show"];

type RootShow = Extract<ShowNode, { kind: "root" }>;

export type ProviderShow = Extract<ShowNode, { kind: "provider" }>;

type ProviderRegister = RustSchemas["ShowProviderRegister"];

/** A provider's registers with their descriptions and counts: the SPA never sends
 * `limit`, which turns them into brief entries (#2708). */
export function providerRegisters(provider: ProviderShow): ProviderRegister[] {
  return provider.registers.filter(
    (register): register is ProviderRegister => "row_count" in register,
  );
}

/** A register's variable list row, as `rows` answers it. */
export type ListRow = RustSchemas["ListRow"];

/** The variable lists of a provider's registers, or of one register. */
export function getRows(
  ref: string,
  options?: { signal?: AbortSignal },
): Promise<RustSchemas["Rows"]> {
  return rustGet(`/rows/${encodeFqid(ref)}`, undefined, options);
}

export type RegisterShow = Extract<ShowNode, { kind: "register" }>;

export type TableShow = Extract<ShowNode, { kind: "table" }>;

/** A variable's shared metadata. */
export type VariableShow = Extract<ShowNode, { kind: "variable" }>;

/** Percent-encode each FQID segment for use in a URL path. Split/join on `/` so
 * the path separators survive while reserved chars inside a segment are escaped.
 * Shared with `catalog.catalogHref` so the SPA's link hrefs and the API paths
 * encode identically. */
export function encodeFqid(fqidPath: string): string {
  return fqidPath.split("/").map(encodeURIComponent).join("/");
}

/** GET a Rust-server read and return its `data`. */
async function rustGet<T>(
  path: string,
  query?: URLSearchParams,
  options?: { signal?: AbortSignal },
): Promise<T> {
  const suffix = query && query.size > 0 ? `?${query}` : "";
  return (await apiGet<{ data: T }>(`${path}${suffix}`, options)).data;
}

/** The Rust server answers with `{data, meta}`; the SPA reads `data`, and here
 * the catalog version from `meta`. */
export async function getContext(): Promise<Context> {
  const { data, meta } = await apiGet<{
    data: RustSchemas["Context"];
    meta: RustSchemas["Meta"];
  }>("/context");
  return { ...data, catalog_version: meta.catalog_version };
}

/** A reader's report of a problem (`POST /api/feedback`, reg_webapp/DESIGN.md →
 * "Feedback"), served where `context.feedback` is true. Throws `ApiError` with
 * the server's message on a refusal. */
export async function sendFeedback(report: {
  message: string;
  page: string;
  reply_to?: string;
}): Promise<void> {
  await apiPostJson<unknown>("/feedback", report);
}

/** `show` for `ref` (a FQID or group ref); no ref is the catalog root. */
export function getShow(
  ref?: string,
  options?: { signal?: AbortSignal },
): Promise<ShowNode> {
  return rustGet<ShowNode>(
    ref ? `/catalog/${encodeFqid(ref)}` : "/catalog",
    undefined,
    options,
  );
}

/** `coverage` for a register: each table's years, once per database on a
 * steward with several. */
export type Coverage = RustSchemas["Coverage"];

export function getCoverage(
  ref: string,
  options?: { signal?: AbortSignal },
): Promise<Coverage> {
  return rustGet<Coverage>(`/coverage/${encodeFqid(ref)}`, undefined, options);
}

// ── Project surface (the Rust server) ──────────────────────────────────────────
// `order` takes the WHOLE serialized draft as the POST body, a raw object. The
// store POSTs only drafts reg-core's structural door accepted in the browser
// (`lib/reg_core.ts`); the semantic layer is the server's.

/** `validate`'s shape `{ok, issues}`, which the WASM structural check shares. */
export type ValidationResultModel = RustSchemas["Validation"];

export type LogicalOrder = RustSchemas["LogicalOrder"];

type Issue = RustSchemas["Issue"];

/** The project's one catalog check: the logical order with its non-blocking
 * findings, or no order and every finding when the order is blocked. `order`
 * answers both, so the SPA does not also call `validate`. */
export interface OrderCheck {
  order: LogicalOrder | null;
  issues: Issue[];
}

const isIssue = (issue: unknown): issue is Issue => {
  if (!issue || typeof issue !== "object") return false;
  const value = issue as Record<string, unknown>;
  const period = value.period as Record<string, unknown> | null | undefined;
  return (
    ["code", "message", "path"].every(
      (field) => typeof value[field] === "string",
    ) &&
    ["error", "warning", "info"].includes(String(value.level)) &&
    ["source", "variable", "table", "successor_fqid"].every(
      (field) => value[field] === null || typeof value[field] === "string",
    ) &&
    (period === null ||
      (typeof period === "object" &&
        ["start", "end"].every(
          (field) =>
            period[field] === null || typeof period[field] === "string",
        )))
  );
};

/** The issues a refused order lists: `order_blocked`'s findings, or
 * `project_invalid`'s structural issues should the server's structural check
 * ever disagree with the browser's. Null for any other refusal, or a body that
 * does not hold well-formed issues. */
function refusedIssues(error: unknown): Issue[] | null {
  if (!(error instanceof ApiError)) return null;
  const field =
    error.code === "order_blocked"
      ? "findings"
      : error.code === "project_invalid"
        ? "issues"
        : null;
  const issues = field ? error.fields?.[field] : null;
  return Array.isArray(issues) && issues.every(isIssue) ? issues : null;
}

/** A steward's placement caveats are working notes, not shown until the steward
 * curates them for readers (DESIGN.md → Findings). */
const forReaders = (issue: Issue) => issue.code !== "mapping_caveat";

/** Check a draft against the loaded catalog through `order`. A blocked order is
 * a result, not a failure; only a refused request (`rate_limited`, a proxy
 * error) throws. */
export async function checkProjectOrder(
  draft: RustSchemas["ProjectData"],
  options?: { signal?: AbortSignal },
): Promise<OrderCheck> {
  try {
    const order = (
      await apiPostJson<{ data: LogicalOrder }>(
        "/project/order",
        draft,
        options,
      )
    ).data;
    return { order, issues: order.findings.filter(forReaders) };
  } catch (error) {
    const issues = refusedIssues(error);
    if (issues === null) throw error;
    return { order: null, issues: issues.filter(forReaders) };
  }
}

/** What `order` would refuse of `draft`, answered 200 either way: a question the
 * reader did not ask is not recorded as a blocked order. */
export async function validateProject(
  draft: RustSchemas["ProjectData"],
  options?: { signal?: AbortSignal },
): Promise<ValidationResultModel> {
  return (
    await apiPostJson<{ data: ValidationResultModel }>(
      "/project/validate",
      draft,
      options,
    )
  ).data;
}

/** A steward's order file for a draft: the manifest `materialize_order` answers,
 * as the extract runner reads it (its `data`, without `meta`), or the findings
 * that block it. Only a refused request (`rate_limited`, a proxy error) throws. */
export async function materializeOrder(
  draft: RustSchemas["ProjectData"],
): Promise<
  | { file: RustSchemas["Manifest"]; issues: null }
  | { file: null; issues: Issue[] }
> {
  try {
    const file = (
      await apiPostJson<{ data: RustSchemas["Manifest"] }>(
        "/project/materialize",
        draft,
      )
    ).data;
    return { file, issues: null };
  } catch (error) {
    const issues = refusedIssues(error);
    if (issues === null) throw error;
    return { file: null, issues: issues.filter(forReaders) };
  }
}

// ── Search surface (#379) ───────────────────────────────────────────────────
// The Rust server's `search` (`GET /api/search?q=`): one ranked list
// per call, `{items, next_cursor}` inside `{data, meta}`. With `type` the list is
// one arm's hits; without it, every arm's hits ranked together. Groups are not
// search hits.

export type SearchPage = RustSchemas["SearchPage"];

export type SearchHit = RustSchemas["SearchHit"];

/** The arm a search keeps (`?type=`); omitted, the search ranks every arm. */
export type SearchType = NonNullable<
  RustOperations["search"]["parameters"]["query"]["type"]
>;

/** The search client-side timeout. The codes/value sub-query can be slow
 * server-side; past this the SPA aborts the request and the command palette
 * reports a failed search rather than an endless "Searching…". A timeout-abort
 * throws a `TimeoutError` (distinct `name` from the supersede-abort's
 * `AbortError`). */
const SEARCH_TIMEOUT_MS = 12_000;

/** The minimum query length that's worth a GET /api/search round-trip: a single
 * char is the most expensive query server-side (the codes/value sub-query) and
 * the least useful. The single source of truth for this threshold — the
 * command palette gates its fetch on it. */
export const SEARCH_MIN_QUERY_LENGTH = 2;

/** Search the catalog: the first page of one arm's ranked list. `q` is the raw
 * user query (encoded). A query with no letter or digit returns no items, not an
 * error. The request aborts on EITHER the caller's `signal` (a supersede or
 * unmount teardown, which stays silent) OR the timeout (a `TimeoutError`). */
export async function search(
  q: string,
  options: { signal: AbortSignal; limit: number; type: SearchType },
): Promise<SearchPage> {
  const params = new URLSearchParams({
    q,
    limit: String(options.limit),
    type: options.type,
  });
  return rustGet<SearchPage>("/search", params, {
    signal: AbortSignal.any([
      AbortSignal.timeout(SEARCH_TIMEOUT_MS),
      options.signal,
    ]),
  });
}

/** A provider of the catalog root, with its registers. */
export type RootChild = RootShow["providers"][number];

export type SetShow = Extract<ShowNode, { kind: "set" }>;
export type ClassFamilyShow = Extract<ShowNode, { kind: "class_family" }>;
export type ClassFamiliesShow = Extract<ShowNode, { kind: "class_families" }>;
/** A classification as the classification list names it. */
export type ClassFamilyRef = ClassFamiliesShow["families"][number];
export type CatalogPeriod = RustSchemas["Period"];
export type DayPeriod = RustSchemas["DayPeriod"];
export type CatalogSegment = RustSchemas["Segment"];
export type Graph = RustSchemas["Graph"];

export function getGraph(
  ref: string,
  options: { kind: "continues"; signal?: AbortSignal },
): Promise<Graph> {
  return rustGet<Graph>(
    `/graph/${encodeFqid(ref)}`,
    new URLSearchParams({ kind: options.kind }),
    options,
  );
}

/** All structural segments, following the server's generation-bound cursor. With
 * `variables`, `ref` is a table and the rows are those variables' in it. */
export async function getSegments(
  ref: string,
  options?: { signal?: AbortSignal; variables?: readonly string[] },
): Promise<CatalogSegment[]> {
  const items: CatalogSegment[] = [];
  let cursor: string | null = null;
  do {
    const query = new URLSearchParams({ limit: "200" });
    for (const variable of options?.variables ?? [])
      query.append("variable", variable);
    if (cursor !== null) query.set("cursor", cursor);
    const page = await rustGet<RustSchemas["SegmentPage"]>(
      `/segments/${encodeFqid(ref)}`,
      query,
      options,
    );
    items.push(...page.items);
    cursor = page.next_cursor;
  } while (cursor !== null);
  return items;
}

export type ValueSetRef = RustSchemas["ValueSetRef"];
export type ValueItem = RustSchemas["ValueItem"];
export type ValueItemsPage = RustSchemas["ValueItemsPage"];
export type ValueFamily = RustSchemas["ValueFamily"];
export type FamilyRow = RustSchemas["FamilyRow"];

/** Several value sets as families: lists that are versions of one another as one
 * table. A family's next page is asked for its own `value_sets`, in its order. */
export async function getValueFamilies(
  hashes: readonly string[],
  filters: { q?: string; cursor?: string; limit?: number } = {},
  options?: { signal?: AbortSignal },
): Promise<ValueFamily[]> {
  const query = new URLSearchParams(hashes.map((hash) => ["value_sets", hash]));
  for (const [key, value] of Object.entries(filters)) {
    if (value !== undefined) query.set(key, String(value));
  }
  const answer = await rustGet<RustSchemas["ValueFamilies"]>(
    "/values",
    query,
    options,
  );
  return answer.families;
}

export type ValuesSubject = { value_set: string } | { classification: string };

/** One page of a set or classification version; lookup by code is a separate surface. */
export function getValues(
  subject: ValuesSubject,
  filters: {
    parent?: string;
    level?: number;
    q?: string;
    cursor?: string;
    limit?: number;
  } = {},
  options?: { signal?: AbortSignal },
): Promise<ValueItemsPage> {
  const query = new URLSearchParams(subject);
  for (const [key, value] of Object.entries(filters)) {
    if (value !== undefined) query.set(key, String(value));
  }
  return rustGet<ValueItemsPage>("/values", query, options);
}

// ── Linked source documents ──────────────────────────────────────────────
export type RelatedDocument = RustSchemas["RelatedDocument"];
export type DocDetail = RustSchemas["DocDetail"];

export async function getRelatedDocuments(
  ref: string,
  options?: { signal?: AbortSignal },
): Promise<RelatedDocument[]> {
  try {
    return await rustGet<RelatedDocument[]>(
      `/docs/related/${encodeFqid(ref)}`,
      undefined,
      options,
    );
  } catch (error) {
    if (error instanceof ApiError && error.code === "docs_unavailable")
      return [];
    throw error;
  }
}

export function getDoc(
  doc: string,
  options?: { signal?: AbortSignal },
): Promise<DocDetail> {
  return rustGet<DocDetail>(
    `/docs/doc/${encodeURIComponent(doc)}`,
    undefined,
    options,
  );
}

export function docFileHref(doc: string): string {
  return `${API_BASE}/docs/file/${encodeURIComponent(doc)}`;
}
