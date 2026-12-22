// THROWAWAY (design/variable-page): stands in for the proposed `values` over
// several value sets. Reads a catalog read-only. Not for main.
// Run: PROTO_DB=<reg_meta.db> bun proto/codes_server.ts, beside `bun run dev`.
import { Database } from "bun:sqlite";

if (!process.env.PROTO_DB)
  throw new Error("Set PROTO_DB to a schema-19 reg_meta.db.");
const db = new Database(process.env.PROTO_DB, { readonly: true });
const setQ = db.query<{ id: number; n_items: number }, [string]>(
  "SELECT id, n_items FROM valueset WHERE hash = ?",
);
const itemsQ = db.query<
  { code: string; label: string | null; sentinel: number },
  [number]
>(
  `SELECT c.body code, l.body label, i.sentinel FROM vs_item i
   JOIN text c ON c.id = i.code_text LEFT JOIN text l ON l.id = i.label_text
   WHERE i.valueset_id = ? ORDER BY i.ord`,
);
const namesQ = db.query<{ name: string }, [number]>(
  `SELECT DISTINCT t.body name FROM valueset_name n
   JOIN text t ON t.id = n.name_text WHERE n.valueset_id = ? ORDER BY 1`,
);

type Item = { code: string; label: string | null; sentinel: number };
const cache = new Map<string, Item[]>();
function items(hash: string): Item[] {
  let found = cache.get(hash);
  if (!found) {
    const set = setQ.get(hash);
    found = set ? itemsQ.all(set.id) : [];
    cache.set(hash, found);
  }
  return found;
}
const pair = (item: Item) => JSON.stringify([item.code, item.label]);

/** Lists shown as one: more than half of each one's (code, label) pairs are in
 * the other; joined up over chains of such pairs. */
function families(sets: string[]): string[][] {
  const pairs = sets.map((hash) => new Set(items(hash).map(pair)));
  const root = sets.map((_, i) => i);
  const find = (i: number): number => {
    while (root[i] !== i) i = root[i] = root[root[i]];
    return i;
  };
  for (let i = 0; i < sets.length; i++)
    for (let j = i + 1; j < sets.length; j++) {
      if (find(i) === find(j)) continue;
      const [small, large] =
        pairs[i].size < pairs[j].size ? [pairs[i], pairs[j]] : [pairs[j], pairs[i]];
      if (small.size * 2 <= large.size) continue;
      let shared = 0;
      for (const p of small) if (large.has(p)) shared++;
      if (shared * 2 > large.size) root[find(j)] = find(i);
    }
  const out = new Map<number, string[]>();
  sets.forEach((hash, i) => {
    out.set(find(i), [...(out.get(find(i)) ?? []), hash]);
  });
  return [...out.values()];
}

type Row = {
  code: string;
  label: string | null;
  sentinel: boolean;
  sets: string[];
  /** How many codes a collapsed run stands for. */
  run?: number;
};
const collator = new Intl.Collator("sv", { numeric: true });
const rowsCache = new Map<string, Row[]>();

function merged(sets: string[]): Row[] {
  const key = sets.join();
  const cached = rowsCache.get(key);
  if (cached) return cached;
  const rows = new Map<string, Row>();
  for (const hash of sets)
    for (const item of items(hash)) {
      const k = pair(item);
      const row = rows.get(k) ?? {
        code: item.code,
        label: item.label,
        sentinel: false,
        sets: [],
      };
      row.sentinel ||= !!item.sentinel;
      row.sets.push(hash);
      rows.set(k, row);
    }
  const sorted = [...rows.values()].sort((a, b) =>
    collator.compare(a.code, b.code) || (a.code < b.code ? -1 : a.code > b.code ? 1 : 0),
  );
  rowsCache.set(key, sorted);
  return sorted;
}

/** The word after a label that only repeats its code ("7 poäng" -> "poäng"). */
function unit(row: Row): string | null {
  if (!/^\d+$/.test(row.code) || row.label === null) return null;
  const match = row.label.trim().match(/^(\d+)(?:\s+(\p{L}+))?$/u);
  return match && match[1] === row.code ? (match[2] ?? "").toLowerCase() : null;
}

/** #2559: five or more consecutive whole-number codes whose labels only repeat
 * the code (with at most one same word) read as one row. */
function collapse(rows: Row[]): Row[] {
  const out: Row[] = [];
  for (let i = 0; i < rows.length; ) {
    const word = unit(rows[i]);
    let j = i + 1;
    if (word !== null)
      while (
        j < rows.length &&
        unit(rows[j]) === word &&
        Number(rows[j].code) === Number(rows[j - 1].code) + 1 &&
        rows[j].sets.join() === rows[i].sets.join()
      )
        j++;
    if (j - i >= 5) {
      const range = `${rows[i].code}–${rows[j - 1].code}`;
      out.push({
        ...rows[i],
        code: range,
        label: word ? `${range} ${word}` : range,
        run: j - i,
      });
    } else out.push(...rows.slice(i, j));
    i = j;
  }
  return out;
}

function describe(sets: string[]) {
  const names = new Set<string>();
  for (const hash of sets) {
    const set = setQ.get(hash);
    if (set) for (const { name } of namesQ.all(set.id)) names.add(name);
  }
  const rows = merged(sets);
  return {
    sets,
    names: [...names],
    rows: collapse(rows).length,
    codes: new Set(sets.flatMap((hash) => items(hash).map((i) => i.code))).size,
    differing: rows.filter((row) => row.sets.length < sets.length).length
      ? new Set(
          rows.filter((r) => r.sets.length < sets.length).map((r) => r.code),
        ).size
      : 0,
  };
}

/** Alternative B: what a list changes from another. */
function changes(from: string, to: string) {
  const old = new Map(items(from).map((i) => [i.code, i.label]));
  const added: string[] = [];
  const relabelled: string[] = [];
  for (const { code, label } of items(to)) {
    if (!old.has(code)) added.push(code);
    else if (old.get(code) !== label) relabelled.push(code);
    old.delete(code);
  }
  return { added, removed: [...old.keys()], relabelled };
}

Bun.serve({
  port: Number(process.env.PROTO_PORT ?? 5493),
  idleTimeout: 120,
  async fetch(request) {
    const path = new URL(request.url).pathname;
    const body = await request.json();
    if (path === "/proto/families")
      return Response.json(families(body.sets).map(describe));
    if (path === "/proto/codes") {
      const q = String(body.q ?? "").toLowerCase();
      // A search finds single codes; only the whole list reads runs as one row.
      const all = q
        ? merged(body.sets).filter(
            (row) =>
              row.code.toLowerCase().includes(q) ||
              (row.label ?? "").toLowerCase().includes(q),
          )
        : collapse(merged(body.sets));
      return Response.json({ total: all.length, rows: all.slice(0, body.limit) });
    }
    if (path === "/proto/changes")
      return Response.json(changes(body.from, body.to));
    return new Response("not found", { status: 404 });
  },
});
