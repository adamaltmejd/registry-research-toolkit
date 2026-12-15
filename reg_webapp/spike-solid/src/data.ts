export interface BrowseNode {
  id: string;
  name: string;
  href: string;
  children: BrowseNode[];
}

interface RootShow {
  kind: string;
  providers?: { fqid: string; name?: string | null; registers: { fqid: string; name?: string | null }[] }[];
}

export const href = (fqid: string) => `/catalog/${fqid}`;

export async function loadTree(): Promise<BrowseNode[]> {
  const resp = await fetch("/api/catalog");
  if (!resp.ok) throw new Error(`GET /api/catalog: ${resp.status}`);
  const root = ((await resp.json()) as { data: RootShow }).data;
  return (root.providers ?? []).map((p) => ({
    id: p.fqid,
    name: p.name ?? p.fqid,
    href: href(p.fqid),
    children: p.registers.map((r) => ({ id: r.fqid, name: r.name ?? r.fqid, href: href(r.fqid), children: [] })),
  }));
}

export interface ColumnItem {
  id: string;
  name: string;
  href: string;
}
export interface ColumnSection {
  id: string;
  label: string;
  items: ColumnItem[];
}

const WORDS = ["income", "municipality", "education level", "employment status", "sector", "occupation code",
  "family type", "disposable income per consumption unit", "country of birth", "civil status", "SSYK 2012", "year of immigration"];

// A provider page's shape at the size that forces virtualization: sections per
// register, ~5,000 rows, names long enough that some wrap.
export function syntheticColumn(subject: string, total = 5000, sections = 20): ColumnSection[] {
  const per = Math.ceil(total / sections);
  return Array.from({ length: sections }, (_, s) => ({
    id: `${subject}/r${s}`,
    label: `Register ${s + 1} of ${subject}`,
    items: Array.from({ length: per }, (_, i) => {
      const n = s * per + i;
      const words = Array.from({ length: 1 + (n % 5) }, (_, k) => WORDS[(n * 7 + k * 3) % WORDS.length]);
      const name = `${words.join(", ")} ${n}`;
      return { id: `${subject}/r${s}/v${i}`, name: name[0].toUpperCase() + name.slice(1), href: href(`${subject}/r${s}/v${i}`) };
    }),
  }));
}
