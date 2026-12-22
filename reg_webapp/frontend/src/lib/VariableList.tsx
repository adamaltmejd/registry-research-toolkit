import { createMemo, createSignal } from "solid-js";
import { wholeRegisters } from "./api";
import nodeStyles from "./CatalogNodeView.module.css";
import {
  catalogHref,
  leafSlug,
  rankFilter,
  rankVariables,
  sortedRegisters,
  svCollator,
} from "./catalog";
import {
  CLASSIFICATIONS,
  CLASSIFICATIONS_LABEL,
  classFamiliesRead,
  sharedShow,
} from "./catalog_names";
import {
  type ColumnItem,
  foldGroups,
  sortedVariables,
  variableItems,
} from "./column_items";
import { FilterInput } from "./FilterInput";
import { Highlight } from "./Highlight";
import {
  createCatalogRead,
  createRegisterLens,
  createRegisterLensKeys,
  createResource,
} from "./reactive";
import { ColumnList, type ColumnListProps } from "./ui/ColumnList";

type Column = Omit<ColumnListProps, "label" | "class" | "filter"> & {
  /** How many rows the list holds with no filter, and with this one. */
  rows: { total: number; shown: number } | null;
};

const NO_LIST: Column = {
  rows: null,
  sections: [],
  size: 0,
  selectedId: null,
  selectedExact: false,
  empty: "Choose a register to list its variables.",
  error: null,
};

const noMatch = (needle: string, what: string) =>
  `No ${what} match “${needle.trim()}”. Clear the filter to list them all.`;
const notLoaded = (reason: string | null) =>
  `The variables did not load${reason ? ` (${reason})` : ""}. Reload the page to try again.`;

/**
 * The variables column (DESIGN.md → Layout): a register's variables, or on a
 * provider's page every variable of its registers, or the classifications. Its
 * filter box filters this column only and belongs to the list's root: it starts
 * empty when another one opens.
 */
export function VariableList(props: {
  registerFqid: string | null;
  providerFqid: string | null;
  /** A classification page's address (`class` or under it), or null. */
  classPath: string | null;
  selectedFqid: string | null;
  class?: string;
}) {
  const root = () =>
    props.registerFqid ??
    props.providerFqid ??
    (props.classPath === null ? null : CLASSIFICATIONS);
  // Belongs to its root: another root's text does not count.
  const [filter, setFilter] = createSignal<{
    root: string | null;
    text: string;
  }>({ root: null, text: "" });
  const needle = createMemo(() =>
    filter().root === root() ? filter().text : "",
  );
  const register = createRegisterColumn(
    () => props.registerFqid,
    () => props.selectedFqid,
    needle,
  );
  const provider = createProviderColumn(() => props.providerFqid, needle);
  const classifications = createClassificationColumn(
    () => props.classPath,
    needle,
  );
  const column = createMemo(
    () => register() ?? provider() ?? classifications() ?? NO_LIST,
  );
  const label = () =>
    props.classPath === null ? "Variables" : CLASSIFICATIONS_LABEL;
  return (
    <ColumnList
      {...column()}
      label={label()}
      class={props.class}
      filter={
        <FilterInput
          value={needle()}
          onChange={(text) => setFilter({ root: root(), text })}
          total={column().rows?.total ?? 0}
          shown={column().rows?.shown ?? null}
          label={`Filter ${label().toLowerCase()}`}
          placeholder={`Filter ${label().toLowerCase()}…`}
        />
      }
      renderName={(item) => (
        <span class={nodeStyles.variableLabel}>
          <Highlight text={item.label ?? item.name} needle={needle()} />
        </span>
      )}
    />
  );
}

/** A register's variables, the filter's matches first; null without a register. */
function createRegisterColumn(
  registerFqid: () => string | null,
  selectedFqid: () => string | null,
  needle: () => string,
): () => Column | null {
  const resource = createResource(registerFqid, (signal, fqid) =>
    sharedShow(fqid, signal),
  );
  const node = createMemo(() => {
    const { data } = resource();
    return data?.kind === "register" ? data : null;
  });
  const lens = createRegisterLens(node, createRegisterLensKeys(registerFqid));
  const list = createMemo(() => {
    const at = lens();
    // While the filter's years load, the whole list: the page says it is loading.
    const variables = sortedVariables(at.state === "on" ? at : node());
    const setOf = new Map(
      (node()?.sets ?? []).flatMap((set) =>
        (set.members ?? []).map((member) => [member, set] as const),
      ),
    );
    return {
      variables,
      setOf,
      whole: foldGroups(variableItems(variables, variables), setOf, false),
    };
  });
  const items = createMemo(() => {
    const { variables, setOf, whole } = list();
    return needle().trim() === ""
      ? whole
      : foldGroups(
          variableItems(
            variables,
            rankVariables(variables, needle(), (fqid) => setOf.get(fqid)?.name),
          ),
          setOf,
          true,
        );
  });
  const sections = createMemo(() => [
    { id: "variables", label: null, items: items() },
  ]);
  return createMemo(() => {
    const fqid = registerFqid();
    if (fqid === null) return null;
    const { variables, setOf, whole } = list();
    const shown = node();
    const selected = selectedFqid();
    // A member's address shows its group's page, so its group's row is selected.
    const selectedId = setOf.get(selected ?? "")?.fqid ?? selected;
    const listed = items().some((item) => item.id === selectedId);
    return {
      rows: shown && { total: whole.length, shown: items().length },
      subject: shown?.name,
      href: shown ? catalogHref(fqid) : undefined,
      size: variables.length,
      root: fqid,
      sections: resource().loading ? null : sections(),
      selectedId: listed ? selectedId : null,
      selectedExact: listed && selectedId === selected,
      empty: needle().trim()
        ? noMatch(needle(), "variables")
        : "This register lists no variables.",
      error: resource().loading || shown ? null : notLoaded(resource().error),
    };
  });
}

/** A provider's page: every variable of its registers, one section per register,
 * in the register column's order. Its rows open a page under another register, so
 * they are leaving rows. Null without a provider. */
function createProviderColumn(
  providerFqid: () => string | null,
  needle: () => string,
): () => Column | null {
  const resource = createResource(providerFqid, (signal, fqid) =>
    sharedShow(fqid, signal),
  );
  const provider = () => {
    const { data } = resource();
    return data?.kind === "provider" ? data : null;
  };
  const registers = createMemo(() => {
    const node = provider();
    return sortedRegisters(node ? wholeRegisters(node) : []).map(
      (register) => ({ register, variables: sortedVariables(register) }),
    );
  });
  const sections = createMemo(() =>
    registers().map(({ register, variables }) => ({
      id: `register:${register.fqid}`,
      label: register.name,
      items: variableItems(variables, rankVariables(variables, needle()), true),
    })),
  );
  return createMemo(() => {
    const fqid = providerFqid();
    if (fqid === null) return null;
    const node = provider();
    const size = registers().reduce((sum, r) => sum + r.variables.length, 0);
    return {
      rows: node && {
        total: size,
        shown: sections().reduce((sum, s) => sum + s.items.length, 0),
      },
      subject: node?.name,
      href: node ? catalogHref(fqid) : undefined,
      size,
      root: fqid,
      sections: resource().loading ? null : sections(),
      selectedId: null,
      selectedExact: false,
      empty: needle().trim()
        ? noMatch(needle(), "variables")
        : "This provider lists no variables.",
      error: resource().loading || node ? null : notLoaded(resource().error),
    };
  });
}

/** The classification pages' column: every classification, by name in Swedish
 * collation. A version's address selects its classification's row. Null off the
 * classification pages. */
function createClassificationColumn(
  classPath: () => string | null,
  needle: () => string,
): () => Column | null {
  const families = createCatalogRead(classFamiliesRead);
  const sections = createMemo(() => {
    const items: ColumnItem[] = rankFilter(
      [...(families().value ?? [])].sort((a, b) =>
        svCollator.compare(a.name, b.name),
      ),
      needle(),
      (family) => [family.name, leafSlug(family.fqid)],
    ).map((family) => ({
      id: family.fqid,
      name: family.name,
      href: catalogHref(family.fqid),
      inProject: 0,
    }));
    return [{ id: "classifications", label: null, items }];
  });
  return createMemo(() => {
    const path = classPath();
    if (path === null) return null;
    const { value, loading } = families();
    const { items } = sections()[0];
    const selectedId =
      path === CLASSIFICATIONS ? null : path.split("/").slice(0, 2).join("/");
    const listed = items.some((item) => item.id === selectedId);
    return {
      rows: value && { total: value.length, shown: items.length },
      size: value?.length ?? 0,
      href: catalogHref(CLASSIFICATIONS),
      root: CLASSIFICATIONS,
      sections: loading ? null : sections(),
      selectedId: listed ? selectedId : null,
      selectedExact: listed && path === selectedId,
      empty: needle().trim()
        ? noMatch(needle(), "classifications")
        : "The catalog has no classifications.",
      error:
        loading || value !== null
          ? null
          : "The classifications did not load. Reload the page to try again.",
    };
  });
}
