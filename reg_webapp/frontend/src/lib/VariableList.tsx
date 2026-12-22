import { createMemo, createSignal, Show } from "solid-js";
import nodeStyles from "./CatalogNodeView.module.css";
import { catalogHref, leafSlug, rankFilter, svCollator } from "./catalog";
import {
  CLASSIFICATIONS,
  CLASSIFICATIONS_LABEL,
  classFamiliesRead,
  sharedShow,
} from "./catalog_names";
import {
  type ColumnItem,
  columnItem,
  foldRows,
  matchRows,
} from "./column_items";
import { FilterInput } from "./FilterInput";
import { Highlight, Matched } from "./Highlight";
import { ProviderColumn } from "./ProviderColumn";
import {
  createCatalogRead,
  createRegisterLens,
  createRegisterLensKeys,
  createResource,
} from "./reactive";
import { ColumnList, type ColumnListProps } from "./ui/ColumnList";

type Column = Omit<
  ColumnListProps,
  "label" | "class" | "filter" | "filterable" | "needle"
> & {
  /** How many rows the list holds with no filter, and with this one. */
  rows: { total: number; shown: number } | null;
};

const NO_LIST: Column = {
  rows: null,
  items: [],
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
 * provider's page the lists of its registers, or the classifications. Its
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
  return (
    <Show
      when={props.providerFqid}
      keyed
      fallback={
        <FlatColumn
          registerFqid={props.registerFqid}
          classPath={props.classPath}
          selectedFqid={props.selectedFqid}
          class={props.class}
        />
      }
    >
      {(fqid) => <ProviderColumn fqid={fqid} class={props.class} />}
    </Show>
  );
}

/** A register's variables or the classifications, as one flat list. */
function FlatColumn(props: {
  registerFqid: string | null;
  classPath: string | null;
  selectedFqid: string | null;
  class?: string;
}) {
  const root = createMemo(
    () =>
      props.registerFqid ?? (props.classPath === null ? null : CLASSIFICATIONS),
  );
  // Emptied when the root changes.
  const [needle, setNeedle] = createSignal(() => {
    root();
    return "";
  });
  const register = createRegisterColumn(
    () => props.registerFqid,
    () => props.selectedFqid,
    needle,
  );
  const classifications = createClassificationColumn(
    () => props.classPath,
    needle,
  );
  const column = createMemo(() => register() ?? classifications() ?? NO_LIST);
  const label = () =>
    props.classPath === null ? "Variables" : CLASSIFICATIONS_LABEL;
  return (
    <ColumnList
      {...column()}
      label={label()}
      class={props.class}
      needle={needle()}
      filterable={root() !== null}
      filter={
        <FilterInput
          value={needle()}
          onChange={setNeedle}
          total={column().rows?.total ?? 0}
          shown={column().rows?.shown ?? null}
          label={`Filter ${label().toLowerCase()}`}
          placeholder={`Filter ${label().toLowerCase()}…`}
        />
      }
      renderName={(item) => (
        <span class={nodeStyles.variableLabel} lang="sv">
          <Highlight
            text={item.label ?? item.name}
            needle={needle()}
            wrapSlashes
          />
          {item.matched !== undefined && (
            <Matched name={item.matched} needle={needle()} />
          )}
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
    const variables =
      at.state === "on" ? at.variables : (node()?.variables ?? []);
    return foldRows(variables, node()?.sets ?? []);
  });
  const items = createMemo(() => matchRows(list(), needle()).map(columnItem));
  return createMemo(() => {
    const fqid = registerFqid();
    if (fqid === null) return null;
    const shown = node();
    const selected = selectedFqid();
    // A member's address shows its group's page, so its group's row is selected.
    const selectedId =
      list().find((row) =>
        row.members?.some((member) => member.fqid === selected),
      )?.fqid ?? selected;
    const listed = items().some((item) => item.id === selectedId);
    return {
      rows: shown && { total: list().length, shown: items().length },
      subject: shown?.name,
      href: shown ? catalogHref(fqid) : undefined,
      size: list().length,
      items: resource().loading ? null : items(),
      selectedId: listed ? selectedId : null,
      selectedExact: listed && selectedId === selected,
      empty: needle().trim()
        ? noMatch(needle(), "variables")
        : "This register lists no variables.",
      error: resource().loading || shown ? null : notLoaded(resource().error),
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
  const items = createMemo((): ColumnItem[] =>
    rankFilter(
      [...(families().value ?? [])].sort((a, b) =>
        svCollator.compare(a.name, b.name),
      ),
      needle(),
      (family) => [family.name, leafSlug(family.fqid)],
    ).map((family) => ({
      id: family.fqid,
      name: family.name,
      href: catalogHref(family.fqid),
    })),
  );
  return createMemo(() => {
    const path = classPath();
    if (path === null) return null;
    const { value, loading } = families();
    const selectedId =
      path === CLASSIFICATIONS ? null : path.split("/").slice(0, 2).join("/");
    const listed = items().some((item) => item.id === selectedId);
    return {
      rows: value && { total: value.length, shown: items().length },
      size: value?.length ?? 0,
      href: catalogHref(CLASSIFICATIONS),
      items: loading ? null : items(),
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
