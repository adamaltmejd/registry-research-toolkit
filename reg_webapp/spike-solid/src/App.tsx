import { createMemo, Errored, Loading } from "solid-js";
import { BrowseTree, type CurrentRow, treeController } from "./BrowseTree";
import { ColumnList, listController } from "./ColumnList";
import { loadTree, syntheticColumn } from "./data";
import { currentPath } from "./router";

export function App() {
  const nodes = createMemo(() => loadTree());
  const fqidPath = createMemo(() => currentPath().startsWith("/catalog") ? currentPath().replace(/^\/catalog\/?/, "") : "");

  // The row the page belongs to: a register, or a provider; a synthetic
  // variable page (`<register>/r<n>/v<m>`) lives under its register.
  const current = createMemo<CurrentRow | null>(() => {
    const path = fqidPath();
    if (path === "") return null;
    const segments = path.split("/");
    const key = segments.slice(0, Math.min(segments.length, 2)).join("/");
    return { key, exact: key === path };
  });
  const subject = createMemo(() => {
    const row = current();
    return row !== null && row.key.includes("/") ? row.key : null;
  });
  const sections = createMemo(() => {
    const s = subject();
    return s === null ? [] : syntheticColumn(s);
  });
  const selectedId = createMemo(() => {
    const row = current();
    return row !== null && !row.exact ? fqidPath() : null;
  });

  return (
    <main class="shell">
      <Errored fallback={(err) => <p class="error">The register list did not load: {String(err())}</p>}>
        <Loading fallback={<p aria-busy="true">Loading the catalog…</p>}>
          <BrowseTree
            nodes={nodes()}
            current={current()}
            onRight={() => {
              if (subject() === null) return false;
              listController.focus();
              return true;
            }}
          />
        </Loading>
      </Errored>
      <ColumnList
        label={subject() === null ? "Variables" : `Variables in ${subject()}`}
        sections={sections()}
        selectedId={selectedId()}
        onLeft={() => treeController.focus()}
      />
    </main>
  );
}
