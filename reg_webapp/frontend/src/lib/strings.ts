import type { ListAnnouncement } from "@ui-sdk/solid/autocomplete";
import type { TreeAnnouncement } from "@ui-sdk/solid/tree";

/** Everything UI SDK would otherwise say in English, and the names its parts need
 * from us. The library ships no translations: a component that adds a word gets it
 * here, in both languages. The rest of the app's copy is English today. */
const STRINGS = {
  en: {
    expanded: "Expanded",
    collapsed: "Collapsed",
    loading: "Loading",
    loadFailed: (label: string) => `${label} did not load.`,
    results: (count: number) =>
      `${count} ${count === 1 ? "result" : "results"}`,
    fromYear: "From year",
    toYear: "To year",
  },
  sv: {
    expanded: "Utfälld",
    collapsed: "Hopfälld",
    loading: "Läser in",
    loadFailed: (label: string) => `Det gick inte att läsa in ${label}.`,
    results: (count: number) => (count === 1 ? "1 träff" : `${count} träffar`),
    fromYear: "Från år",
    toYear: "Till år",
  },
};

/** The table for the page's language, as the library's own number formats follow
 * `<html lang>`. */
export function strings() {
  return document.documentElement.lang.startsWith("sv")
    ? STRINGS.sv
    : STRINGS.en;
}

export function treeAnnouncement(change: TreeAnnouncement): string {
  const table = strings();
  switch (change.type) {
    case "expanded":
      return table.expanded;
    case "collapsed":
      return table.collapsed;
    case "loading":
      return table.loading;
    case "load-failed":
      return table.loadFailed(change.label);
  }
}

/** The palette's results. Its own status line says that it is searching and that
 * nothing matches, so only a count is added here. */
export function resultsAnnouncement(change: ListAnnouncement): string | null {
  return change.type === "results" && !change.loading && change.count > 0
    ? strings().results(change.count)
    : null;
}
