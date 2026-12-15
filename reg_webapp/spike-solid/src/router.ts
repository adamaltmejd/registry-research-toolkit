import { createSignal } from "solid-js";

// Client-only spike: a module-scope signal is enough (the real app keeps its
// vanilla router store, which Solid would read the same way).
const [path, setPath] = createSignal(location.pathname);
addEventListener("popstate", () => setPath(location.pathname));

export const currentPath = path;

export function navigate(href: string): void {
  if (href === location.pathname) return;
  history.pushState(null, "", href);
  setPath(href);
}
