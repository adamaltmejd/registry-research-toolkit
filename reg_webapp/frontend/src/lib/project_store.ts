/** One browser-local working document. Rejected input remains byte-for-byte
 * downloadable; only a document accepted by WASM enters the typed draft. */
import { type Context, errMessage, triggerDownload } from "./api";
import type { components } from "./api-types-rust";
import { listeners } from "./listeners";
import { clampYearWindow, sameYearWindow } from "./period";
import {
  newProjectData,
  type ProjectData,
  type ProjectSeed,
} from "./project_data";
import { checkProject } from "./reg_core";
import { defaultStudyWindow, windowBounds } from "./window_bounds";

type Issue = components["schemas"]["Issue"];
const STORAGE_KEY = "reg_webapp:project_data";
/** The exact bytes last downloaded or opened. A draft read from storage is saved
 * only when it is byte-identical to them: it may hold undownloaded edits made
 * after the download. */
const SAVED_KEY = "reg_webapp:project_data_saved";

export interface ProjectSnapshot {
  draft: ProjectData | null;
  raw: string | null;
  issues: Issue[];
  storageError: string | null;
  /** A chosen file the browser could not read: /project says so, whichever
   * "Open" chose it (the top bar's goes there). Cleared by the next change,
   * the next file chosen and leaving /project. */
  openError: string | null;
  dirty: boolean;
}

const changes = listeners();
const reloads = listeners();
let snapshot: ProjectSnapshot = {
  draft: null,
  raw: null,
  issues: [],
  storageError: null,
  openError: null,
  dirty: false,
};

let lastDownloaded: string | null = null;
/** The last write of the draft failed, so this tab holds its only copy. */
let unwritten = false;

function publish(next: ProjectSnapshot): void {
  snapshot = next;
  changes.notify();
}

function replace(raw: string | null, persist: boolean): void {
  const check = raw === null ? null : checkProject(raw);
  const dirty = raw !== null && raw !== lastDownloaded;
  let storageError: string | null = null;
  if (persist) {
    unwritten = true;
    try {
      if (raw === null) localStorage.removeItem(STORAGE_KEY);
      else localStorage.setItem(STORAGE_KEY, raw);
      unwritten = false;
      if (lastDownloaded === null) localStorage.removeItem(SAVED_KEY);
      else localStorage.setItem(SAVED_KEY, lastDownloaded);
    } catch {
      storageError =
        "The browser could not save this draft. Download project_data.json to keep it.";
    }
  }
  publish({
    raw,
    draft: raw !== null && check?.ok ? (JSON.parse(raw) as ProjectData) : null,
    issues: check?.issues ?? [],
    storageError,
    openError: null,
    dirty,
  });
}

/** Take the stored draft, without writing it: at start, and after another tab
 * wrote it. */
function load(): void {
  const raw = localStorage.getItem(STORAGE_KEY);
  const saved = localStorage.getItem(SAVED_KEY);
  const replaced = raw !== snapshot.raw;
  if (!replaced && saved === lastDownloaded) return;
  lastDownloaded = saved;
  replace(raw, false);
  if (replaced) reloads.notify();
}

/** Another tab wrote to storage. Every edit writes the whole draft, so a tab
 * that kept an old copy would write it over that tab's edits. */
function follow(event: StorageEvent): void {
  if (event.storageArea !== localStorage) return;
  if (event.key === SAVED_KEY) {
    lastDownloaded = event.newValue;
    const dirty = snapshot.raw !== null && snapshot.raw !== lastDownloaded;
    publish({ ...snapshot, dirty });
    return;
  }
  // A null key is `localStorage.clear()`.
  if (event.key !== STORAGE_KEY && event.key !== null) return;
  if (unwritten) return;
  try {
    load();
  } catch {
    publish({
      ...snapshot,
      storageError:
        "The browser could not read its saved draft, so this tab may be out of date. Reload the page.",
    });
  }
}

export const projectStore = {
  subscribe: changes.subscribe,
  /** Called when the draft was replaced by the stored one: what a page asked or
   * staged about the old one no longer holds. */
  onReload: reloads.subscribe,
  getSnapshot(): ProjectSnapshot {
    return snapshot;
  },
  get draft(): ProjectData | null {
    return snapshot.draft;
  },
  get raw(): string | null {
    return snapshot.raw;
  },
  /** An opened file is saved as it is on disk, so it is not unsaved. */
  open(raw: string): void {
    lastDownloaded = raw;
    replace(raw, true);
  },
  setOpenError(message: string | null): void {
    if (snapshot.openError === message) return;
    publish({ ...snapshot, openError: message });
  },
  newProject(seed: ProjectSeed): void {
    lastDownloaded = null;
    replace(`${JSON.stringify(newProjectData(seed), null, 2)}\n`, true);
  },
  discard(): void {
    lastDownloaded = null;
    replace(null, true);
  },
  /** Write `fields` into the draft; one set to `undefined` leaves the file. */
  updateField(fields: Partial<ProjectData>): void {
    if (snapshot.draft === null) return;
    replace(
      `${JSON.stringify({ ...snapshot.draft, ...fields }, null, 2)}\n`,
      true,
    );
  },
  download(): void {
    if (snapshot.raw === null) return;
    triggerDownload(
      new Blob([snapshot.raw], { type: "application/json" }),
      "project_data.json",
    );
    lastDownloaded = snapshot.raw;
    try {
      localStorage.setItem(SAVED_KEY, snapshot.raw);
    } catch {
      // Only a reload's "unsaved" mark depends on it.
    }
    publish({ ...snapshot, dirty: false });
  },
};

/** Start a new project over the default study window (the top bar's and the
 * project page's "Create a project"). */
export function startProject(context: Context): void {
  projectStore.newProject({
    regkit_version: context.regkit_version,
    catalog: context.catalog,
    window: defaultStudyWindow(windowBounds(context)),
  });
}

/** Open a project_data.json the reader chose (the project page's "Open
 * project_data.json…" and the top bar's "Open a project…"). A saved window
 * outside this deployment's catalog span is clamped into it at open, so the
 * exported project never keeps decades the catalog cannot hold (#1037). A
 * project drafted on another catalog is left as it is: its span is not this
 * one's, and the check reports the mismatch. A file the browser cannot read
 * opens nothing; /project shows why. */
export async function openProjectFile(
  file: File,
  context: Context | null,
): Promise<void> {
  projectStore.setOpenError(null);
  let text: string;
  try {
    text = await file.text();
  } catch (error) {
    // The browser's message may end in its own full stop.
    const reason = errMessage(error).replace(/\.+$/, "");
    projectStore.setOpenError(
      `Could not read the file: ${reason}. Choose it again.`,
    );
    return;
  }
  // Offered only without a project, but another tab can make one while the file
  // picker is open.
  if (projectStore.raw !== null) {
    projectStore.setOpenError(
      "The file was not opened: another tab has since created or opened a project. Discard that project first.",
    );
    return;
  }
  projectStore.open(text);
  const bounds = windowBounds(context);
  const draft = projectStore.draft;
  if (bounds.enforced && draft?.window && draft.catalog === context?.catalog) {
    const window = clampYearWindow(draft.window, bounds.min, bounds.max);
    if (!sameYearWindow(window, draft.window))
      projectStore.updateField({ window });
  }
}

/** Called after WASM initializes, before the app renders. Never migrate a stored
 * document: the same check and rejection path applies to storage and uploads. */
export function startDraftLifecycle(): void {
  try {
    load();
    window.addEventListener("storage", follow);
  } catch {
    publish({
      ...snapshot,
      storageError:
        "The browser could not read its saved draft. Open project_data.json to continue.",
    });
  }
}
