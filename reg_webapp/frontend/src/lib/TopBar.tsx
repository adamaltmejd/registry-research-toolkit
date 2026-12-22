import {
  Autocomplete,
  AutocompleteContent,
  AutocompleteGroup,
  AutocompleteGroupLabel,
  AutocompleteInput,
  AutocompleteItem,
  AutocompleteList,
  type ListAnnouncement,
} from "@ui-sdk/solid/autocomplete";
import {
  createEffect,
  createMemo,
  createSignal,
  For,
  onSettled,
  Show,
} from "solid-js";
import {
  brandName,
  type Context,
  SEARCH_MIN_QUERY_LENGTH,
  search,
  stewardConfig,
} from "./api";
import paletteStyles from "./CommandPalette.module.css";
import { rankFilter } from "./catalog";
import { ProjectBanner } from "./ProjectBanner";
import {
  ACTIONS,
  ARM_HEADERS,
  ARM_LIMIT,
  ARMS,
  DEBOUNCE_MS,
  hitRows,
  type PaletteRow,
} from "./palette_rows";
import { commandShortcutHint, isMacPlatform } from "./platform";
import type { ProjectCheck } from "./project_check";
import { createResource } from "./reactive";
import { REGKIT_SITE } from "./site";
import styles from "./TopBar.module.css";
import { Button } from "./ui/Button";
import { EntityPill } from "./ui/EntityPill";
import { StatusRow } from "./ui/StatusRow";
import { Wordmark } from "./Wordmark";

const mac = isMacPlatform();

export const svgHref = (svg: string) =>
  `data:image/svg+xml,${encodeURIComponent(svg)}`;

/** The narrow register browser's button, wired by the shell that owns the
 * browser. */
export interface RegisterBrowserButton {
  open: boolean;
  /** The register column's id. */
  controls: string;
  onToggle: () => void;
  /** A search result was chosen: the browser closes. */
  onSearchChoose: () => void;
  ref: (button: HTMLButtonElement) => void;
}

/** The top bar (DESIGN.md → Layout): the brand, the one search bar on the
 * window's axis and, below the narrow breakpoint, the button that shows the
 * register browser. It publishes its height as `--top-bar-height`. */
export function TopBar(props: {
  context: Context | null;
  validation: ProjectCheck;
  browser: RegisterBrowserButton;
}) {
  let header!: HTMLElement;
  const brand = () => brandName(props.context);
  const config = () => stewardConfig(props.context);

  onSettled(() => {
    const root = document.documentElement;
    const observer = new ResizeObserver(() => {
      root.style.setProperty(
        "--top-bar-height",
        `${header.getBoundingClientRect().height}px`,
      );
    });
    observer.observe(header);
    return () => {
      observer.disconnect();
      root.style.removeProperty("--top-bar-height");
    };
  });

  return (
    <header ref={header} class={styles.topBar}>
      <div class={styles.inner}>
        <Show when={REGKIT_SITE || brand()}>
          <div class={styles.brand}>
            <a href="/" class={styles.brandLink}>
              <Show
                when={REGKIT_SITE}
                fallback={
                  <>
                    <span class={styles.brandName}>{brand()}</span>
                    <Show when={config()}>
                      {(steward) => (
                        <img
                          class={styles.brandLogo}
                          alt={brand() ?? ""}
                          src={svgHref(steward().logo)}
                        />
                      )}
                    </Show>
                  </>
                }
              >
                <Wordmark class={styles.wordmark} />
                <span class="visually-hidden">Register Research Toolkit</span>
              </Show>
            </a>
          </div>
        </Show>
        <Search onChoose={() => props.browser.onSearchChoose()} />
        <span class={styles.menu}>
          <Button
            ref={props.browser.ref}
            aria-label="Browse registers"
            title="Browse registers"
            aria-expanded={props.browser.open ? "true" : "false"}
            aria-controls={props.browser.controls}
            onPress={() => props.browser.onToggle()}
          >
            <svg viewBox="0 0 16 16" width="16" height="16" aria-hidden="true">
              <path
                d="M2 4h12M2 8h12M2 12h12"
                fill="none"
                stroke="currentColor"
                stroke-width="1.6"
              />
            </svg>
          </Button>
        </span>
        <ProjectBanner context={props.context} validation={props.validation} />
      </div>
    </header>
  );
}

/** What a screen reader hears as results land. The palette's own status line says
 * that it is searching and that nothing matches, so only a count is added. */
function resultsAnnouncement(change: ListAnnouncement): string | null {
  if (change.type !== "results" || change.loading || change.count === 0)
    return null;
  return `${change.count} ${change.count === 1 ? "result" : "results"}`;
}

/** The search field and the palette under it (DESIGN.md → Layout → Top bar): for
 * registers, variables and the app's places. The palette opens as the text reaches
 * the search minimum, and on Enter or ⌘K. Focus stays in the field and the arrow
 * keys move a highlight through the rows; none is highlighted before that, so
 * Enter never opens a row the reader did not reach. Escape closes the palette
 * first, then clears the text. */
function Search(props: { onChoose: () => void }) {
  let input!: HTMLInputElement;
  const [field, setField] = createSignal<HTMLDivElement | null>(null);
  const [text, setText] = createSignal("");
  const [open, setOpen] = createSignal(false);
  /** Raised when the palette opens on a failed search, which then runs again. */
  const [attempt, setAttempt] = createSignal(0);
  const show = () => {
    if (!open() && results().error) setAttempt((n) => n + 1);
    setOpen(true);
  };

  onSettled(() => {
    // ⌘K on macOS, Ctrl+K elsewhere; Shift+⌘K is a different chord.
    const onKey = (event: KeyboardEvent) => {
      if (event.key.toLowerCase() !== "k" || event.altKey || event.shiftKey)
        return;
      if ((event.metaKey && mac) || (event.ctrlKey && !mac)) {
        event.preventDefault();
        input.focus();
        show();
      }
    };
    window.addEventListener("keydown", onKey);
    return () => window.removeEventListener("keydown", onKey);
  });

  const typed = createMemo(() => text().trim());
  // The query the server sees, `DEBOUNCE_MS` after the last keystroke.
  const [query, setQuery] = createSignal("");
  createEffect(typed, (value) => {
    const timer = setTimeout(() => setQuery(value), DEBOUNCE_MS);
    return () => clearTimeout(timer);
  });
  const results = createResource(
    () =>
      query().length >= SEARCH_MIN_QUERY_LENGTH
        ? `${attempt()}:${query()}`
        : null,
    (signal) =>
      Promise.all(
        ARMS.map((type) => search(query(), { signal, type, limit: ARM_LIMIT })),
      ),
  );
  const groups = createMemo(() =>
    [
      {
        id: "action",
        label: "Go to",
        rows: rankFilter([...ACTIONS], typed(), (a) => [a.label, a.detail]),
      },
      ...ARMS.map((type, i) => {
        const page = results().data?.[i];
        return {
          id: type,
          label: ARM_HEADERS[type],
          rows: page ? hitRows(page) : [],
        };
      }),
    ].filter((group) => group.rows.length > 0),
  );
  const pending = () =>
    typed().length >= SEARCH_MIN_QUERY_LENGTH &&
    (typed() !== query() || results().loading);
  const status = () => {
    if (pending()) return "Searching…";
    if (typed() !== "" && typed().length < SEARCH_MIN_QUERY_LENGTH)
      return `Type ${SEARCH_MIN_QUERY_LENGTH} characters to search.`;
    if (query() !== "" && groups().every((group) => group.id === "action"))
      return `Nothing matches “${query()}”.`;
    return "";
  };

  return (
    <Autocomplete
      value={text()}
      onValueChange={(next, details) => {
        // A chosen row is a place to go, not text for the field.
        if (details.reason === "item-press") {
          details.cancel();
          setText("");
          setOpen(false);
          props.onChoose();
          return;
        }
        setText(next);
        if (next.trim().length >= SEARCH_MIN_QUERY_LENGTH) show();
      }}
      open={open()}
      onOpenChange={(next, details) => {
        // Typing opens it above, at the search minimum, and Enter keeps it open
        // (`onSubmit`); leaving the window leaves it as it is.
        if (
          details.reason === "input-change" ||
          details.reason === "input-commit" ||
          details.reason === "window-blur"
        )
          details.cancel();
        else if (next) show();
        else setOpen(false);
      }}
      onSubmit={show}
      filter={false}
      status={results().error ? "error" : pending() ? "loading" : "idle"}
      announcement={resultsAnnouncement}
    >
      <div ref={setField} class={styles.search}>
        <AutocompleteInput
          ref={(node: HTMLInputElement) => {
            input = node;
          }}
          type="search"
          aria-label="Search registers, variables"
          class={styles.searchInput}
          placeholder="Search registers, variables…"
          autocomplete="off"
          // The library's Escape only closes the palette; the next one clears.
          onKeyDown={(event: KeyboardEvent) => {
            if (event.key === "Escape" && !event.isComposing && !open())
              setText("");
          }}
        />
        <kbd class={styles.hint} aria-hidden="true">
          {text() === "" ? commandShortcutHint(mac) : "Esc"}
        </kbd>
      </div>
      <AutocompleteContent
        anchor={field()}
        side="bottom"
        align="start"
        sideOffset={4}
        class={(state) => [
          paletteStyles.popover,
          state.open ? "motion-rise-in" : "motion-rise-out",
        ]}
      >
        <div class={paletteStyles.body}>
          <output
            class={paletteStyles.status}
            aria-busy={pending() ? "true" : undefined}
          >
            <Show when={results().error} fallback={status()}>
              {(error) => (
                <StatusRow tone="error">Search failed: {error()}</StatusRow>
              )}
            </Show>
          </output>
          <AutocompleteList
            aria-label="Registers, variables and places"
            class={paletteStyles.menu}
          >
            <For each={groups()} keyed={(group) => group.id}>
              {(group) => (
                <AutocompleteGroup class={paletteStyles.section}>
                  <AutocompleteGroupLabel
                    class={["micro-label", paletteStyles.header]}
                  >
                    {group().label}
                  </AutocompleteGroupLabel>
                  <For each={group().rows} keyed={(row) => row.id}>
                    {(row) => <PaletteItem row={row()} />}
                  </For>
                </AutocompleteGroup>
              )}
            </For>
          </AutocompleteList>
        </div>
      </AutocompleteContent>
    </Autocomplete>
  );
}

/** A row, a link: a click and Enter follow it through the app's own link
 * handling. */
function PaletteItem(props: { row: PaletteRow }) {
  return (
    <AutocompleteItem
      value={props.row.id}
      label={props.row.label}
      class={paletteStyles.item}
      // The item's children arrive in the attributes.
      // oxlint-disable-next-line jsx-a11y/anchor-has-content
      render={(attributes) => <a {...attributes} href={props.row.href} />}
    >
      <span class={paletteStyles.label}>
        <Show when={props.row.type} fallback={props.row.label}>
          {(type) => <EntityPill entity={type()} name={props.row.label} />}
        </Show>
      </span>
      <Show when={props.row.detail}>
        <span class={paletteStyles.detail}>{props.row.detail}</span>
      </Show>
    </AutocompleteItem>
  );
}
