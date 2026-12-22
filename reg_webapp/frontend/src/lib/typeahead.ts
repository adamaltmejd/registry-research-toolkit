/** Whether a selection change came from typing a letter. UI SDK selects as
 * type-ahead moves; ours moves focus only (DESIGN.md → BrowseTree), so the caller
 * cancels it. */
export function isTypeahead(details: {
  reason: string;
  event?: Event;
}): boolean {
  return (
    details.reason === "list-navigation" &&
    details.event instanceof KeyboardEvent &&
    details.event.key.length === 1
  );
}

/** The arrow alone: with a modifier it is the browser's or the library's. */
export const isPlainArrow = (
  event: KeyboardEvent,
  key: "ArrowLeft" | "ArrowRight",
): boolean =>
  event.key === key && !event.altKey && !event.metaKey && !event.ctrlKey;
