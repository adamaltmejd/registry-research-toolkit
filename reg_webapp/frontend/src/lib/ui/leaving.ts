/**
 * A press in one browse list that opens another list's page (a row of a
 * provider's page, under its register): the next list focuses the opened row,
 * unless the reader presses a key or the pointer before it arrives.
 */
let pending = false;

function stay(): void {
  pending = false;
  document.removeEventListener("keydown", stay, true);
  document.removeEventListener("pointerdown", stay, true);
}

export function leave(): void {
  pending = true;
  document.addEventListener("keydown", stay, true);
  document.addEventListener("pointerdown", stay, true);
}

/** Whether focus is to follow into this list, once: false after the first ask. */
export function arrive(): boolean {
  const arrived = pending;
  stay();
  return arrived;
}
