/** A browse row that is selected: a listbox option, a React Aria tree row, or the
 * label of a UI SDK tree item (whose item element also holds its children). */
const SELECTED =
  '[role="option"][data-selected], [role="row"][data-selected], [data-slot="tree-label"][data-selected]';

/**
 * The selection bar of a browse column (DESIGN.md → ColumnList): one 2px accent
 * bar that translates between items at `duration-base`/`ease-out` when the
 * selection moves, instead of a static bar per row.
 *
 * The column renders the bar as an `aria-hidden` sibling of its list inside a
 * positioned scroll box; this places it on the selected row whenever the box's DOM
 * changes, since a list renders its rows in passes of its own, after the column's.
 * It moves without a transition when the selected row stays the same (a group
 * above it collapsed), on the first placement (nothing animates on page load) and
 * when the selection reappears after none. The rows' CSS drops their own static bar
 * while the box carries `data-selection-bar`. Returns its removal.
 */
export function followSelection(
  box: HTMLElement,
  getBar: () => HTMLElement | null,
): () => void {
  let last: Element | null = null;
  let frame = 0;

  const place = () => {
    frame = 0;
    const bar = getBar();
    // No bar (React's virtualized list): the rows draw their own.
    if (!bar) {
      delete box.dataset.selectionBar;
      last = null;
      return;
    }
    box.dataset.selectionBar = "";
    const row = box.querySelector<HTMLElement>(SELECTED);
    if (!row) {
      bar.hidden = true;
      last = null;
      return;
    }
    bar.style.transition = last !== null && last !== row ? "" : "none";
    bar.hidden = false;
    // By rectangle, not `offsetTop`: a section's box can be the row's own
    // offset parent.
    const at = row.getBoundingClientRect();
    const top = at.top - box.getBoundingClientRect().top + box.scrollTop;
    bar.style.transform = `translateY(${top}px)`;
    bar.style.height = `${at.height}px`;
    last = row;
  };
  const schedule = () => {
    if (frame === 0) frame = requestAnimationFrame(place);
  };

  const mutations = new MutationObserver((records) => {
    if (records.some((record) => record.target !== getBar())) schedule();
  });
  mutations.observe(box, {
    subtree: true,
    childList: true,
    attributes: true,
    // `style`: a virtualized row moves as the rows above it are measured.
    attributeFilter: ["data-selected", "data-expanded", "style"],
  });
  const sizes = new ResizeObserver(schedule);
  sizes.observe(box);
  schedule();
  return () => {
    cancelAnimationFrame(frame);
    mutations.disconnect();
    sizes.disconnect();
  };
}
