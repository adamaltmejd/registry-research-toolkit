import { createMemo, createSignal, Show } from "solid-js";
import { errMessage } from "./api";
import { focusAfterRemoval } from "./focus_after_removal";
import type { ProjectData, ProjectSource } from "./project_data";
import { createReloadReset } from "./reactive";
import {
  commitSourceEdit,
  removalRemovesSource,
  removeBinding,
  removeSource,
} from "./source_edits";
import { Button } from "./ui/Button";
import { ConfirmDialog } from "./ui/ConfirmDialog";

/** What a card's Remove button asks to remove: the whole table, or one column by
 * its place in the file. */
export interface Removal {
  binding: number | null;
  label: string;
}

/** A card's edits of the project: `edit` commits one and says whether it did;
 * `error` is why the last one did not. */
export function createSourceEdit() {
  const [error, setError] = createSignal<string | null>(null);
  createReloadReset(() => setError(null));
  const edit = (candidate: ProjectData): boolean => {
    try {
      commitSourceEdit(candidate);
      setError(null);
      return true;
    } catch (cause) {
      setError(`The table was not changed. ${errMessage(cause)}`);
      return false;
    }
  };
  return { error, edit };
}

/** The question both cards ask before a table or a column leaves the project,
 * and its removal. */
export function SourceRemoval(props: {
  /** Null keeps the dialog closed. */
  removing: Removal | null;
  draft: ProjectData;
  source: ProjectSource;
  sourceIndex: number;
  /** The table as the title names it; null while its name loads. */
  table: string | null;
  /** Why removing the last column takes the table too. */
  lastColumn: string;
  onCancel: () => void;
  /** The card's `createSourceEdit`. */
  edit: (candidate: ProjectData) => boolean;
  /** The card's heading, which takes focus where the card stays. */
  heading: () => HTMLElement | undefined;
  /** The card went with its source. */
  onRemoved: () => void;
}) {
  // The question names a column by its place in the file, which another tab's
  // edit can move.
  createReloadReset(() => props.onCancel());
  // The last question stays readable while the dialog closes.
  const asked = createMemo<Removal | null>(
    (before) => props.removing ?? before ?? null,
  );
  const removesSource = () => {
    const at = asked();
    return (
      at !== null &&
      (at.binding === null || removalRemovesSource(props.source, at.binding))
    );
  };
  const remove = () => {
    const removal = props.removing;
    if (!removal) return;
    // Read before the commit, which can take the card away.
    const { draft, sourceIndex, heading, onRemoved } = props;
    const whole = removesSource();
    props.onCancel();
    const removed = props.edit(
      removal.binding === null
        ? removeSource(draft, sourceIndex)
        : removeBinding(draft, sourceIndex, removal.binding),
    );
    if (!removed) return;
    if (whole) onRemoved();
    else focusAfterRemoval([heading]);
  };
  return (
    <ConfirmDialog
      open={props.removing !== null}
      onOpenChange={(open) => {
        if (!open) props.onCancel();
      }}
      title={
        removesSource()
          ? props.table === null
            ? "Remove this table?"
            : `Remove table ${props.table}?`
          : `Remove ${asked()?.label ?? "column"} from ${props.table}?`
      }
      actions={
        <>
          <Button onPress={() => props.onCancel()}>Cancel</Button>
          <Button variant="danger" onPress={remove}>
            {removesSource() ? "Remove table" : "Remove column"}
          </Button>
        </>
      }
    >
      {removesSource()
        ? asked()?.binding !== null
          ? props.lastColumn
          : "The table and its columns leave this project."
        : "The column leaves this table only."}
      <Show
        when={
          removesSource() &&
          props.draft.panels?.some((panel) =>
            panel.members.includes(props.source.name),
          )
        }
      >
        {
          " The table is removed from its panels. Any panel left without members is also removed."
        }
      </Show>
    </ConfirmDialog>
  );
}
