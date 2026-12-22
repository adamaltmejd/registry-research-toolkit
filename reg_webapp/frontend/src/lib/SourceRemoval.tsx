import { createMemo, Show } from "solid-js";
import type { ProjectData, ProjectSource } from "./project_data";
import { removalRemovesSource } from "./source_edits";
import { Button } from "./ui/Button";
import { ConfirmDialog } from "./ui/ConfirmDialog";

/** What a card's Remove button asks to remove: the whole table, or one column by
 * its place in the file. */
export interface Removal {
  binding: number | null;
  label: string;
}

/** The question both cards ask before a table or a column leaves the project. */
export function SourceRemoval(props: {
  /** Null keeps the dialog closed. */
  removing: Removal | null;
  draft: ProjectData;
  source: ProjectSource;
  /** The table as the title names it; null while its name loads. */
  table: string | null;
  /** Why removing the last column takes the table too. */
  lastColumn: string;
  onCancel: () => void;
  onRemove: (removal: Removal, removesSource: boolean) => void;
}) {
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
          <Button
            variant="danger"
            onPress={() => {
              if (props.removing)
                props.onRemove(props.removing, removesSource());
            }}
          >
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
