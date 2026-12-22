import type { JSX } from "@solidjs/web";
import {
  AlertDialog,
  AlertDialogBackdrop,
  AlertDialogContent,
  AlertDialogDescription,
  AlertDialogTitle,
} from "@ui-sdk/solid/alert-dialog";
import {
  Dialog,
  DialogBackdrop,
  DialogContent,
  DialogTitle,
} from "@ui-sdk/solid/dialog";
import styles from "./ConfirmDialog.module.css";

interface Props {
  open: boolean;
  /** Escape routes here with `false`; the caller's own buttons answer the
   * question themselves. */
  onOpenChange: (open: boolean) => void;
  title: string;
  children: JSX.Element;
}

const scrim = (state: { open: boolean }) => [
  styles.scrim,
  state.open ? "motion-fade-in" : "motion-fade-out",
];
const modal = (state: { open: boolean }) => [
  styles.modal,
  state.open ? "motion-dialog-in" : "motion-dialog-out",
];

/** The shared confirmation (DESIGN.md → Components → Dialog): a question over the
 * scrim, answered by its buttons or Escape, never by a press on the scrim. Focus
 * starts on the dialog, so it is read whole, and returns to what opened it. */
export function ConfirmDialog(
  props: Props & {
    /** The answers, right-aligned: Cancel first, the destructive one last. */
    actions: JSX.Element;
  },
) {
  return (
    <AlertDialog
      open={props.open}
      onOpenChange={(open) => props.onOpenChange(open)}
    >
      <AlertDialogBackdrop class={scrim} />
      <AlertDialogContent class={modal} initialFocus="content">
        <AlertDialogTitle class={styles.title}>{props.title}</AlertDialogTitle>
        <AlertDialogDescription class={styles.body}>
          {props.children}
        </AlertDialogDescription>
        <div class={styles.actions}>{props.actions}</div>
      </AlertDialogContent>
    </AlertDialog>
  );
}

/** The same shell holding a form that ends in its own buttons (Report a problem). */
export function FormDialog(props: Props) {
  return (
    <Dialog
      open={props.open}
      onOpenChange={(open) => props.onOpenChange(open)}
      closeOnOutsidePress={false}
    >
      <DialogBackdrop class={scrim} />
      <DialogContent class={modal} initialFocus="content">
        <DialogTitle class={styles.title}>{props.title}</DialogTitle>
        <div class={styles.body}>{props.children}</div>
      </DialogContent>
    </Dialog>
  );
}
