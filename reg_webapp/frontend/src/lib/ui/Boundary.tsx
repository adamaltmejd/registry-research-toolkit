import type { JSX } from "@solidjs/web";
import { Errored } from "solid-js";
import { Button } from "./Button";
import { StatusRow } from "./StatusRow";

/**
 * The boundary around each column and pane. Solid stops updating the whole page
 * after an error that reaches no boundary, so every pane renders inside one: a pane
 * that fails says so in its place, and the others keep working.
 */
export function Boundary(props: {
  /** What failed, as the start of a sentence: "The register list". */
  what: string;
  /** The pane's own box, so the layout holds while it is failed. */
  class?: string;
  children: JSX.Element;
}) {
  return (
    <Errored
      fallback={(error, reset) => (
        <div class={props.class}>
          <StatusRow
            tone="error"
            live="alert"
            action={
              <Button variant="ghost" onPress={reset}>
                Try again
              </Button>
            }
          >
            {props.what} stopped working ({message(error())}).
          </StatusRow>
        </div>
      )}
    >
      {props.children}
    </Errored>
  );
}

const message = (error: unknown) =>
  error instanceof Error ? error.message : String(error);
