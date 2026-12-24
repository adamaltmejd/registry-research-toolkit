import type { JSX } from "@solidjs/web";
import {
  Collapsible,
  CollapsiblePanel,
  CollapsibleTrigger,
} from "@ui-sdk/solid/collapsible";
import {
  type Accessor,
  createMemo,
  createSignal,
  Show,
  untrack,
} from "solid-js";

/** A chevron button over a panel it opens. The closed panel stays findable by the
 * browser's find; a panel that is read or built only when opened shows its content
 * once `opened`, and keeps it from then on. */
export function Disclosure(props: {
  class?: string;
  /** The button in a heading, with this class; bare without one. */
  headingClass?: JSX.ClassValue;
  buttonClass: JSX.ClassValue;
  /** The button's words. */
  label: JSX.Element;
  /** Between the button and the panel, shown open or closed. */
  beside?: JSX.Element;
  defaultOpen?: boolean;
  /** Held open, whatever the reader last chose. */
  held?: boolean;
  children: (opened: Accessor<boolean>) => JSX.Element;
}) {
  const [chosen, setChosen] = createSignal(
    untrack(() => props.defaultOpen ?? false),
  );
  const open = () => props.held || chosen();
  const opened = createMemo<boolean>((before) => before || open());
  const Button = () => (
    <CollapsibleTrigger class={props.buttonClass}>
      {/* The host's CSS turns the chevron while it is open. */}
      <svg viewBox="0 0 16 16" width="12" height="12" aria-hidden="true">
        <path
          d="M6 3l5 5-5 5"
          fill="none"
          stroke="currentColor"
          stroke-width="1.6"
        />
      </svg>
      {props.label}
    </CollapsibleTrigger>
  );
  return (
    <Collapsible
      class={props.class}
      open={open()}
      onOpenChange={(next, details) => {
        if (props.held) details.cancel();
        else setChosen(next);
      }}
    >
      <Show when={props.headingClass} fallback={<Button />}>
        <h3 class={props.headingClass}>
          <Button />
        </h3>
      </Show>
      {props.beside}
      <CollapsiblePanel class="motion-disclose" hiddenUntilFound>
        <div>{props.children(opened)}</div>
      </CollapsiblePanel>
    </Collapsible>
  );
}
