import {
  SelectContent,
  SelectItem,
  SelectLabel,
  Select as SelectRoot,
  SelectTrigger,
  SelectValue,
} from "@ui-sdk/solid/select";
import { createSignal, For } from "solid-js";
import styles from "./Select.module.css";

interface Common {
  label: string;
  /** More than `label` says, where it repeats down a page. */
  "aria-label"?: string;
  placeholder?: string;
  options: readonly { id: string; name: string }[];
}

/** One choice, or several, named in plain words; long option sets scroll in
 * the popover. */
export function Select(
  props: Common &
    (
      | {
          multiple?: false;
          /** `null` is no choice yet: the trigger shows `placeholder`. */
          value: string | null;
          onChange: (value: string) => void;
        }
      | {
          /** Several choices; none chosen shows `placeholder`. */
          multiple: true;
          value: readonly string[];
          onChange: (value: string[]) => void;
        }
    ),
) {
  const [open, setOpen] = createSignal(false);
  const items = () =>
    props.options.map((option) => ({ value: option.id, label: option.name }));
  // Several choices close on each pick too, as one does: a pick can change the
  // page above the trigger (a finding it clears), and the popover would stay where
  // the trigger was.
  const choice = () =>
    props.multiple
      ? {
          multiple: true as const,
          value: [...props.value],
          onValueChange: (value: string[]) => {
            setOpen(false);
            props.onChange(value);
          },
        }
      : {
          value: props.value,
          onValueChange: (value: string | null) => {
            setOpen(false);
            if (value !== null) props.onChange(value);
          },
        };
  return (
    <div class={styles.select}>
      <SelectRoot
        items={items()}
        {...choice()}
        placeholder={props.placeholder}
        open={open()}
        onOpenChange={setOpen}
      >
        <SelectLabel class="micro-label">{props.label}</SelectLabel>
        <SelectTrigger class={styles.trigger} aria-label={props["aria-label"]}>
          <SelectValue class={styles.value} />
          <span aria-hidden="true">▾</span>
        </SelectTrigger>
        <SelectContent
          sideOffset={8}
          class={(state) => [
            styles.popover,
            styles.list,
            state.open ? "motion-rise-in" : "motion-rise-out",
          ]}
        >
          <For each={props.options} keyed={(option) => option.id}>
            {(option) => (
              <SelectItem value={option().id} class={styles.option}>
                {option().name}
              </SelectItem>
            )}
          </For>
        </SelectContent>
      </SelectRoot>
    </div>
  );
}
