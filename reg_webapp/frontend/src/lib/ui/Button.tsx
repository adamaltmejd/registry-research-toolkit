import type { JSX } from "@solidjs/web";
import { omit } from "solid-js";
import styles from "./Button.module.css";
import type { ButtonVariant } from "./types";

/** A button's look, for a library's trigger that is itself the button. */
export const buttonClass = (variant: ButtonVariant) => [
  styles.button,
  styles[variant],
];

/** A button that says what happens (DESIGN.md → Buttons). `inert` refuses the
 * press while the button stays focusable (`aria-disabled`, never `disabled`, which
 * drops keyboard focus to the page). */
export function Button(
  props: Omit<
    JSX.ButtonHTMLAttributes<HTMLButtonElement>,
    "class" | "disabled" | "onClick"
  > & {
    variant?: ButtonVariant;
    inert?: boolean;
    busy?: boolean;
    onPress?: () => void;
  },
) {
  const rest = omit(props, "variant", "inert", "busy", "onPress");
  return (
    <button
      type="button"
      {...rest}
      class={buttonClass(props.variant ?? "default")}
      aria-disabled={props.inert ? "true" : undefined}
      aria-busy={props.busy ? "true" : undefined}
      onClick={() => {
        if (!props.inert) props.onPress?.();
      }}
    />
  );
}
