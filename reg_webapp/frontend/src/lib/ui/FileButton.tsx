import type { JSX } from "@solidjs/web";
import { Button } from "./Button";

/** A button that asks for one JSON file. The browser's own file input stays
 * hidden: it says its words in the browser's language, in its own look. */
export function FileButton(props: {
  inert?: boolean;
  onFile: (file: File) => void;
  children: JSX.Element;
}) {
  let input!: HTMLInputElement;
  return (
    <>
      <Button inert={props.inert} onPress={() => input.click()}>
        {props.children}
      </Button>
      <input
        ref={input}
        type="file"
        accept="application/json,.json"
        hidden
        onChange={() => {
          const file = input.files?.[0];
          // The same file can be chosen again.
          input.value = "";
          if (file) props.onFile(file);
        }}
      />
    </>
  );
}
