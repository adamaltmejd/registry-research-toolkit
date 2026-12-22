import { render } from "@solidjs/web";
import { Listbox, ListboxItem } from "@ui-sdk/solid/listbox";
import {
  createEffect,
  createMemo,
  createSignal,
  For,
  onSettled,
  Show,
} from "solid-js";
import { Boundary } from "../lib/ui/Boundary";

/** Each pane fails in its own way when its button sets `broken`; the counter in
 * the last pane shows whether the rest of the page still updates. */
// oxlint-disable-next-line solid/no-module-scope-reactive-primitive
const [broken, setBroken] = createSignal<string | null>(null);
const fails = (pane: string) => {
  if (broken() === pane) throw new Error(`${pane} failed`);
  return "works";
};

function InRender() {
  return <p>{fails("render")}</p>;
}
function InMemo() {
  const value = createMemo(() => fails("memo"));
  return <p>{value()}</p>;
}
function InEffect() {
  createEffect(broken, (pane) => {
    if (pane === "effect") throw new Error("effect failed");
  });
  return <p>works</p>;
}
function InSettled() {
  return (
    <Show when={broken() === "settled"} fallback={<p>works</p>}>
      <Settles />
    </Show>
  );
}
function Settles() {
  onSettled(() => {
    throw new Error("settled failed");
  });
  return <p>mounted</p>;
}
function InListItem() {
  return (
    <Listbox aria-label="Rows">
      <ListboxItem value="a">{fails("item")}</ListboxItem>
    </Listbox>
  );
}
function InHandler() {
  return (
    <button
      type="button"
      id="throw"
      onClick={() => {
        throw new Error("handler failed");
      }}
    >
      works
    </button>
  );
}
function Counter() {
  const [count, setCount] = createSignal(0);
  return (
    <button type="button" id="count" onClick={() => setCount((n) => n + 1)}>
      {count()}
    </button>
  );
}

const PANES = {
  render: InRender,
  memo: InMemo,
  effect: InEffect,
  settled: InSettled,
  item: InListItem,
  handler: InHandler,
};

function Page() {
  const bare = location.hash === "#bare";
  return (
    <>
      <button type="button" id="mend" onClick={() => setBroken(null)}>
        mend
      </button>
      <For each={Object.entries(PANES)}>
        {([name, Pane]) => (
          <section id={name}>
            <button type="button" onClick={() => setBroken(name)}>
              break {name}
            </button>
            {bare ? (
              <Pane />
            ) : (
              <Boundary what={name}>
                <Pane />
              </Boundary>
            )}
          </section>
        )}
      </For>
      <Counter />
    </>
  );
}
render(() => <Page />, document.getElementById("app") as HTMLElement);
