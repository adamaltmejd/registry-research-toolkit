import { For, Match, Switch } from "solid-js";
import { parseInlineMarkdown } from "./inline_markdown";

/** Inline Markdown text as nodes: emphasis and https links, never HTML. */
export function InlineMarkdown(props: { text: string }) {
  return (
    <For each={parseInlineMarkdown(props.text)} keyed={false}>
      {(segment) => (
        <Switch fallback={segment().text}>
          <Match when={segment().href}>
            {(href) => (
              <a class="link" href={href()}>
                {segment().text}
              </a>
            )}
          </Match>
          <Match when={segment().emphasis === "strong"}>
            <strong>{segment().text}</strong>
          </Match>
          <Match when={segment().emphasis === "em"}>
            <em>{segment().text}</em>
          </Match>
        </Switch>
      )}
    </For>
  );
}
