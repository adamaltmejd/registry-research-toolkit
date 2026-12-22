import type { JSX } from "@solidjs/web";
import { Show } from "solid-js";
import type { Context, OrderCheck } from "./api";
import styles from "./CatalogNodeView.module.css";
import { ClassificationsView } from "./ClassificationsView";
import { ClassificationView } from "./ClassificationView";
import { sharedShow } from "./catalog_names";
import { ProviderView } from "./ProviderView";
import { RegisterView } from "./RegisterView";
import { createResource } from "./reactive";
import { Skeleton } from "./ui/Skeleton";
import { StatusRow } from "./ui/StatusRow";
import { GroupView, VariableView } from "./VariableView";

type Node = Awaited<ReturnType<typeof sharedShow>>;

/** What a catalog address shows, and what of it is in focus. A grouped variable
 * has no page of its own: its address shows its group's page with its lane in
 * focus (a variable is in at most one group). A classification version's address
 * likewise shows its family's page with that version in focus (Operator Q4,
 * #2252), and a table's its register's page with its chip on (#2316). */
async function pageOf(
  fqidPath: string,
  signal: AbortSignal,
): Promise<{ node: Node; focus: string | null }> {
  const node = await sharedShow(fqidPath, signal);
  const owner =
    node.kind === "class_version"
      ? node.family.fqid
      : node.kind === "table"
        ? node.register
        : node.kind === "variable"
          ? node.sets?.[0]?.fqid
          : undefined;
  return owner && "fqid" in node
    ? { node: await sharedShow(owner, signal), focus: node.fqid }
    : { node, focus: null };
}

export function CatalogNodeView(props: {
  fqidPath: string;
  context: Context | null;
  validation: OrderCheck | null;
}) {
  const resource = createResource(
    () => props.fqidPath,
    (signal, path) => pageOf(path, signal),
  );
  const missing = () => resource().status === 404 || resource().status === 422;
  /** One node is one page: another address draws a new one. */
  const page = (node: Node, focus: string | null): JSX.Element => {
    switch (node.kind) {
      case "provider":
        return <ProviderView node={node} context={props.context} />;
      case "register":
        return (
          <RegisterView node={node} focus={focus} context={props.context} />
        );
      case "variable":
        return (
          <VariableView
            node={node}
            context={props.context}
            validation={props.validation}
          />
        );
      case "class_families":
        return <ClassificationsView node={node} />;
      case "class_family":
        return (
          <ClassificationView
            node={node}
            focus={focus}
            context={props.context}
          />
        );
      case "set":
        return (
          <GroupView
            node={node}
            focus={focus}
            context={props.context}
            validation={props.validation}
          />
        );
      default:
        return (
          <StatusRow tone="info">Not ported to the current API yet</StatusRow>
        );
    }
  };
  return (
    <Show
      when={!resource().loading}
      fallback={
        <section class={styles.loading} aria-busy="true">
          <Skeleton width="min(24rem, 70%)" count={2} />
          <Skeleton variant="block" />
        </section>
      }
    >
      <Show
        when={resource().data}
        keyed
        fallback={
          <>
            {/* Every page has an h1; the notice below already says it visibly. */}
            <h1 class="visually-hidden">
              {missing() ? "Not in the catalog" : "Page did not load"}
            </h1>
            <StatusRow tone="error" live="alert">
              {missing()
                ? "Nothing in the catalog at this address. Check the link, or choose a register in the list."
                : `This page did not load (${resource().error}). Reload the page to try again.`}
            </StatusRow>
          </>
        }
      >
        {({ node, focus }) => page(node, focus)}
      </Show>
    </Show>
  );
}
