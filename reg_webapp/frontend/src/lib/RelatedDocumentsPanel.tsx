import { createMemo, createSignal, For, Show } from "solid-js";
import {
  docFileHref,
  getDoc,
  getRelatedDocuments,
  type RelatedDocument,
} from "./api";
import pageStyles from "./CatalogNodeView.module.css";
import { catalogHref, matchesFilter } from "./catalog";
import { FilterInput } from "./FilterInput";
import { InlineMarkdown } from "./InlineMarkdown";
import styles from "./RelatedDocumentsPanel.module.css";
import { createResource } from "./reactive";
import { Disclosure } from "./ui/Disclosure";
import { EmptyState } from "./ui/EmptyState";
import { Panel } from "./ui/Panel";
import { Skeleton } from "./ui/Skeleton";
import { StatusRow } from "./ui/StatusRow";

function bytesLabel(bytes: number): string {
  if (bytes < 1024) return `${bytes} B`;
  const kib = bytes / 1024;
  if (kib < 1024) return `${kib.toFixed(kib < 10 ? 1 : 0)} KB`;
  const mib = kib / 1024;
  return `${mib.toFixed(mib < 10 ? 1 : 0)} MB`;
}

type Names = ReadonlyMap<string, string>;

function DocumentBody(props: {
  doc: string;
  title: string;
  names: Names;
  pageFqids: readonly string[];
}) {
  const resource = createResource(
    () => props.doc,
    (signal, doc) => getDoc(doc, { signal }),
  );
  const subjects = createMemo(() => [
    ...new Map(
      (resource().data?.subjects ?? []).flatMap((subject) => {
        const name =
          subject.kind !== "value_set" &&
          !props.pageFqids.includes(subject.fqid) &&
          props.names.get(subject.fqid);
        return name ? [[subject.fqid, name] as const] : [];
      }),
    ),
  ]);
  const paragraphs = createMemo(() => {
    const all = (resource().data?.body ?? "").split(/\n\s*\n/u).filter(Boolean);
    return all[0]?.trim() === props.title.trim() ? all.slice(1) : all;
  });
  return (
    <Show
      when={!resource().loading}
      fallback={
        <div aria-busy="true">
          <Skeleton count={2} />
        </div>
      }
    >
      <Show
        when={!resource().error}
        fallback={
          <StatusRow tone="error" live="alert">
            {`The document did not load (${resource().error}). Reload the page to try again.`}
          </StatusRow>
        }
      >
        <div class={styles.body}>
          <For each={paragraphs()} keyed={false}>
            {(paragraph) => (
              <p class={styles.paragraph}>
                <InlineMarkdown text={paragraph()} />
              </p>
            )}
          </For>
          <Show when={subjects().length > 0}>
            <div>
              <p class={styles.meta}>About</p>
              <ul class={pageStyles.plainList}>
                <For each={subjects()} keyed={([fqid]) => fqid}>
                  {(subject) => (
                    <li>
                      <a href={catalogHref(subject()[0])}>{subject()[1]}</a>
                    </li>
                  )}
                </For>
              </ul>
            </div>
          </Show>
        </div>
      </Show>
    </Show>
  );
}

function DocumentRow(props: {
  document: RelatedDocument;
  names: Names;
  sourceLink: boolean;
  pageFqids: readonly string[];
}) {
  const Meta = () => (
    <p class={styles.meta}>
      {`${
        props.document.kind === "parsed"
          ? "Parsed text"
          : `PDF, ${bytesLabel(props.document.bytes)}`
      }; ${props.document.licence}`}
    </p>
  );
  const Source = () => (
    <Show when={props.sourceLink && props.document.url}>
      {(url) => (
        <a class={["link", styles.source]} href={url()} title={url()}>
          Source
        </a>
      )}
    </Show>
  );
  return (
    <Show
      when={props.document.kind === "pdf"}
      fallback={
        <Disclosure
          class={pageStyles.disclosure}
          headingClass={pageStyles.disclosureHeading}
          buttonClass={pageStyles.disclosureButton}
          label={<span>{props.document.title}</span>}
          beside={
            <>
              <Show when={props.sourceLink}>
                <Meta />
              </Show>
              <Source />
            </>
          }
        >
          {(opened) => (
            <Show when={opened()}>
              <DocumentBody
                doc={props.document.doc}
                title={props.document.title}
                names={props.names}
                pageFqids={props.pageFqids}
              />
            </Show>
          )}
        </Disclosure>
      }
    >
      <div class={styles.row}>
        <a href={docFileHref(props.document.doc)}>{props.document.title}</a>
        <Meta />
        <Source />
      </div>
    </Show>
  );
}

/** The parsed sections of one document, under its title. */
function DocumentGroup(props: {
  url: string;
  title: string;
  documents: RelatedDocument[];
  names: Names;
  pageFqids: readonly string[];
  filtering: boolean;
  licences: string[];
}) {
  return (
    <Disclosure
      class={pageStyles.disclosure}
      headingClass={pageStyles.disclosureHeading}
      buttonClass={pageStyles.disclosureButton}
      held={props.filtering}
      label={
        <span class={styles.groupLabel} title={props.title}>
          {props.title}
        </span>
      }
      beside={
        <>
          <p class={styles.meta}>
            {`Parsed text; ${props.licences.join(", ")}`}
          </p>
          <a class={["link", styles.source]} href={props.url} title={props.url}>
            Source
          </a>
        </>
      }
    >
      {() => (
        <ul class={pageStyles.plainList}>
          <For each={props.documents}>
            {(document) => (
              <li>
                <DocumentRow
                  document={document}
                  names={props.names}
                  pageFqids={props.pageFqids}
                  sourceLink={false}
                />
              </li>
            )}
          </For>
        </ul>
      )}
    </Disclosure>
  );
}

/** A row of the panel: a document, or the sections parsed from one address. */
type Row = { key: string; url: string | null; documents: RelatedDocument[] };

/** The rows in the server's order. An address's sections stay a group while
 * filtering, also a lone match. */
function documentRows(documents: readonly RelatedDocument[]): Row[] {
  const rows = new Map<string, Row>();
  for (const document of documents) {
    const url = (document.kind === "parsed" && document.url) || null;
    const key = url ?? document.doc;
    const row = rows.get(key);
    if (row) row.documents.push(document);
    else rows.set(key, { key, url, documents: [document] });
  }
  return [...rows.values()];
}

/** The documents about the page's subject: for a group, about any of its
 * members, from one read (#2232); a document several cite is listed once. */
export function RelatedDocumentsPanel(props: {
  fqid: string;
  /** A group's members: the page's subjects, which a document's "About" list
   * leaves out, as it does the page's own subject. */
  members?: readonly string[];
  names: Names;
  filterable?: boolean;
}) {
  const resource = createResource(
    () => props.fqid,
    (signal, fqid) => getRelatedDocuments(fqid, { signal }),
  );
  const [filter, setFilter] = createSignal("");
  const documents = createMemo(() => [
    ...new Map(
      (resource().data ?? []).map((document) => [document.doc, document]),
    ).values(),
  ]);
  const canFilter = () =>
    !!props.filterable &&
    documents().some((document) => document.kind === "parsed");
  const query = () => (canFilter() ? filter() : "");
  const filtered = createMemo(
    () =>
      new Set(
        documents().filter((document) =>
          matchesFilter(query(), document.title),
        ),
      ),
  );
  const rows = createMemo(() =>
    documentRows(documents()).filter((row) =>
      row.documents.some((document) => filtered().has(document)),
    ),
  );
  const pageFqids = () => props.members ?? [props.fqid];
  return (
    <Show when={resource().error || documents().length > 0}>
      <Panel title="Source documents">
        <Show
          when={!resource().error}
          fallback={
            <StatusRow tone="error" live="alert">
              {`The source documents did not load (${resource().error}). Reload the page to try again.`}
            </StatusRow>
          }
        >
          <div class={styles.content}>
            <Show when={canFilter()}>
              <FilterInput
                value={filter()}
                onChange={setFilter}
                total={documents().length}
                shown={filtered().size}
                label="Filter source documents"
                placeholder="Filter section titles…"
              />
            </Show>
            <For
              each={rows()}
              keyed={(row) => row.key}
              fallback={
                <EmptyState
                  title="No matching sections."
                  description="Try a different section title."
                />
              }
            >
              {(row) => (
                <Show
                  when={row().documents.length > 1 && row().url}
                  fallback={
                    <DocumentRow
                      document={row().documents[0]}
                      names={props.names}
                      pageFqids={pageFqids()}
                      sourceLink
                    />
                  }
                >
                  {(url) => (
                    <DocumentGroup
                      url={url()}
                      title={
                        row().documents.find((document) =>
                          document.document_title?.trim(),
                        )?.document_title ?? url()
                      }
                      documents={row().documents.filter((document) =>
                        filtered().has(document),
                      )}
                      names={props.names}
                      pageFqids={pageFqids()}
                      filtering={query().trim() !== ""}
                      licences={[
                        ...new Set(
                          row().documents.map((document) => document.licence),
                        ),
                      ]}
                    />
                  )}
                </Show>
              )}
            </For>
          </div>
        </Show>
      </Panel>
    </Show>
  );
}
