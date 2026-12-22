import { createSignal, createUniqueId, Show } from "solid-js";
import { ApiError, sendFeedback } from "./api";
import styles from "./ReportProblem.module.css";
import { Button } from "./ui/Button";
import { FormDialog } from "./ui/ConfirmDialog";
import { StatusRow } from "./ui/StatusRow";

/** The server's cap on one report (crates/reg-meta/src/feedback.rs). */
const MAX_CHARS = 2000;
/** Characters of the text the GitHub link carries: GitHub refuses a new-issue
 * URL past about 8 KB, and a non-ASCII character encodes to up to 9 bytes. */
const ISSUE_CHARS = 700;
/** Where a reader who wants the report public files it. */
const NEW_ISSUE =
  "https://github.com/adamaltmejd/registry-research-toolkit/issues/new";

type Failure = {
  text: string;
  /** The reply address was refused: its field is marked. */
  replyTo?: boolean;
};

type Sending = "idle" | "busy" | "sent" | { failed: Failure };

/** Why a send failed, in plain words: never a browser's or the server's own
 * wording, which name fields and statuses the reader does not see. */
function failure(e: unknown): Failure {
  if (!(e instanceof ApiError)) {
    return {
      text: "The report could not reach the server. Try again, or open a GitHub issue.",
    };
  }
  if (e.status === 429) {
    // The address's hourly limit or the form's day: either way, not now.
    return {
      text: "Too many reports have come in. Try again later, or open a GitHub issue.",
    };
  }
  const body = e.body as {
    error?: { code?: unknown; fields?: { parameter?: unknown } };
  } | null;
  if (
    body?.error?.code === "invalid_parameter" &&
    body.error.fields?.parameter === "reply_to"
  ) {
    return {
      text: "A reply cannot go to that email address. Check it, or leave it empty.",
      replyTo: true,
    };
  }
  return {
    text: "The report was not sent. Try again, or open a GitHub issue.",
  };
}

/** "Report a problem" at the foot of the detail pane, or as a bare button in
 * regkit.se's footer (`at="footer"`; reg_webapp/DESIGN.md → "Feedback"), where
 * the server takes reports (`context.feedback`): a form in
 * a dialog that mails the toolkit's maintainer the text, the page and the
 * catalog version, both shown before sending, and an optional reply address.
 * A GitHub issue with the same text is the public alternative. */
export function ReportProblem(props: {
  catalogVersion: string;
  /** `page`: the row under the routed page; `footer`: the button alone. */
  at?: "page" | "footer";
}) {
  const [open, setOpen] = createSignal(false);
  // The page is the one the dialog was opened on.
  const [page, setPage] = createSignal("");
  const [message, setMessage] = createSignal("");
  const [replyTo, setReplyTo] = createSignal("");
  const [sending, setSending] = createSignal<Sending>("idle");
  const id = createUniqueId();
  const messageId = `${id}-message`;
  const countId = `${id}-count`;
  const replyId = `${id}-reply`;
  const failedId = `${id}-failed`;
  const failed = () => {
    const at = sending();
    return typeof at === "object" ? at.failed : null;
  };
  const refusedReply = () => failed()?.replyTo === true;
  /** An edit answers a failure: its row goes until the next send. */
  const edited = () => {
    if (failed()) setSending("idle");
  };
  const footer = () => props.at === "footer";

  const start = () => {
    setOpen(true);
    // A send in flight keeps its page and its state; its answer lands here.
    if (sending() === "busy") return;
    setPage(window.location.pathname);
    // A report sent before starts over; an unsent draft is kept.
    if (sending() === "sent") {
      setMessage("");
      setReplyTo("");
    }
    setSending("idle");
  };

  const submit = async (event: SubmitEvent) => {
    event.preventDefault();
    if (sending() === "busy" || !message().trim()) return;
    setSending("busy");
    try {
      const reply_to = replyTo().trim();
      await sendFeedback({
        message: message(),
        page: page(),
        ...(reply_to ? { reply_to } : {}),
      });
      setSending("sent");
    } catch (e) {
      setSending({ failed: failure(e) });
    }
  };

  const pageUrl = () => `${window.location.origin}${page()}`;
  const issueUrl = () => {
    const text = message().trim();
    const quoted =
      text.length > ISSUE_CHARS ? `${text.slice(0, ISSUE_CHARS)}…` : text;
    const url = new URL(NEW_ISSUE);
    url.searchParams.set("title", "Problem in the catalog");
    url.searchParams.set(
      "body",
      `${quoted}\n\n---\nPage: ${pageUrl()}\nCatalog version: ${props.catalogVersion}`,
    );
    return url.href;
  };

  return (
    <div class={footer() ? undefined : styles.foot}>
      <Show when={!footer()}>
        <span>Something wrong or missing on this page?</span>
      </Show>
      <Button variant="ghost" onPress={start}>
        Report a problem
      </Button>
      <FormDialog open={open()} onOpenChange={setOpen} title="Report a problem">
        <Show
          when={sending() !== "sent"}
          fallback={
            <div class={styles.form}>
              <StatusRow tone="ok" live="status">
                Sent.
              </StatusRow>
              <div class={styles.actions}>
                <Button variant="primary" onPress={() => setOpen(false)}>
                  Close
                </Button>
              </div>
            </div>
          }
        >
          <form
            class={styles.form}
            onSubmit={submit}
            // The server judges the reply address: its refusal is the
            // StatusRow below, not a browser bubble.
            novalidate
          >
            <p class={styles.note}>
              Your report is sent with this page and the catalog version. Leave
              out personal data and anything about a person.
            </p>
            <dl class={styles.context}>
              <div>
                <dt class="micro-label">Page</dt>
                <dd class={styles.mono}>{pageUrl()}</dd>
              </div>
              <div>
                <dt class="micro-label">Catalog version</dt>
                <dd class={styles.mono}>{props.catalogVersion}</dd>
              </div>
            </dl>
            <div class={styles.field}>
              <label class="micro-label" for={messageId}>
                What is wrong or missing?
              </label>
              <textarea
                id={messageId}
                rows={6}
                maxlength={MAX_CHARS}
                required
                aria-describedby={countId}
                value={message()}
                onInput={(event) => {
                  setMessage(event.currentTarget.value);
                  edited();
                }}
              />
            </div>
            <p id={countId} class={styles.count}>
              {`${message().length.toLocaleString("en-US")} of ${MAX_CHARS.toLocaleString("en-US")} characters`}
            </p>
            <div
              class={styles.field}
              data-invalid={refusedReply() ? "" : undefined}
            >
              <label class="micro-label" for={replyId}>
                Your email, if you want a reply (optional)
              </label>
              <input
                id={replyId}
                type="email"
                autocomplete="email"
                aria-invalid={refusedReply() ? "true" : undefined}
                aria-describedby={refusedReply() ? failedId : undefined}
                value={replyTo()}
                onInput={(event) => {
                  setReplyTo(event.currentTarget.value);
                  edited();
                }}
              />
            </div>
            <Show when={failed()}>
              {(at) => (
                <StatusRow id={failedId} tone="error" live="alert">
                  {at().text}
                </StatusRow>
              )}
            </Show>
            <div class={styles.actions}>
              <a
                class={["link", styles.issue]}
                href={issueUrl()}
                target="_blank"
                rel="noreferrer"
              >
                Open a public GitHub issue instead
              </a>
              <div class={styles.buttons}>
                <Button onPress={() => setOpen(false)}>Cancel</Button>
                <Button
                  variant="primary"
                  type="submit"
                  inert={!message().trim()}
                  busy={sending() === "busy"}
                >
                  Send report
                </Button>
              </div>
            </div>
          </form>
        </Show>
      </FormDialog>
    </div>
  );
}
