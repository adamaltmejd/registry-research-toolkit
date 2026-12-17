import { type FormEvent, useId, useState } from "react";
import { Input, Label, TextArea, TextField } from "react-aria-components";
import { ApiError, sendFeedback } from "./api";
import styles from "./ReportProblem.module.css";
import { Button } from "./ui/Button";
import { ConfirmDialog } from "./ui/ConfirmDialog";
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
export function ReportProblem({
  catalogVersion,
  at = "page",
}: {
  catalogVersion: string;
  /** `page`: the row under the routed page; `footer`: the button alone. */
  at?: "page" | "footer";
}) {
  const [isOpen, setOpen] = useState(false);
  // The page is the one the dialog was opened on.
  const [page, setPage] = useState("");
  const [message, setMessage] = useState("");
  const [replyTo, setReplyTo] = useState("");
  const [sending, setSending] = useState<Sending>("idle");
  const countId = useId();
  const failedId = useId();
  const failed = typeof sending === "object" ? sending.failed : null;
  /** An edit answers a failure: its row goes until the next send. */
  const edited = () => {
    if (failed) setSending("idle");
  };

  const open = () => {
    setOpen(true);
    // A send in flight keeps its page and its state; its answer lands here.
    if (sending === "busy") return;
    setPage(window.location.pathname);
    // A report sent before starts over; an unsent draft is kept.
    if (sending === "sent") {
      setMessage("");
      setReplyTo("");
    }
    setSending("idle");
  };

  const submit = async (event: FormEvent) => {
    event.preventDefault();
    if (sending === "busy" || !message.trim()) return;
    setSending("busy");
    try {
      const reply_to = replyTo.trim();
      await sendFeedback({
        message,
        page,
        ...(reply_to ? { reply_to } : {}),
      });
      setSending("sent");
    } catch (e) {
      setSending({ failed: failure(e) });
    }
  };

  const pageUrl = `${window.location.origin}${page}`;
  const issue = new URL(NEW_ISSUE);
  issue.searchParams.set("title", "Problem in the catalog");
  const text = message.trim();
  const quoted =
    text.length > ISSUE_CHARS ? `${text.slice(0, ISSUE_CHARS)}…` : text;
  issue.searchParams.set(
    "body",
    `${quoted}\n\n---\nPage: ${pageUrl}\nCatalog version: ${catalogVersion}`,
  );

  return (
    <div className={at === "page" ? styles.foot : undefined}>
      {at === "page" && <span>Something wrong or missing on this page?</span>}
      <Button variant="ghost" onPress={open}>
        Report a problem
      </Button>
      <ConfirmDialog
        isForm
        isOpen={isOpen}
        onOpenChange={setOpen}
        title="Report a problem"
      >
        {sending === "sent" ? (
          <div className={styles.form}>
            <StatusRow tone="ok" live="status">
              Sent. A person reads every report.
            </StatusRow>
            <div className={styles.actions}>
              <Button variant="primary" onPress={() => setOpen(false)}>
                Close
              </Button>
            </div>
          </div>
        ) : (
          <form
            className={styles.form}
            onSubmit={submit}
            // The server judges the reply address: its refusal is the
            // StatusRow below, not a browser bubble.
            noValidate
          >
            <p className={styles.note}>
              Your report goes by email to the toolkit's maintainer, with this
              page and the catalog version. Leave out personal data and anything
              about a person.
            </p>
            <dl className={styles.context}>
              <div>
                <dt className="micro-label">Page</dt>
                <dd className={styles.mono}>{pageUrl}</dd>
              </div>
              <div>
                <dt className="micro-label">Catalog version</dt>
                <dd className={styles.mono}>{catalogVersion}</dd>
              </div>
            </dl>
            <TextField
              className={styles.field}
              value={message}
              onChange={(text) => {
                setMessage(text);
                edited();
              }}
              maxLength={MAX_CHARS}
              isRequired
            >
              <Label className="micro-label">What is wrong or missing?</Label>
              <TextArea rows={6} aria-describedby={countId} />
            </TextField>
            <p id={countId} className={styles.count}>
              {message.length.toLocaleString("en-US")} of{" "}
              {MAX_CHARS.toLocaleString("en-US")} characters
            </p>
            <TextField
              className={styles.field}
              type="email"
              value={replyTo}
              onChange={(text) => {
                setReplyTo(text);
                edited();
              }}
              // The server judges it; a refusal marks it (`aria-invalid`).
              validationBehavior="aria"
              isInvalid={failed?.replyTo === true}
            >
              <Label className="micro-label">
                Your email, if you want a reply (optional)
              </Label>
              <Input
                autoComplete="email"
                aria-describedby={failed?.replyTo ? failedId : undefined}
              />
            </TextField>
            {failed && (
              <StatusRow id={failedId} tone="error" live="alert">
                {failed.text}
              </StatusRow>
            )}
            <div className={styles.actions}>
              <a
                className={`link ${styles.issue}`}
                href={issue.href}
                target="_blank"
                rel="noreferrer"
              >
                Open a public GitHub issue instead
              </a>
              <div className={styles.buttons}>
                <Button onPress={() => setOpen(false)}>Cancel</Button>
                <Button
                  variant="primary"
                  type="submit"
                  isInert={!message.trim()}
                  isBusy={sending === "busy"}
                >
                  Send report
                </Button>
              </div>
            </div>
          </form>
        )}
      </ConfirmDialog>
    </div>
  );
}
