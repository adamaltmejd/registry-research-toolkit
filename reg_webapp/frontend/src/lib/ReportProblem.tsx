import { type FormEvent, useId, useState } from "react";
import { Input, Label, TextArea, TextField } from "react-aria-components";
import { ApiError, errMessage, sendFeedback } from "./api";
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

type Sending = "idle" | "busy" | "sent" | { failed: string };

/** Why a send failed, in words: the server names a refused field by its JSON
 * name, which the form shows as a label. */
function failure(e: unknown): string {
  if (e instanceof ApiError) {
    const body = e.body as {
      error?: { code?: unknown; fields?: { parameter?: unknown } };
    } | null;
    if (body?.error?.code === "invalid_parameter") {
      return body.error.fields?.parameter === "reply_to"
        ? "A reply cannot go to that email address. Check it, or leave it empty."
        : "The report could not be read. Try again, or open a GitHub issue.";
    }
  }
  return `${errMessage(e).replace(/\.?$/, ".")} Try again, or open a GitHub issue.`;
}

/** "Report a problem" at the foot of the detail pane (reg_webapp/DESIGN.md →
 * "Feedback"), where the server takes reports (`context.feedback`): a form in
 * a dialog that mails the toolkit's maintainer the text, the page and the
 * catalog version, both shown before sending, and an optional reply address.
 * A GitHub issue with the same text is the public alternative. */
export function ReportProblem({ catalogVersion }: { catalogVersion: string }) {
  const [isOpen, setOpen] = useState(false);
  // The page is the one the dialog was opened on.
  const [page, setPage] = useState("");
  const [message, setMessage] = useState("");
  const [replyTo, setReplyTo] = useState("");
  const [sending, setSending] = useState<Sending>("idle");
  const countId = useId();

  const open = () => {
    setPage(window.location.pathname);
    // A report sent before starts over; an unsent draft is kept.
    if (sending === "sent") {
      setMessage("");
      setReplyTo("");
    }
    setSending("idle");
    setOpen(true);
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
    <div className={styles.foot}>
      <span>Something wrong or missing on this page?</span>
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
              onChange={setMessage}
              maxLength={MAX_CHARS}
              isRequired
              aria-describedby={countId}
            >
              <Label className="micro-label">What is wrong or missing?</Label>
              <TextArea rows={6} />
            </TextField>
            <p id={countId} className={styles.count}>
              {message.length.toLocaleString("en-US")} of{" "}
              {MAX_CHARS.toLocaleString("en-US")} characters
            </p>
            <TextField
              className={styles.field}
              type="email"
              value={replyTo}
              onChange={setReplyTo}
            >
              <Label className="micro-label">
                Your email, if you want a reply (optional)
              </Label>
              <Input autoComplete="email" />
            </TextField>
            {typeof sending === "object" && (
              <StatusRow tone="error" live="alert">
                Not sent: {sending.failed}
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
