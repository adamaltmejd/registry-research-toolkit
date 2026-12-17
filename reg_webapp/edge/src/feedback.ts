// The feedback mail (#2855, reg_webapp/DESIGN.md → "Feedback mail"): the origin takes a
// note from the MCP `feedback` tool or the web form (`POST /api/feedback`) and puts it,
// scrubbed, in `x-reg-feedback`; this module strips the header and, on a deployment with
// the mail binding, sends the maintainer one email per note. Nothing is stored and a
// failed send is lost: the sender was already told "received". No IP address and no raw
// User-Agent go into the mail; a reply address the reader gave goes only into it.

import { EmailMessage } from "cloudflare:email";
import { clientFamily, country } from "./usage";

// The slice of Cloudflare's `send_email` binding used here.
export interface MailBinding {
  send(message: EmailMessage): Promise<void>;
}

export interface FeedbackMail {
  binding: MailBinding;
  // The sender, an address on the zone that has Email Routing (wrangler.jsonc).
  from: string;
  // The one destination, a verified Email Routing address (a secret, so the address is
  // not in the repository).
  to: string;
}

const HEADER = "x-reg-feedback";

interface Note {
  text: string;
  // The web form's page path.
  page?: string;
  // The web form's reply address.
  replyTo?: string;
}

// `origin` without the note header. With `mail`, a note present is sent in the
// background (`waitUntil`), after the client has its answer.
export function takeFeedback(
  origin: Response,
  request: Request,
  mail: FeedbackMail | null,
  waitUntil: (promise: Promise<unknown>) => void,
): Response {
  const value = origin.headers.get(HEADER);
  if (value === null) return origin;
  const response = new Response(origin.body, origin);
  response.headers.delete(HEADER);
  const note = parseNote(value);
  if (mail && note !== null) {
    waitUntil(send(mail, note, request, response.clone()));
  }
  return response;
}

// The header is a JSON object, ASCII with `\u` escapes (crates/reg-meta/src/usage.rs):
// `note`, and from the web form `page` and `reply_to`.
function parseNote(value: string): Note | null {
  let parsed: unknown;
  try {
    parsed = JSON.parse(value);
  } catch {
    return null;
  }
  if (typeof parsed !== "object" || parsed === null) return null;
  const { note, page, reply_to } = parsed as Record<string, unknown>;
  if (typeof note !== "string" || note.length === 0) return null;
  return {
    text: note,
    page: typeof page === "string" ? page : undefined,
    replyTo: typeof reply_to === "string" && isAddress(reply_to) ? reply_to : undefined,
  };
}

// The origin's rule for a reply address (`is_address` in crates/reg-meta/src/feedback.rs),
// checked again where it becomes the `Reply-To` header: printable ASCII without the
// characters that quote, group or separate addresses, one `@`, two or more domain labels,
// none empty. Whatever arrives, no header break or second address gets through.
function isAddress(text: string): boolean {
  const at = text.indexOf("@");
  const domain = text.slice(at + 1);
  return (
    text.length <= 254 &&
    /^[!-~]+$/.test(text) &&
    !/[<>()[\]\\,;:"]/.test(text) &&
    at > 0 &&
    !domain.includes("@") &&
    domain.includes(".") &&
    domain.split(".").every((label) => label.length > 0)
  );
}

// Every case-insensitive occurrence of `value` in `text` replaced by `mask`.
function masked(text: string, value: string, mask: string): string {
  const escaped = value.replace(/[.*+?^${}()|[\]\\]/g, "\\$&");
  return text.replace(new RegExp(escaped, "gi"), mask);
}

async function send(mail: FeedbackMail, note: Note, request: Request, answer: Response) {
  const lines = [
    note.text,
    "",
    "--",
    `Page: ${note.page ?? "none (MCP tool)"}`,
    `Reply to: ${note.replyTo ?? "none"}`,
    `Catalog: ${await catalogVersion(answer)}`,
    `Client: ${clientFamily(request.headers.get("user-agent"))}`,
    `Country: ${country(request) || "unknown"}`,
    `Received: ${new Date().toISOString()}`,
  ];
  try {
    const raw = mime(mail, lines.join("\n"), note.replyTo);
    await mail.binding.send(new EmailMessage(mail.from, mail.to, raw));
  } catch (error) {
    // Lost, but logged for the Workers dashboard: the error message only, with the
    // addresses masked, never the note.
    let message = error instanceof Error ? error.message : String(error);
    // Addresses compare case-insensitively, so an error may spell one differently.
    message = masked(masked(message, mail.to, "<to>"), mail.from, "<from>");
    if (note.replyTo) message = masked(message, note.replyTo, "<reply-to>");
    console.error(`feedback mail failed: ${message}`);
  }
}

// `meta.catalog_version` of the answer: the web form's `{data, meta}`, or the tool's
// JSON-RPC result with its structured content.
async function catalogVersion(answer: Response): Promise<string> {
  type Meta = { meta?: { catalog_version?: unknown } };
  try {
    const body = (await answer.json()) as Meta & { result?: { structuredContent?: Meta } };
    const version = (body.result?.structuredContent ?? body).meta?.catalog_version;
    return typeof version === "string" ? version : "unknown";
  } catch {
    return "unknown";
  }
}

// A plain-text MIME message. The body is base64, so any character of the note survives
// and no line of it can be read as a header.
function mime(mail: FeedbackMail, text: string, replyTo: string | undefined): string {
  const bytes = new TextEncoder().encode(text);
  let binary = "";
  for (const byte of bytes) binary += String.fromCharCode(byte);
  const body = btoa(binary).replace(/.{76}/g, "$&\r\n");
  const domain = mail.from.slice(mail.from.indexOf("@") + 1);
  return [
    `From: regkit feedback <${mail.from}>`,
    `To: ${mail.to}`,
    ...(replyTo ? [`Reply-To: ${replyTo}`] : []),
    "Subject: regkit feedback",
    `Date: ${new Date().toUTCString()}`,
    `Message-ID: <${crypto.randomUUID()}@${domain}>`,
    "MIME-Version: 1.0",
    "Content-Type: text/plain; charset=utf-8",
    "Content-Transfer-Encoding: base64",
    "",
    body,
  ].join("\r\n");
}
