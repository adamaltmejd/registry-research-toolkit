// The MCP `feedback` tool's mail (#2855, reg_webapp/DESIGN.md → "Feedback mail"): the
// origin answers the tool and puts the scrubbed note in `x-reg-feedback`; this module
// strips the header and, on a deployment with the mail binding, sends the maintainer one
// email per note. Nothing is stored and a failed send is lost: the agent was already
// told "received". No IP address and no raw User-Agent go into the mail.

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

// The header is a JSON string, ASCII with `\u` escapes (crates/reg-meta/src/usage.rs).
function parseNote(value: string): string | null {
  try {
    const note: unknown = JSON.parse(value);
    return typeof note === "string" && note.length > 0 ? note : null;
  } catch {
    return null;
  }
}

async function send(mail: FeedbackMail, note: string, request: Request, answer: Response) {
  const lines = [
    note,
    "",
    "--",
    `Catalog: ${await catalogVersion(answer)}`,
    `Client: ${clientFamily(request.headers.get("user-agent"))}`,
    `Country: ${country(request) || "unknown"}`,
    `Received: ${new Date().toISOString()}`,
  ];
  try {
    await mail.binding.send(new EmailMessage(mail.from, mail.to, mime(mail, lines.join("\n"))));
  } catch (error) {
    // Lost, but logged for the Workers dashboard: the error message only, with the two
    // addresses masked, never the note.
    const message = error instanceof Error ? error.message : String(error);
    console.error(
      `feedback mail failed: ${message.replaceAll(mail.to, "<to>").replaceAll(mail.from, "<from>")}`,
    );
  }
}

// `meta.catalog_version` of the tool's answer, a JSON-RPC result with the tool's
// structured content.
async function catalogVersion(answer: Response): Promise<string> {
  try {
    const body = (await answer.json()) as {
      result?: { structuredContent?: { meta?: { catalog_version?: unknown } } };
    };
    const version = body.result?.structuredContent?.meta?.catalog_version;
    return typeof version === "string" ? version : "unknown";
  } catch {
    return "unknown";
  }
}

// A plain-text MIME message. The body is base64, so any character of the note survives
// and no line of it can be read as a header.
function mime(mail: FeedbackMail, text: string): string {
  const bytes = new TextEncoder().encode(text);
  let binary = "";
  for (const byte of bytes) binary += String.fromCharCode(byte);
  const body = btoa(binary).replace(/.{76}/g, "$&\r\n");
  const domain = mail.from.slice(mail.from.indexOf("@") + 1);
  return [
    `From: regkit feedback <${mail.from}>`,
    `To: ${mail.to}`,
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
