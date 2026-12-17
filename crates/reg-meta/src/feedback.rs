//! A reader's note to the toolkit's maintainer (#2855, `crates/DESIGN.md` → "Feedback"),
//! taken two ways: the `feedback` MCP tool, an agent's note sent only after its user saw
//! the text and agreed, and `POST /api/feedback`, the web catalog's "Report a problem"
//! form. Off unless `serve --feedback` or `REG_META_FEEDBACK=1`. Each way has its own
//! day's cap, so web spam cannot use up the agents' notes. The server keeps nothing: the
//! scrubbed note leaves as the `x-reg-feedback` response header (`usage.rs`), which the
//! edge mails and strips.

use std::sync::{Arc, Mutex};
use std::time::{SystemTime, UNIX_EPOCH};

use axum::response::{IntoResponse, Response};
use reg_catalog::ops::{Server, body};
use reg_catalog::{Code, Error};
use rmcp::model::{JsonObject, Tool};
use serde_json::{Value, json};

use crate::Answer;
use crate::usage::Usage;

pub const TOOL: &str = "feedback";
/// The web form's route, served only with the tool.
pub const ROUTE: &str = "/api/feedback";
/// The note's text, the one argument the tool takes.
const MESSAGE: &str = "message";
/// The form's page: the path the reader reported from.
const PAGE: &str = "page";
/// The form's optional address for a reply: mailed, never scrubbed, logged or kept.
const REPLY_TO: &str = "reply_to";
/// Characters in one note.
const MAX_CHARS: usize = 2000;
/// Characters in a form's page path.
const MAX_PAGE: usize = 500;
/// Characters in a reply address (RFC 5321's path limit).
const MAX_ADDRESS: usize = 254;
/// Notes a UTC day through the tool, across all clients; a restart resets it.
const TOOL_PER_DAY: u32 = 50;
/// Notes a UTC day through the web form, counted apart from the tool's.
const FORM_PER_DAY: u32 = 50;
/// Turns the tool and the form on when `1` (`--feedback` does too); `0` or unset leaves
/// them off.
pub const ENV: &str = "REG_META_FEEDBACK";

const DESCRIPTION: &str = "Send the toolkit's maintainer a short note about the toolkit: a \
missing variable, a wrong value set, a confusing answer or a skill step that did not work. \
Ask your user first. Show them the exact text and send only after they agree. Never \
include data from a register or a project, or anything about a person. A person reads \
every note; there is no reply, so a user who wants one files a GitHub issue.";

/// One accepted note, unscrubbed: [`Usage::feedback`] scrubs it on its way out.
pub struct Note {
    pub message: String,
    /// The form's page path.
    pub page: Option<String>,
    /// The form's reply address.
    pub reply_to: Option<String>,
}

/// One way of taking notes, with its day's count.
pub struct Feedback {
    per_day: u32,
    /// The web form, which also takes [`PAGE`] and [`REPLY_TO`].
    form: bool,
    /// `(UTC day number, notes taken that day)`.
    today: Mutex<(u64, u32)>,
}

impl Feedback {
    /// The MCP tool's notes.
    pub fn tool() -> Arc<Self> {
        Self::new(TOOL_PER_DAY, false)
    }

    /// The web form's notes.
    pub fn form() -> Arc<Self> {
        Self::new(FORM_PER_DAY, true)
    }

    fn new(per_day: u32, form: bool) -> Arc<Self> {
        Arc::new(Self {
            per_day,
            form,
            today: Mutex::default(),
        })
    }

    /// Take one of today's notes; false when the day's are used up.
    fn take(&self) -> bool {
        let day = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .expect("the clock is after 1970")
            .as_secs()
            / 86_400;
        let mut today = self.today.lock().expect("feedback count");
        if today.0 != day {
            *today = (day, 0);
        }
        let allowed = today.1 < self.per_day;
        today.1 += u32::from(allowed);
        allowed
    }

    /// A call's note, or the refusal: `invalid_parameter` for an argument this way does
    /// not take, a `message` that is not a non-blank string of at most [`MAX_CHARS`]
    /// characters, a `page` that is not a path of at most [`MAX_PAGE`] characters (the
    /// form's must be there), or a `reply_to` that is not a plain email address; then
    /// `feedback_limit` past the day's notes.
    fn accept(&self, arguments: JsonObject) -> Result<Note, Error> {
        let mut note = Note {
            message: String::new(),
            page: None,
            reply_to: None,
        };
        for (name, value) in arguments {
            match (name.as_str(), value) {
                (MESSAGE, Value::String(text))
                    if !text.trim().is_empty() && text.chars().count() <= MAX_CHARS =>
                {
                    note.message = text;
                }
                (PAGE, Value::String(text)) if self.form && is_page(&text) => {
                    note.page = Some(text);
                }
                (REPLY_TO, Value::String(text)) if self.form && is_address(&text) => {
                    note.reply_to = Some(text);
                }
                _ => return Err(Error::invalid_parameter(&name)),
            }
        }
        if note.message.is_empty() {
            return Err(Error::invalid_parameter(MESSAGE));
        }
        // The form always names the page it was sent from; the mail is about it.
        if self.form && note.page.is_none() {
            return Err(Error::invalid_parameter(PAGE));
        }
        if !self.take() {
            return Err(Error::new(
                Code::FeedbackLimit,
                format!(
                    "This server has taken its {} notes for today (UTC).",
                    self.per_day
                ),
                vec![],
            ));
        }
        Ok(note)
    }

    /// The answer to a call with `arguments`: `{data: {received: true}, meta}` carrying
    /// the note for the edge, or `{error, meta}`. The usage label never holds the text.
    pub fn answer(&self, server: &Server, arguments: JsonObject) -> Answer {
        match self.accept(arguments) {
            Ok(note) => Answer {
                usage: Some(Usage::feedback(&note)),
                ..Answer::new(server, Ok(json!({"received": true})))
            },
            Err(err) => refused(server, err),
        }
    }

    /// `POST /api/feedback`: the form's JSON object body ([`body::parse`]) as the call's
    /// arguments, sent as `Content-Type: application/json` or refused
    /// `malformed_request`. A page on another site can post a form or plain text to this
    /// route without asking the browser first, but not JSON; the edge also refuses any
    /// request that is not `Sec-Fetch-Site: same-origin`.
    pub fn submit(&self, server: &Server, content_type: Option<&str>, bytes: &[u8]) -> Response {
        let json = content_type.is_some_and(|value| {
            let media = value.split(';').next().unwrap_or_default().trim();
            media.eq_ignore_ascii_case("application/json")
        });
        if !json {
            let err = Error::new(
                Code::MalformedRequest,
                "The body must be sent as Content-Type: application/json.",
                vec![],
            );
            return refused(server, err).into_response();
        }
        let answer = match body::parse(bytes) {
            Ok(Value::Object(arguments)) => self.answer(server, arguments),
            Ok(_) => unreachable!("body::parse admits only an object"),
            Err(err) => refused(server, err),
        };
        answer.into_response()
    }
}

fn refused(server: &Server, err: Error) -> Answer {
    Answer {
        usage: Some(Usage::refused(TOOL, &err)),
        ..Answer::new(server, Err(err))
    }
}

/// A path of the site: `/` first, at most [`MAX_PAGE`] characters, no control character.
fn is_page(text: &str) -> bool {
    text.starts_with('/') && text.chars().count() <= MAX_PAGE && !text.chars().any(char::is_control)
}

/// A plain email address, `local@domain.tld` (two or more domain labels, none empty),
/// in printable ASCII without the characters that quote, group or separate addresses: it becomes the mail's `Reply-To` header, so
/// nothing in it may end the header or add another address.
fn is_address(text: &str) -> bool {
    let Some((local, domain)) = text.split_once('@') else {
        return false;
    };
    text.len() <= MAX_ADDRESS
        && text
            .bytes()
            .all(|b| b.is_ascii_graphic() && !b"<>()[]\\,;:\"".contains(&b))
        && !local.is_empty()
        && !domain.contains('@')
        && domain.contains('.')
        && domain.split('.').all(|label| !label.is_empty())
}

/// The tool: `message` in, `{data: {received: true}, meta}` or `{error, meta}` out.
/// `openapi` supplies the `Meta` and `Error` schemas.
pub fn tool(openapi: &Value) -> Tool {
    let input = json!({
        "type": "object",
        "properties": {MESSAGE: {"type": "string", "minLength": 1, "maxLength": MAX_CHARS}},
        "required": [MESSAGE],
        "additionalProperties": false,
    });
    let meta = json!({"$ref": "#/components/schemas/Meta"});
    let received = json!({
        "type": "object",
        "properties": {"received": {"const": true}},
        "required": ["received"],
    });
    let output = json!({
        "type": "object",
        "anyOf": [
            {
                "type": "object",
                "properties": {"data": received, "meta": meta},
                "required": ["data", "meta"],
            },
            {
                "type": "object",
                "properties": {"error": {"$ref": "#/components/schemas/Error"}, "meta": meta},
                "required": ["error", "meta"],
            },
        ],
    });
    Tool::new_with_raw(
        TOOL,
        Some(DESCRIPTION.into()),
        crate::mcp::with_defs(input, openapi),
    )
    .with_raw_output_schema(crate::mcp::with_defs(output, openapi))
}

/// Whether to serve the tool and the form: `flag` (`--feedback`), or [`ENV`] `1`. A
/// value of [`ENV`] other than `0` or `1` is refused, so a typo does not silently leave
/// them off.
pub fn enabled(flag: bool) -> Result<bool, Error> {
    match std::env::var(ENV).as_deref() {
        Err(_) | Ok("0") => Ok(flag),
        Ok("1") => Ok(true),
        Ok(_) => Err(Error::invalid_parameter(ENV)),
    }
}
