//! The `feedback` MCP tool (#2855, `crates/DESIGN.md` → "Agent and web interface"): an
//! agent's short note to the toolkit's maintainer, sent only after its user saw the
//! text and agreed. Not a catalog operation: no HTTP route, no `OpenAPI` entry. Off
//! unless `serve --feedback` or `REG_META_FEEDBACK=1`. The server keeps nothing: the
//! scrubbed text leaves as the `x-reg-feedback` response header (`usage.rs`), which the
//! edge mails and strips.

use std::sync::{Arc, Mutex};
use std::time::{SystemTime, UNIX_EPOCH};

use reg_catalog::{Code, Error};
use rmcp::model::{JsonObject, Tool};
use serde_json::{Value, json};

pub const TOOL: &str = "feedback";
/// The one argument.
const MESSAGE: &str = "message";
/// Characters in one note.
const MAX_CHARS: usize = 2000;
/// Notes a UTC day, across all clients; a restart resets it.
const PER_DAY: u32 = 50;
/// Turns the tool on when `1` (`--feedback` does too); `0` or unset leaves it off.
pub const ENV: &str = "REG_META_FEEDBACK";

const DESCRIPTION: &str = "Send the toolkit's maintainer a short note about the toolkit: a \
missing variable, a wrong value set, a confusing answer or a skill step that did not work. \
Ask your user first. Show them the exact text and send only after they agree. Never \
include data from a register or a project, or anything about a person. A person reads \
every note; there is no reply, so a user who wants one files a GitHub issue.";

/// The day's count of notes.
pub struct Feedback {
    /// `(UTC day number, notes sent that day)`.
    today: Mutex<(u64, u32)>,
}

impl Feedback {
    pub fn new() -> Arc<Self> {
        Arc::new(Self {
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
        let allowed = today.1 < PER_DAY;
        today.1 += u32::from(allowed);
        allowed
    }

    /// A call's message, unscrubbed, or the refusal: `invalid_parameter` for an
    /// argument other than `message`, or a `message` that is not a non-blank string of
    /// at most [`MAX_CHARS`] characters; then `feedback_limit` past the day's notes.
    pub fn accept(&self, arguments: JsonObject) -> Result<String, Error> {
        let mut message = None;
        for (name, value) in arguments {
            match (name.as_str(), value) {
                (MESSAGE, Value::String(text))
                    if !text.trim().is_empty() && text.chars().count() <= MAX_CHARS =>
                {
                    message = Some(text);
                }
                _ => return Err(Error::invalid_parameter(&name)),
            }
        }
        let message = message.ok_or_else(|| Error::invalid_parameter(MESSAGE))?;
        if !self.take() {
            return Err(Error::new(
                Code::FeedbackLimit,
                format!("This server has taken its {PER_DAY} notes for today (UTC)."),
                vec![],
            ));
        }
        Ok(message)
    }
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

/// Whether to serve the tool: `flag` (`--feedback`), or [`ENV`] `1`. A value of
/// [`ENV`] other than `0` or `1` is refused, so a typo does not silently leave it off.
pub fn enabled(flag: bool) -> Result<bool, Error> {
    match std::env::var(ENV).as_deref() {
        Err(_) | Ok("0") => Ok(flag),
        Ok("1") => Ok(true),
        Ok(_) => Err(Error::invalid_parameter(ENV)),
    }
}
