//! The web form's report of a problem, `POST /api/feedback` (`reg_webapp/DESIGN.md` →
//! "Feedback"): the note the edge mails, handed over in `x-reg-feedback`. The MCP tool's
//! side of the same note is `mcp::feedback_note_leaves_scrubbed`.

use std::time::Duration;

use serde_json::{Value, json};

use crate::common::{client, server};

#[test]
fn feedback_form_mails_reply_address_unscrubbed() {
    // Fails when `serve --feedback` stops serving the form or stops saying so in
    // `context` (the SPA shows the button only then), when the page or the text
    // leaves without the usage scrub, when the reader's reply address is scrubbed
    // like the text (the maintainer could not answer) or reaches the usage label, or
    // when an address that would end the mail's `Reply-To` header is taken instead of
    // refused `invalid_parameter`. Oracles: the scrub rule (maintainer, 2026-11-04)
    // and the form's rulings (maintainer, 2026-12-17).
    let artifact =
        reg_conformance::cached_reader_artifact(&reg_conformance::fixture("base")).unwrap();
    let db = artifact.parent().unwrap();
    let mut argv = server::serve_argv(db);
    argv.push("--feedback".to_owned());
    let own = server::start(db, &argv, &[]).unwrap();

    let (_, context) = client::json(own.port, "GET", "/api/context", &[], None).unwrap();
    assert_eq!(context["data"]["feedback"], json!(true), "{context}");

    let post = |body: &Value| {
        client::request(
            own.port,
            "POST",
            "/api/feedback",
            &[("content-type", "application/json".to_owned())],
            Some(serde_json::to_vec(body).unwrap()),
            Duration::from_secs(60),
        )
        .unwrap()
    };
    let response = post(&json!({
        "message": "Fel kod för 19800101-1234",
        "page": "/catalog/scb/lisa/kon/8001011234",
        "reply_to": "anna.svensson+2024@example.se",
    }));
    assert_eq!(response.status, 200);
    let answer: Value = serde_json::from_slice(&response.content).unwrap();
    assert_eq!(answer["data"], json!({"received": true}), "{answer}");
    let note: Value = serde_json::from_str(&response.headers["x-reg-feedback"]).unwrap();
    assert_eq!(
        note,
        json!({
            "note": "Fel kod för <redacted>",
            "page": "/catalog/scb/lisa/kon/<redacted>",
            "reply_to": "anna.svensson+2024@example.se",
        })
    );
    let label: Value = serde_json::from_str(&response.headers["x-reg-usage"]).unwrap();
    assert_eq!(label, json!({"op": "feedback"}));

    let response = post(&json!({
        "message": "Fel kod",
        "page": "/catalog/scb/lisa/kon",
        "reply_to": "anna@example.se\r\nBcc: someone@example.se",
    }));
    let answer: Value = serde_json::from_slice(&response.content).unwrap();
    assert_eq!(answer["error"]["code"], "invalid_parameter", "{answer}");
    assert_eq!(
        answer["error"]["fields"],
        json!({"parameter": "reply_to"}),
        "{answer}"
    );
    assert!(!response.headers.contains_key("x-reg-feedback"));
}
