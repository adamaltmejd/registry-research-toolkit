//! Job messages (DESIGN.md, "Job messages"): the server config names them by the
//! job's exit code.

use std::fs;
use std::process::Command;

use crate::api::wait;
use crate::harness::{Server, pushed};
use crate::serve::agent_status;
use crate::support::{Job, scratch};

/// A listed 10-19 is success and goes to the gate and review, with its message on
/// the agent's status and `wait` while the run awaits review and after its
/// rejection; a listed 20-29 is `code_error` with its message and nothing gated,
/// run while the first still awaits review; an unlisted code is `code_error` with
/// no message, its number on the run page only. Fails if a message is lost after
/// the gate or the review, a stop is gated, an unlisted code passes or reaches the
/// agent, or a run awaiting review holds back the project's next one.
#[test]
fn the_server_config_names_what_a_jobs_exit_code_says() {
    let server = Server::start_full(
        30,
        "[projects.p.messages]\n10 = \"promoted\"\n20 = \"input-missing\"\n",
        false,
    );
    pushed(
        &server,
        &Job {
            run: r#"cp fixture/*.parquet "$REG_EXPORT"/; exit "$(cat "$REG_DATA/code")""#,
            ..Job::default()
        },
    );
    let run = |code: &str| {
        fs::write(server.root.join("files/data/code"), code).unwrap();
        let id = server.submit("p", "main").1["id"].as_u64().unwrap();
        (id, server.settle(id).pop().unwrap())
    };
    // Each run's store is the one the run before it had.
    let store = |last: u64| {
        let earlier = if last == 0 {
            serde_json::json!({ "from": "no_run" })
        } else {
            serde_json::json!({ "from": "run", "branch": "main", "run": last })
        };
        serde_json::json!({ "name": "main", "set_at_submit": false, "earlier": earlier })
    };
    let answer = |status: &str, message: &str, last: u64| serde_json::json!({ "status_version": 7, "status": status, "message": message, "cache": store(last) });

    let (done, status) = run("10");
    assert_eq!(status, "awaiting_review");
    assert_eq!(
        agent_status(&server, done),
        answer("awaiting_review", "promoted", 0)
    );
    assert_eq!(
        wait(&server, done),
        (
            Some(11),
            "message: promoted\nawaiting_review: waiting for a human review; run wait again\n"
                .to_owned()
        )
    );

    let (stopped, status) = run("20");
    assert_eq!(status, "code_error");
    assert!(!server.run_dir(stopped).join("gate-1").exists());
    assert_eq!(
        agent_status(&server, stopped),
        answer("code_error", "input-missing", done)
    );

    let (unlisted, status) = run("11");
    assert_eq!(status, "code_error");
    assert_eq!(
        agent_status(&server, unlisted),
        serde_json::json!({ "status_version": 7, "status": "code_error", "cache": store(stopped) })
    );
    let auth = format!("Authorization: Bearer {}", server.token);
    let (_, page) = server.request(
        "GET",
        &format!("/runs/{unlisted}"),
        &[&auth, "Accept: text/html"],
        "",
    );
    assert!(page.contains("The job exited with code 11."), "{page}");

    assert_eq!(server.decide(&format!("/runs/{done}/reject"), "").0, 303);
    assert_eq!(
        agent_status(&server, done),
        answer("rejected", "promoted", 0)
    );
}

/// The server's config is refused for a code outside 10-29 and for a message that
/// is not a short slug, naming the field. Fails if free text, which could say what
/// the data showed, or a code a crash gives (1, 126 and up) can be listed.
#[test]
fn a_message_that_is_not_a_slug_for_10_to_29_is_refused() {
    let root = scratch();
    for (listed, at) in [
        ("1 = \"promoted\"", "projects.p.messages: \"1\""),
        ("10 = \"3 rows dropped\"", "projects.p.messages.10:"),
    ] {
        let config = root.join("server.toml");
        fs::write(
            &config,
            format!(
                "state = \"{}\"\npath = \"/usr/bin\"\nretention_days = 30\n[budget]\ncpus = 1\nmemory = \"1G\"\n\
                 [projects.p]\ndata = \"{}\"\nreviewers = []\n[projects.p.messages]\n{listed}\n",
                root.join("state").display(),
                root.join("data").display(),
            ),
        )
        .unwrap();
        let out = Command::new(env!("CARGO_BIN_EXE_reg-run"))
            .args(["gate", "--config"])
            .arg(&config)
            .output()
            .unwrap();
        let stderr = String::from_utf8_lossy(&out.stderr);
        assert_eq!(out.status.code(), Some(1), "{out:?}");
        assert!(stderr.contains(at), "{stderr}");
    }
}
