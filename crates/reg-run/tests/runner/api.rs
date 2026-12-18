//! The agent API at its socket: request → answer goldens (`agent_api.json`), and
//! `reg-run wait` (DESIGN.md, "Agents" and "Commands").

use std::fs;
use std::path::Path;
use std::process::Command;

use crate::harness::{Server, pushed};
use crate::support::Job;

/// Two human runs of `p` at `main`, both awaiting review: the run ids, the commit
/// and the gate's receipt SHA-256 for run 1.
fn two_runs(server: &Server) -> (u64, u64, String, String) {
    pushed(server, &Job::default());
    let (_, first) = server.submit("p", "main");
    let (_, second) = server.submit("p", "main");
    let (one, two) = (
        first["id"].as_u64().unwrap(),
        second["id"].as_u64().unwrap(),
    );
    assert_eq!(server.settle(one).last().unwrap(), "awaiting_review");
    assert_eq!(server.settle(two).last().unwrap(), "awaiting_review");
    let receipt = fs::read(server.run_dir(one).join("gate-1/export/receipt.json")).unwrap();
    let commit = first["commit"].as_str().unwrap().to_owned();
    (one, two, commit, reg_core::sha256_hex(receipt))
}

/// Fails if an agent-API answer changes: a status, a refusal code, the release
/// index, a note, or a human route reachable from the agent socket.
#[test]
fn agent_api_matches_its_goldens() {
    let server = Server::start();
    let (_, _, commit, receipt) = two_runs(&server);
    let golden: serde_json::Value = serde_json::from_slice(
        &fs::read(Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/runner/agent_api.json"))
            .unwrap(),
    )
    .unwrap();
    let fill = |text: &str| {
        text.replace("{commit}", &commit)
            .replace("{receipt}", &receipt)
    };
    let auth = format!("Authorization: Bearer {}", server.token);
    let form = "Content-Type: application/x-www-form-urlencoded";
    let json = "Content-Type: application/json";
    for step in golden["steps"].as_array().unwrap() {
        if let Some(human) = step["human"].as_str() {
            let (method, path) = human.split_once(' ').unwrap();
            let body = fill(step["form"].as_str().unwrap());
            let (code, answer) = server.request(method, path, &[&auth, form], &body);
            let want = step["status"].as_u64().unwrap_or(204);
            assert_eq!(u64::from(code), want, "{human}: {answer}");
            if let Some(error) = step["answer"].get("error") {
                assert!(
                    answer.contains(&format!("\"error\":{error}")),
                    "{human}: {answer}"
                );
            }
            continue;
        }
        let request = step["request"].as_str().unwrap();
        let (method, path) = request.split_once(' ').unwrap();
        let body = step["body"].as_str().unwrap_or_default();
        // `reg-run`'s own protocol, unless the step names another (`null`: none).
        let protocol = match step.get("protocol") {
            None => Some(crate::harness::protocol_header()),
            Some(serde_json::Value::Null) => None,
            Some(p) => Some(format!("Reg-Run-Protocol: {}", p.as_str().unwrap())),
        };
        let headers: Vec<&str> = [json].into_iter().chain(protocol.as_deref()).collect();
        let (code, answer) = server.agent_raw(method, path, &headers, body);
        let want: serde_json::Value =
            serde_json::from_str(&fill(&step["answer"].to_string())).unwrap();
        let got: serde_json::Value = if answer.is_empty() {
            serde_json::Value::Null
        } else {
            serde_json::from_str(&answer).unwrap_or_else(|_| answer.clone().into())
        };
        assert_eq!(
            (code, got),
            (
                u16::try_from(step["status"].as_u64().unwrap()).unwrap(),
                want
            ),
            "{request}"
        );
    }
}

/// `reg-run wait <run>` in the project, against the agent route: its exit status
/// and stdout.
fn wait(server: &Server, id: u64) -> (Option<i32>, String) {
    let out = Command::new(env!("CARGO_BIN_EXE_reg-run"))
        .args(["wait", &id.to_string()])
        .current_dir(server.root.join("project"))
        .env("REG_RUN_URL", &server.agent_url)
        .env_remove("REG_RUN_TOKEN_FILE")
        .output()
        .unwrap();
    (out.status.code(), String::from_utf8(out.stdout).unwrap())
}

/// `wait` exits 11 while a run needs a human; after approval it installs exactly
/// the gate's export into `results/<run>/`, records the run in
/// `results/manifest.json` (made when missing) and exits 0; rerun, it puts back a
/// changed file and leaves the manifest as it was; on a rejected run it exits 10
/// with the human's note. Fails if an exit status changes, an install is not the
/// gate's bytes, a damaged install is left in place, or the manifest does not hold
/// exactly the run's job, commit and approved receipt, or changes on a rerun.
#[test]
fn wait_installs_the_approved_package() {
    let server = Server::start();
    let (one, two, _, receipt) = two_runs(&server);
    assert_eq!(wait(&server, one).0, Some(11));
    let auth = format!("Authorization: Bearer {}", server.token);
    let form = "Content-Type: application/x-www-form-urlencoded";
    let approve = format!("receipt={receipt}");
    let path = format!("/runs/{one}/approve");
    assert_eq!(
        server.request("POST", &path, &[&auth, form], &approve).0,
        204
    );
    let note = "note=Use+the+2019+cohort.&confirm=on";
    let path = format!("/runs/{two}/reject");
    assert_eq!(server.request("POST", &path, &[&auth, form], note).0, 204);
    assert_eq!(wait(&server, one).0, Some(0));
    let export = server.run_dir(one).join("gate-1/export");
    let installed = server.root.join(format!("project/results/{one}"));
    let same = || {
        fs::read_dir(&export).unwrap().count() == fs::read_dir(&installed).unwrap().count()
            && fs::read_dir(&export).unwrap().all(|e| {
                let name = e.unwrap().file_name();
                fs::read(export.join(&name)).unwrap() == fs::read(installed.join(&name)).unwrap()
            })
    };
    assert!(same(), "the install is not the gate's export");
    // The committed record of the install: the runner's own record of the run, no
    // values.
    let manifest = server.root.join("project/results/manifest.json");
    let recorded = fs::read(&manifest).unwrap();
    let run = server.record(one);
    let want = serde_json::json!({
        "format": "reg-run/results-manifest",
        "format_version": 1,
        "runs": [{
            "run": one,
            "job": run["job"],
            "commit": run["commit"],
            "receipt_sha256": run["approval"]["receipt_sha256"],
        }],
    });
    assert_eq!(
        serde_json::from_slice::<serde_json::Value>(&recorded).unwrap(),
        want
    );
    fs::write(installed.join("receipt.json"), "changed").unwrap();
    assert_eq!(wait(&server, one).0, Some(0));
    assert!(same(), "a changed install was left in place");
    assert_eq!(
        fs::read(&manifest).unwrap(),
        recorded,
        "a rerun changed the manifest"
    );
    let (code, out) = wait(&server, two);
    assert_eq!(code, Some(10));
    assert_eq!(out, "rejected\nnote: Use the 2019 cohort.\n");
}

/// A refused run's findings (ruling G3), as the gate's corpus case
/// `inventory-extra-file` expects them: a staged file the schema does not declare,
/// named like a personal identity number, is located by its position alone. The
/// agent socket answers the status with them even to a browser's `Accept`, and
/// `reg-run wait` prints them; the human socket shows them on the run page, and
/// tells a browser without the token how to log in. Fails if the findings stop
/// reaching the agent or the human, if any undeclared name reaches either, or if
/// the agent socket serves the page.
#[test]
fn a_refusal_carries_the_gates_findings_and_no_undeclared_name() {
    let server = Server::start();
    pushed(
        &server,
        &Job {
            run: r#"cp fixture/*.parquet "$REG_OUTPUT"/
cp fixture/counts.parquet "$REG_OUTPUT"/199001011234.parquet"#,
            ..Job::default()
        },
    );
    let id = server.submit("p", "main").1["id"].as_u64().unwrap();
    server.settle(id);
    let path = format!("/runs/{id}");
    let html = "Accept: text/html";
    for headers in [&[][..], &[html][..]] {
        let (code, answer) = server.agent_request("GET", &path, headers, "");
        assert_eq!(code, 200);
        assert_eq!(
            serde_json::from_str::<serde_json::Value>(&answer).unwrap(),
            serde_json::json!({
                "status_version": 3,
                "status": "gate_refused:inventory",
                "findings": [{ "rule": "extra_file", "position": 1 }],
            })
        );
    }
    assert_eq!(
        wait(&server, id),
        (
            Some(10),
            "gate_refused:inventory\nfinding: extra_file position=1\n".to_owned()
        )
    );
    let auth = format!("Authorization: Bearer {}", server.token);
    let (code, page) = server.request("GET", &path, &[&auth, html], "");
    assert_eq!(code, 200);
    assert!(
        page.contains("<tr><td><code>extra_file</code></td><td></td><td></td><td>1</td></tr>"),
        "{page}"
    );
    assert!(!page.contains("199001011234"), "{page}");
    let (code, login) = server.request("GET", &path, &[html], "");
    assert_eq!(code, 401);
    assert!(
        login.contains("This browser has no runner token"),
        "{login}"
    );
}
