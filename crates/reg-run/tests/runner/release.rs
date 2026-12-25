//! Review, approval and release (DESIGN.md, "Sealing", "Review", "Release"): the
//! one decisive behavior at the agent socket, and retention.

use std::fs;
use std::os::unix::fs::PermissionsExt as _;
use std::path::Path;
use std::process::Command;
use std::time::{Duration, Instant};

use crate::harness::{Server, pushed};
use crate::support::{Job, candidate, gate, git, scratch};

/// The agent socket serves no package before approval, and after it exactly the
/// reviewed bytes: the files of the gate's own export for the run, the gate's own
/// receipt among them, its SHA-256 in the header, and the same bytes on a second
/// fetch. An approval naming another receipt is refused, and a sealed file changed
/// after approval is never served. Fails if a package leaves before a human
/// approves it, if its bytes are not the gate's or were changed, or if the
/// package is not deterministic.
#[test]
fn release_is_the_reviewed_bytes_only_after_approval() {
    let server = Server::start();
    pushed(&server, &Job::default());
    let id = server.submit("p", "main").1["id"].as_u64().unwrap();
    assert_eq!(server.settle(id).last().unwrap(), "awaiting_review");
    let release = format!("/runs/{id}/release");
    let (code, _, body) = server.agent_get(&release);
    assert_eq!(code, 409, "{}", String::from_utf8_lossy(&body));
    // The oracle: the gate's own export and receipt for the run.
    let export = server.run_dir(id).join("gate-1/export");
    let receipt = reg_core::sha256_hex(fs::read(export.join("receipt.json")).unwrap());
    let approve = |receipt: &str| {
        server
            .decide(
                &format!("/runs/{id}/approve"),
                &format!("receipt={receipt}"),
            )
            .0
    };
    assert_eq!(
        approve(&"0".repeat(64)),
        409,
        "a stale receipt was approved"
    );
    assert_eq!(approve(&receipt), 303);
    let (code, headers, package) = server.agent_get(&release);
    assert_eq!(code, 200);
    assert!(
        headers
            .to_ascii_lowercase()
            .contains(&format!("reg-run-receipt-sha256: {receipt}")),
        "{headers}"
    );
    assert_eq!(
        server.agent_get(&release).2,
        package,
        "a second fetch differs"
    );
    // Unpacked by the system's tar: exactly the export's files, byte for byte.
    let out = scratch();
    fs::write(out.join("package.tar"), &package).unwrap();
    let unpacked = out.join("unpacked");
    fs::create_dir(&unpacked).unwrap();
    let tar = Command::new("tar")
        .arg("-xf")
        .arg(out.join("package.tar"))
        .arg("-C")
        .arg(&unpacked)
        .status()
        .unwrap();
    assert!(tar.success());
    let names = |dir: &std::path::Path| {
        let mut n: Vec<_> = fs::read_dir(dir)
            .unwrap()
            .map(|e| e.unwrap().file_name())
            .collect();
        n.sort();
        n
    };
    assert_eq!(names(&unpacked), names(&export));
    for name in names(&export) {
        assert_eq!(
            fs::read(unpacked.join(&name)).unwrap(),
            fs::read(export.join(&name)).unwrap()
        );
    }
    let _ = fs::remove_dir_all(&out);
    // A sealed file changed after approval: never served.
    let sealed = server.run_dir(id).join("sealed");
    let file = names(&sealed)
        .into_iter()
        .find(|n| n != "receipt.json")
        .unwrap();
    let path = sealed.join(file);
    Command::new("chmod")
        .arg("u+w")
        .arg(&sealed)
        .arg(&path)
        .status()
        .unwrap();
    fs::write(&path, b"changed").unwrap();
    assert_eq!(server.agent_get(&release).0, 500);
}

/// A run gated under one gate pin is neither approved nor reviewed once a reload
/// pins another: the same binary under another version, or another binary under
/// the same version. Pinning the old gate back makes it approvable again, and an
/// approved run's review still renders after a later compatible pin change.
/// Fails if an export is approved under a gate that did not gate it (either half
/// of the pin), if the page does not say why, or if the refusal reaches an
/// approved run.
#[test]
fn approval_needs_the_gate_that_gated_the_run() {
    let server = Server::start();
    pushed(&server, &Job::default());
    let one = server.submit("p", "main").1["id"].as_u64().unwrap();
    let two = server.submit("p", "main").1["id"].as_u64().unwrap();
    assert_eq!(server.settle(one).last().unwrap(), "awaiting_review");
    assert_eq!(server.settle(two).last().unwrap(), "awaiting_review");
    let receipt = reg_core::sha256_hex(
        fs::read(server.run_dir(one).join("gate-1/export/receipt.json")).unwrap(),
    );
    let auth = format!("Authorization: Bearer {}", server.token);
    let approve = || {
        let (code, page) = server.decide(
            &format!("/runs/{one}/approve"),
            &format!("receipt={receipt}"),
        );
        (code, page.contains("<code>gate_changed</code>"))
    };
    let review = |id: u64| {
        server
            .request("GET", &format!("/runs/{id}/review"), &[&auth], "")
            .1
    };
    // Each reload is waited for through run two's review page, which names the
    // live pin while it differs from the run's.
    // The pin file is written directly: `reg-run gate pin` takes the version the
    // binary prints, and this needs the same binary under another.
    let file = server.root.join("state/gate.json");
    let pin = |text: &str, until: &dyn Fn(&str) -> bool| {
        fs::write(&file, text).unwrap();
        server.reload();
        let deadline = Instant::now() + Duration::from_secs(10);
        while !until(&review(two)) {
            assert!(Instant::now() < deadline, "the reload was not applied");
            std::thread::sleep(Duration::from_millis(50));
        }
    };
    let refused = (409, true);
    let pinned = fs::read_to_string(&file).unwrap();
    let version = format!("\"version\": \"{}\"", gate().version);
    let sha = format!(
        "\"sha256\": \"{}\"",
        reg_core::sha256_hex(fs::read(&gate().bin).unwrap())
    );
    assert!(pinned.contains(&version) && pinned.contains(&sha));
    let next_version = pinned.replace(&version, "\"version\": \"0.0.0-next\"");
    let other = "f".repeat(64);
    let other_binary = pinned.replace(&sha, &format!("\"sha256\": \"{other}\""));
    pin(&next_version, &|page| page.contains("0.0.0-next"));
    assert_eq!(approve(), refused);
    pin(&other_binary, &|page| page.contains(&other));
    assert_eq!(approve(), refused);
    pin(&pinned, &|page| !page.contains("gate_changed"));
    assert_eq!(approve().0, 303);
    // The same binary under another version: the approved run's review still
    // renders its sealed export (the fixture's `nested_sample` flag on its row).
    pin(&next_version, &|page| page.contains("0.0.0-next"));
    let page = server.review_opened(one);
    let flag = |tag: &str| page.contains(&format!(">nested_sample</{tag}>"));
    assert!(
        (flag("strong") || flag("span")) && !page.contains("gate_changed"),
        "{page}"
    );
}

/// A job running while the gate pin moves, as an update moves it: the run is gated
/// under the live pin and approvable, or ends `gate_config_mismatch`, answering as
/// before a job, when the server's file is no longer the one `[gate]` pins. Fails if
/// the move costs a run its export though the files still match, or an export is made
/// under files `[gate]` does not pin.
#[test]
fn a_run_is_gated_under_the_pin_at_its_gate() {
    let mut server = Server::start();
    let go = server.root.join("go");
    let job = Job::default();
    let run = format!(
        "until [ -e {} ]; do sleep 0.05; done\n{}",
        go.display(),
        job.run
    );
    pushed(&server, &Job { run: &run, ..job });
    let running = |server: &Server| {
        let id = server.submit("p", "main").1["id"].as_u64().unwrap();
        let deadline = Instant::now() + Duration::from_secs(10);
        while server.status(id) != "running" {
            assert!(Instant::now() < deadline, "run {id} did not start");
            std::thread::sleep(Duration::from_millis(20));
        }
        id
    };
    let pin = |server: &Server, bin: &Path| {
        let out = Command::new(env!("CARGO_BIN_EXE_reg-run"))
            .args(["gate", "--config"])
            .arg(server.root.join("server.toml"))
            .arg("pin")
            .arg(bin)
            .output()
            .unwrap();
        assert!(out.status.success(), "{out:?}");
    };
    // The same gate as another binary.
    let next = server.root.join("next-gate");
    let script = format!("#!/bin/sh\nexec '{}' \"$@\"\n", gate().bin.display());
    fs::write(&next, &script).unwrap();
    fs::set_permissions(&next, fs::Permissions::from_mode(0o755)).unwrap();

    let id = running(&server);
    server.kill();
    pin(&server, &next);
    server.run();
    fs::write(&go, "").unwrap();
    assert_eq!(server.settle(id).last().unwrap(), "awaiting_review");
    assert_eq!(
        server.record(id)["gate"]["binary_sha256"],
        reg_core::sha256_hex(&script)
    );
    let receipt = reg_core::sha256_hex(
        fs::read(server.run_dir(id).join("gate-1/export/receipt.json")).unwrap(),
    );
    let approve = format!("/runs/{id}/approve");
    assert_eq!(
        server.decide(&approve, &format!("receipt={receipt}")).0,
        303
    );

    // The pin moves back, and project p's policy is by then a newer version.
    fs::remove_file(&go).unwrap();
    let id = running(&server);
    server.kill();
    let mut policy: serde_json::Value = serde_json::from_slice(&gate().policy.bytes).unwrap();
    policy["version"] = (gate().policy.version + 1).into();
    let newer = server.root.join("files/newer-policy.json");
    fs::write(&newer, serde_json::to_vec(&policy).unwrap()).unwrap();
    let config = server.root.join("server.toml");
    let stock = format!("policy = \"{}\"", gate().policy.name);
    let text = fs::read_to_string(&config).unwrap();
    assert!(text.contains(&stock));
    let path = format!("policy = \"{}\"", newer.display());
    fs::write(&config, text.replacen(&stock, &path, 1)).unwrap();
    pin(&server, &gate().bin);
    server.run();
    fs::write(&go, "").unwrap();
    assert_eq!(server.settle(id).last().unwrap(), "gate_config_mismatch");
    let (_, answer) = server.api("GET", &format!("/runs/{id}"), "");
    let fields: Vec<_> = answer.as_object().unwrap().keys().collect();
    // No store user, though the job had the store after run 1.
    assert_eq!(fields, ["mismatch", "status", "status_version"], "{answer}");
    assert_eq!(answer["mismatch"]["reason"], "project_behind");
    assert!(!server.run_dir(id).join("sealed").exists());
}

/// Fails if an export left awaiting review past the retention window does not
/// expire, or keeps its working folders.
#[test]
fn an_unreviewed_export_expires() {
    let mut server = Server::start_with(1);
    pushed(&server, &Job::default());
    let id = server.submit("p", "main").1["id"].as_u64().unwrap();
    assert_eq!(server.settle(id).last().unwrap(), "awaiting_review");
    server.kill();
    server.age();
    server.run();
    let deadline = Instant::now() + Duration::from_secs(30);
    while server.status(id) != "expired" {
        assert!(Instant::now() < deadline, "the run did not expire");
        std::thread::sleep(Duration::from_millis(50));
    }
    let kept: Vec<_> = fs::read_dir(server.run_dir(id))
        .unwrap()
        .map(|e| e.unwrap().file_name().into_string().unwrap())
        // The record is rewritten after the run ends (its store's size), through a
        // temporary file that may be there just now.
        .filter(|name| !name.starts_with(".run.json.tmp-"))
        .collect();
    assert_eq!(kept, ["run.json"]);
}

/// The review page as the gate renders it. The first run of a job (the gate
/// corpus's passing export) is reviewed in full, with the pipeline's review flags
/// as pills. Once it is approved, a second run on another branch (the corpus's
/// `suppress-group-cell-too-small` export) is compared with it, with the gate's
/// suppressions marked and the approval naming its own receipt (main's approval
/// is its baseline: the branch has none). Once that is approved too, a third run on
/// main still compares with main's approval, not the newer one on the branch. A
/// sealed gate-time review changed after sealing gives a fixed error and no
/// approval. Fails if the page loses the flags, the suppressions or the baseline,
/// if the baseline is taken from another branch than the run's or main, or if it
/// offers an approval on a review that is not the sealed one.
#[test]
fn the_review_page_shows_flags_suppressions_and_the_baseline() {
    let server = Server::start();
    let dir = pushed(&server, &Job::default());
    let auth = format!("Authorization: Bearer {}", server.token);
    let receipt = |id: u64| {
        let export = server.run_dir(id).join("gate-1/export/receipt.json");
        reg_core::sha256_hex(fs::read(export).unwrap())
    };
    let page = |id: u64| {
        server
            .request("GET", &format!("/runs/{id}/review"), &[&auth], "")
            .1
    };
    let first = server.submit("p", "main").1["id"].as_u64().unwrap();
    assert_eq!(server.settle(first).last().unwrap(), "awaiting_review");
    let shown = server.review_opened(first);
    // The fixture's two flags, each a pill on its row.
    for code in ["nested_sample", "small_group"] {
        let pill = |tag: &str| format!(">{code}</{tag}>");
        assert!(
            shown.contains(&pill("strong")) || shown.contains(&pill("span")),
            "no {code} pill in\n{shown}"
        );
    }
    assert!(shown.contains("the review is in full"), "{shown}");
    let approve = format!("receipt={}", receipt(first));
    assert_eq!(
        server.decide(&format!("/runs/{first}/approve"), &approve).0,
        303
    );
    // The second export, on a branch of its own.
    candidate("suppress-cell-too-small", &dir.join("fixture-suppressed"));
    let toml = fs::read_to_string(dir.join("runner.toml")).unwrap();
    fs::write(
        dir.join("runner.toml"),
        toml.replace("fixture/", "fixture-suppressed/"),
    )
    .unwrap();
    git(&dir, &["checkout", "-q", "-b", "suppress"]);
    git(&dir, &["add", "runner.toml", "fixture-suppressed"]);
    git(&dir, &["commit", "-q", "-m", "suppressed"]);
    server.push(&dir, "suppress");
    let second = server.submit("p", "suppress").1["id"].as_u64().unwrap();
    assert_eq!(server.settle(second).last().unwrap(), "awaiting_review");
    let shown = server.review_opened(second);
    // The fixture's suppressions: estimate and std_error on rows 1 and 2, each
    // naming the cell that triggered it by its number in the page's list.
    for (number, cell) in [(1, "g1_below"), (2, "g2_below")] {
        let title = format!("title=\"suppressed by the gate: cell_too_small (cell {number})\"");
        assert_eq!(shown.matches(&title).count(), 2, "{shown}");
        assert!(
            shown.contains(&format!(" {number}. <code>{cell}</code>")),
            "{shown}"
        );
    }
    for want in [
        &format!("receipt <code>{}</code>", receipt(first)),
        &format!("name=\"receipt\" value=\"{}\"", receipt(second)),
    ] {
        assert!(shown.contains(want), "no {want:?} in\n{shown}");
    }
    // With the branch's export approved, the newest approval, a third run on main
    // still compares with main's own.
    let approve = format!("receipt={}", receipt(second));
    assert_eq!(
        server
            .decide(&format!("/runs/{second}/approve"), &approve)
            .0,
        303
    );
    let third = server.submit("p", "main").1["id"].as_u64().unwrap();
    assert_eq!(server.settle(third).last().unwrap(), "awaiting_review");
    let shown = page(third);
    let baseline = |id: u64| format!("receipt <code>{}</code>", receipt(id));
    assert!(shown.contains(&baseline(first)), "{shown}");
    assert!(!shown.contains(&baseline(second)), "{shown}");
    let review = server.run_dir(third).join("gate-review.json");
    Command::new("chmod")
        .arg("u+w")
        .arg(&review)
        .status()
        .unwrap();
    fs::write(&review, b"{}").unwrap();
    let refused = page(third);
    assert!(refused.contains("review_not_sealed"), "{refused}");
    assert!(
        !refused.contains("/approve"),
        "an approval on an unsealed review"
    );
}

/// A table longer than a page (`paged_counts.json`: 250 rows of the corpus's
/// passing `counts.parquet` shape, the last one flagged) starts collapsed in the
/// list, and opened from it shows 200 rows at a time, the flagged row first, and
/// its next page the rest in file order. Fails if the list shows rows, if a page
/// shows more than 200 rows, if a flag late in the file is not on the first page,
/// or if paging skips or repeats a row.
#[test]
fn the_review_page_pages_a_long_table_flagged_rows_first() {
    let server = Server::start();
    let dir = pushed(&server, &Job::default());
    let counts: serde_json::Value = serde_json::from_slice(
        &fs::read(Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/runner/paged_counts.json"))
            .unwrap(),
    )
    .unwrap();
    crate::materialize::materialize(&dir.join("fixture"), counts.as_object().unwrap());
    git(&dir, &["commit", "-q", "-am", "a long table"]);
    server.push(&dir, "main");
    let id = server.submit("p", "main").1["id"].as_u64().unwrap();
    assert_eq!(server.settle(id).last().unwrap(), "awaiting_review");
    let auth = format!("Authorization: Bearer {}", server.token);
    let page = |query: &str| {
        server
            .request("GET", &format!("/runs/{id}/review{query}"), &[&auth], "")
            .1
    };
    // The years of the table's rows, as the page shows them, in its order.
    let years = |html: &str| -> Vec<u32> {
        html.split("<tr class=")
            .skip(1)
            .filter(|row| row.contains("<td>table_1</td>"))
            .filter_map(|row| {
                row.split("<td>")
                    .filter_map(|c| c.split('<').next()?.parse().ok())
                    .find(|y| (1800..2050).contains(y))
            })
            .collect()
    };
    // A link on the page: its query, unescaped.
    let link = |html: &str, has: &str| {
        html.split("<a href=\"")
            .find(|l| l.contains(has))
            .and_then(|l| l.split(['"', '#']).next())
            .unwrap()
            .replace("&amp;", "&")
    };
    let list = page("");
    assert!(years(&list).is_empty(), "{list}");
    let first = page(&link(&list, "file=0&amp;table=0"));
    assert!(first.contains("Rows 1–200 of 250"), "{first}");
    let mut want: Vec<u32> = vec![2049];
    want.extend(1800..1999);
    assert_eq!(years(&first), want);
    let second = page(&link(&first, "start=200"));
    assert!(second.contains("Rows 201–250 of 250"), "{second}");
    assert_eq!(years(&second), (1999..2049).collect::<Vec<_>>());
}
