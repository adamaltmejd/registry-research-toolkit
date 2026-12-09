//! Review, approval and release (DESIGN.md, "Sealing", "Review", "Release"): the
//! one decisive behavior at the agent socket, and retention.

use std::fs;
use std::process::Command;
use std::time::{Duration, Instant};

use crate::harness::{Server, pushed};
use crate::support::{Job, scratch};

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
        let auth = format!("Authorization: Bearer {}", server.token);
        let form = format!("receipt={receipt}");
        let ctype = "Content-Type: application/x-www-form-urlencoded";
        server
            .request(
                "POST",
                &format!("/runs/{id}/approve"),
                &[&auth, ctype],
                &form,
            )
            .0
    };
    assert_eq!(
        approve(&"0".repeat(64)),
        409,
        "a stale receipt was approved"
    );
    assert_eq!(approve(&receipt), 204);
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

/// Fails if an export left awaiting review past the retention window does not
/// expire, or keeps its working folders.
#[test]
fn an_unreviewed_export_expires() {
    let server = Server::start_with(0);
    pushed(&server, &Job::default());
    let id = server.submit("p", "main").1["id"].as_u64().unwrap();
    let deadline = Instant::now() + Duration::from_secs(30);
    while server.status(id) != "expired" {
        assert!(Instant::now() < deadline, "the run did not expire");
        std::thread::sleep(Duration::from_millis(50));
    }
    let kept: Vec<_> = fs::read_dir(server.run_dir(id))
        .unwrap()
        .map(|e| e.unwrap().file_name().into_string().unwrap())
        .collect();
    assert_eq!(kept, ["run.json"]);
}
