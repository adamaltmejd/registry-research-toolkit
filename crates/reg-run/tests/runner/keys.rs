//! Cell-key epochs (DESIGN.md, "Cell keys"): `reg-run keys new-epoch` arms the
//! project's next real run, which alone gets `REGMETA_NEW_EPOCH=1`, and the run
//! records the epoch the job reports beside `$REGMETA_KEYS`.

use std::process::{Command, Output};

use crate::harness::{Server, pushed};
use crate::support::Job;

fn new_epoch(server: &Server) -> Output {
    Command::new(env!("CARGO_BIN_EXE_reg-run"))
        .args(["keys", "--config"])
        .arg(&server.config)
        .args(["new-epoch", "p"])
        .output()
        .unwrap()
}

/// The job stands in for the key helper: it reports `new` when told to start a
/// new epoch, else `same`. Fails if the armed epoch reaches no run or more than
/// one, if arming is not refused while a run of the project is in flight, or if
/// the run does not record the epoch its job reported.
#[test]
fn a_new_epoch_goes_to_the_next_run_only() {
    let server = Server::start();
    pushed(
        &server,
        &Job {
            run: r#"epoch="$(dirname "$REGMETA_KEYS")/epoch"
if [ "$REGMETA_NEW_EPOCH" = 1 ]; then echo new > "$epoch"; else echo same > "$epoch"; fi
sleep 1; cp fixture/*.parquet "$REGMETA_OUTPUT"/"#,
            ..Job::default()
        },
    );
    assert!(new_epoch(&server).status.success());
    let first = server.submit("p", "main").1["id"].as_u64().unwrap();
    let refused = new_epoch(&server);
    assert_eq!(
        refused.status.code(),
        Some(1),
        "armed while a run was in flight"
    );
    assert_eq!(server.settle(first).last().unwrap(), "awaiting_review");
    let second = server.submit("p", "main").1["id"].as_u64().unwrap();
    assert_eq!(server.settle(second).last().unwrap(), "awaiting_review");
    assert_eq!(server.record(first)["key_epoch"], "new");
    assert_eq!(server.record(second)["key_epoch"], "same");
}
