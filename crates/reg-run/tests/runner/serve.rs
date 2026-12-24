//! `reg-run serve` on the human socket: a synthetic project pushed over git, runs
//! submitted, and the statuses the runner records (DESIGN.md, "A run, start to
//! end"). Each test has its own runner and state folder.

use std::fmt::Write as _;
use std::fs;
use std::time::{Duration, Instant};

use crate::harness::{ReleaseOnDrop, Server, pushed, refused_policy};
use crate::support::{Job, gate, git, project, scratch};

/// Fails if sealing keeps other bytes than the gate wrote, or files the receipt
/// does not list, or the status sequence of a passing run changes.
#[test]
fn pass_is_sealed_as_the_gate_wrote_it() {
    let server = Server::start();
    pushed(&server, &Job::default());
    let (code, body) = server.submit("p", "main");
    assert_eq!(code, 200, "{body}");
    let id = body["id"].as_u64().unwrap();
    assert_eq!(server.settle(id), ["queued", "running", "awaiting_review"]);
    // The oracle is the gate's own export and receipt for the run.
    let export = server.run_dir(id).join("gate-1/export");
    let receipt = fs::read(export.join("receipt.json")).unwrap();
    let listed: serde_json::Value = serde_json::from_slice(&receipt).unwrap();
    let mut want: Vec<String> = listed["files"]
        .as_array()
        .unwrap()
        .iter()
        .map(|f| f["name"].as_str().unwrap().to_owned())
        .collect();
    want.push("receipt.json".into());
    want.sort();
    let sealed = server.run_dir(id).join("sealed");
    let mut got: Vec<String> = fs::read_dir(&sealed)
        .unwrap()
        .map(|e| e.unwrap().file_name().into_string().unwrap())
        .collect();
    got.sort();
    assert_eq!(got, want);
    for name in &want {
        assert_eq!(
            fs::read(sealed.join(name)).unwrap(),
            fs::read(export.join(name)).unwrap()
        );
    }
    assert_eq!(
        server.record(id)["sealed"]["receipt_sha256"],
        reg_core::sha256_hex(&receipt)
    );
}

/// Fails if a restart marks a running run `interrupted` instead of watching its
/// supervisor, which outlives the runner.
#[test]
fn restart_resumes_a_running_job() {
    let mut server = Server::start();
    pushed(
        &server,
        &Job {
            run: r#"sleep 2; cp fixture/*.parquet "$REG_EXPORT"/"#,
            ..Job::default()
        },
    );
    let id = server.submit("p", "main").1["id"].as_u64().unwrap();
    let deadline = Instant::now() + Duration::from_secs(10);
    while server.status(id) != "running" {
        assert!(Instant::now() < deadline);
        std::thread::sleep(Duration::from_millis(20));
    }
    server.kill();
    server.run();
    assert_eq!(server.settle(id), ["queued", "running", "awaiting_review"]);
}

/// Fails if two real runs of one project overlap (they share the cell-key store):
/// the second job finds the first's marker and exits 7, `code_error`. The first
/// run's record cannot be written when its `validate` ends, and the runner
/// restarts meanwhile: fails too if the run list takes what the record does not
/// hold (the project then looks free), or the retried step trips on what the
/// first try left.
#[test]
fn runs_of_one_project_never_overlap() {
    let mut server = Server::start();
    let go = server.root.join("go");
    pushed(
        &server,
        &Job {
            validate: &format!("until [ -e {} ]; do sleep 0.05; done", go.display()),
            run: r#"busy="$REG_KEYS.busy"; test ! -e "$busy" || exit 7
touch "$busy"; sleep 1; rm "$busy"; cp fixture/*.parquet "$REG_EXPORT"/"#,
            ..Job::default()
        },
    );
    let first = server.submit("p", "main").1["id"].as_u64().unwrap();
    let second = server.submit("p", "main").1["id"].as_u64().unwrap();
    let deadline = Instant::now() + Duration::from_secs(10);
    while server.status(first) != "running" {
        assert!(Instant::now() < deadline, "the first run did not start");
        std::thread::sleep(Duration::from_millis(20));
    }
    // A folder in the record's place, which not even root can write over.
    let (record, aside) = (
        server.run_dir(first).join("run.json"),
        server.root.join("aside"),
    );
    fs::rename(&record, &aside).unwrap();
    fs::create_dir(&record).unwrap();
    fs::write(&go, "").unwrap();
    while !server.run_dir(first).join("job").exists() {
        assert!(Instant::now() < deadline, "validate did not end");
        std::thread::sleep(Duration::from_millis(20));
    }
    std::thread::sleep(Duration::from_millis(500));
    assert_eq!(server.status(first), "running");
    assert_eq!(server.status(second), "queued");
    server.kill();
    fs::remove_dir(&record).unwrap();
    fs::rename(&aside, &record).unwrap();
    server.run();
    assert_eq!(server.settle(first).last().unwrap(), "awaiting_review");
    assert_eq!(server.settle(second).last().unwrap(), "awaiting_review");
}

/// The job `build`, appended to `dir`'s `runner.toml` and committed: `run`, with
/// `export = false`, in a project whose `runner.toml` sets `output` to `output`.
fn add_build_job(dir: &std::path::Path, run: &str, output: bool) {
    let mut toml = format!(
        "output = {output}\n{}",
        fs::read_to_string(dir.join("runner.toml")).unwrap()
    );
    writeln!(
        toml,
        "\n[jobs.build]\nrun = '{run}'\nexport = false\ncpus = 1\nmemory = \"1G\"\ntimeout = \"1m\"\n"
    )
    .unwrap();
    fs::write(dir.join("runner.toml"), toml).unwrap();
    git(dir, &["commit", "-q", "-am", "build job"]);
}

fn submit_build(server: &Server, project: &str) -> u64 {
    let body = serde_json::json!({ "project": project, "ref": "main", "job": "build" });
    server.api("POST", "/runs", &body.to_string()).1["id"]
        .as_u64()
        .unwrap()
}

/// A job with `export = false` gets neither `$REG_EXPORT` nor `$REG_KEYS`, no gate
/// runs, and exit 0 ends `finished`, which the agent's `/release` refuses. Project
/// `r` has an output folder (and a policy the gate would refuse) but its
/// `runner.toml` does not set `output = true`, so the job gets no `$REG_OUTPUT`.
/// Fails if such a run goes to the gate (`gate_refused`), gets a staging folder,
/// the keys or the output folder (the job exits 7, `code_error`), or a `finished`
/// run is released.
#[test]
fn a_job_that_exports_nothing_ends_finished() {
    let output = scratch().join("output");
    let server = Server::start_full(30, &format!("output = \"{}\"", output.display()), false);
    let dir = server.root.join("project");
    project(&dir, &Job::default());
    add_build_job(
        &dir,
        r#"test -z "${REG_EXPORT+x}${REG_KEYS+x}${REG_OUTPUT+x}" || exit 7"#,
        false,
    );
    server.push_to(&dir, "r", "main");
    let id = submit_build(&server, "r");
    assert_eq!(server.settle(id), ["queued", "running", "finished"]);
    let (code, body) = server.agent_request("GET", &format!("/runs/{id}/release"), &[], "");
    assert_eq!((code, body.as_str()), (409, r#"{"error":"not_approved"}"#));
}

/// A consumer reads a producer's output through a link in its data folder, relative
/// and made before the producer's first build, so the runner never runs the two at
/// once: project `w` builds `current/done` into its output folder after a pause, and
/// `p`'s job, submitted while `w`'s runs, needs it. Fails if the link's target is not
/// resolved when the runner works out which runs share a folder (it does not exist
/// yet), or a queued run starts beside a running one it shares with: the consumer
/// starts early and exits 7, `code_error`.
#[test]
fn a_consumer_waits_for_the_producer_it_reads() {
    let server = Server::start();
    let files = server.root.join("files");
    let output = server.root.join("output");
    fs::create_dir_all(&output).unwrap();
    fs::create_dir_all(files.join("w-data")).unwrap();
    // Relative, to the `current` the producer has not made yet: the hardest form.
    std::os::unix::fs::symlink("../../output/current", files.join("data/upstream")).unwrap();
    let mut config = fs::read_to_string(&server.config).unwrap();
    writeln!(
        config,
        "\n[projects.w]\ndata = \"{}\"\noutput = \"{}\"\nreviewers = []\nstart_approval = false\n",
        files.join("w-data").display(),
        output.display()
    )
    .unwrap();
    fs::write(&server.config, config).unwrap();
    server.reload();
    let deadline = Instant::now() + Duration::from_secs(10);
    while server.api("GET", "/projects/w/releases", "").0 != 200 {
        assert!(Instant::now() < deadline, "the reload did not take w");
        std::thread::sleep(Duration::from_millis(50));
    }
    let dir = server.root.join("project");
    project(
        &dir,
        &Job {
            run: r#"test -e "$REG_DATA/upstream/done" || exit 7
cp fixture/*.parquet "$REG_EXPORT"/"#,
            ..Job::default()
        },
    );
    add_build_job(
        &dir,
        r#"sleep 2; mkdir -p "$REG_OUTPUT/current"; touch "$REG_OUTPUT/current/done""#,
        true,
    );
    server.push(&dir, "main");
    server.push_to(&dir, "w", "main");
    let producer = submit_build(&server, "w");
    while server.status(producer) != "running" {
        assert!(Instant::now() < deadline, "the producer did not start");
        std::thread::sleep(Duration::from_millis(20));
    }
    let consumer = server.submit("p", "main").1["id"].as_u64().unwrap();
    assert_eq!(
        server.settle(consumer),
        ["queued", "running", "awaiting_review"]
    );
    assert_eq!(server.settle(producer), ["queued", "running", "finished"]);
}

/// A check job naming the pipeline's cache and declaring no `validate`: it finds
/// the file the pipeline left in the cache and goes straight to its job. Fails if
/// the cache is keyed by job rather than cache name (the check exits 7,
/// `code_error`), or if `validate` is required again (`job_not_found`).
#[test]
fn a_check_job_shares_the_pipelines_cache_without_validate() {
    let server = Server::start();
    let dir = server.root.join("project");
    crate::support::project(
        &dir,
        &Job {
            run: r#"touch "$REG_CACHE/built"; cp fixture/*.parquet "$REG_EXPORT"/"#,
            ..Job::default()
        },
    );
    let mut toml = fs::read_to_string(dir.join("runner.toml")).unwrap();
    toml.push_str(
        r#"
[jobs.check]
run = 'test -e "$REG_CACHE/built" || exit 7; cp fixture/*.parquet "$REG_EXPORT"/'
cache = "main"
cpus = 1
memory = "1G"
timeout = "1m"
"#,
    );
    fs::write(dir.join("runner.toml"), toml).unwrap();
    git(&dir, &["commit", "-q", "-am", "check job"]);
    server.push(&dir, "main");
    let main = server.submit("p", "main").1["id"].as_u64().unwrap();
    assert_eq!(server.settle(main).last().unwrap(), "awaiting_review");
    let body = serde_json::json!({ "project": "p", "ref": "main", "job": "check" });
    let check = server.api("POST", "/runs", &body.to_string()).1["id"]
        .as_u64()
        .unwrap();
    assert_eq!(
        server.settle(check),
        ["queued", "running", "awaiting_review"]
    );
}

/// Fails if cancelling a running run leaves a process of its job running, one that
/// left the job's process group included (as `targets`' `callr` child does), or calls
/// the run cancelled while that one runs.
#[cfg(target_os = "linux")]
#[test]
fn cancel_stops_a_running_job() {
    let server = Server::start();
    pushed(
        &server,
        &Job {
            run: "setsid sh -c 'echo $$; exec sleep 60' & wait",
            ..Job::default()
        },
    );
    let id = server.submit("p", "main").1["id"].as_u64().unwrap();
    let log = server.run_dir(id).join("job/log");
    let deadline = Instant::now() + Duration::from_secs(10);
    // The pid of the `sleep`, which says it once it has left the job's group.
    let left: u32 = loop {
        let said = fs::read_to_string(&log).unwrap_or_default();
        if let Some(pid) = said.strip_suffix('\n') {
            break pid.parse().unwrap();
        }
        assert!(Instant::now() < deadline);
        std::thread::sleep(Duration::from_millis(20));
    };
    assert_eq!(server.api("POST", &format!("/runs/{id}/cancel"), "").0, 204);
    assert_eq!(server.settle(id).last().unwrap(), "cancelled");
    // Gone, or a zombie its new parent has not reaped yet.
    let stat = fs::read_to_string(format!("/proc/{left}/stat")).unwrap_or_default();
    assert!(stat.is_empty() || stat.contains(") Z "), "{stat}");
}

/// Waits until the job in `job` has said `ready` and the runner and its supervisor
/// have recorded it: the job can speak before they have.
fn wait_until_ready(job: &std::path::Path) {
    let deadline = Instant::now() + Duration::from_secs(10);
    while !job.join("supervisor.json").exists()
        || !job.join("job.json").exists()
        || fs::read_to_string(job.join("log")).map_or(true, |log| log != "ready\n")
    {
        assert!(Instant::now() < deadline);
        std::thread::sleep(Duration::from_millis(20));
    }
}

/// Fails if the `tmp` of a job that died while the runner was down outlives the
/// runner's next start, or if removing it follows a link out of it.
#[test]
fn a_lost_jobs_tmp_is_removed_at_start() {
    let mut server = Server::start();
    pushed(
        &server,
        &Job {
            run: r#"echo row > "$TMPDIR/part"; echo row > "$REG_CACHE/kept"
                ln -s "$REG_CACHE" "$TMPDIR/out"; echo ready; sleep 60"#,
            ..Job::default()
        },
    );
    let id = server.submit("p", "main").1["id"].as_u64().unwrap();
    let job = server.run_dir(id).join("job");
    wait_until_ready(&job);
    let tmp = server.run_dir(id).join("tmp");
    let cache = fs::read_link(tmp.join("out")).unwrap();
    server.kill();
    // The supervisor first, so it records no end; then the job's process group.
    let pid = |file: &str| {
        let proc: serde_json::Value =
            serde_json::from_slice(&fs::read(job.join(file)).unwrap()).unwrap();
        proc["pid"].as_u64().unwrap()
    };
    for target in [
        pid("supervisor.json").to_string(),
        format!("-{}", pid("job.json")),
    ] {
        let kill = std::process::Command::new("kill")
            .args(["-KILL", "--", &target])
            .status();
        assert!(kill.unwrap().success());
    }
    assert!(tmp.join("part").exists());
    server.run();
    assert_eq!(server.settle(id).last().unwrap(), "interrupted");
    assert_eq!(agent_status(&server, id)["job_started"], true);
    assert!(!tmp.exists());
    assert!(job.join("log").exists());
    assert!(cache.join("kept").exists());
}

/// Submission's refusals and its statuses before any code runs: an unknown
/// project or a job over the whole budget is an HTTP refusal and no run; an
/// unknown branch is `ref_not_found` with no commit; a server schema that is
/// not the pinned one is `gate_config_mismatch`, and so is a pinned policy the
/// gate refuses, at submission, never queued. The agent's status names the
/// mismatched file and both SHA-256s, and the gate's refusal, whose pins match,
/// names none. Fails if any is recorded differently (the gate's config check
/// skipped at submission, say), if the mismatch stops reaching the agent or is
/// given beside matching pins, or if a refused submission leaves a run.
#[test]
fn submission_checks() {
    let server = Server::start();
    let dir = pushed(&server, &Job::default());
    let header = server.git_header();
    git(
        &dir,
        &[
            "-c",
            &header,
            "push",
            "-q",
            &format!("{}/git/q.git", server.git_url),
            "main",
        ],
    );
    let (code, body) = server.submit("nope", "main");
    assert_eq!(
        (code, body["error"].as_str()),
        (404, Some("unknown_project"))
    );
    let (code, body) = server.submit("p", "missing");
    assert_eq!((code, body["commit"].is_null()), (200, true));
    let id = body["id"].as_u64().unwrap();
    assert_eq!(server.settle(id), ["ref_not_found"]);
    let (_, body) = server.submit("q", "main");
    let id = body["id"].as_u64().unwrap();
    assert_eq!(server.settle(id), ["gate_config_mismatch"]);
    // Project q's server schema is the pinned one plus a newline (the harness).
    let mut other = gate().schema.bytes.clone();
    other.push(b'\n');
    assert_eq!(
        agent_status(&server, id),
        serde_json::json!({
            "status_version": 7,
            "status": "gate_config_mismatch",
            "mismatch": {
                "file": "schema",
                "source": "path",
                "reason": "sha256",
                "sha256": reg_core::sha256_hex(&other),
                "pinned_sha256": reg_core::sha256_hex(&gate().schema.bytes),
            },
        })
    );
    // Pins that match the server's files, which the gate refuses: never queued.
    let toml = fs::read_to_string(dir.join("runner.toml")).unwrap();
    let pinned = reg_core::sha256_hex(&gate().policy.bytes);
    let refused = reg_core::sha256_hex(refused_policy());
    fs::write(dir.join("runner.toml"), toml.replace(&pinned, &refused)).unwrap();
    git(&dir, &["commit", "-q", "-am", "refused policy"]);
    git(
        &dir,
        &[
            "-c",
            &header,
            "push",
            "-q",
            &format!("{}/git/r.git", server.git_url),
            "HEAD:refs/heads/main",
        ],
    );
    let (_, body) = server.submit("r", "main");
    let id = body["id"].as_u64().unwrap();
    assert_eq!(server.settle(id), ["gate_config_mismatch"]);
    assert_eq!(
        agent_status(&server, id),
        serde_json::json!({ "status_version": 7, "status": "gate_config_mismatch" })
    );
    git(&dir, &["reset", "-q", "--hard", "HEAD~1"]);
    // A job over the budget's 4 cpus, on a branch of its own.
    let toml = fs::read_to_string(dir.join("runner.toml")).unwrap();
    fs::write(
        dir.join("runner.toml"),
        toml.replace("cpus = 1", "cpus = 5"),
    )
    .unwrap();
    git(&dir, &["commit", "-q", "-am", "big"]);
    server.push(&dir, "HEAD:refs/heads/big");
    let (code, body) = server.submit("p", "big");
    assert_eq!((code, body["error"].as_str()), (422, Some("over_budget")));
    assert!(
        !server.run_dir(id + 1).exists(),
        "a refused submission left a run"
    );
}

/// The agent socket's status answer for run `id`.
pub fn agent_status(server: &Server, id: u64) -> serde_json::Value {
    let (code, answer) = server.agent_request("GET", &format!("/runs/{id}"), &[], "");
    assert_eq!(code, 200);
    serde_json::from_str(&answer).unwrap()
}

/// Project p takes the stock policy its gate ships; a project pinned to the
/// version before it is `project_behind` at submission, and the agent's status
/// carries the source and both versions. Fails if the reason, the source or a
/// version stops reaching the agent (expected from the fixture, not the runner).
#[test]
fn a_project_behind_the_stock_policy_learns_both_versions() {
    let server = Server::start();
    let dir = pushed(&server, &Job::default());
    let policy = &gate().policy;
    let mut runner: toml::Table =
        toml::from_str(&fs::read_to_string(dir.join("runner.toml")).unwrap()).unwrap();
    let mut old = runner["gate"]["policy"].as_table().unwrap().clone();
    old.insert(
        "version".into(),
        i64::try_from(policy.version - 1).unwrap().into(),
    );
    old.insert("sha256".into(), "0".repeat(64).into());
    runner["gate"]
        .as_table_mut()
        .unwrap()
        .insert("policy".into(), old.into());
    fs::write(dir.join("runner.toml"), toml::to_string(&runner).unwrap()).unwrap();
    git(&dir, &["commit", "-q", "-am", "older policy"]);
    server.push(&dir, "HEAD:refs/heads/older");
    let (_, body) = server.submit("p", "older");
    let id = body["id"].as_u64().unwrap();
    assert_eq!(server.settle(id), ["gate_config_mismatch"]);
    assert_eq!(
        agent_status(&server, id),
        serde_json::json!({
            "status_version": 7,
            "status": "gate_config_mismatch",
            "mismatch": {
                "file": "policy",
                "source": "stock",
                "reason": "project_behind",
                "sha256": reg_core::sha256_hex(&policy.bytes),
                "pinned_sha256": "0".repeat(64),
                "name": policy.name,
                "version": policy.version,
                "pinned_name": policy.name,
                "pinned_version": policy.version - 1,
            },
        })
    );
}

/// `reg-run gate pin` refuses a gate that does not ship a stock file the config
/// names, with its exit status and the located refusal, and writes nothing, not
/// even the state folder. Fails if the check is dropped or moves after the state
/// is opened, which would let `update` pin a gate whose reload the runner then
/// refuses, leaving the server on its old pin unseen.
#[test]
fn gate_pin_refuses_an_unshipped_stock_name() {
    let root = scratch();
    let config = root.join("server.toml");
    fs::write(
        &config,
        format!(
            r#"state = "{state}"
path = "/usr/bin"
retention_days = 30

[budget]
cpus = 1
memory = "1G"

[projects.p]
schema = "{schema}"
policy = "aggregates-min5"
data = "{data}"
reviewers = []
"#,
            state = root.join("state").display(),
            schema = gate().schema.name,
            data = root.display(),
        ),
    )
    .unwrap();
    let out = std::process::Command::new(env!("CARGO_BIN_EXE_reg-run"))
        .args(["gate", "--config"])
        .arg(&config)
        .arg("pin")
        .arg(&gate().bin)
        .output()
        .unwrap();
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert_eq!(
        (out.status.code(), stderr.trim()),
        (
            Some(1),
            format!(
                "reg-run: projects.p.policy names stock aggregates-min5, which gate {} does not ship",
                gate().version
            )
            .as_str()
        ),
    );
    assert!(!root.join("state").exists(), "the state folder was made");
}

/// Polls `GET /runs/{id}` (unheld) until the scheduler pass records a `wait_reason`.
fn wait_for_reason(server: &Server, id: u64) -> serde_json::Value {
    let deadline = Instant::now() + Duration::from_secs(5);
    loop {
        let parsed = agent_status(server, id);
        if parsed.get("wait_reason").is_some() {
            return parsed;
        }
        assert!(
            Instant::now() < deadline,
            "run {id} never reported wait_reason: {parsed}"
        );
        std::thread::sleep(Duration::from_millis(20));
    }
}

/// Queued runs expose why the scheduler has not started them across every surface
/// (agent API `GET /runs/<id>`, run page `/runs/<id>`, and `reg-run wait` stderr):
/// folder overlap (run id, project, configured output folder), same-project
/// serialization (shared cache), CPU budget (with exact numbers), and a package
/// install hold. Fails if any of these reasons stops reaching the agent API, the
/// run page, or `reg-run wait`, or if a finished run still carries one.
#[test]
fn queued_runs_report_why_they_wait() {
    use std::io::BufRead as _;
    let server = Server::start();
    let files = server.root.join("files");
    let output = server.root.join("output");
    let data_w = files.join("w-data");
    let data_big = files.join("big-data");
    let producer_release = scratch().join("producer.release");
    let producer_guard = ReleaseOnDrop(producer_release.clone());
    fs::create_dir_all(&output).unwrap();
    fs::create_dir_all(&data_w).unwrap();
    fs::create_dir_all(&data_big).unwrap();
    std::os::unix::fs::symlink("../../output/current", files.join("data/upstream")).unwrap();
    let mut config = fs::read_to_string(&server.config).unwrap();
    writeln!(
        config,
        "\n[projects.w]\ndata = \"{}\"\noutput = \"{}\"\nreviewers = []\nstart_approval = false\n\n\
         [projects.big]\ndata = \"{}\"\nreviewers = []\nstart_approval = false\n",
        data_w.display(),
        output.display(),
        data_big.display(),
    )
    .unwrap();
    fs::write(&server.config, config).unwrap();
    server.reload();
    let deadline = Instant::now() + Duration::from_secs(10);
    while server.api("GET", "/projects/big/releases", "").0 != 200 {
        assert!(Instant::now() < deadline, "the reload did not take w/big");
        std::thread::sleep(Duration::from_millis(50));
    }
    let dir = server.root.join("project");
    project(
        &dir,
        &Job {
            run: r#"cp fixture/*.parquet "$REG_EXPORT"/"#,
            ..Job::default()
        },
    );
    // Producer w takes 3 of the server's 4 CPUs and stays alive until released.
    let mut toml = format!(
        "output = true\n{}",
        fs::read_to_string(dir.join("runner.toml")).unwrap()
    );
    writeln!(
        toml,
        "\n[jobs.build]\nrun = 'i=0; while [ ! -f \"{}\" ] && [ \"$i\" -lt 400 ]; do sleep 0.05; i=$((i+1)); done'\nexport = false\ncpus = 3\nmemory = \"1G\"\ntimeout = \"1m\"\n\
         \n[jobs.heavy]\nrun = 'true'\nexport = false\ncpus = 2\nmemory = \"1G\"\ntimeout = \"1m\"\n",
        producer_release.display(),
    )
    .unwrap();
    fs::write(dir.join("runner.toml"), toml).unwrap();
    git(&dir, &["commit", "-q", "-am", "jobs"]);
    server.push(&dir, "main");
    server.push_to(&dir, "w", "main");
    server.push_to(&dir, "big", "main");

    // 1. Producer w starts (3 of 4 CPUs in use, writes `output`).
    let producer = submit_build(&server, "w");
    while server.status(producer) != "running" {
        assert!(Instant::now() < deadline, "producer did not start");
        std::thread::sleep(Duration::from_millis(20));
    }

    // 2. Folder overlap: p reads `output` through its data/upstream symlink.
    let consumer = server.submit("p", "main").1["id"].as_u64().unwrap();
    let status = wait_for_reason(&server, consumer);
    let output_str = output.display().to_string();
    assert_eq!(
        status,
        serde_json::json!({
            "status_version": 7,
            "status": "queued",
            "wait_reason": {
                "kind": "folder_overlap",
                "run": producer,
                "project": "w",
                "run_status": "running",
                "detail": "output_linked_from_data",
                "folder": output_str,
            },
        })
    );
    // Run page names the blocking run, project and configured folder.
    let auth = format!("Authorization: Bearer {}", server.token);
    let (code, page) = server.request(
        "GET",
        &format!("/runs/{consumer}"),
        &[&auth, "Accept: text/html"],
        "",
    );
    assert_eq!(code, 200);
    assert!(page.contains(&format!("run {producer}")), "{page}");
    assert!(page.contains("(w)"), "{page}");
    assert!(page.contains(&output_str), "{page}");
    // `reg-run wait` prints the blocking run, project and configured folder on stderr.
    let mut wait = std::process::Command::new(env!("CARGO_BIN_EXE_reg-run"))
        .args(["wait", &consumer.to_string()])
        .current_dir(&dir)
        .env("REG_RUN_URL", &server.agent_url)
        .env_remove("REG_RUN_TOKEN_FILE")
        .stdout(std::process::Stdio::piped())
        .stderr(std::process::Stdio::piped())
        .spawn()
        .unwrap();
    let mut line = String::new();
    // Held open: `wait` goes on writing its progress there.
    let mut progress = std::io::BufReader::new(wait.stderr.take().unwrap());
    progress.read_line(&mut line).unwrap();
    assert!(line.contains(&format!("run {producer}")), "{line:?}");
    assert!(line.contains("(w)"), "{line:?}");
    assert!(line.contains(&output_str), "{line:?}");

    // 3. Same project: a second run of w shares its cache.
    let same_w = submit_build(&server, "w");
    let status = wait_for_reason(&server, same_w);
    assert_eq!(
        status["wait_reason"],
        serde_json::json!({
            "kind": "same_project",
            "run": producer,
            "project": "w",
            "run_status": "running",
            "detail": "cache",
        })
    );

    // 4. CPU budget: big needs 2 CPUs while 3 of 4 are in use.
    let budget_run = server
        .api(
            "POST",
            "/runs",
            &serde_json::json!({ "project": "big", "ref": "main", "job": "heavy" }).to_string(),
        )
        .1["id"]
        .as_u64()
        .unwrap();
    let status = wait_for_reason(&server, budget_run);
    assert_eq!(
        status["wait_reason"],
        serde_json::json!({
            "kind": "budget",
            "cpus_needed": 2,
            "cpus_in_use": 3,
            "cpus_total": 4,
        })
    );

    // Cancel the extra runs, release the producer, and verify wait settles.
    let _ = server.api("POST", &format!("/runs/{same_w}/cancel"), "");
    let _ = server.api("POST", &format!("/runs/{budget_run}/cancel"), "");
    drop(producer_guard);
    let out = wait.wait_with_output().unwrap();
    assert_eq!(out.status.code(), Some(11), "{out:?}");
    assert_eq!(server.settle(producer).last().unwrap(), "finished");
    // A non-queued run carries no `wait_reason`.
    assert!(agent_status(&server, consumer).get("wait_reason").is_none());

    // 5. Package hold: taking a wait-mode hold blocks a queued run with `package_hold`.
    let (_, held) = server.api("POST", "/hold", "");
    let hold_id = held["hold"].as_u64().unwrap();
    let held_run = server.submit("p", "main").1["id"].as_u64().unwrap();
    assert_eq!(
        wait_for_reason(&server, held_run),
        serde_json::json!({
            "status_version": 7,
            "status": "queued",
            "wait_reason": { "kind": "package_hold" },
        })
    );
    assert_eq!(server.api("DELETE", &format!("/hold/{hold_id}"), "").0, 204);
    assert_eq!(server.settle(held_run).last().unwrap(), "awaiting_review");
}

/// Fails if a cancel the runner recorded but did not write to the step (it died
/// first, or the write failed) is never written again: the job runs on.
#[test]
fn a_recorded_cancel_stops_the_step_after_a_restart() {
    let mut server = Server::start();
    pushed(
        &server,
        &Job {
            run: "echo ready; sleep 60",
            ..Job::default()
        },
    );
    let id = server.submit("p", "main").1["id"].as_u64().unwrap();
    let job = server.run_dir(id).join("job");
    wait_until_ready(&job);
    // A link to itself, which not even root can write through: the cancel is
    // recorded, never written.
    std::os::unix::fs::symlink("cancel", job.join("cancel")).unwrap();
    let (code, body) = server.api("POST", &format!("/runs/{id}/cancel"), "");
    assert_eq!(body["error"], "runner_error", "{code} {body}");
    server.kill();
    fs::remove_file(job.join("cancel")).unwrap();
    server.run();
    assert_eq!(server.settle(id).last().unwrap(), "cancelled");
}
