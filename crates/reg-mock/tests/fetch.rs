//! `reg-mock fetch` against a stub catalog on a local port (the network is the process
//! boundary). It must wait out the rate limit's 429, follow `next_cursor` to the last
//! page, and replace the answers saved before with exactly the layout `compile` reads
//! (DESIGN.md, "Compile"), with the classification codes under a filter prefix, then not ask again for a value set it holds from the same
//! catalog. A regression that gives up on a 429, saves only a first page, names pages
//! otherwise, leaves a stale page behind, asks for held values again, or keeps a held page
//! of another generation or one that is not its set's whole answer fails here.

use std::collections::BTreeMap;
use std::io::{BufRead, BufReader, Read, Write};
use std::net::TcpListener;
use std::path::Path;
use std::process::Command;

use serde_json::{Value, json};

/// Each call the stub answers: (tool, arguments) → the document, as
/// `tests/fixtures/fetch_catalog.json` states them.
fn serve(answers: Vec<(Value, Value)>) -> String {
    let listener = TcpListener::bind("127.0.0.1:0").expect("a local port");
    let url = format!("http://{}/mcp", listener.local_addr().expect("bound"));
    std::thread::spawn(move || {
        let mut limited = false;
        for stream in listener.incoming() {
            let mut stream = stream.expect("a connection");
            let mut reader = BufReader::new(stream.try_clone().expect("a stream"));
            let mut length = 0;
            loop {
                let mut line = String::new();
                reader.read_line(&mut line).expect("a header");
                if line == "\r\n" {
                    break;
                }
                if let Some((name, value)) = line.split_once(':')
                    && name.eq_ignore_ascii_case("content-length")
                {
                    length = value.trim().parse().expect("a length");
                }
            }
            let mut body = vec![0; length];
            reader.read_exact(&mut body).expect("the body");
            let request: Value = serde_json::from_slice(&body).expect("JSON-RPC");
            let called = json!([request["params"]["name"], request["params"]["arguments"]]);
            let (status, reply) = if limited {
                let document = answers
                    .iter()
                    .find(|(call, _)| *call == called)
                    .map_or_else(
                        || panic!("unexpected call {called}"),
                        |(_, document)| document.clone(),
                    );
                let result = json!({"isError": false, "structuredContent": document});
                (
                    "200 OK",
                    json!({"jsonrpc": "2.0", "id": 1, "result": result}).to_string(),
                )
            } else {
                limited = true;
                ("429 Too Many Requests\r\nretry-after: 0", String::new())
            };
            write!(
                stream,
                "HTTP/1.1 {status}\r\ncontent-type: application/json\r\n\
                 content-length: {}\r\nconnection: close\r\n\r\n{reply}",
                reply.len()
            )
            .expect("a reply");
        }
    });
    url
}

#[test]
fn fetch_saves_every_page_after_a_rate_limit() {
    let fixture = Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/fetch_catalog.json");
    let fixture: Value =
        serde_json::from_slice(&std::fs::read(fixture).expect("fixture")).expect("JSON");
    let mut expected = BTreeMap::new();
    let mut answers = Vec::new();
    for call in fixture["calls"].as_array().expect("calls") {
        let saved_as = call["saved_as"].as_str().expect("a file name");
        expected.insert(saved_as.to_owned(), call["document"].clone());
        answers.push((
            json!([call["tool"], call["arguments"]]),
            call["document"].clone(),
        ));
    }
    expected.insert(
        "fetched_project.json".to_owned(),
        fixture["project"].clone(),
    );

    let out = Path::new(env!("CARGO_TARGET_TMPDIR")).join("reg-mock-fetch");
    let _ = std::fs::remove_dir_all(&out);
    std::fs::create_dir_all(out.join("values")).expect("a directory");
    std::fs::write(out.join("values/stale-0001.json"), "{}").expect("a stale page");
    std::fs::write(out.join("manifest.json"), "{}").expect("a stale order answer");
    let project = out.with_extension("project.json");
    std::fs::write(&project, fixture["project"].to_string()).expect("the project");

    let fetch = |answers: Vec<(Value, Value)>| {
        let url = serve(answers);
        let run = Command::new(env!("CARGO_BIN_EXE_reg-mock"))
            .env("HOME", &out)
            .env_remove("XDG_CONFIG_HOME")
            .args(["fetch", "--catalog", &url, "--mode", "order", "--project"])
            .arg(&project)
            .arg("--out")
            .arg(&out)
            .output()
            .expect("runs");
        assert!(
            run.status.success(),
            "{}",
            String::from_utf8_lossy(&run.stderr)
        );
        let mut saved = BTreeMap::new();
        for sub in ["", "segments", "values", "prefixes"] {
            let dir = out.join(sub);
            for entry in std::fs::read_dir(&dir).expect("written") {
                let path = entry.expect("an entry").path();
                if path.is_file() {
                    let name = path.strip_prefix(&out).expect("inside").to_string_lossy();
                    let document: Value =
                        serde_json::from_slice(&std::fs::read(&path).expect("readable"))
                            .expect("JSON");
                    saved.insert(name.replace('\\', "/"), document);
                }
            }
        }
        saved
    };

    assert_eq!(fetch(answers.clone()), expected);
    // The value pages are held: a catalog that would not answer for them is not asked.
    // A prefix search is asked again.
    let without_values = answers
        .iter()
        .filter(|(call, _)| call[1].get("value_set").is_none())
        .cloned()
        .collect();
    assert_eq!(fetch(without_values), expected);
    // A held page of another generation, or of another set, is asked for again.
    let held = out.join("values/v1-0002.json");
    for (from, to) in [("\"g1\"", "\"g0\""), ("\"v1\"", "\"v2\"")] {
        let text = std::fs::read_to_string(&held).expect("a page");
        assert!(text.contains(from), "{from}");
        std::fs::write(&held, text.replace(from, to)).expect("a page changed");
        assert_eq!(fetch(answers.clone()), expected, "{from}");
    }
}

/// Answers `calls` calls: the login redirect, or an echo of the credential headers for a
/// credentialed call. Returns the request headers seen, lowercased.
fn access_stub(listener: TcpListener, calls: usize) -> std::thread::JoinHandle<Vec<String>> {
    std::thread::spawn(move || {
        let mut seen = Vec::new();
        for _ in 0..calls {
            // A deadline, so a client that never connects fails the test instead of hanging it.
            let deadline = std::time::Instant::now() + std::time::Duration::from_secs(20);
            let mut stream = loop {
                match listener.accept() {
                    Ok((stream, _)) => break stream,
                    Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => {
                        assert!(std::time::Instant::now() < deadline, "no connection");
                        std::thread::sleep(std::time::Duration::from_millis(20));
                    }
                    Err(e) => panic!("accept: {e}"),
                }
            };
            stream.set_nonblocking(false).expect("blocking");
            stream
                .set_read_timeout(Some(std::time::Duration::from_secs(20)))
                .expect("a read timeout");
            let mut reader = BufReader::new(stream.try_clone().expect("a stream"));
            let mut headers = String::new();
            loop {
                let mut line = String::new();
                let read = reader.read_line(&mut line).expect("a header");
                if read == 0 || line == "\r\n" {
                    break;
                }
                headers.push_str(&line);
            }
            // A credentialed call gets a reply that echoes the credentials back, as a
            // misbehaving endpoint might; any other call meets the login redirect.
            let echo: String = headers
                .lines()
                .filter(|l| {
                    let l = l.to_ascii_lowercase();
                    l.starts_with("cf-access-") || l.starts_with("authorization:")
                })
                .collect::<Vec<_>>()
                .join("\n");
            if echo.is_empty() {
                write!(
                    stream,
                    "HTTP/1.1 302 Found\r\nlocation: https://team.cloudflareaccess.com/login\r\n\
                     content-length: 0\r\nconnection: close\r\n\r\n"
                )
            } else {
                write!(
                    stream,
                    "HTTP/1.1 200 OK\r\ncontent-type: text/plain\r\n\
                     content-length: {}\r\nconnection: close\r\n\r\n{echo}",
                    echo.len()
                )
            }
            .expect("a reply");
            seen.push(headers.to_ascii_lowercase());
        }
        seen
    })
}

/// A steward behind a sign-in: the call carries both Access headers, or the password as
/// `Authorization: Bearer`, only to the host `STEWARD_HOST` names; a call that meets the
/// login redirect is refused as `access_required`, and a reply that echoes the credential
/// back is printed with it redacted. A token for plain http to a remote host (even one
/// hidden behind a loopback prefix in the user-info) is refused before any request. A
/// regression that sends a credential to another host, drops or misnames its headers,
/// follows the redirect, trusts the URL prefix or echoes the secret fails here.
#[test]
fn fetch_sends_access_headers_only_to_the_steward() {
    let listener = TcpListener::bind("127.0.0.1:0").expect("a local port");
    listener.set_nonblocking(true).expect("nonblocking");
    let url = format!("http://{}/mcp", listener.local_addr().expect("bound"));
    let seen = access_stub(listener, 4);
    let dir = Path::new(env!("CARGO_TARGET_TMPDIR")).join("reg-mock-access");
    std::fs::create_dir_all(&dir).expect("a directory");
    let project = dir.join("project.json");
    std::fs::write(&project, "{}").expect("the project");
    let run = |catalog: &str, host: Option<&str>, password: bool| {
        let mut command = Command::new(env!("CARGO_BIN_EXE_reg-mock"));
        command
            .args([
                "fetch",
                "--catalog",
                catalog,
                "--mode",
                "order",
                "--project",
            ])
            .arg(&project)
            .arg("--out")
            .arg(&dir)
            .env("HOME", &dir)
            .env_remove("XDG_CONFIG_HOME")
            .env_remove("CF_ACCESS_CLIENT_ID")
            .env_remove("CF_ACCESS_CLIENT_SECRET")
            .env_remove("STEWARD_PASSWORD")
            .env_remove("STEWARD_HOST");
        if let Some(host) = host {
            command.env("STEWARD_HOST", host);
            if password {
                command.env("STEWARD_PASSWORD", "pa55-value");
            } else {
                command
                    .env("CF_ACCESS_CLIENT_ID", "id-123.access")
                    .env("CF_ACCESS_CLIENT_SECRET", "s3cret-value");
            }
        }
        command.output().expect("runs")
    };
    let without = run(&url, None, false);
    let other_host = run(&url, Some("steward.example"), false);
    let steward = run(&url, Some("127.0.0.1"), false);
    let password = run(&url, Some("127.0.0.1"), true);
    let userinfo = run(
        "http://127.0.0.1@evil.example/mcp",
        Some("evil.example"),
        false,
    );
    let seen = seen.join().expect("the stub");
    assert!(!seen[0].contains("cf-access-client"));
    assert!(!seen[1].contains("cf-access-client"));
    assert!(seen[2].contains("cf-access-client-id: id-123.access\r\n"));
    assert!(seen[2].contains("cf-access-client-secret: s3cret-value\r\n"));
    assert!(seen[3].contains("authorization: bearer pa55-value\r\n"));
    for run in [without, other_host] {
        assert_eq!(run.status.code(), Some(2));
        let stderr = String::from_utf8_lossy(&run.stderr);
        assert!(stderr.contains("\"code\":\"access_required\""), "{stderr}");
    }
    assert_eq!(steward.status.code(), Some(2));
    let stderr = String::from_utf8_lossy(&steward.stderr);
    assert!(
        stderr.contains("\"code\":\"catalog_unreadable\""),
        "{stderr}"
    );
    assert!(stderr.contains("[redacted]"), "{stderr}");
    assert!(!stderr.contains("s3cret-value") && !stderr.contains("id-123.access"));
    let stderr = String::from_utf8_lossy(&password.stderr);
    assert!(
        stderr.contains("[redacted]") && !stderr.contains("pa55-value"),
        "{stderr}"
    );
    assert_eq!(userinfo.status.code(), Some(2));
    let stderr = String::from_utf8_lossy(&userinfo.stderr);
    assert!(
        stderr.contains("\"code\":\"access_credentials\""),
        "{stderr}"
    );
    assert!(!stderr.contains("s3cret-value"));
}

/// A steward's project in mode `order` is refused before any call, naming `materialize`
/// (maintainer, #2726): that mode's standard layout carries the delivery's spellings in
/// year files no extract writes. Fails if fetch calls the catalog (the URL is a closed
/// port, so a call is `network`) or stops refusing.
#[test]
fn fetch_refuses_order_mode_on_a_steward() {
    let port = TcpListener::bind("127.0.0.1:0")
        .expect("a local port")
        .local_addr()
        .expect("bound")
        .port();
    let out = Path::new(env!("CARGO_TARGET_TMPDIR")).join("reg-mock-fetch-steward");
    let project = out.with_extension("project.json");
    std::fs::write(&project, json!({"catalog": "swecov"}).to_string()).expect("the project");
    let run = Command::new(env!("CARGO_BIN_EXE_reg-mock"))
        .env("HOME", &out)
        .env_remove("XDG_CONFIG_HOME")
        .args([
            "fetch",
            "--catalog",
            &format!("http://127.0.0.1:{port}/mcp"),
        ])
        .args(["--mode", "order", "--project"])
        .arg(&project)
        .arg("--out")
        .arg(&out)
        .output()
        .expect("runs");
    assert_eq!(run.status.code(), Some(2));
    let stderr = String::from_utf8_lossy(&run.stderr);
    assert!(stderr.contains("\"code\":\"order_on_steward\""), "{stderr}");
    assert!(stderr.contains("\"at\":\"/catalog\""), "{stderr}");
    assert!(stderr.contains("--mode materialize"), "{stderr}");
}

/// The per-host credentials file (`~/.config/regkit/credentials`) gives `fetch` the
/// credential without any environment variable, for the host whose table it is; a file
/// others can read is refused as `access_credentials` before any request, without its
/// contents. A regression that ignores the file, sends it to another host or accepts a
/// mode of 644 fails here.
#[cfg(unix)]
#[test]
fn fetch_reads_the_credentials_file_and_refuses_a_readable_one() {
    use std::os::unix::fs::PermissionsExt;
    let listener = TcpListener::bind("127.0.0.1:0").expect("a local port");
    listener.set_nonblocking(true).expect("nonblocking");
    let url = format!("http://{}/mcp", listener.local_addr().expect("bound"));
    let seen = access_stub(listener, 2);
    let dir = Path::new(env!("CARGO_TARGET_TMPDIR")).join("reg-mock-credentials-file");
    let config = dir.join(".config").join("regkit");
    std::fs::create_dir_all(&config).expect("a directory");
    let project = dir.join("project.json");
    std::fs::write(&project, "{}").expect("the project");
    let file = config.join("credentials");
    let run = |mode: u32, host: &str| {
        std::fs::write(&file, format!("[\"{host}\"]\npassword = \"fi1e-pa55\"\n"))
            .expect("the file");
        std::fs::set_permissions(&file, std::fs::Permissions::from_mode(mode)).expect("mode");
        Command::new(env!("CARGO_BIN_EXE_reg-mock"))
            .args(["fetch", "--catalog", &url, "--mode", "order", "--project"])
            .arg(&project)
            .arg("--out")
            .arg(&dir)
            .env("HOME", &dir)
            .env_remove("XDG_CONFIG_HOME")
            .env_remove("CF_ACCESS_CLIENT_ID")
            .env_remove("CF_ACCESS_CLIENT_SECRET")
            .env_remove("STEWARD_PASSWORD")
            .env_remove("STEWARD_HOST")
            .output()
            .expect("runs")
    };
    let other = run(0o600, "steward.example");
    let own = run(0o600, "127.0.0.1");
    let open = run(0o644, "127.0.0.1");
    let seen = seen.join().expect("the stub");
    assert_eq!(seen.len(), 2, "the readable file sent no request");
    assert!(!seen[0].contains("authorization"));
    assert!(seen[1].contains("authorization: bearer fi1e-pa55\r\n"));
    let stderr = String::from_utf8_lossy(&other.stderr);
    assert!(stderr.contains("\"code\":\"access_required\""), "{stderr}");
    assert_eq!(own.status.code(), Some(2));
    let stderr = String::from_utf8_lossy(&open.stderr);
    assert!(
        stderr.contains("\"code\":\"access_credentials\""),
        "{stderr}"
    );
    assert!(
        stderr.contains("chmod 600") && !stderr.contains("fi1e-pa55"),
        "{stderr}"
    );
}
