//! The runner's HTTP client, for the commands that run in the box or on the laptop
//! (`submit`, `wait`): plain HTTP to a local TCP address that a forward
//! carries to the runner's socket.
//!
//! The address is `$REG_RUN_URL` (the box's agent route, or `reg-run connect`'s agent
//! address on the laptop), with no token. `$REG_RUN_TOKEN_FILE`
//! beside `$REG_RUN_URL` names `connect`'s token file, for the human token, sent only
//! while that `connect` runs at `$REG_RUN_URL`; the box never holds one.

use std::fs;
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

use serde_json::Value;

use crate::gate::{FileSize, Finding};
use crate::project::Mismatch;
use crate::protocol::{
    COMMIT_HEADER, JOB_HEADER, PROTOCOL_HEADER, RECEIPT_HEADER, RUNNER_PROTOCOL, VERSION,
    VERSION_HEADER,
};
use crate::status::{CacheUse, Status, WaitReason, is_message};
use crate::{fsx, gate, package};

/// The largest package `wait` takes: above a package's files at the gate's
/// ceiling of 64 MiB each.
const MAX_PACKAGE_BYTES: u64 = 1 << 30;

/// Why a request got no usable answer.
#[derive(Debug)]
pub enum ClientError {
    /// The runner could not be reached, or its answer read: retrying may help.
    Unreachable(String),
    /// The runner speaks another protocol (`crate::protocol`): retrying cannot help.
    VersionMismatch(String),
    /// The `connect` a bound client sends its token through stopped or was replaced
    /// ([`Client::bound`]): nothing was sent, and retrying cannot help.
    Moved(String),
}

impl std::fmt::Display for ClientError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            ClientError::Unreachable(t)
            | ClientError::VersionMismatch(t)
            | ClientError::Moved(t) => f.write_str(t),
        }
    }
}

impl From<ClientError> for String {
    fn from(e: ClientError) -> String {
        e.to_string()
    }
}

#[derive(Clone)]
pub struct Client {
    agent: ureq::Agent,
    url: String,
    token: Option<String>,
    /// The `connect` (server and session id) this client's token belongs to: looked at
    /// before each request ([`Client::bound`]).
    bound: Option<(String, String)>,
}

impl Client {
    /// The client `$REG_RUN_URL` and `$REG_RUN_TOKEN_FILE` describe.
    ///
    /// # Errors
    /// When the address is unset, or the token file cannot be read.
    pub fn from_env() -> Result<Client, String> {
        let url = std::env::var("REG_RUN_URL")
            .ok()
            .filter(|u| !u.is_empty())
            .ok_or("REG_RUN_URL is not set: set it to the runner's agent address, http://127.0.0.1:7651 (or the --agent address of reg-run connect)")?;
        match std::env::var_os("REG_RUN_TOKEN_FILE").filter(|f| !f.is_empty()) {
            Some(file) => crate::connect::human_client(Path::new(&file), &url),
            None => Client::new(&url, None),
        }
    }

    /// A client of the runner at `url`, sending `token` if given.
    ///
    /// # Errors
    /// When a token would go to an address that is not loopback `http`.
    pub fn new(url: &str, token: Option<String>) -> Result<Client, String> {
        Client::with_timeout(url, token, Duration::from_secs(120))
    }

    /// [`Client::new`] with its own time limit per request.
    ///
    /// # Errors
    /// When a token would go to an address that is not loopback `http`.
    pub fn with_timeout(
        url: &str,
        token: Option<String>,
        timeout: Duration,
    ) -> Result<Client, String> {
        // An address only: no credentials, query or fragment, which the token's requests
        // and the printed run page would carry.
        let plain = url.parse::<ureq::http::Uri>().is_ok_and(|u| {
            !u.authority().is_some_and(|a| a.as_str().contains('@')) && u.query().is_none()
        }) && !url.contains('#');
        if !plain {
            return Err(
                "REG_RUN_URL must be a plain address, such as http://127.0.0.1:7651: \
                 no user, password, query or fragment"
                    .into(),
            );
        }
        // The token goes only to a loopback forward, in the clear over HTTP.
        let loopback = url.parse::<ureq::http::Uri>().is_ok_and(|u| {
            u.scheme_str() == Some("http")
                && matches!(u.host(), Some("127.0.0.1" | "localhost" | "[::1]" | "::1"))
        });
        if token.is_some() && !loopback {
            return Err(
                "REG_RUN_URL must be a loopback http address when REG_RUN_TOKEN_FILE is set".into(),
            );
        }
        let agent = ureq::Agent::config_builder()
            .http_status_as_error(false)
            .max_redirects(0)
            // A loopback forward, never a proxy from the environment.
            .proxy(None)
            .timeout_global(Some(timeout))
            .build()
            .into();
        Ok(Client {
            agent,
            url: url.trim_end_matches('/').to_owned(),
            token,
            bound: None,
        })
    }

    /// This client, sending its token only while `connect` to `server` still runs at
    /// its address with session `session` (`connect::still_live`, looked at before
    /// every request): a `connect` stopped meanwhile, or another in its place on
    /// another port or the same one, gets nothing.
    #[must_use]
    pub fn bound(mut self, server: &str, session: &str) -> Client {
        self.bound = Some((server.to_owned(), session.to_owned()));
        self
    }

    /// [`ClientError::Moved`] when the `connect` this client is bound to is gone.
    fn live(&self) -> Result<(), ClientError> {
        match &self.bound {
            Some((server, session)) => {
                crate::connect::still_live(server, &self.url, session).map_err(ClientError::Moved)
            }
            None => Ok(()),
        }
    }

    /// Pushes `commit` from the local clone at `clone` to the runner's repository
    /// `repo` (a git dependency's, served on the human socket alone), as
    /// `refs/pins/<commit>`, which keeps it reachable for the sync's fetch. The git
    /// token goes as a per-command `Basic` header through the environment (never the
    /// command line), with no proxy, as for `reg-run remote`.
    ///
    /// # Errors
    /// When git cannot start or the push fails; git's own output is on stderr.
    pub fn push_commit(
        &self,
        clone: &Path,
        repo: &str,
        commit: &str,
        git_token: &str,
    ) -> Result<(), String> {
        self.live()?;
        let basic =
            crate::upstream::base64(format!("{}:{git_token}", crate::serve::GIT_USER).as_bytes());
        let status = std::process::Command::new("git")
            .arg("-C")
            .arg(clone)
            .args([
                "push",
                // A user's `push.followTags` would also send tags outside refs/pins.
                "--no-follow-tags",
                &format!("{}/git/{repo}.git", self.url),
                &format!("{commit}:refs/pins/{commit}"),
            ])
            .env("GIT_CONFIG_COUNT", "2")
            .env("GIT_CONFIG_KEY_0", "http.extraHeader")
            .env(
                "GIT_CONFIG_VALUE_0",
                format!("Authorization: Basic {basic}"),
            )
            .env("GIT_CONFIG_KEY_1", "http.proxy")
            .env("GIT_CONFIG_VALUE_1", "")
            .stdin(std::process::Stdio::null())
            .status()
            .map_err(|e| format!("git: {e}"))?;
        if status.success() {
            Ok(())
        } else {
            Err(format!(
                "git push of {commit} to the server's repository {repo} failed"
            ))
        }
    }

    /// `POST` of `body` as JSON: the status code and the JSON answer (`null` when
    /// there is none).
    ///
    /// # Errors
    /// When the runner cannot be reached.
    pub fn post(&self, path: &str, body: &Value) -> Result<(u16, Value), ClientError> {
        self.live()?;
        let request = self
            .with_headers(self.agent.post(format!("{}{path}", self.url)))
            .header("content-type", "application/json");
        self.answer(request.send(body.to_string()))
    }

    /// `GET` of a JSON answer: the status code and the JSON (`null` when none).
    ///
    /// # Errors
    /// When the runner cannot be reached.
    pub fn get(&self, path: &str) -> Result<(u16, Value), ClientError> {
        self.live()?;
        self.answer(self.request(path).call())
    }

    /// `GET` of a release: the status code, the run's record from its headers
    /// (the approved receipt's SHA-256, the job and the commit; `None` when one is
    /// missing), and the bytes.
    ///
    /// # Errors
    /// When the runner cannot be reached.
    pub fn get_release(
        &self,
        id: u64,
    ) -> Result<(u16, Option<ManifestEntry>, Vec<u8>), ClientError> {
        self.live()?;
        let mut response = self.checked(self.request(&format!("/runs/{id}/release")).call())?;
        let unreachable = |e: ureq::Error| self.unreachable(&e);
        let header = |name: &str| {
            response
                .headers()
                .get(name)
                .and_then(|v| v.to_str().ok())
                .map(str::to_owned)
        };
        let entry = (|| {
            Some(ManifestEntry {
                run: id,
                job: header(JOB_HEADER)?,
                commit: header(COMMIT_HEADER)?,
                receipt_sha256: header(RECEIPT_HEADER)?,
            })
        })();
        let bytes = response
            .body_mut()
            .with_config()
            .limit(MAX_PACKAGE_BYTES)
            .read_to_vec()
            .map_err(unreachable)?;
        let status = response.status().as_u16();
        refused_protocol(
            status,
            &serde_json::from_slice(&bytes).unwrap_or(Value::Null),
        )?;
        Ok((status, entry, bytes))
    }

    /// `DELETE`: the status code.
    ///
    /// # Errors
    /// When the runner cannot be reached.
    pub fn delete(&self, path: &str) -> Result<u16, ClientError> {
        self.live()?;
        let request = self.with_headers(self.agent.delete(format!("{}{path}", self.url)));
        let mut response = self.checked(request.call())?;
        let status = response.status().as_u16();
        let text = response.body_mut().read_to_string().unwrap_or_default();
        refused_protocol(status, &serde_json::from_str(&text).unwrap_or(Value::Null))?;
        Ok(status)
    }

    fn request(&self, path: &str) -> ureq::RequestBuilder<ureq::typestate::WithoutBody> {
        self.with_headers(self.agent.get(format!("{}{path}", self.url)))
    }

    /// The token, if any, and this client's protocol and release.
    fn with_headers<B>(&self, request: ureq::RequestBuilder<B>) -> ureq::RequestBuilder<B> {
        let request = request
            .header(PROTOCOL_HEADER, RUNNER_PROTOCOL.to_string())
            .header(VERSION_HEADER, VERSION);
        match &self.token {
            Some(token) => request.header("authorization", format!("Bearer {token}")),
            None => request,
        }
    }

    fn unreachable(&self, e: &ureq::Error) -> ClientError {
        ClientError::Unreachable(format!("the runner at {}: {e}", self.url))
    }

    /// The response, once it names this client's protocol: one naming another, or
    /// none (a runner from before the check), is a mismatch, whatever its status.
    fn checked(
        &self,
        response: Result<ureq::http::Response<ureq::Body>, ureq::Error>,
    ) -> Result<ureq::http::Response<ureq::Body>, ClientError> {
        let response = response.map_err(|e| self.unreachable(&e))?;
        let header = |name: &str| {
            response
                .headers()
                .get(name)
                .and_then(|v| v.to_str().ok())
                .map(str::to_owned)
        };
        let theirs = header(PROTOCOL_HEADER).and_then(|p| p.parse::<u32>().ok());
        if theirs != Some(RUNNER_PROTOCOL) {
            return Err(ClientError::VersionMismatch(crate::protocol::mismatch(
                theirs,
                header(VERSION_HEADER).as_deref(),
            )));
        }
        Ok(response)
    }

    fn answer(
        &self,
        response: Result<ureq::http::Response<ureq::Body>, ureq::Error>,
    ) -> Result<(u16, Value), ClientError> {
        let unreachable = |e: ureq::Error| self.unreachable(&e);
        let mut response = self.checked(response)?;
        let status = response.status().as_u16();
        let text = response.body_mut().read_to_string().map_err(unreachable)?;
        let body = serde_json::from_str(&text).unwrap_or(Value::Null);
        refused_protocol(status, &body)?;
        Ok((status, body))
    }
}

/// The runner's closed refusal of this request's protocol. Its headers agreed, so
/// something between here and the runner dropped or changed the request's
/// `Reg-Run-Protocol`: fatal too, never retried.
fn refused_protocol(status: u16, body: &Value) -> Result<(), ClientError> {
    if status == 409 && body["error"] == "version_mismatch" {
        return Err(ClientError::VersionMismatch(format!(
            "version_mismatch: the runner refused this request's runner protocol \
             ({RUNNER_PROTOCOL}) although it speaks it: a forward between here and the \
             runner drops or changes the Reg-Run-Protocol header"
        )));
    }
    Ok(())
}

/// A submitted run: its id, its page's address for a human (never with a token), and
/// its status and details when it is already final.
#[derive(Debug)]
pub struct Placed {
    pub id: u64,
    pub page: String,
    pub ended: Option<(Status, Details)>,
}

/// `reg-run submit <project> <ref> <job>`: the run id and its
/// page's address, and its status when it is already final; or the runner's
/// refusal code.
///
/// # Errors
/// The refusal or the transport failure, for stderr.
pub fn submit(
    project: &str,
    branch: &str,
    job: &str,
    cache: Option<&str>,
) -> Result<Placed, String> {
    let client = Client::from_env()?;
    // A small read-only request first (run 0 is never a run: its `unknown_run`
    // answer is stamped): a runner of another protocol never records a run this
    // client would then refuse to read.
    client.get("/runs/0")?;
    let mut body = serde_json::json!({ "project": project, "ref": branch, "job": job });
    if let Some(cache) = cache {
        body["cache"] = cache.into();
    }
    let (status, reply) = client.post("/runs", &body)?;
    let (200, Some(id)) = (status, reply["id"].as_u64()) else {
        return Err(format!(
            "refused: {}",
            reply["error"].as_str().unwrap_or("runner_error")
        ));
    };
    // A run can end at submission (`gate_config_mismatch`): say so, so nobody waits on it.
    let ended = client
        .get(&format!("/runs/{id}"))
        .ok()
        .and_then(|(code, body)| (code == 200).then_some(body))
        .and_then(|body| status_answer(body).ok())
        .filter(|(status, _)| status.is_final());
    let page = client.page(id);
    Ok(Placed { id, page, ended })
}

/// `reg-run cancel <run>`: an agent's cancel of a run it
/// submitted; a running one stops shortly after.
///
/// # Errors
/// The runner's refusal code, or the transport failure, for stderr.
pub fn cancel(id: u64) -> Result<(), String> {
    let client = Client::from_env()?;
    match client.post(&format!("/runs/{id}/cancel"), &Value::Null)? {
        (204, _) => Ok(()),
        (_, reply) => Err(format!(
            "refused: {}",
            reply["error"].as_str().unwrap_or("runner_error")
        )),
    }
}

impl Client {
    /// A run's page: on the human socket's address when this client holds the
    /// token (the laptop); else at `reg-run connect`'s default port, since the
    /// agent socket serves no page. Either opens while `reg-run connect` runs.
    fn page(&self, id: u64) -> String {
        let host = crate::serve::BROWSER_HOST;
        let port = self
            .url
            .parse::<ureq::http::Uri>()
            .ok()
            .and_then(|u| u.port_u16());
        match (&self.token, port) {
            (Some(_), Some(port)) => {
                format!("http://{host}:{port}/runs/{id} (open while `reg-run connect` runs)")
            }
            _ => format!(
                "http://{host}:{}/runs/{id} (on the laptop, open while `reg-run connect` runs)",
                crate::connect::HUMAN_PORT
            ),
        }
    }
}

/// `reg-run credential <server> get`, git's credential helper for the human git
/// remote (`reg-run remote`): the git token of the session `connect` keeps, as the
/// password of the user name the runner expects, and only for the address of a `connect` that has
/// logged in and still runs (`connect::ready`: plain `http` to loopback at its
/// port), as the CLI sends it only there. Any other operation (`store`, `erase`)
/// does nothing: the token stays only in its file, gone when `connect` stops.
///
/// # Errors
/// When no `connect` to the server runs, or no token is kept for it.
pub fn credential(server: &str, operation: &str) -> Result<(), String> {
    let mut request = String::new();
    let _ = std::io::Read::read_to_string(&mut std::io::stdin(), &mut request);
    if operation != "get" {
        return Ok(());
    }
    let field = |key: &str| {
        request
            .lines()
            .find_map(|l| l.strip_prefix(key)?.strip_prefix('='))
    };
    let (base, tokens) = crate::connect::ready(server)?.ok_or_else(|| {
        format!("reg-run connect {server} is not running here: start it, then push again")
    })?;
    let host = base.strip_prefix("http://").unwrap_or_default();
    if field("protocol") != Some("http") || field("host") != Some(host) {
        // Not the runner: git goes on without this helper's answer.
        return Ok(());
    }
    println!(
        "username={}\npassword={}",
        crate::serve::GIT_USER,
        tokens.git
    );
    Ok(())
}

/// A Homebrew install's versioned `<prefix>/Cellar/regkit/<version>/bin/<name>` as
/// its `<prefix>/opt/regkit/bin/<name>`, which `brew upgrade` keeps; any other path
/// as it is.
fn stable_path(exe: &Path) -> PathBuf {
    let parts: Vec<_> = exe.components().collect();
    if let Some(i) = parts.iter().position(|c| c.as_os_str() == "Cellar")
        && parts.len() == i + 5
        && parts[i + 1].as_os_str() == "regkit"
        && parts[i + 3].as_os_str() == "bin"
    {
        let mut path: PathBuf = parts[..i].iter().collect();
        path.extend(["opt", "regkit", "bin"]);
        path.push(parts[i + 4]);
        return path;
    }
    exe.to_path_buf()
}

/// A note for a `reg-run remote` credential helper in git's config whose program is
/// gone (a moved or removed install), or `None`.
#[must_use]
pub fn missing_helper(server: &str) -> Option<String> {
    let base = crate::connect::url(server).ok()?;
    let out = std::process::Command::new("git")
        .args(["config", "--get-all", &format!("credential.{base}.helper")])
        .stderr(std::process::Stdio::null())
        .output()
        .ok()?;
    let text = String::from_utf8_lossy(&out.stdout);
    let helper = text.lines().find_map(|l| l.strip_prefix("!'"))?;
    let (path, _) = helper.split_once("' credential ")?;
    let path = path.replace("'\\''", "'");
    (!Path::new(&path).exists()).then(|| {
        format!(
            "git's credential helper for {server} points at {path}, which is gone: rerun `reg-run remote {server} <project>` in the project folder"
        )
    })
}

/// `reg-run remote <server> <project>`, in the project's folder on the laptop: a git
/// remote named after the server, at the runner's address `connect` keeps, with no
/// proxy (git would send a loopback request, and its credential, to an
/// `http_proxy`), and whose credential is `reg-run credential <server>` alone (no
/// other helper stores the token). A remote of that name is pointed at the address;
/// one with a `pushurl` elsewhere is refused.
///
/// # Errors
/// When git fails, the saved address is not `connect`'s, or the project is not a
/// slug.
pub fn remote(server: &str, project: &str) -> Result<(), String> {
    use std::process::{Command, Stdio};
    if !reg_core::is_slug(project) {
        return Err(format!("not a project name: {project:?}"));
    }
    let base = crate::connect::url(server)?;
    let url = format!("{base}/git/{project}.git");
    crate::local::toplevel()?;
    let read = |args: &[&str]| {
        Command::new("git")
            .args(args)
            .stderr(Stdio::null())
            .output()
            .ok()
            .filter(|o| o.status.success())
            .map(|o| String::from_utf8_lossy(&o.stdout).trim().to_owned())
    };
    let git = |args: &[&str]| match Command::new("git").args(args).status() {
        Ok(s) if s.success() => Ok(()),
        Ok(_) => Err(format!("git {} failed", args.join(" "))),
        Err(e) => Err(format!("git: {e}")),
    };
    let pushurl = format!("remote.{server}.pushurl");
    if let Some(other) = read(&["config", "--get-all", &pushurl]).filter(|p| *p != url) {
        return Err(format!(
            "the remote {server} pushes to {other} (its pushurl): remove that with `git config --unset-all {pushurl}`, or name the server's remote otherwise"
        ));
    }
    let exists = read(&["remote", "get-url", server]).is_some();
    git(&[
        "remote",
        if exists { "set-url" } else { "add" },
        server,
        &url,
    ])?;
    git(&["config", &format!("remote.{server}.proxy"), ""])?;
    // This binary by its path: a helper found on PATH could be another reg-run.
    let exe = std::env::current_exe().map_err(|e| format!("reg-run's own path: {e}"))?;
    let exe = stable_path(&exe);
    let exe = exe.to_string_lossy().replace('\'', "'\\''");
    // An empty helper first clears the helpers set before it (a keychain, say).
    let key = format!("credential.{base}.helper");
    git(&["config", "--replace-all", &key, ""])?;
    git(&[
        "config",
        "--add",
        &key,
        &format!("!'{exe}' credential {server}"),
    ])?;
    if read(&["remote", "get-url", "--push", server]).as_deref() != Some(url.as_str()) {
        return Err(format!(
            "the remote {server} does not push to {url}: check `git remote -v`"
        ));
    }
    println!(
        "git remote {server} is {url}: push with `git push {server} <branch>` while reg-run connect {server} runs"
    );
    Ok(())
}

/// How `reg-run wait` ended; its exit status is [`Waited::code`].
#[derive(Debug)]
pub enum Waited {
    /// `approved`, and the package is installed in this folder.
    Installed(PathBuf),
    /// `finished`: a job that exports nothing succeeded; there is nothing to install.
    /// The human's note, if there is one.
    Finished(Option<String>),
    /// A final status with no release, what the status answer gave beside it, and
    /// the human's note if there is one.
    Final(Status, Details, Option<String>),
    /// The run awaits review; rerun `wait` to go on waiting.
    NeedsHuman(Status),
    /// No answer from the runner for [`NO_ANSWER`].
    NoAnswer,
    /// The package failed verification; nothing was installed.
    BadPackage(String),
    /// A status answer that is not the closed contract ([`status_answer`]): nothing
    /// is shown of it, and nothing installed.
    InvalidAnswer,
}

impl Waited {
    /// The exit status (DESIGN.md, "Commands").
    #[must_use]
    pub fn code(&self) -> u8 {
        match self {
            Waited::Installed(_) | Waited::Finished(_) => 0,
            Waited::Final(..) => 10,
            Waited::NeedsHuman(_) => 11,
            Waited::NoAnswer => 12,
            Waited::BadPackage(_) => 13,
            Waited::InvalidAnswer => 14,
        }
    }
}

/// What a status answer gives beside the status, each only where [`status_answer`]
/// allows it: the message for the job's exit code, a refusal's gate findings, the declared files' sizes beside a
/// `too_large`, on `gate_config_mismatch` the gate file that is not the pinned
/// one, on `queued` why the scheduler has not started it yet, the job's store, and
/// on `interrupted` whether the job had started. Never a value.
#[derive(Debug, Default)]
pub struct Details {
    pub message: Option<String>,
    pub findings: Vec<Finding>,
    pub files: Vec<FileSize>,
    pub mismatch: Option<Box<Mismatch>>,
    pub wait_reason: Option<Box<WaitReason>>,
    pub cache: Option<Box<CacheUse>>,
    pub job_started: Option<bool>,
}

/// How long `wait` goes on without an answer before it gives up.
const NO_ANSWER: Duration = Duration::from_secs(600);
/// How long each status request is held.
const HOLD: u64 = 30;
/// How often `wait` repeats that a run awaits its start approval, so a long wait
/// never reads as a hang.
const START_REMINDER: Duration = Duration::from_mins(5);
/// The pause after a failed request.
const RETRY: Duration = Duration::from_secs(5);

/// `reg-run wait <run>`: short held requests, again after a dropped forward or a
/// laptop's sleep, until the run is final or awaits review: the job's message on
/// stdout when an answer first carries it; on stderr the status at first and at each
/// change while the run is in progress or awaits its start (queued and that wait
/// again every [`START_REMINDER`]), and the job's store. An approved package is checked and
/// installed into `results/<run>/` of the project around the working directory,
/// and recorded in `results/manifest.json`; a `finished` run leaves both alone.
///
/// # Errors
/// When it cannot start: no `$REG_RUN_URL`, not in a git repository, no such run,
/// a `results/manifest.json` that is not valid; or when an installed run cannot
/// be recorded (a rerun records it).
pub fn wait(id: u64) -> Result<Waited, String> {
    let client = Client::from_env()?;
    let results = crate::local::toplevel()?.join("results");
    // A manifest that cannot take the run stops the wait before it starts.
    read_manifest(&results)?;
    let mut answered = Instant::now();
    // Held only while the run is in progress: the first answer, and one on a run
    // that needs a human or is final, come at once.
    let mut hold = 0;
    // Since the first `approved` answer: downloads that keep failing stop too.
    let mut approved_at: Option<Instant> = None;
    let mut told = Told::default();
    let mut told_no_answer = false;
    let mut told_message = false;
    loop {
        let mut details = Details::default();
        let status = match client.get(&format!("/runs/{id}?wait={hold}")) {
            // An answer that is not the contract stops the wait at once, whatever
            // its status: nothing is polled, installed or shown on it.
            Ok((200, body)) => match status_answer(body) {
                Ok((status, answer)) => {
                    details = answer;
                    Some(status)
                }
                Err(InvalidAnswer) => return Ok(Waited::InvalidAnswer),
            },
            Ok((404, _)) => return Err(format!("no run {id}")),
            // The human address answers an agent 401: every retry would too.
            Ok((code @ (401 | 403), _)) => {
                return Err(format!(
                    "the runner at {} answered {code}: that is the human address, which wants a \
                     token. Agents use the agent address (http://{}, or `reg-run connect`'s \
                     --agent): set REG_RUN_URL to that address",
                    client.url,
                    crate::connect::AGENT_ADDRESS
                ));
            }
            // Retrying cannot help: stops at once, never after ten minutes.
            Err(ClientError::VersionMismatch(e) | ClientError::Moved(e)) => return Err(e),
            _ => None,
        };
        let Some(status) = status else {
            if answered.elapsed() > NO_ANSWER {
                return Ok(Waited::NoAnswer);
            }
            if !told_no_answer {
                let left = NO_ANSWER.saturating_sub(answered.elapsed()).as_secs();
                eprintln!("no answer from {}, retrying for up to {left} s", client.url);
                told_no_answer = true;
            }
            std::thread::sleep(RETRY);
            continue;
        };
        told_no_answer = false;
        answered = Instant::now();
        hold = HOLD;
        // As soon as the job has ended, whatever the run still waits for.
        if let Some(message) = &details.message
            && !told_message
        {
            println!("message: {message}");
            told_message = true;
        }
        if told.show(&client, id, status, &details) {
            continue;
        }
        if status == Status::Approved {
            let since = *approved_at.get_or_insert_with(Instant::now);
            if let Some(waited) = fetch_approved(&client, &results, id, since)? {
                return Ok(waited);
            }
            std::thread::sleep(RETRY);
            continue;
        }
        if status.needs_human() {
            return Ok(Waited::NeedsHuman(status));
        }
        if status.is_final() {
            // The note is optional: only a mismatch stops here.
            let note = match client.get(&format!("/runs/{id}/note")) {
                Err(ClientError::VersionMismatch(e) | ClientError::Moved(e)) => return Err(e),
                answer => answer
                    .ok()
                    .and_then(|(_, body)| body["note"].as_str().map(str::to_owned)),
            };
            if status == Status::Finished {
                return Ok(Waited::Finished(note));
            }
            return Ok(Waited::Final(status, details, note));
        }
    }
}

/// Fetches, verifies, installs and records an approved release; `Ok(None)` means
/// retry after [`RETRY`].
fn fetch_approved(
    client: &Client,
    results: &Path,
    id: u64,
    since: Instant,
) -> Result<Option<Waited>, String> {
    match client.get_release(id) {
        Ok((200, Some(entry), bytes)) if entry.valid() => {
            let path = match install(results, id, &bytes, &entry.receipt_sha256) {
                Ok(path) => path,
                Err(e) => return Ok(Some(Waited::BadPackage(e))),
            };
            // Recorded once installed; a rerun records an install a failure here left out.
            record(results, entry)
                .map_err(|e| format!("installed in {}, but {e}", path.display()))?;
            Ok(Some(Waited::Installed(path)))
        }
        Ok((200, ..)) => Ok(Some(Waited::BadPackage(
            "no approved receipt SHA-256, job or commit".into(),
        ))),
        Ok((500, ..)) => Ok(Some(Waited::BadPackage("package_mismatch".into()))),
        Err(ClientError::VersionMismatch(e) | ClientError::Moved(e)) => Err(e),
        _ if since.elapsed() > NO_ANSWER => Ok(Some(Waited::NoAnswer)),
        _ => Ok(None),
    }
}

/// What `wait` has said on stderr.
#[derive(Default)]
struct Told {
    status: Option<(String, Instant)>,
    cache: Option<String>,
}

impl Told {
    /// Says the status of a run in progress or awaiting its start, when first seen,
    /// whenever it changes and, for a wait, again every [`START_REMINDER`] so a long
    /// one never reads as a hang; then the job's store, when first seen and changed.
    /// Whether to go on waiting.
    fn show(&mut self, client: &Client, id: u64, status: Status, details: &Details) -> bool {
        let text = match status {
            Status::Queued => Some(
                details
                    .wait_reason
                    .as_ref()
                    .map_or_else(|| "queued".to_owned(), |reason| reason.describe()),
            ),
            Status::AwaitingStartApproval => Some(format!(
                "waiting for a human to approve the start at {}",
                client.page(id)
            )),
            Status::Running => Some("running".to_owned()),
            _ => None,
        };
        let going = text.is_some();
        if let Some(text) = text {
            let waiting = status != Status::Running;
            let again = self.status.as_ref().is_none_or(|(prev, at)| {
                *prev != text || (waiting && at.elapsed() >= START_REMINDER)
            });
            if again {
                eprintln!("{text}");
                self.status = Some((text, Instant::now()));
            }
        }
        if let Some(text) = details.cache.as_ref().map(|c| c.describe())
            && self.cache.as_ref() != Some(&text)
        {
            eprintln!("{text}");
            self.cache = Some(text);
        }
        going
    }
}

/// Installs a package into `results/<id>/` at once (a temporary folder and a
/// rename), after checking each file against `receipt.json` and the receipt
/// against the approved SHA-256. An installed package that checks is left alone.
fn install(results: &Path, id: u64, bytes: &[u8], receipt: &str) -> Result<PathBuf, String> {
    let files = package::read(bytes)?;
    package::check(&files, receipt)?;
    let target = results.join(id.to_string());
    let installed = files
        .iter()
        .map(|(name, _)| fs::read(target.join(name)).map(|b| (name.clone(), b)))
        .collect::<Result<Vec<_>, _>>();
    let only_these = fs::read_dir(&target).is_ok_and(|d| d.count() == files.len());
    if only_these && installed.is_ok_and(|i| package::check(&i, receipt).is_ok()) {
        return Ok(target);
    }
    let io = |e: std::io::Error| format!("{}: {e}", results.display());
    fs::create_dir_all(results).map_err(io)?;
    let fresh = results.join(format!(".{id}.tmp-{}", std::process::id()));
    fsx::remove(&fresh).map_err(io)?;
    fs::create_dir(&fresh).map_err(io)?;
    for (name, bytes) in &files {
        fs::write(fresh.join(name), bytes).map_err(io)?;
    }
    // The old install moves aside until the new one is in place, and comes back
    // if it cannot be: there is never a moment with neither.
    let old = results.join(format!(".{id}.old-{}", std::process::id()));
    let had_old = target.exists();
    if had_old {
        fs::rename(&target, &old).map_err(io)?;
    }
    if let Err(e) = fs::rename(&fresh, &target) {
        if had_old {
            let _ = fs::rename(&old, &target);
        }
        let _ = fsx::remove(&fresh);
        return Err(io(e));
    }
    if had_old {
        fsx::remove(&old).map_err(io)?;
    }
    Ok(target)
}

/// The record of the runs installed in `results/`, `results/manifest.json`: which
/// approved runs a project's results come from, committed with the project. It
/// holds no value: each run's id, job, commit and approved receipt SHA-256.
const MANIFEST: &str = "manifest.json";
const MANIFEST_FORMAT: &str = "reg-run/results-manifest";
const MANIFEST_VERSION: u32 = 1;

#[derive(Debug, serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct Manifest {
    format: String,
    format_version: u32,
    /// Sorted by run, one entry each.
    runs: Vec<ManifestEntry>,
}

/// One installed run in `results/manifest.json`.
#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ManifestEntry {
    pub run: u64,
    pub job: String,
    pub commit: String,
    pub receipt_sha256: String,
}

impl ManifestEntry {
    fn valid(&self) -> bool {
        reg_core::is_slug(&self.job)
            && matches!(self.commit.len(), 40 | 64)
            && self
                .commit
                .bytes()
                .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
            && reg_core::is_sha256_hex(&self.receipt_sha256)
    }
}

/// The runs `results/manifest.json` records; none when it is missing.
///
/// # Errors
/// When it cannot be read or is not a valid manifest.
fn read_manifest(results: &Path) -> Result<Vec<ManifestEntry>, String> {
    let path = results.join(MANIFEST);
    let shown = path.display();
    let bytes = match fs::read(&path) {
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(Vec::new()),
        other => other.map_err(|e| format!("{shown}: {e}"))?,
    };
    let manifest: Manifest = serde_json::from_slice(&bytes).map_err(|e| format!("{shown}: {e}"))?;
    if manifest.format != MANIFEST_FORMAT || manifest.format_version != MANIFEST_VERSION {
        return Err(format!(
            "{shown}: not a {MANIFEST_FORMAT} version {MANIFEST_VERSION}"
        ));
    }
    if let Some(bad) = manifest.runs.iter().find(|r| !r.valid()) {
        return Err(format!("{shown}: run {} is not a valid entry", bad.run));
    }
    if !manifest.runs.is_sorted_by(|a, b| a.run < b.run) {
        return Err(format!("{shown}: the runs are not sorted, one entry each"));
    }
    Ok(manifest.runs)
}

/// Records `entry` in `results/manifest.json`, made if missing: in place of an
/// entry for the same run, sorted by run, written through a rename. A manifest
/// that already holds it is left as it is.
///
/// # Errors
/// When the manifest cannot be read, is not valid, or cannot be written.
fn record(results: &Path, entry: ManifestEntry) -> Result<(), String> {
    // Two `wait`s that finish together take turns, from the read to the rename:
    // neither loses the other's entry. The lock and the temporary file sit in
    // `results/.lock/`, a folder, which the project's `results/*/` ignores, so
    // neither is ever committed, even after a crash.
    let io = |e: std::io::Error| format!("{}: {e}", results.display());
    let private = results.join(".lock");
    fs::create_dir_all(&private).map_err(io)?;
    // A real folder, never a link: the lock and the temporary file stay here.
    if !fs::symlink_metadata(&private).is_ok_and(|m| m.is_dir()) {
        return Err(format!(
            "{} is not a folder (a symlink, say): remove it",
            private.display()
        ));
    }
    let lock = fs::OpenOptions::new()
        .create(true)
        .truncate(false)
        .write(true)
        .open(private.join("manifest"))
        .map_err(io)?;
    lock.lock().map_err(io)?;
    let mut runs = read_manifest(results)?;
    if runs.contains(&entry) {
        return Ok(());
    }
    runs.retain(|r| r.run != entry.run);
    runs.push(entry);
    runs.sort_by_key(|r| r.run);
    let manifest = Manifest {
        format: MANIFEST_FORMAT.to_owned(),
        format_version: MANIFEST_VERSION,
        runs,
    };
    let mut bytes = serde_json::to_vec_pretty(&manifest).map_err(|e| e.to_string())?;
    bytes.push(b'\n');
    // This process's own temporary file, made new: a file or link already at its
    // path (a crash's leftover) is removed, never written through.
    let tmp = private.join(format!("manifest.json.tmp-{}", std::process::id()));
    let write = || -> std::io::Result<()> {
        match fs::remove_file(&tmp) {
            Err(e) if e.kind() != std::io::ErrorKind::NotFound => return Err(e),
            _ => {}
        }
        let mut file = fs::OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(&tmp)?;
        std::io::Write::write_all(&mut file, &bytes)?;
        fs::rename(&tmp, results.join(MANIFEST))
    };
    write().map_err(|e| {
        let _ = fs::remove_file(&tmp);
        format!("{}: {e}", results.join(MANIFEST).display())
    })
}

/// A status answer that is not the closed contract.
#[derive(Debug, PartialEq, Eq)]
pub struct InvalidAnswer;

/// A status answer as the contract has it: no other field.
#[derive(serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct StatusAnswer {
    status_version: u32,
    status: Status,
    #[serde(default)]
    message: Option<String>,
    #[serde(default)]
    findings: Option<Vec<Value>>,
    #[serde(default)]
    files: Option<Vec<Value>>,
    #[serde(default)]
    mismatch: Option<Value>,
    #[serde(default)]
    wait_reason: Option<Value>,
    #[serde(default)]
    cache: Option<Value>,
    #[serde(default)]
    job_started: Option<bool>,
}

/// Each entry a JSON object, read as `T`: serde would also read one from a
/// positional array.
fn objects<T: serde::de::DeserializeOwned>(list: Vec<Value>) -> Result<Vec<T>, InvalidAnswer> {
    if !list.iter().all(Value::is_object) {
        return Err(InvalidAnswer);
    }
    list.into_iter()
        .map(serde_json::from_value)
        .collect::<Result<_, _>>()
        .map_err(|_| InvalidAnswer)
}

/// A status answer's status and details, checked as a whole: the closed answer of
/// [`crate::status::STATUS_VERSION`]; a message only as a short slug past the job
/// ([`Status::may_carry_message`]); findings (none when absent) only on a
/// `gate_refused:*`, each a closed JSON object, well-formed ([`gate::well_formed`]);
/// file sizes only beside them ([`gate::sizes_well_formed`]); a mismatch only on
/// `gate_config_mismatch`, well-formed ([`Mismatch::well_formed`]); a store only
/// well-formed ([`CacheUse::well_formed`]), saying who had it only once the job can
/// have it; `job_started` only on `interrupted`. Anything else is [`InvalidAnswer`],
/// never the payload.
fn status_answer(body: Value) -> Result<(Status, Details), InvalidAnswer> {
    let answer: StatusAnswer = serde_json::from_value(body).map_err(|_| InvalidAnswer)?;
    if answer.status_version != crate::status::STATUS_VERSION {
        return Err(InvalidAnswer);
    }
    let message = answer.message;
    if let Some(m) = &message
        && !(answer.status.may_carry_message() && is_message(m))
    {
        return Err(InvalidAnswer);
    }
    let refused = matches!(answer.status, Status::GateRefused(_));
    let findings = match answer.findings {
        None => Vec::new(),
        Some(list) => {
            let list = objects(list)?;
            if !(refused && gate::well_formed(&list)) {
                return Err(InvalidAnswer);
            }
            list
        }
    };
    let files = match answer.files {
        None => Vec::new(),
        Some(list) => {
            let list: Vec<FileSize> = objects(list)?;
            if !(refused && gate::sizes_well_formed(&findings, Some(&list))) {
                return Err(InvalidAnswer);
            }
            list
        }
    };
    let mismatch = match answer.mismatch {
        None => None,
        Some(m) => {
            let [m]: [Mismatch; 1] = objects(vec![m])?.try_into().map_err(|_| InvalidAnswer)?;
            if !(answer.status == Status::GateConfigMismatch && m.well_formed()) {
                return Err(InvalidAnswer);
            }
            Some(Box::new(m))
        }
    };
    let wait_reason = match answer.wait_reason {
        None => None,
        Some(w) => {
            let [w]: [WaitReason; 1] = objects(vec![w])?.try_into().map_err(|_| InvalidAnswer)?;
            if !(answer.status == Status::Queued && w.well_formed()) {
                return Err(InvalidAnswer);
            }
            Some(Box::new(w))
        }
    };
    let cache = match answer.cache {
        None => None,
        Some(c) => {
            // serde would also read the tagged `earlier` from a positional array.
            let tagged = c.get("earlier").is_none_or(Value::is_object);
            let [c]: [CacheUse; 1] = objects(vec![c])?.try_into().map_err(|_| InvalidAnswer)?;
            let early = c.earlier.is_some() && answer.status.before_the_job();
            if !(tagged && c.well_formed() && !early) {
                return Err(InvalidAnswer);
            }
            Some(Box::new(c))
        }
    };
    if answer.job_started.is_some() && answer.status != Status::Interrupted {
        return Err(InvalidAnswer);
    }
    Ok((
        answer.status,
        Details {
            cache,
            job_started: answer.job_started,
            message,
            findings,
            files,
            mismatch,
            wait_reason,
        },
    ))
}
