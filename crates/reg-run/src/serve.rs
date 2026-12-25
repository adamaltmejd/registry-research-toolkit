//! `reg-run serve` (DESIGN.md, "Humans" and "Code in"): the runner's HTTP on a Unix
//! socket, the engine on its own thread, and the config reloaded on `SIGHUP`.
//!
//! The human socket takes a laptop session's credential on every request
//! (`crate::sessions`): its human token as `Authorization: Bearer` (the CLI), a
//! browser session's `SameSite=Strict` cookie (set by `POST /login` for a one-time
//! code), or on `/git/*` only, its git token as the password of `Authorization: Basic`
//! (git's credential helper, `reg-run credential`). The git token reaches nothing
//! else, and a decision (start approval, approve, reject, note) takes a browser
//! session only. Host is checked on every request, and Origin on every browser
//! request. Identity is the socket's peer.

use std::collections::HashMap;
use std::fmt::Write as _;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use axum::Router;
use axum::body::{Body, Bytes};
use axum::extract::connect_info::Connected;
use axum::extract::rejection::PathRejection;
use axum::extract::{
    ConnectInfo, DefaultBodyLimit, Extension, Form, FromRequestParts, Path as UrlPath, Query,
    Request, State,
};
use axum::http::request::Parts;
use axum::http::{HeaderMap, Method, StatusCode, header};
use axum::middleware::{self, Next};
use axum::response::{Html, IntoResponse, Redirect, Response};
use axum::routing::{any, delete, get, post};
use axum::serve::IncomingStream;
use serde::Deserialize;
use tokio::net::UnixListener;

use crate::api::{MAX_WAIT, Note, Releases, RunStatus, Submission, Submitted};
use crate::config::{Config, GateBinary};
use crate::engine::{Engine, HoldMode, HoldOutcome, HoldRefused, Refused, SyncFailed, View};
use crate::fsx;
use crate::protocol::{
    COMMIT_HEADER, JOB_HEADER, PROTOCOL_HEADER, RECEIPT_HEADER, RUNNER_PROTOCOL, VERSION,
    VERSION_HEADER,
};
use crate::repo::ROLE_VAR;
use crate::sessions::{GATE_REQUEST, REFUSED, Sessions, control_socket, gate_answer};
use crate::status::{self, CacheUse, STATUS_VERSION, Status};
use crate::store::{Role, Run, Size, Store, Submitter};

/// The longest socket path every platform takes (`sun_path` less its end).
const MAX_SOCKET_PATH: usize = 103;
/// A git request or response, in memory. `simplify:` buffered, not streamed;
/// stream them if a project's repository nears this size.
const MAX_GIT_BYTES: usize = 256 << 20;
/// The user name `reg-run credential` gives git; its password is the git token.
pub const GIT_USER: &str = "reg-run";
/// The name a browser reaches the human port by, the only one `/login` and the
/// cookie work on; the CLI and git use `127.0.0.1`. A `*.localhost` name is loopback
/// in the browsers, and its host-only cookie never goes to a server on `127.0.0.1`'s
/// other ports (cookies ignore the port). `simplify:` set to `"127.0.0.1"` if a
/// browser the toolkit supports does not keep a cookie for it (the Mac check).
pub const BROWSER_HOST: &str = "reg-run.localhost";
/// The headers on every answer of the human socket (DESIGN.md, "Humans"): no script
/// and no framing, the pages' inline style kept, nothing sniffed or cached.
const PAGE_POLICY: &str = "default-src 'self'; style-src 'self' 'unsafe-inline'; script-src 'none'; frame-ancestors 'none'";
/// A raw log: nothing in it may run.
const LOG_POLICY: &str = "default-src 'none'; frame-ancestors 'none'";
/// The login answer's one script: it replaces itself with the run list, so Back
/// does not post the code again.
const LOGIN_SCRIPT: &str = "location.replace(\"/\")";
/// How often a held status request looks again.
const POLL: Duration = Duration::from_millis(200);
/// How long a hold request waits for the running runs to end.
const HOLD_WAIT: Duration = Duration::from_secs(55);

/// The human socket's path in the state folder.
#[must_use]
pub fn human_socket(state: &Path) -> PathBuf {
    state.join("sockets/human.sock")
}

/// The agent socket's path: the only one the agent route forwards to. It takes no
/// token; what it serves is the agent API.
#[must_use]
pub fn agent_socket(state: &Path) -> PathBuf {
    state.join("sockets/agent.sock")
}

#[derive(Clone)]
struct App {
    engine: Arc<Engine>,
    sessions: Arc<Sessions>,
    role: Role,
}

/// What let a request on the human socket in ([`human_guard`]).
#[derive(Clone)]
enum Credential {
    /// A laptop session's human token: the session's id.
    Cli(String),
    Browser,
}

/// A decision's extractor: only a browser session makes one (an accident guard: a
/// holder of the human token can still log a browser in). The human token is
/// `403 browser_session_required`.
struct FromBrowser;

impl<S: Send + Sync> FromRequestParts<S> for FromBrowser {
    type Rejection = Response;

    fn from_request_parts(
        parts: &mut Parts,
        _: &S,
    ) -> impl Future<Output = Result<Self, Response>> + Send {
        std::future::ready(match parts.extensions.get::<Credential>() {
            Some(Credential::Browser) => Ok(FromBrowser),
            _ => Err(refuse(StatusCode::FORBIDDEN, "browser_session_required")),
        })
    }
}

/// The connecting account, from the socket's peer credentials.
#[derive(Clone, Debug)]
struct Peer {
    uid: Option<u32>,
}

impl Connected<IncomingStream<'_, UnixListener>> for Peer {
    fn connect_info(stream: IncomingStream<'_, UnixListener>) -> Self {
        Peer {
            uid: stream.io().peer_cred().ok().map(|c| c.uid()),
        }
    }
}

fn account(peer: &Peer) -> String {
    peer.uid
        .and_then(|uid| nix::unistd::User::from_uid(uid.into()).ok().flatten())
        .map_or_else(|| "unknown".to_owned(), |u| u.name)
}

/// A socket, a stale one from an earlier runner unlinked first: this runner owns
/// the folder.
fn bind(socket: &Path) -> Result<UnixListener, String> {
    if socket.as_os_str().len() > MAX_SOCKET_PATH {
        return Err(format!(
            "{}: a socket path must stay under {MAX_SOCKET_PATH} bytes: move state",
            socket.display()
        ));
    }
    let _ = std::fs::remove_file(socket);
    UnixListener::bind(socket).map_err(|e| format!("{}: {e}", socket.display()))
}

/// Runs the runner until it is stopped.
///
/// # Errors
/// What stopped it from starting.
pub fn serve(config_path: &Path) -> Result<(), String> {
    let config = Config::load(config_path)?;
    let exe = std::env::current_exe().map_err(|e| format!("the runner's path: {e}"))?;
    let engine =
        Arc::new(Engine::new(config, exe).map_err(|e| format!("starting the runner: {e}"))?);
    let sessions = Arc::new(Sessions::open(&engine.store.root)?);
    let runtime = tokio::runtime::Runtime::new().map_err(|e| e.to_string())?;
    runtime.block_on(async move {
        let human_path = human_socket(&engine.store.root);
        let agent_path = agent_socket(&engine.store.root);
        let control_path = control_socket(&engine.store.root);
        // The control socket mints credentials: its folder must be the runner's alone.
        let folder = control_path.parent().unwrap_or(Path::new("."));
        let shown = folder.display();
        if !fsx::private_dir(folder).map_err(|e| format!("{shown}: {e}"))? {
            return Err(format!(
                "{shown} must be a folder of the runner's account that no other account can enter: `chmod 700 {shown}`"
            ));
        }
        // The human socket last: its presence says the runner is up.
        let control = bind(&control_path)?;
        let agent = bind(&agent_path)?;
        let human = bind(&human_path)?;
        // Never a token: under systemd this output goes to the journal, which keeps it.
        println!("reg-run: human socket {}", human_path.display());
        println!("reg-run: agent socket {}", agent_path.display());
        println!(
            "reg-run: `reg-run connect <server>` on a laptop logs a browser in; `reg-run session list` lists the sessions"
        );
        warn_without_linger();
        let ticking = engine.clone();
        std::thread::spawn(move || ticking.run_forever());
        let tending = engine.clone();
        std::thread::spawn(move || tending.tend_stores_forever());
        tokio::spawn(reload_on_hangup(engine.clone(), config_path.to_owned()));
        tokio::spawn(answer_control(control, engine.clone(), sessions.clone()));
        let app = |role| App {
            engine: engine.clone(),
            sessions: sessions.clone(),
            role,
        };
        let agents = axum::serve(
            agent,
            agent_router(app(Role::Agent)).into_make_service_with_connect_info::<Peer>(),
        );
        let humans = axum::serve(
            human,
            human_router(app(Role::Human)).into_make_service_with_connect_info::<Peer>(),
        );
        tokio::select! {
            r = agents => r,
            r = humans => r,
        }
        .map_err(|e| e.to_string())
    })
}

/// Warns at start when systemd runs here and the account's Linger is off: a
/// `systemd --user` runner then stops at logout, as `inactive (dead)`, which
/// `Restart=on-failure` does not catch. Linger's mark is a file named for the
/// account (what `loginctl enable-linger` writes).
fn warn_without_linger() {
    if !Path::new("/run/systemd/system").exists() {
        return;
    }
    let Ok(Some(user)) = nix::unistd::User::from_uid(nix::unistd::getuid()) else {
        return;
    };
    if !Path::new("/var/lib/systemd/linger")
        .join(&user.name)
        .exists()
    {
        eprintln!(
            "reg-run: systemd Linger is off for {0}: a `systemd --user` runner stops at logout. \
             Turn it on with `loginctl enable-linger {0}`",
            user.name
        );
    }
}

/// The control socket (`crate::sessions`): one request line per connection, one
/// answer line. Only the runner's account reaches the socket's folder, nothing
/// forwards it, and a peer of any other account is refused all the same.
async fn answer_control(control: UnixListener, engine: Arc<Engine>, sessions: Arc<Sessions>) {
    use tokio::io::{AsyncBufReadExt as _, AsyncReadExt as _, AsyncWriteExt as _};
    let me = nix::unistd::geteuid().as_raw();
    loop {
        let Ok((mut stream, _)) = control.accept().await else {
            continue;
        };
        if stream.peer_cred().map(|c| c.uid()).ok() != Some(me) {
            let _ = stream
                .write_all(format!("{REFUSED}not the runner's account\n").as_bytes())
                .await;
            continue;
        }
        let (engine, sessions) = (engine.clone(), sessions.clone());
        tokio::spawn(async move {
            let (read, mut write) = stream.into_split();
            let mut line = String::new();
            let mut read = tokio::io::BufReader::new(read).take(256);
            let reading = read.read_line(&mut line);
            if !matches!(
                tokio::time::timeout(Duration::from_secs(10), reading).await,
                Ok(Ok(_))
            ) {
                return;
            }
            let Some(line) = line.strip_suffix('\n') else {
                return;
            };
            let line = line.to_owned();
            // The gate of the config in memory: a refused reload leaves it.
            let answer = if line == GATE_REQUEST {
                gate_answer(&engine.config().gate)
            } else {
                tokio::task::spawn_blocking(move || sessions.answer(&line))
                    .await
                    .unwrap_or_else(|_| format!("{REFUSED}runner_error"))
            };
            let _ = write.write_all(format!("{answer}\n").as_bytes()).await;
        });
    }
}

async fn reload_on_hangup(engine: Arc<Engine>, path: PathBuf) {
    use tokio::signal::unix::{SignalKind, signal};
    let Ok(mut hangup) = signal(SignalKind::hangup()) else {
        return;
    };
    while hangup.recv().await.is_some() {
        match Config::load(&path).and_then(|c| engine.reload(c)) {
            Ok(()) => println!("reg-run: config reloaded"),
            Err(e) => eprintln!("reg-run: config not reloaded, the running one stays: {e}"),
        }
    }
}

fn human_router(app: App) -> Router {
    Router::new()
        .route("/", get(page_runs))
        .route("/runs", post(submit).get(needs_human))
        .route("/runs/{id}", get(run))
        .route("/runs/{id}/cancel", post(cancel))
        .route("/runs/{id}/start", get(page_start).post(approve_start))
        .route("/runs/{id}/start/reject", post(reject_start))
        .route("/runs/{id}/review", get(page_review))
        .route("/runs/{id}/approve", post(approve))
        .route("/runs/{id}/reject", post(reject))
        .route("/runs/{id}/release", get(release))
        .route("/runs/{id}/log", get(logs))
        .route("/runs/{id}/note", get(note).post(set_note))
        .route("/projects/{project}/releases", get(releases))
        .route("/projects/{project}/stores", get(page_stores))
        .route(
            "/projects/{project}/stores/{cache}/delete",
            get(page_delete_store).post(delete_store),
        )
        .route(
            "/projects/{project}/environment",
            get(environment).post(sync),
        )
        .route(
            "/git-dependencies/{name}/commits/{commit}",
            get(dependency_commit),
        )
        .route("/hold", get(hold_status).post(hold))
        .route("/hold/{id}", delete(release_hold))
        .route("/login/code", post(login_code))
        .route(
            "/git/{*path}",
            any(git).layer(DefaultBodyLimit::max(MAX_GIT_BYTES)),
        )
        .route_layer(middleware::from_fn_with_state(app.clone(), human_guard))
        .route("/login", post(login))
        .layer(middleware::map_response(page_headers))
        .layer(middleware::map_response(stamp))
        .with_state(app)
}

/// [`PAGE_POLICY`] and its companions on every human answer, where the handler set
/// none of its own.
async fn page_headers(mut response: Response) -> Response {
    let headers = response.headers_mut();
    for (name, value) in [
        (header::CONTENT_SECURITY_POLICY, PAGE_POLICY),
        (header::X_FRAME_OPTIONS, "DENY"),
        (header::X_CONTENT_TYPE_OPTIONS, "nosniff"),
    ] {
        if !headers.contains_key(&name) {
            headers.insert(name, header::HeaderValue::from_static(value));
        }
    }
    // Always, over git's own `no-cache`: no human answer is kept.
    headers.insert(
        header::CACHE_CONTROL,
        header::HeaderValue::from_static("no-store"),
    );
    response
}

/// The agent API (`crate::api`): submit, a run's status, cancelling its own run, an
/// approved release, a note, the release index, git. No page or approval.
fn agent_router(app: App) -> Router {
    Router::new()
        .route("/runs", post(submit))
        .route("/runs/{id}", get(run_status))
        .route("/runs/{id}/cancel", post(cancel))
        .route("/runs/{id}/release", get(release))
        .route("/runs/{id}/note", get(note))
        .route("/projects/{project}/releases", get(releases))
        .route(
            "/git/{*path}",
            any(git).layer(DefaultBodyLimit::max(MAX_GIT_BYTES)),
        )
        .route_layer(middleware::from_fn(agent_guard))
        .layer(middleware::map_response(stamp))
        .with_state(app)
}

/// Whether a request's `Reg-Run-Protocol` is this runner's; a request without one
/// passes unless `required`.
fn same_protocol(headers: &HeaderMap, required: bool) -> bool {
    match headers.get(PROTOCOL_HEADER) {
        None => !required,
        Some(v) => v.to_str().ok().and_then(|v| v.parse::<u32>().ok()) == Some(RUNNER_PROTOCOL),
    }
}

/// Every answer, a refusal included, names this runner's protocol and release, so
/// a client tells a mismatch from any other answer.
async fn stamp(mut response: Response) -> Response {
    let headers = response.headers_mut();
    headers.insert(PROTOCOL_HEADER, header::HeaderValue::from(RUNNER_PROTOCOL));
    headers.insert(VERSION_HEADER, header::HeaderValue::from_static(VERSION));
    response
}

/// The agent socket serves no browser: a request with an Origin, or a Host that
/// is not loopback, is refused. Every route but git's serves `reg-run` alone, so a
/// request without this runner's protocol is refused: a stale client never slips
/// past the check.
async fn agent_guard(req: Request, next: Next) -> Response {
    // A loopback Host, as the agent route gives it: a rebound name is refused.
    if host_named(req.headers(), &["localhost", "127.0.0.1", "[::1]"]).is_none() {
        return refuse(StatusCode::BAD_REQUEST, "bad_host");
    }
    if req.headers().contains_key(header::ORIGIN) {
        return refuse(StatusCode::FORBIDDEN, "bad_origin");
    }
    if !req.uri().path().starts_with("/git/") && !same_protocol(req.headers(), true) {
        return refuse(StatusCode::CONFLICT, "version_mismatch");
    }
    next.run(req).await
}

/// A fixed error: a code, never text from a run.
fn refuse(status: StatusCode, code: &'static str) -> Response {
    (status, axum::Json(serde_json::json!({ "error": code }))).into_response()
}

/// The browser session cookie's name for this Host. Cookies ignore the port, so
/// runners relayed to different ports each keep their own, not one overwriting the
/// other.
fn cookie_name(host: &str) -> String {
    let port = host.rsplit_once(':').map_or("80", |(_, p)| p);
    format!("reg_run_session_{port}")
}

/// The Host a forward to the human socket gives: loopback, or [`BROWSER_HOST`], where
/// the browser logs in.
fn human_host(headers: &HeaderMap) -> Option<String> {
    host_named(headers, &["localhost", "127.0.0.1", "[::1]", BROWSER_HOST])
}

/// The Host, when it is one of `names` at any port (a number, as `cookie_name` uses
/// it).
fn host_named(headers: &HeaderMap, names: &[&str]) -> Option<String> {
    let host = headers.get(header::HOST)?.to_str().ok()?;
    let name = match host.rsplit_once(':') {
        Some((n, port)) => port.parse::<u16>().ok().map(|_| n)?,
        None => host,
    };
    names.contains(&name).then(|| host.to_owned())
}

/// Whether `host` (as [`human_host`] gives it) is the browser's name.
fn browser_host(host: &str) -> bool {
    host.rsplit_once(':').map_or(host, |(n, _)| n) == BROWSER_HOST
}

/// The answer that makes git ask its credential helper.
fn ask_git() -> Response {
    let mut response = refuse(StatusCode::UNAUTHORIZED, "unauthorized");
    response.headers_mut().insert(
        header::WWW_AUTHENTICATE,
        header::HeaderValue::from_static("Basic realm=\"reg-run\""),
    );
    response
}

/// Header `name`'s one value, `None` when absent; `Err` when sent twice or not
/// readable text, which a guard refuses rather than reads as absent.
fn one_header<'a>(headers: &'a HeaderMap, name: &str) -> Result<Option<&'a str>, ()> {
    let mut values = headers.get_all(name).iter();
    let first = values
        .next()
        .map(|v| v.to_str().map_err(|_| ()))
        .transpose()?;
    if values.next().is_some() {
        return Err(());
    }
    Ok(first)
}

/// The human socket's guard: Host, the protocol, Origin and `Sec-Fetch-Site` on every
/// request; then the credential, by route. `/git/*` takes the git token as `Basic`
/// and nothing else. Elsewhere the human token as `Bearer` or a browser session's
/// cookie on [`BROWSER_HOST`]; the git token is `403 git_only` (a browser may cache a
/// `Basic` credential, so it never reaches a page). No live credential is `401`,
/// which stops `connect`; a live one outside its scope is `403`, which does not.
async fn human_guard(State(app): State<App>, mut req: Request, next: Next) -> Response {
    let headers = req.headers();
    let Some(host) = human_host(headers) else {
        return refuse(StatusCode::BAD_REQUEST, "bad_host");
    };
    // The CLI names its protocol; a browser and git send none.
    if !same_protocol(headers, false) {
        return refuse(StatusCode::CONFLICT, "version_mismatch");
    }
    let (Ok(origin), Ok(site)) = (
        one_header(headers, header::ORIGIN.as_str()),
        one_header(headers, "sec-fetch-site"),
    ) else {
        return refuse(StatusCode::FORBIDDEN, "bad_origin");
    };
    if origin.is_some_and(|o| o != format!("http://{host}")) {
        return refuse(StatusCode::FORBIDDEN, "bad_origin");
    }
    // Port-sensitive, unlike SameSite: another local port's page is `same-site`.
    let write = !matches!(*req.method(), Method::GET | Method::HEAD);
    if write && site.is_some_and(|s| s != "same-origin") {
        return refuse(StatusCode::FORBIDDEN, "bad_origin");
    }
    let authorization = headers
        .get(header::AUTHORIZATION)
        .and_then(|v| v.to_str().ok());
    let basic = authorization
        .and_then(|v| v.strip_prefix("Basic "))
        .and_then(crate::upstream::unbase64)
        .and_then(|b| String::from_utf8(b).ok())
        .and_then(|b| Some(b.strip_prefix(GIT_USER)?.strip_prefix(':')?.to_owned()));
    let git_token = basic.as_deref().is_some_and(|t| app.sessions.git(t));
    if req.uri().path().starts_with("/git/") {
        return if git_token {
            next.run(req).await
        } else {
            ask_git()
        };
    }
    let credential = if let Some(token) = authorization.and_then(|v| v.strip_prefix("Bearer ")) {
        match app.sessions.human(token) {
            Some(session) => Credential::Cli(session),
            None if app.sessions.git(token) => return refuse(StatusCode::FORBIDDEN, "git_only"),
            None => return unauthorized(headers, &host),
        }
    } else if git_token {
        return refuse(StatusCode::FORBIDDEN, "git_only");
    } else {
        let prefix = format!("{}=", cookie_name(&host));
        let cookie = headers
            .get_all(header::COOKIE)
            .iter()
            .filter_map(|v| v.to_str().ok())
            .flat_map(|v| v.split(';'))
            .find_map(|c| c.trim().strip_prefix(&prefix).map(str::to_owned));
        match cookie {
            Some(id) if browser_host(&host) && app.sessions.browser(&id).is_some() => {
                // A browser's write carries its Origin.
                if write && origin.is_none() {
                    return refuse(StatusCode::FORBIDDEN, "bad_origin");
                }
                Credential::Browser
            }
            _ => return unauthorized(headers, &host),
        }
    };
    req.extensions_mut().insert(credential);
    next.run(req).await
}

/// `POST /login/code` with the human token: a one-time login code for a browser
/// (`connect`'s login page, `reg-run open`), good for a minute.
async fn login_code(
    State(app): State<App>,
    Extension(credential): Extension<Credential>,
) -> Response {
    let Credential::Cli(session) = credential else {
        return refuse(StatusCode::FORBIDDEN, "human_token_required");
    };
    match tokio::task::spawn_blocking(move || app.sessions.code(&session)).await {
        Ok(Ok(Some(code))) => axum::Json(serde_json::json!({ "code": code })).into_response(),
        Ok(Ok(None)) => refuse(StatusCode::TOO_MANY_REQUESTS, "too_many_codes"),
        _ => refuse(StatusCode::INTERNAL_SERVER_ERROR, "runner_error"),
    }
}

#[derive(Deserialize)]
struct Login {
    code: String,
}

/// `POST /login`, a login page's form: the code burnt, a new browser session as the
/// cookie, never a value the page chose. Only on [`BROWSER_HOST`], from the page's
/// `file://` (Origin `null`) or this origin; the code guards it, so it skips
/// `Sec-Fetch-Site` (a `file://` POST is cross-site). A used or expired code leaves
/// an existing cookie alone.
async fn login(State(app): State<App>, headers: HeaderMap, Form(form): Form<Login>) -> Response {
    let Some(host) = human_host(&headers).filter(|h| browser_host(h)) else {
        return refuse(StatusCode::BAD_REQUEST, "bad_host");
    };
    let Ok(origin) = one_header(&headers, header::ORIGIN.as_str()) else {
        return refuse(StatusCode::FORBIDDEN, "bad_origin");
    };
    if !origin.is_some_and(|o| o == "null" || o == format!("http://{host}")) {
        return refuse(StatusCode::FORBIDDEN, "bad_origin");
    }
    let logged_in = tokio::task::spawn_blocking(move || app.sessions.login(&form.code)).await;
    let (browser, max_age) = match logged_in {
        Ok(Ok(Some(new))) => new,
        Ok(Err(e)) => {
            eprintln!("reg-run: a browser login: sessions.json: {e}");
            return refuse(StatusCode::INTERNAL_SERVER_ERROR, "runner_error");
        }
        Err(_) => {
            eprintln!("reg-run: a browser login stopped");
            return refuse(StatusCode::INTERNAL_SERVER_ERROR, "runner_error");
        }
        Ok(Ok(None)) => return (
            StatusCode::UNAUTHORIZED,
            Html(
                "<!doctype html>\n<html lang=\"en\"><head><meta charset=\"utf-8\"><title>Not logged in</title></head>\n\
                 <body><h1>This login link is used up</h1>\n<p>A login page logs in one browser, \
                 within a minute. On the laptop, <code>reg-run open &lt;server&gt;</code> makes a \
                 new one while <code>reg-run connect</code> runs.</p>\n</body></html>\n",
            ),
        )
            .into_response(),
    };
    let cookie = format!(
        "{}={browser}; HttpOnly; SameSite=Strict; Path=/; Max-Age={max_age}",
        cookie_name(&host)
    );
    let digest = reg_core::unhex(&reg_core::sha256_hex(LOGIN_SCRIPT)).unwrap_or_default();
    let policy = format!(
        "default-src 'none'; script-src 'sha256-{}'; frame-ancestors 'none'",
        crate::upstream::base64(&digest)
    );
    // Not a redirect: one that follows the cross-site `file://` POST is still
    // cross-site, and the browser withholds the Strict cookie from it. This page's
    // own navigation is same-site.
    (
        [(header::SET_COOKIE, cookie), (header::CONTENT_SECURITY_POLICY, policy)],
        Html(format!(
            "<!doctype html>\n<html lang=\"en\"><head><meta charset=\"utf-8\"><title>reg-run</title>\n\
             <noscript><meta http-equiv=\"refresh\" content=\"0; url=/\"></noscript></head>\n\
             <body><script>{LOGIN_SCRIPT}</script><a href=\"/\">Continue</a></body></html>\n"
        )),
    )
        .into_response()
}

async fn submit(
    State(app): State<App>,
    ConnectInfo(peer): ConnectInfo<Peer>,
    body: Bytes,
) -> Response {
    let Ok(s) = serde_json::from_slice::<Submission>(&body) else {
        return refuse(StatusCode::BAD_REQUEST, "bad_request");
    };
    let submitter = Submitter {
        role: app.role,
        user: account(&peer),
    };
    let engine = app.engine.clone();
    let outcome = tokio::task::spawn_blocking(move || {
        engine.submit(&s.project, &s.branch, &s.job, s.cache.as_deref(), submitter)
    })
    .await;
    match outcome {
        Ok(Ok((id, commit))) => axum::Json(Submitted { id, commit }).into_response(),
        Ok(Err(Refused::UnknownProject)) => refuse(StatusCode::NOT_FOUND, "unknown_project"),
        Ok(Err(Refused::OverBudget)) => refuse(StatusCode::UNPROCESSABLE_ENTITY, "over_budget"),
        Ok(Err(Refused::BadCache)) => refuse(StatusCode::UNPROCESSABLE_ENTITY, "bad_cache"),
        Ok(Err(Refused::NotRecorded)) | Err(_) => {
            refuse(StatusCode::INTERNAL_SERVER_ERROR, "runner_error")
        }
    }
}

/// A run id from the path: anything else is no such run, a fixed code (axum's
/// own rejection would be text).
fn run_id(path: Result<UrlPath<String>, PathRejection>) -> Option<u64> {
    path.ok()?.0.parse().ok()
}

/// A run's status, held up to `wait` seconds and answered as soon as it changes
/// (`simplify:` polled every [`POLL`]; a notification if many agents wait).
async fn run_status(
    State(app): State<App>,
    id: Result<UrlPath<String>, PathRejection>,
    Query(query): Query<HashMap<String, String>>,
) -> Response {
    let Some(id) = run_id(id) else {
        return refuse(StatusCode::NOT_FOUND, "unknown_run");
    };
    let wait = match query.get("wait").map(|w| w.parse::<u64>()) {
        None => 0,
        Some(Ok(wait)) if wait <= MAX_WAIT => wait,
        Some(_) => return refuse(StatusCode::BAD_REQUEST, "bad_request"),
    };
    let Some(first) = app.engine.watched(id) else {
        return refuse(StatusCode::NOT_FOUND, "unknown_run");
    };
    let deadline = tokio::time::Instant::now() + Duration::from_secs(wait);
    let mut current = first.clone();
    while current == first && tokio::time::Instant::now() < deadline {
        tokio::time::sleep(POLL).await;
        current = app.engine.watched(id).unwrap_or_else(|| first.clone());
    }
    // The status, its message, findings and wait reason from one snapshot.
    let Some((run, wait_reason)) = app.engine.run_with_wait(id) else {
        return refuse(StatusCode::NOT_FOUND, "unknown_run");
    };
    // Only what the agent cannot know: a name it set, or who had the store. A status
    // from before the job names nobody, `gate_config_mismatch` after it too.
    let cache = run
        .cache_use()
        .map(|mut c| {
            c.earlier = c.earlier.filter(|_| !run.status.before_the_job());
            c
        })
        .filter(|c| c.set_at_submit || c.earlier.is_some());
    axum::Json(RunStatus {
        status_version: STATUS_VERSION,
        cache,
        job_started: run.job_started,
        status: run.status,
        message: run.message,
        files: run.findings.as_ref().and_then(|r| r.files.clone()),
        findings: run.findings.map(|r| r.findings),
        mismatch: run.mismatch,
        wait_reason,
    })
    .into_response()
}

/// The runs that wait for a human, for `reg-run connect` (the human socket only).
async fn needs_human(State(app): State<App>) -> Response {
    let runs: Vec<serde_json::Value> = app
        .engine
        .runs()
        .values()
        .filter(|r| r.status.needs_human())
        .map(|r| {
            serde_json::json!({ "id": r.id, "project": r.project, "job": r.job, "status": r.status })
        })
        .collect();
    axum::Json(serde_json::json!({ "runs": runs })).into_response()
}

/// A human's note on a failed or rejected run.
async fn note(State(app): State<App>, id: Result<UrlPath<String>, PathRejection>) -> Response {
    let Some(run) = run_id(id).and_then(|id| app.engine.run(id)) else {
        return refuse(StatusCode::NOT_FOUND, "unknown_run");
    };
    axum::Json(Note { note: run.note }).into_response()
}

/// The project's approved releases, in approval order.
async fn releases(
    State(app): State<App>,
    project: Result<UrlPath<String>, PathRejection>,
) -> Response {
    let Some(UrlPath(project)) = project
        .ok()
        .filter(|p| app.engine.config().projects.contains_key(&p.0))
    else {
        return refuse(StatusCode::NOT_FOUND, "unknown_project");
    };
    axum::Json(Releases {
        releases: app.engine.releases(&project),
    })
    .into_response()
}

/// The note form's fields: the note, and the confirmation that it holds no
/// values.
#[derive(Deserialize)]
struct NoteForm {
    #[serde(default)]
    note: String,
    #[serde(default)]
    confirm: Option<String>,
    /// The second confirmation, needed only when the note holds a number shaped
    /// like a personal identity number.
    #[serde(default)]
    identifier_ok: Option<String>,
}

/// The longest note, in characters.
const MAX_NOTE: usize = 2000;

/// A note as the form gives it: `None` when empty; refused when unconfirmed or
/// too long.
fn checked_note(form: &NoteForm) -> Result<Option<String>, &'static str> {
    let note = form.note.trim();
    if note.is_empty() {
        return Ok(None);
    }
    if note.chars().count() > MAX_NOTE {
        return Err("note_too_long");
    }
    // A checkbox sends `on`; anything else is no confirmation.
    let ticked = |field: &Option<String>| field.as_deref() == Some("on");
    if !ticked(&form.confirm) {
        return Err("note_not_confirmed");
    }
    // The gate's own identifier scan: a shape is flagged, and passes only on a
    // second, explicit confirmation.
    if reg_core::identifier_shape(note) && !ticked(&form.identifier_ok) {
        return Err("note_identifier_shape");
    }
    Ok(Some(note.to_owned()))
}

/// The note form, shared by the note page and the rejection: the rule, the text
/// and the confirmation.
fn note_fields() -> &'static str {
    "<p><strong>No values.</strong> The note goes to the agent. Write no figure, count, \
     identifier, name or anything read from the run's output or logs: say what to fix, \
     not what the data holds.</p>\n\
     <p><textarea name=\"note\" rows=\"4\" cols=\"80\" style=\"max-width:100%\" maxlength=\"2000\"></textarea></p>\n\
     <p><label><input type=\"checkbox\" name=\"confirm\"> The note holds no values</label></p>\n\
     <p><label><input type=\"checkbox\" name=\"identifier_ok\"> Any number in it shaped like a \
     personal identity number is not one</label></p>\n"
}

/// A Unix time as UTC, `YYYY-MM-DD HH:MM:SS`.
pub(crate) fn utc(secs: u64) -> String {
    let secs = i64::try_from(secs).unwrap_or(i64::MAX);
    let (day, s) = (secs.div_euclid(86_400), secs.rem_euclid(86_400));
    format!(
        "{} {:02}:{:02}:{:02}",
        reg_core::issue::iso_day(day),
        s / 3600,
        s / 60 % 60,
        s % 60
    )
}

/// Whether a request is a browser's page view, by its `Accept`.
fn wants_html(headers: &HeaderMap) -> bool {
    headers
        .get(header::ACCEPT)
        .and_then(|v| v.to_str().ok())
        .is_some_and(|a| a.contains("text/html"))
}

/// `GET /runs/{id}` on the human socket: the run page for a browser, the status
/// for the CLI.
async fn run(
    state: State<App>,
    headers: HeaderMap,
    id: Result<UrlPath<String>, PathRejection>,
    query: Query<HashMap<String, String>>,
) -> Response {
    if wants_html(&headers) {
        page_run(state, id)
    } else {
        run_status(state, id, query).await
    }
}

/// The run page (DESIGN.md, "Humans"): the run, its status history, what to do
/// next, a refusal's gate findings, a link to its logs, and the note to the agent.
fn page_run(State(app): State<App>, id: Result<UrlPath<String>, PathRejection>) -> Response {
    let Some((run, wait_reason)) = run_id(id).and_then(|id| app.engine.run_with_wait(id)) else {
        return refuse(StatusCode::NOT_FOUND, "unknown_run");
    };
    let id = run.id;
    let mut links = String::from("<a href=\"/\">Runs</a>");
    if run.commit.is_some() {
        let _ = write!(links, " · <a href=\"/runs/{id}/start\">Commit and diff</a>");
    }
    if run.sealed.is_some() {
        let _ = write!(links, " · <a href=\"/runs/{id}/review\">Review</a>");
    }
    let mut history = String::new();
    for change in &run.history {
        let _ = writeln!(
            history,
            "<tr><td>{}</td><td>{} UTC</td></tr>",
            change.status,
            utc(change.at)
        );
    }
    let live = matches!(
        run.status,
        Status::Queued | Status::Running | Status::AwaitingStartApproval
    );
    let log_command = if live {
        format!("<code>reg-run log -f {id}</code> follows it")
    } else {
        format!("<code>reg-run log {id}</code> prints it")
    };
    let mut findings = gated_under(&run);
    findings.push_str(&gate_section(&run));
    let live = &app.engine.config().gate;
    if run.status == Status::AwaitingReview && !crate::engine::gated_by(&run, live) {
        findings.push_str(&gate_changed(&run, live));
    }
    let logs = match app.engine.store.log_files(id) {
        Ok(files) if files.is_empty() => "<p>No log yet, or retention removed it.</p>".to_owned(),
        Ok(files) => {
            let names: Vec<_> = files
                .iter()
                .map(|(n, _)| format!("<code>{}</code>", escape(n)))
                .collect();
            format!(
                "<p><a href=\"/runs/{id}/log\">The logs</a> ({}), as plain text.</p>\n",
                names.join(", ")
            )
        }
        Err(_) => "<p>The logs could not be read.</p>\n".to_owned(),
    };
    let note = if run.status.is_final() && run.status != Status::Approved {
        let current = run.note.as_deref().map_or_else(
            || "<p>No note yet.</p>".to_owned(),
            |n| format!("<p>The note now: <q>{}</q></p>", escape(n)),
        );
        format!(
            "<h2>A note for the agent</h2>\n{current}\n\
             <form method=\"post\" action=\"/runs/{id}/note\">\n{fields}<button>Save the note</button></form>\n",
            fields = note_fields(),
        )
    } else {
        String::new()
    };
    let wait_note = wait_reason
        .as_ref()
        .map_or_else(String::new, |w| format!(" ({})", escape(&w.describe())));
    let ended = job_ended(&run);
    let store = store_line(&app.engine.store, &run);
    let page = format!(
        "<!doctype html>\n<html lang=\"en\"><head><meta charset=\"utf-8\"><title>Run {id}</title></head>\n\
         <body><p>{links}</p>\n<h1>Run {id}: {job} of {project}</h1>\n\
         <p>Status: <strong>{status}</strong>{wait_note}. Commit <code>{commit}</code> of branch <code>{branch}</code>, \
         submitted by {user} ({role}).</p>\n{ended}{store}\
         <table>\n<tr><th>Status</th><th>Since</th></tr>\n{history}</table>\n\
         {findings}{note}\
         <h2>Log</h2>\n<p>A log can hold values, so it is for a human only, never the agent. \
         On the server {log_command}.</p>\n{logs}</body></html>\n",
        job = escape(&run.job),
        project = escape(&run.project),
        status = run.status,
        commit = escape(run.commit.as_deref().unwrap_or("none")),
        branch = escape(&run.branch),
        user = escape(&run.submitter.user),
        role = run.submitter.role.as_str(),
    );
    ([(header::CACHE_CONTROL, "no-store")], Html(page)).into_response()
}

/// A page's line on the run's store: its name, and who had it before.
fn cache_line(cache: Option<&CacheUse>) -> String {
    cache.map_or_else(String::new, |c| {
        format!("<p>The job's store: {}.</p>\n", escape(&c.describe()))
    })
}

/// The run page's lines on the store, its path included, which only a human sees.
fn store_line(store: &Store, run: &Run) -> String {
    let Some(cache) = run.cache_use() else {
        return String::new();
    };
    let path = store.cache(&run.project, &cache.name);
    format!(
        "{}<p>On the server: <code>{}</code>. <a href=\"/projects/{}/stores\">The project's stores</a>.</p>\n",
        cache_line(Some(&cache)),
        escape(&path.display().to_string()),
        escape(&run.project)
    )
}

/// The run page's line on how the job ended: its message, which the agent gets too,
/// and an exit code other than 0, which only this page shows.
fn job_ended(run: &Run) -> String {
    let message = run.message.as_deref().map(|m| {
        format!(
            "The job's message, which the agent gets too: <strong>{}</strong>.",
            escape(m)
        )
    });
    let code = run
        .exit_code
        .filter(|&c| c != 0)
        .map(|c| format!("The job exited with code {c}."));
    let interrupted = (run.status == Status::Interrupted)
        .then(|| format!("Interrupted: {}.", status::interrupted(run.job_started)));
    let line: Vec<String> = [message, code, interrupted].into_iter().flatten().collect();
    if line.is_empty() {
        return String::new();
    }
    format!("<p>{}</p>\n", line.join(" "))
}

/// The run page's line on the gate the run was started under: the gate, and each file's
/// source, name and version, so a reader knows whether the toolkit's stock file or
/// the server admin's own applied.
fn gated_under(run: &Run) -> String {
    let Some(g) = &run.gate else {
        return String::new();
    };
    let file = |kind: &str, used: Option<&crate::store::FileUsed>, sha: &str| match used {
        Some(u) if u.source == crate::config::Source::Stock => format!(
            "{kind} stock {} version {} (gate {})",
            escape(&u.name),
            u.version,
            escape(&g.version)
        ),
        Some(u) => format!(
            "{kind} the server's file {} version {}",
            escape(&u.name),
            u.version
        ),
        None => format!("{kind} <code>{}</code>", escape(sha)),
    };
    // The gate is chosen at the start, before the snapshot: "gated" only once it gave
    // a result, a seal or a refusal (its attempt count moves before it launches).
    let lead = if run.sealed.is_some() || matches!(run.status, Status::GateRefused(_)) {
        "Gated by"
    } else {
        "Gate selected for this run:"
    };
    format!(
        "<p>{lead} reg-export-gate {} under {}, and {}.</p>\n",
        escape(&g.version),
        file("schema", g.schema.as_ref(), &g.schema_sha256),
        file("policy", g.policy.as_ref(), &g.policy_sha256),
    )
}

/// The run page's gate section: a refusal's findings and sizes, the gate file that
/// is not the pinned one, or the environment to build. Never a value.
fn gate_section(run: &Run) -> String {
    let mut findings = String::new();
    if let Some(list) = run.findings.as_ref().map(|r| &r.findings) {
        findings.push_str(
            "<h2>The gate's findings</h2>\n<p>The agent's status carries these too: each is a \
             rule, and the file and column where the schema declares them (an undeclared one \
             by its position), never a value.</p>\n<table>\n<tr><th>Rule</th><th>File</th>\
             <th>Column</th><th>Position</th></tr>\n",
        );
        for f in list {
            let _ = writeln!(
                findings,
                "<tr><td><code>{}</code></td><td>{}</td><td>{}</td><td>{}</td></tr>",
                escape(&f.rule),
                escape(f.file.as_deref().unwrap_or_default()),
                escape(f.column.as_deref().unwrap_or_default()),
                f.position.map_or_default(|p| p.to_string()),
            );
        }
        findings.push_str("</table>\n");
        if let Some(files) = run.findings.as_ref().and_then(|r| r.files.as_ref()) {
            findings.push_str(
                "<p>The sizes the gate measured:</p>\n<table>\n<tr><th>File</th>\
                 <th>Staged bytes</th><th>Rows</th><th>Written bytes</th></tr>\n",
            );
            for f in files {
                let cell = |v: Option<u64>| v.map_or_default(|v| v.to_string());
                let _ = writeln!(
                    findings,
                    "<tr><td>{}</td><td>{}</td><td>{}</td><td>{}</td></tr>",
                    escape(&f.file),
                    cell(f.staged_bytes),
                    cell(f.rows),
                    cell(f.written_bytes),
                );
            }
            findings.push_str("</table>\n");
        }
    } else if let Some(text) =
        crate::project::explain(run.status, run.mismatch.as_ref(), &run.project, &run.branch)
    {
        let heading = if run.status == Status::EnvMissing {
            "The environment"
        } else {
            "The gate files"
        };
        let _ = write!(findings, "<h2>{heading}</h2>\n<p>{}</p>\n", escape(&text));
    } else if matches!(run.status, Status::GateRefused(_)) {
        findings.push_str(
            "<h2>The gate's findings</h2>\n<p>The gate's report could not be read: the log \
             below has the gate's output.</p>\n",
        );
    }
    findings
}

/// The answer to a request without a live credential: for a browser, a page that says how
/// to log in; for git and the CLI, the fixed code.
fn unauthorized(headers: &HeaderMap, host: &str) -> Response {
    if !wants_html(headers) {
        return refuse(StatusCode::UNAUTHORIZED, "unauthorized");
    }
    let port = host.rsplit_once(':').map_or("80", |(_, p)| p);
    let address = if browser_host(host) {
        String::new()
    } else {
        format!(
            " Browsers log in at <code>http://{BROWSER_HOST}:{}/</code>, not at this address.",
            escape(port)
        )
    };
    (
        StatusCode::UNAUTHORIZED,
        Html(format!(
            "<!doctype html>\n<html lang=\"en\"><head><meta charset=\"utf-8\"><title>Log in</title></head>\n\
             <body><h1>This browser is not logged in</h1>\n\
             <p>On the laptop, while <code>reg-run connect &lt;server&gt;</code> runs, \
             <code>reg-run open &lt;server&gt;</code> logs a browser in. A login ends when \
             <code>connect</code> stops, when the laptop starts a new <code>connect</code>, or \
             when <code>reg-run session revoke --all</code> runs on the server.{address}</p>\n\
             </body></html>\n",
        )),
    )
        .into_response()
}

async fn set_note(
    _: FromBrowser,
    State(app): State<App>,
    headers: HeaderMap,
    UrlPath(id): UrlPath<u64>,
    Form(form): Form<NoteForm>,
) -> Response {
    let result = checked_note(&form).and_then(|note| app.engine.set_note(id, note));
    decided(result, &headers)
}

/// A cancel: on the human socket of any run; on the agent socket only of a run
/// submitted there by the same account.
async fn cancel(
    State(app): State<App>,
    ConnectInfo(peer): ConnectInfo<Peer>,
    headers: HeaderMap,
    id: Result<UrlPath<String>, PathRejection>,
) -> Response {
    let Some(id) = run_id(id) else {
        return refuse(StatusCode::NOT_FOUND, "unknown_run");
    };
    let only = (app.role == Role::Agent).then(|| Submitter {
        role: Role::Agent,
        user: account(&peer),
    });
    decided(app.engine.cancel(id, only.as_ref()), &headers)
}

/// A human decision's answer: back to the run list for a browser, no body for the
/// CLI, or its fixed refusal.
fn decided(result: Result<(), &'static str>, headers: &HeaderMap) -> Response {
    match result {
        Ok(()) if headers.contains_key(header::ORIGIN) => Redirect::to("/").into_response(),
        Ok(()) => StatusCode::NO_CONTENT.into_response(),
        Err("unknown_run") => refuse(StatusCode::NOT_FOUND, "unknown_run"),
        Err("not_your_run") => refuse(StatusCode::FORBIDDEN, "not_your_run"),
        Err("runner_error") => refuse(StatusCode::INTERNAL_SERVER_ERROR, "runner_error"),
        // A browser's form gets a page to go back from; the CLI the fixed code.
        Err(code) if headers.contains_key(header::ORIGIN) => (
            StatusCode::CONFLICT,
            [(header::CACHE_CONTROL, "no-store")],
            Html(format!(
                "<!doctype html>\n<html lang=\"en\"><head><meta charset=\"utf-8\"><title>Not done</title></head>\n\
                 <body><p>Not done: <code>{code}</code>. {}</p><p><a href=\"/\">Runs</a></p></body></html>\n",
                refusal_text(code)
            )),
        )
            .into_response(),
        Err(code) => refuse(StatusCode::CONFLICT, code),
    }
}

/// What a human reads beside a refusal's code.
fn refusal_text(code: &str) -> &'static str {
    match code {
        "note_not_confirmed" => "Confirm that the note holds no values.",
        "note_too_long" => "A note is at most 2000 characters.",
        "note_identifier_shape" => {
            "The note holds a number shaped like a personal identity number. Take it out, \
             or confirm that it is not one."
        }
        "stale_receipt" => "The export changed since the page was shown: reload the review.",
        "store_in_use" => "A queued, awaiting-start or running run names this store.",
        "store_changed" => "A run has used the store since the page was shown: reload it.",
        "unknown_store" => "There is no such store now.",
        "not_a_reviewer" => "Your account is not a reviewer of this project.",
        "gate_changed" => {
            "The server's gate changed since this run was gated: it cannot be approved. \
             Resubmit the run; the run page names both gates."
        }
        _ => "Go back and reload the page.",
    }
}

/// What the run and review pages say of a run awaiting review that another gate
/// gated: both gates, and to resubmit.
fn gate_changed(run: &Run, live: &GateBinary) -> String {
    let (version, sha) = run.gate.as_ref().map_or(("none", "none"), |g| {
        (g.version.as_str(), g.binary_sha256.as_str())
    });
    format!(
        "<p><strong>The server's gate changed since this run was gated</strong> \
         (<code>gate_changed</code>). It was gated by reg-export-gate {} (<code>{}</code>); \
         the server now pins {} (<code>{}</code>). An export is reviewed and approved only \
         under the gate that gated it: resubmit the run. Pinning the old gate again \
         (<code>reg-run gate pin</code>) makes this run reviewable again.</p>\n",
        escape(version),
        escape(sha),
        escape(&live.version),
        escape(&live.sha256),
    )
}

async fn approve_start(
    _: FromBrowser,
    State(app): State<App>,
    headers: HeaderMap,
    UrlPath(id): UrlPath<u64>,
) -> Response {
    decided(app.engine.decide_start(id, true), &headers)
}

async fn reject_start(
    _: FromBrowser,
    State(app): State<App>,
    headers: HeaderMap,
    UrlPath(id): UrlPath<u64>,
) -> Response {
    decided(app.engine.decide_start(id, false), &headers)
}

/// The start-approval page: the run, where its branch is now, the paths the
/// snapshot leaves out, and the diff from the project's last commit that ran.
async fn page_start(State(app): State<App>, UrlPath(id): UrlPath<u64>) -> Response {
    let engine = app.engine.clone();
    let review = match tokio::task::spawn_blocking(move || engine.start_review(id)).await {
        Ok(Ok(review)) => review,
        Ok(Err("unknown_run")) => return refuse(StatusCode::NOT_FOUND, "unknown_run"),
        // No page, so no start: a review git could not give is never shown empty.
        _ => return refuse(StatusCode::INTERNAL_SERVER_ERROR, "review_failed"),
    };
    let run = &review.run;
    let commit = run.commit.as_deref().unwrap_or_default();
    let branch = match &review.branch_now {
        Some(now) if now == commit => "still points at this commit".to_owned(),
        Some(now) => format!("has moved to <code>{}</code>", escape(now)),
        None => "is gone".to_owned(),
    };
    let base = review.base.as_deref().map_or_else(
        || "every file: no run of this project has started yet".to_owned(),
        |b| {
            format!(
                "the project's last commit that ran, <code>{}</code>",
                escape(b)
            )
        },
    );
    let mut ignored = String::new();
    for path in &review.ignored {
        let _ = write!(ignored, "<li><code>{}</code></li>", escape(path));
    }
    if ignored.is_empty() {
        ignored.push_str("<li>none</li>");
    }
    let mut let_in = String::new();
    for path in &review.let_in {
        let _ = write!(let_in, "<li><code>{}</code></li>", escape(path));
    }
    if !let_in.is_empty() {
        let_in = format!(
            "<h2>Run now, left out before</h2>\n<p>An <code>export-ignore</code> change lets these in; their whole contents are at the end of the diff.</p>\n<ul>{let_in}</ul>\n"
        );
    }
    let truncated = if review.diff.truncated {
        "<p><strong>The diff is cut short here.</strong></p>"
    } else {
        ""
    };
    let decision = if run.status == Status::AwaitingStartApproval {
        format!(
            "<form method=\"post\" action=\"/runs/{id}/start\"><button>Start the run</button></form>\n\
             <form method=\"post\" action=\"/runs/{id}/start/reject\"><button>Reject</button></form>"
        )
    } else {
        format!("<p>Status: {}</p>", run.status)
    };
    let page = format!(
        "<!doctype html>\n<html lang=\"en\"><head><meta charset=\"utf-8\"><title>Run {id}: start</title></head>\n\
         <body><p><a href=\"/\">Runs</a></p>\n<h1>Run {id}: start {job} of {project}</h1>\n\
         <p>Submitted by {user} ({role}) at commit <code>{commit}</code> of branch <code>{branch_name}</code>, which {branch}.</p>\n\
         {store}{decision}\n<h2>Left out of the run (<code>export-ignore</code>)</h2>\n<ul>{ignored}</ul>\n\
         {let_in}<h2>Diff</h2>\n<p>From {base}.</p>\n<pre>{diff}</pre>\n{truncated}</body></html>\n",
        job = escape(&run.job),
        project = escape(&run.project),
        user = escape(&run.submitter.user),
        role = run.submitter.role.as_str(),
        commit = escape(commit),
        branch_name = escape(&run.branch),
        diff = escape(&review.diff.text),
        store = cache_line(review.cache.as_ref()),
    );
    ([(header::CACHE_CONTROL, "no-store")], Html(page)).into_response()
}

#[derive(Deserialize)]
struct Approve {
    receipt: String,
}

async fn approve(
    _: FromBrowser,
    State(app): State<App>,
    ConnectInfo(peer): ConnectInfo<Peer>,
    headers: HeaderMap,
    UrlPath(id): UrlPath<u64>,
    Form(form): Form<Approve>,
) -> Response {
    let engine = app.engine.clone();
    let by = account(&peer);
    let result = tokio::task::spawn_blocking(move || engine.approve(id, &by, &form.receipt))
        .await
        .unwrap_or(Err("runner_error"));
    decided(result, &headers)
}

async fn reject(
    _: FromBrowser,
    State(app): State<App>,
    ConnectInfo(peer): ConnectInfo<Peer>,
    headers: HeaderMap,
    UrlPath(id): UrlPath<u64>,
    Form(form): Form<NoteForm>,
) -> Response {
    let by = account(&peer);
    let result = checked_note(&form).and_then(|note| app.engine.reject(id, &by, note));
    decided(result, &headers)
}

/// The package, only once approved: the bytes reviewed, checked against the
/// approved receipt on the server first, with its SHA-256 in a header.
async fn release(State(app): State<App>, id: Result<UrlPath<String>, PathRejection>) -> Response {
    let Some(id) = run_id(id) else {
        return refuse(StatusCode::NOT_FOUND, "unknown_run");
    };
    let engine = app.engine.clone();
    match tokio::task::spawn_blocking(move || engine.release(id)).await {
        Ok(Ok((package, release))) => (
            [
                (header::CONTENT_TYPE, "application/x-tar".to_owned()),
                (header::CACHE_CONTROL, "no-store".to_owned()),
                (
                    header::HeaderName::from_static(RECEIPT_HEADER),
                    release.receipt_sha256,
                ),
                (header::HeaderName::from_static(JOB_HEADER), release.job),
                (
                    header::HeaderName::from_static(COMMIT_HEADER),
                    release.commit,
                ),
            ],
            package,
        )
            .into_response(),
        Ok(Err("unknown_run")) => refuse(StatusCode::NOT_FOUND, "unknown_run"),
        Ok(Err("not_approved")) => refuse(StatusCode::CONFLICT, "not_approved"),
        _ => refuse(StatusCode::INTERNAL_SERVER_ERROR, "package_mismatch"),
    }
}

/// A run's raw logs, for the human socket only, never cached.
async fn logs(State(app): State<App>, UrlPath(id): UrlPath<u64>) -> Response {
    match app.engine.store.logs(id) {
        Ok(text) => (
            [
                (header::CONTENT_TYPE, "text/plain; charset=utf-8"),
                (header::CACHE_CONTROL, "no-store"),
                (header::CONTENT_SECURITY_POLICY, LOG_POLICY),
            ],
            text,
        )
            .into_response(),
        Err(_) => refuse(StatusCode::NOT_FOUND, "unknown_run"),
    }
}

#[derive(Deserialize)]
struct ReviewQuery {
    #[serde(default)]
    flagged: Option<String>,
    /// The open table: its file's and its own place on the page, and the first row
    /// shown. Every other table is collapsed.
    #[serde(default)]
    file: Option<usize>,
    #[serde(default)]
    table: Option<usize>,
    #[serde(default)]
    start: Option<usize>,
    /// The baseline the paged-from page was ordered against: its receipt (or `none`)
    /// and whether it verified, as `<receipt>.<verified>`.
    #[serde(default)]
    baseline: Option<String>,
}

/// A rendered value: empty for null, the decimal string or number as it is.
fn cell(value: &serde_json::Value) -> String {
    match value {
        serde_json::Value::Null => String::new(),
        serde_json::Value::String(s) => escape(s),
        other => escape(&other.to_string()),
    }
}

/// One file of the rendered review: its heading, then the list of its tables (the
/// rows of one `table` value, in the order they first appear; the whole file when
/// it has no `table` column), each with its counts over every row: changed, new
/// (and removed, when there are any), flagged and suppressed, a flagged table
/// marked. Every table starts collapsed; its name links to its first page. "Flagged
/// only" lists the flagged tables. No script.
///
/// The file is `place` on the page in `review`, the gate's render. Its open table,
/// unless the baseline `moved` since the link, shows its rows in the gate's order
/// (flagged first, then changed, new and removed, then the rest, each in file
/// order), at most a page, with links to the rows before and after.
fn render_file(
    review: &serde_json::Value,
    place: usize,
    flagged_only: bool,
    moved: bool,
    baseline: &str,
) -> String {
    let file = &review["files"][place];
    let open = Some(&review["open"]).filter(|o| !moved && o["file"].as_u64() == Some(place as u64));
    let page_rows = usize::try_from(review["page_rows"].as_u64().unwrap_or(0)).unwrap_or(0);
    let empty = Vec::new();
    let columns = file["columns"].as_array().unwrap_or(&empty);
    let has_table = columns.iter().any(|c| c["name"] == "table");
    let mut html = format!(
        "<h2><code>{}</code>: {}, {} cells suppressed by the gate</h2>\n",
        cell(&file["name"]),
        cell(&file["status"]),
        cell(&file["suppressed"]),
    );
    let flagged_param = if flagged_only { "flagged=1&amp;" } else { "" };
    // The baseline goes with each table link: rows are ordered against it.
    let baseline = escape(baseline);
    let tables = file["tables"].as_array().unwrap_or(&empty);
    let mut list = String::new();
    for (number, table) in tables.iter().enumerate() {
        let count = |key: &str| table[key].as_u64().unwrap_or(0);
        let flagged = count("flagged");
        if flagged_only && flagged == 0 {
            continue;
        }
        let title = if has_table {
            match &table["table"] {
                serde_json::Value::Null => "<em>no table</em>".to_owned(),
                // A blank name is a table of its own and still needs a label to click.
                serde_json::Value::String(s) if s.is_empty() => {
                    "<em>empty table name</em>".to_owned()
                }
                serde_json::Value::String(s) if s.trim().is_empty() => {
                    "<em>blank table name</em>".to_owned()
                }
                value => format!("<code>{}</code>", cell(value)),
            }
        } else {
            "All rows".to_owned()
        };
        let removed = match count("removed") {
            0 => String::new(),
            n => format!(", {n} removed"),
        };
        let (mark, class) = if flagged > 0 {
            (" <span class=\"flag\">flagged</span>", " class=\"flagged\"")
        } else {
            ("", "")
        };
        let id = format!("t{place}-{number}");
        let base =
            format!("?{flagged_param}baseline={baseline}&amp;file={place}&amp;table={number}");
        let _ = write!(
            list,
            "<li id=\"{id}\"{class}><a href=\"{base}#{id}\">{title}</a>{mark}: {} rows, {} changed, {} new\
             {removed}, {flagged} flagged, {} suppressed",
            count("rows"),
            count("changed"),
            count("new"),
            count("suppressed"),
        );
        let opened = open.filter(|o| o["table"].as_u64() == Some(number as u64));
        if let Some(open) = opened {
            let rows = open["rows"].as_array().unwrap_or(&empty);
            let start = usize::try_from(open["start"].as_u64().unwrap_or(0)).unwrap_or(0);
            let total = usize::try_from(open["total"].as_u64().unwrap_or(0)).unwrap_or(0);
            let end = start + rows.len();
            list.push('\n');
            let nav = if total > page_rows {
                page_nav(&base, &id, start, end, total, page_rows)
            } else {
                String::new()
            };
            list.push_str(&nav);
            list.push_str("<div class=\"scroll\"><table>\n<tr><th>Row</th><th>Flags</th>");
            for column in columns {
                let _ = write!(list, "<th>{}</th>", cell(&column["name"]));
            }
            list.push_str("</tr>\n");
            for row in rows {
                list.push_str(&render_row(row, columns));
            }
            list.push_str("</table></div>\n");
            // Each support cell a suppression names, once: the rows refer to it
            // by number.
            let names = open["cells"].as_array().unwrap_or(&empty);
            if !names.is_empty() {
                list.push_str("<p>Small cells named above:");
                for (i, name) in names.iter().enumerate() {
                    let _ = write!(list, " {}. <code>{}</code>", i + 1, cell(name));
                }
                list.push_str("</p>\n");
            }
            list.push_str(&nav);
        }
        list.push_str("</li>\n");
    }
    if !list.is_empty() {
        let _ = write!(html, "<ul>\n{list}</ul>\n");
    }
    html
}

/// An open table's line: which rows it shows, and links to the rows before and
/// after (`base` is the table's query, `id` its anchor).
fn page_nav(
    base: &str,
    id: &str,
    start: usize,
    end: usize,
    total: usize,
    page_rows: usize,
) -> String {
    let link =
        |from: usize, text: &str| format!("<a href=\"{base}&amp;start={from}#{id}\">{text}</a>");
    let mut nav = format!(
        "<p>Rows {}–{end} of {total}: flagged first, then changed, new and removed.",
        start + 1
    );
    if start > 0 {
        let _ = write!(
            nav,
            " {}",
            link(start.saturating_sub(page_rows), "Previous")
        );
    }
    if end < total {
        let _ = write!(nav, " {}", link(end, "Next"));
    }
    nav.push_str("</p>\n");
    nav
}

/// One row of the rendered review ([`render_file`]).
fn render_row(row: &serde_json::Value, columns: &[serde_json::Value]) -> String {
    let empty = Vec::new();
    let status = row["status"].as_str().unwrap_or_default();
    // A row's flags, the pipeline's then the gate's, one pill each.
    let flag: String = row["flags"]
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(serde_json::Value::as_str)
        .map(|code| {
            if matches!(status, "changed" | "new") {
                format!("<strong class=\"flag strong\">{}</strong>", escape(code))
            } else {
                format!("<span class=\"flag\">{}</span>", escape(code))
            }
        })
        .collect();
    let mut html = format!(
        "<tr class=\"{}\"><td>{}</td><td>{flag}</td>",
        escape(status),
        escape(status)
    );
    let values = row.get("values").or_else(|| row.get("baseline_values"));
    let suppressed = row["suppressed"].as_array().unwrap_or(&empty);
    let changed = row["columns"].as_array().unwrap_or(&empty);
    for (i, column) in columns.iter().enumerate() {
        let name = &column["name"];
        let value = values.and_then(|v| v.get(i)).map_or_else(String::new, cell);
        let text = if let Some(s) = suppressed.iter().find(|s| s["column"] == *name) {
            // The support cell that reached a `cell_too_small` row, beside the
            // rule, by its number in the page's list.
            let at = s["cell"]
                .as_u64()
                .map_or_else(String::new, |i| format!(" (cell {})", i + 1));
            format!(
                "<mark title=\"suppressed by the gate: {}{at}\">suppressed</mark>",
                cell(&s["rule"])
            )
        } else if changed.contains(name) {
            let was = row["baseline_values"].get(i).map_or_else(String::new, cell);
            format!("<ins>{value}</ins> <del>{was}</del>")
        } else {
            value
        };
        let _ = write!(html, "<td>{text}</td>");
    }
    html.push_str("</tr>\n");
    html
}

/// What the export gate does not stop, listed on the review page for the approver.
const REVIEW_CHECKS: &str = "<p>Check before approving:</p>\n\
     <ul>\n\
     <li>Watch for figures that pin a group's exact N, especially across repeated exports \
     and partitions (a Total row beside all group means).</li>\n\
     <li>Read the text columns for ids and personal names; in a describe run they hold the \
     delivery's file and column names. On rows flagged <code>id_like_labels</code> read the \
     labels: they may be ids.</li>\n\
     <li>On a row flagged <code>dominance</code> one unit holds half the total or two hold \
     70%, so another contributor can estimate the largest one's value. Figures about firms or \
     other organisations: do not approve; have the pipeline merge the group or leave the \
     figure null, and run again. Figures about persons: a prompt to look, not a stop; approve \
     only if someone who knows the group could not tell who the largest person is, and have \
     small or local groups and sensitive outcomes merged. A variable that can be negative \
     gets no such flag from the gate, so read its means on small groups yourself.</li>\n\
     <li>A regression's intercept, a difference beside its control mean, or a term of a model \
     without an intercept, can give a group's mean the gate would suppress (1 or 2 persons with a non-zero value): check the group.</li>\n\
     <li>A row flagged <code>zero_contributors</code> has a figure that is not 0 where no \
     value is: check that a missing value was not filled with 0.</li>\n\
     <li>Look for a minimum, a maximum or a percentile outside quantiles.parquet, and for a \
     small share or an exact count given as a statistic (<code>small_share</code> flags only a \
     mean between 0 and 1, so not a percentage).</li>\n\
     <li>A weighted quantile can be one person's value where a few persons carry much of the \
     weight.</li>\n\
     <li>A Total row whose shown groups leave one out gives that group back by \
     subtraction.</li>\n\
     </ul>\n";

/// The review page (DESIGN.md, "Review"): the gate's rewritten tables as the
/// package would release them, the change against the baseline current now, the
/// gate's suppressions and the pipeline's flags, and the approval. A render the
/// gate refuses is a fixed error and offers no approval.
async fn page_review(
    State(app): State<App>,
    UrlPath(id): UrlPath<u64>,
    Query(q): Query<ReviewQuery>,
) -> Response {
    let Some(run) = app.engine.run(id) else {
        return refuse(StatusCode::NOT_FOUND, "unknown_run");
    };
    let view = View {
        flagged: q.flagged.is_some(),
        table: q.file.zip(q.table),
        start: q.start.unwrap_or(0),
    };
    let engine = app.engine.clone();
    let rendered = tokio::task::spawn_blocking(move || engine.render(id, &view))
        .await
        .unwrap_or(Err("render_failed"));
    let flagged_only = view.flagged;
    let body = match &rendered {
        Err("gate_changed") => gate_changed(&run, &app.engine.config().gate),
        Err(code) => format!(
            "<p><strong>The review cannot be shown</strong> (<code>{code}</code>): the runner's \
             sealed state or the server's gate files are wrong, not the project's code. The run \
             stays awaiting review.</p>\n"
        ),
        Ok(review) => {
            let baseline = match review.get("baseline").filter(|b| !b.is_null()) {
                None => "No approved release of this job on this branch or on main yet: the \
                         review is in full."
                    .to_owned(),
                Some(b) => format!(
                    "Compared with the latest approved release of this job on this branch, else \
                     on main: receipt <code>{}</code> \
                     (verified: {}, same schema: {}, same policy: {}).",
                    cell(&b["receipt"]),
                    b["verified"],
                    b["same_schema"],
                    b["same_policy"],
                ),
            };
            // The baseline a page was ordered against: its receipt and whether it verified.
            let compared = format!(
                "{}.{}",
                review["baseline"]["receipt"].as_str().unwrap_or("none"),
                review["baseline"]["verified"]
            );
            // A table asked for against another baseline is not opened: an approval since
            // may have reordered its rows.
            let moved = q.baseline.as_deref().is_some_and(|b| b != compared);
            let restarted = if moved {
                "<p><strong>The baseline changed since the last page</strong> (a release was \
                 approved): open a table again from the list.</p>\n"
            } else {
                ""
            };
            let mut html = format!(
                "<p>{baseline}</p>\n\
                 {REVIEW_CHECKS}\
                 {restarted}<p><a href=\"?flagged=1\">Flagged rows only</a> · \
                 <a href=\"?\">All rows</a></p>\n"
            );
            let files = review["files"].as_array().map_or(0, Vec::len);
            for place in 0..files {
                html.push_str(&render_file(review, place, flagged_only, moved, &compared));
            }
            if run.status == Status::AwaitingReview {
                let receipt = cell(&review["receipt"]);
                let _ = writeln!(
                    html,
                    "<form method=\"post\" action=\"/runs/{id}/approve\">\
                     <input type=\"hidden\" name=\"receipt\" value=\"{receipt}\">\
                     <button>Approve the whole package</button></form>",
                );
            }
            html
        }
    };
    // Rejecting needs no render: a run whose render is refused (a changed gate) can
    // still be rejected, so it does not wait for retention.
    let reject = if run.status == Status::AwaitingReview {
        format!(
            "<form method=\"post\" action=\"/runs/{id}/reject\">\n{fields}<button>Reject</button></form>\n",
            fields = note_fields(),
        )
    } else {
        String::new()
    };
    let page = format!(
        "<!doctype html>\n<html lang=\"en\"><head><meta charset=\"utf-8\"><title>Run {id}: review</title>\n\
         <style>.flag{{background:#fde68a;padding:0 .3em}}.flag.strong{{background:#f59e0b}}\
         tr.changed{{background:#eef}}tr.new{{background:#efe}}tr.removed{{background:#fee}}\
         td,th{{padding:.1em .5em;text-align:left}}.scroll{{overflow-x:auto}}</style></head>\n\
         <body><p><a href=\"/\">Runs</a> · <a href=\"/runs/{id}/start\">Commit and diff</a> · \
         <a href=\"/runs/{id}/log\">Logs</a></p>\n<h1>Run {id}: review {job} of {project}</h1>\n\
         <p>Status: {status}. Commit <code>{commit}</code> of branch <code>{branch}</code>.</p>\n{store}{body}{reject}</body></html>\n",
        store = cache_line(run.cache_use().as_ref()),
        job = escape(&run.job),
        project = escape(&run.project),
        status = run.status,
        commit = escape(run.commit.as_deref().unwrap_or_default()),
        branch = escape(&run.branch),
    );
    ([(header::CACHE_CONTROL, "no-store")], Html(page)).into_response()
}

#[derive(Deserialize)]
struct EnvQuery {
    #[serde(rename = "ref")]
    branch: String,
}

/// What `reg-run packages` shows before a sync (human socket only).
async fn environment(
    State(app): State<App>,
    UrlPath(project): UrlPath<String>,
    Query(q): Query<EnvQuery>,
) -> Response {
    let engine = app.engine.clone();
    match tokio::task::spawn_blocking(move || engine.environment(&project, &q.branch)).await {
        Ok(Ok(info)) => axum::Json(info).into_response(),
        Ok(Err(code)) => refuse(StatusCode::CONFLICT, code),
        Err(_) => refuse(StatusCode::INTERNAL_SERVER_ERROR, "runner_error"),
    }
}

/// Whether a git dependency's repository holds a commit (human socket only): 204,
/// or 404 `commit_not_found`.
async fn dependency_commit(
    State(app): State<App>,
    UrlPath((name, commit)): UrlPath<(String, String)>,
) -> Response {
    let engine = app.engine.clone();
    match tokio::task::spawn_blocking(move || engine.dependency_has(&name, &commit)).await {
        Ok(Ok(true)) => StatusCode::NO_CONTENT.into_response(),
        Ok(Ok(false)) => refuse(StatusCode::NOT_FOUND, "commit_not_found"),
        Ok(Err(code @ "bad_commit")) => refuse(StatusCode::BAD_REQUEST, code),
        Ok(Err(code)) => refuse(StatusCode::NOT_FOUND, code),
        Err(_) => refuse(StatusCode::INTERNAL_SERVER_ERROR, "runner_error"),
    }
}

#[derive(Deserialize, Default)]
#[serde(deny_unknown_fields)]
struct HoldRequest {
    /// The install's own hold, to renew it; none to take one.
    hold: Option<u64>,
    /// `wait` (default: hold the queue and wait until nothing runs), `if_idle` (hold
    /// only when nothing runs; else list running runs without holding), or `now`
    /// (install beside live runs with no queue hold).
    #[serde(default)]
    mode: HoldMode,
    /// The project and environment key this install is about to build, so a run
    /// needing it waits for the sync instead of ending `env_missing`.
    #[serde(default)]
    project: Option<String>,
    #[serde(default)]
    key: Option<String>,
}

/// Read-only list of running runs for `reg-run packages` before it opens its own
/// tunnel (human socket only).
async fn hold_status(State(app): State<App>) -> Response {
    axum::Json(serde_json::json!({ "running": app.engine.running_runs() })).into_response()
}

/// Takes or renews a package install's slot on the server (DESIGN.md, "Package
/// installs"): in `wait` mode holds the queue up to [`HOLD_WAIT`] until nothing
/// runs; in `if_idle` mode takes the queue hold only when nothing runs (else
/// lists the running runs without holding); in `now` mode takes the slot with no
/// queue hold. Another install's slot is refused (`held`), naming its account and
/// the seconds it lasts unrenewed.
async fn hold(
    State(app): State<App>,
    ConnectInfo(peer): ConnectInfo<Peer>,
    body: Bytes,
) -> Response {
    let holder = account(&peer);
    let request = if body.is_empty() {
        HoldRequest::default()
    } else {
        match serde_json::from_slice::<HoldRequest>(&body) {
            Ok(request) => request,
            Err(_) => return refuse(StatusCode::BAD_REQUEST, "bad_request"),
        }
    };
    let building = match (request.project, request.key) {
        (Some(project), Some(key)) => Some((project, key)),
        (None, None) => None,
        _ => return refuse(StatusCode::BAD_REQUEST, "bad_request"),
    };
    let deadline = tokio::time::Instant::now() + HOLD_WAIT;
    let mut id = request.hold;
    loop {
        match app.engine.hold(id, &holder, request.mode, building.clone()) {
            Err(HoldRefused::Error(code)) => return refuse(StatusCode::CONFLICT, code),
            Err(HoldRefused::Held {
                holder,
                seconds_left,
            }) => {
                let body = serde_json::json!({
                    "error": "held", "holder": holder, "seconds_left": seconds_left,
                });
                return (StatusCode::CONFLICT, axum::Json(body)).into_response();
            }
            Ok(HoldOutcome::Busy { running }) => {
                return axum::Json(serde_json::json!({
                    "idle": false,
                    "running": running,
                }))
                .into_response();
            }
            Ok(HoldOutcome::Held {
                id: held,
                idle,
                running,
            }) => {
                if idle || request.mode != HoldMode::Wait || tokio::time::Instant::now() >= deadline
                {
                    return axum::Json(serde_json::json!({
                        "hold": held,
                        "idle": idle,
                        "running": running,
                    }))
                    .into_response();
                }
                id = Some(held);
            }
        }
        tokio::time::sleep(POLL).await;
    }
}

async fn release_hold(State(app): State<App>, UrlPath(id): UrlPath<u64>) -> Response {
    app.engine.release_hold(id);
    StatusCode::NO_CONTENT.into_response()
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct SyncRequest {
    hold: u64,
    /// The commit and environment key the human reviewed.
    commit: String,
    key: String,
    /// The proxy address the sync uses: the laptop's, behind `ssh -R`.
    proxy: String,
}

/// Builds the environment the human reviewed, under the install's hold.
async fn sync(State(app): State<App>, UrlPath(project): UrlPath<String>, body: Bytes) -> Response {
    let Ok(req) = serde_json::from_slice::<SyncRequest>(&body) else {
        return refuse(StatusCode::BAD_REQUEST, "bad_request");
    };
    let engine = app.engine.clone();
    let built = tokio::task::spawn_blocking(move || {
        engine.sync(req.hold, &project, &req.commit, &req.key, &req.proxy)
    })
    .await;
    match built {
        Ok(Ok(key)) => axum::Json(serde_json::json!({ "key": key })).into_response(),
        // The human's own install: the sync's last lines say why.
        Ok(Err(SyncFailed {
            code,
            log: Some(log),
        })) => (
            StatusCode::CONFLICT,
            axum::Json(serde_json::json!({ "error": code, "log": log })),
        )
            .into_response(),
        Ok(Err(SyncFailed { code, .. })) => refuse(StatusCode::CONFLICT, code),
        Err(_) => refuse(StatusCode::INTERNAL_SERVER_ERROR, "runner_error"),
    }
}

fn escape(text: &str) -> String {
    let mut out = String::with_capacity(text.len());
    for c in text.chars() {
        match c {
            '&' => out.push_str("&amp;"),
            '<' => out.push_str("&lt;"),
            '>' => out.push_str("&gt;"),
            '"' => out.push_str("&quot;"),
            '\'' => out.push_str("&#39;"),
            c => out.push(c),
        }
    }
    out
}

/// The run list, newest first, with a cancel button where one applies.
async fn page_runs(State(app): State<App>) -> Response {
    let mut rows = String::new();
    for (run, wait_reason) in app.engine.runs_with_wait().into_iter().rev() {
        let commit = run.commit.as_deref().map_or("", |c| &c[..c.len().min(12)]);
        let mut action = String::new();
        if run.status == Status::AwaitingStartApproval {
            let _ = write!(
                action,
                "<a href=\"/runs/{}/start\">Review the start</a> ",
                run.id
            );
        }
        if run.sealed.is_some() {
            let _ = write!(action, "<a href=\"/runs/{}/review\">Review</a> ", run.id);
        }
        if matches!(
            run.status,
            Status::Queued | Status::Running | Status::AwaitingStartApproval
        ) {
            let _ = write!(
                action,
                "<form method=\"post\" action=\"/runs/{}/cancel\"><button>Cancel</button></form>",
                run.id
            );
        }
        let status = match &wait_reason {
            Some(w) => format!("{} ({})", run.status, escape(&w.describe())),
            None => run.status.to_string(),
        };
        let _ = writeln!(
            rows,
            "<tr><td><a href=\"/runs/{id}\">{id}</a></td><td>{}</td><td>{}</td><td>{}</td><td><code>{}</code></td><td>{}</td><td>{}</td><td>{}</td></tr>",
            escape(&run.project),
            escape(&run.job),
            escape(&run.branch),
            escape(commit),
            status,
            escape(&run.submitter.user),
            action,
            id = run.id,
        );
    }
    let stores: Vec<String> = app
        .engine
        .config()
        .projects
        .keys()
        .map(|p| format!("<a href=\"/projects/{0}/stores\">{0}</a>", escape(p)))
        .collect();
    let stores = stores.join(" · ");
    let page = format!(
        "<!doctype html>\n<html lang=\"en\"><head><meta charset=\"utf-8\"><title>reg-run</title></head>\n\
         <body><h1>Runs</h1>\n<p>Stores: {stores}</p>\n<table>\n<tr><th>Run</th><th>Project</th><th>Job</th><th>Branch</th>\
         <th>Commit</th><th>Status</th><th>Submitted by</th><th></th></tr>\n{rows}</table></body></html>\n"
    );
    ([(header::CACHE_CONTROL, "no-store")], Html(page)).into_response()
}

/// A Unix time's day, `YYYY-MM-DD` (UTC).
fn day(secs: u64) -> String {
    utc(secs).chars().take(10).collect()
}

/// A store's size, and when it was measured.
fn size_text(size: Option<Size>) -> String {
    let Some(size) = size else {
        return "not measured yet".to_owned();
    };
    let bytes = size
        .bytes
        .map_or_else(|| "could not be read".to_owned(), status::rounded_bytes);
    format!("{bytes}, measured {}", day(size.at))
}

/// The stores page (DESIGN.md, "Caches"): each store of a project, for a human only.
async fn page_stores(State(app): State<App>, UrlPath(project): UrlPath<String>) -> Response {
    let stores = match app.engine.stores(&project) {
        Ok(stores) => stores,
        Err("unknown_project") => return refuse(StatusCode::NOT_FOUND, "unknown_project"),
        Err(code) => return refuse(StatusCode::INTERNAL_SERVER_ERROR, code),
    };
    let mut rows = String::new();
    for row in &stores.rows {
        let last = row.last.as_ref().map_or_else(
            || "<td>none</td><td></td><td></td>".to_owned(),
            |(run, branch, at)| {
                format!(
                    "<td><a href=\"/runs/{run}\">{run}</a></td><td>{}</td><td>{}</td>",
                    escape(branch),
                    day(*at)
                )
            },
        );
        let removal = row.removes_at.map_or_else(
            || "only when you delete it".to_owned(),
            |at| format!("automatically on {}, if unused", day(at)),
        );
        let action = row.in_use.map_or_else(
            || {
                format!(
                    "<a href=\"/projects/{}/stores/{}/delete\">Delete</a>",
                    escape(&project),
                    escape(&row.name)
                )
            },
            |run| format!("in use by <a href=\"/runs/{run}\">run {run}</a>"),
        );
        let _ = writeln!(
            rows,
            "<tr><td><code>{}</code></td><td>{}</td>{last}<td>{removal}</td><td>{action}</td></tr>",
            escape(&row.name),
            size_text(row.size),
        );
    }
    let table = if stores.linked {
        "<p>The stores folder is a link: nothing is listed or removed through it.</p>\n".to_owned()
    } else if rows.is_empty() {
        "<p>No stores.</p>\n".to_owned()
    } else {
        format!(
            "<table>\n<tr><th>Cache</th><th>Size</th><th>Last run</th><th>Branch</th>\
             <th>Date</th><th>Removal</th><th></th></tr>\n{rows}</table>\n"
        )
    };
    let free = stores
        .free
        .map_or_else(|| "unknown".to_owned(), status::rounded_bytes);
    let page = format!(
        "<!doctype html>\n<html lang=\"en\"><head><meta charset=\"utf-8\"><title>Stores of {name}</title>\n\
         <style>td,th{{padding:.1em .6em;text-align:left;white-space:nowrap}}</style></head>\n\
         <body><p><a href=\"/\">Runs</a></p>\n<h1>Stores of {name}</h1>\n\
         <p>Free disk space: {free}. On the server: <code>{folder}</code>.</p>\n\
         <p>A store is removed automatically when only runs submitted with <code>--cache</code> \
         have used it and none has for {days} days. A store a job used through \
         <code>runner.toml</code> or its own name, or one copied, moved or renamed by hand, is removed \
         only when you delete it.</p>\n{table}</body></html>\n",
        name = escape(&project),
        folder = escape(&stores.folder.display().to_string()),
        days = app.engine.config().retention_days,
    );
    Html(page).into_response()
}

/// The confirmation a store's Delete asks for.
async fn page_delete_store(
    State(app): State<App>,
    UrlPath((project, cache)): UrlPath<(String, String)>,
) -> Response {
    let stores = match app.engine.stores(&project) {
        Ok(stores) => stores,
        Err("unknown_project") => return refuse(StatusCode::NOT_FOUND, "unknown_project"),
        Err(code) => return refuse(StatusCode::INTERNAL_SERVER_ERROR, code),
    };
    let Some(row) = stores.rows.iter().find(|r| r.name == cache) else {
        return refuse(StatusCode::NOT_FOUND, "unknown_store");
    };
    // The list says which run has it.
    if row.in_use.is_some() {
        return Redirect::to(&format!("/projects/{project}/stores")).into_response();
    }
    let last = row.last.as_ref().map_or_else(
        || "No run has used it.".to_owned(),
        |(run, branch, at)| {
            format!(
                "Last used by run {run} of branch <code>{}</code>, {} UTC.",
                escape(branch),
                utc(*at)
            )
        },
    );
    let (name, project) = (escape(&row.name), escape(&project));
    let page = format!(
        "<!doctype html>\n<html lang=\"en\"><head><meta charset=\"utf-8\"><title>Delete store {name}</title></head>\n\
         <body><p><a href=\"/projects/{project}/stores\">Stores of {project}</a></p>\n\
         <h1>Delete store <code>{name}</code> of {project}?</h1>\n\
         <p><code>{folder}</code></p>\n<p>Size: {size}. {last}</p>\n\
         <p><strong>This cannot be undone.</strong> The next run with this cache name computes \
         everything again. A store copied from this one computes again the files it still reads \
         here.</p>\n\
         <form method=\"post\"><input type=\"hidden\" name=\"last\" value=\"{seen}\">\
         <button>Delete the store</button></form>\n\
         <p><a href=\"/projects/{project}/stores\">Keep it</a></p></body></html>\n",
        folder = escape(&stores.folder.join(&row.name).display().to_string()),
        size = size_text(row.size),
        seen = row.last.as_ref().map_or(0, |l| l.0),
    );
    Html(page).into_response()
}

#[derive(Deserialize)]
struct DeleteStore {
    /// The last run the confirmation named, 0 for none.
    last: u64,
}

async fn delete_store(
    _: FromBrowser,
    State(app): State<App>,
    ConnectInfo(peer): ConnectInfo<Peer>,
    headers: HeaderMap,
    UrlPath((project, cache)): UrlPath<(String, String)>,
    Form(form): Form<DeleteStore>,
) -> Response {
    let by = account(&peer);
    match app.engine.delete_store(&project, &cache, form.last, &by) {
        Ok(()) => Redirect::to(&format!("/projects/{project}/stores")).into_response(),
        refused => decided(refused, &headers),
    }
}

/// `git http-backend` as CGI for `/git/<project>.git/...`, with the socket's role
/// for the hook. The project must be one the config names.
async fn git(State(app): State<App>, UrlPath(path): UrlPath<String>, req: Request) -> Response {
    let project = path.split('/').next().and_then(|p| p.strip_suffix(".git"));
    // A git dependency's repository is a human's: agents never reach it.
    let config = app.engine.config();
    let known = |p: &str| {
        config.projects.contains_key(p)
            || (app.role == Role::Human && config.git_dependencies.contains_key(p))
    };
    if !project.is_some_and(known) {
        return refuse(StatusCode::NOT_FOUND, "unknown_project");
    }
    let (parts, body) = req.into_parts();
    let Ok(body) = axum::body::to_bytes(body, MAX_GIT_BYTES).await else {
        return refuse(StatusCode::PAYLOAD_TOO_LARGE, "too_large");
    };
    let header_str = |name: &str| {
        parts
            .headers
            .get(name)
            .and_then(|v| v.to_str().ok())
            .unwrap_or_default()
            .to_owned()
    };
    let mut env: HashMap<&str, String> = HashMap::new();
    env.insert(
        "GIT_PROJECT_ROOT",
        app.engine.store.repos().display().to_string(),
    );
    env.insert("GIT_HTTP_EXPORT_ALL", "1".into());
    env.insert("PATH_INFO", format!("/{path}"));
    env.insert("REQUEST_METHOD", parts.method.to_string());
    env.insert(
        "QUERY_STRING",
        parts.uri.query().unwrap_or_default().to_owned(),
    );
    env.insert("CONTENT_TYPE", header_str("content-type"));
    env.insert("CONTENT_LENGTH", body.len().to_string());
    env.insert("HTTP_CONTENT_ENCODING", header_str("content-encoding"));
    env.insert("GIT_PROTOCOL", header_str("git-protocol"));
    env.insert(ROLE_VAR, app.role.as_str().to_owned());
    env.insert("PATH", std::env::var("PATH").unwrap_or_default());
    let output = async {
        use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
        let mut child = tokio::process::Command::new("git")
            .arg("http-backend")
            .env_clear()
            .envs(&env)
            .stdin(std::process::Stdio::piped())
            .stdout(std::process::Stdio::piped())
            .stderr(std::process::Stdio::null())
            .spawn()?;
        let mut stdin = child.stdin.take().expect("piped");
        let writer = tokio::spawn(async move {
            let _ = stdin.write_all(&body).await;
        });
        // Read at most the cap, plus one byte to tell a response over it.
        let mut out = Vec::new();
        let cap = u64::try_from(MAX_GIT_BYTES).unwrap_or(u64::MAX) + 1;
        let stdout = child.stdout.take().expect("piped");
        stdout.take(cap).read_to_end(&mut out).await?;
        if out.len() > MAX_GIT_BYTES {
            let _ = child.kill().await;
            return Err(std::io::Error::other("too large"));
        }
        child.wait().await?;
        let _ = writer.await;
        std::io::Result::Ok(out)
    }
    .await;
    match output {
        Ok(out) => cgi_response(&out),
        Err(_) => refuse(StatusCode::INTERNAL_SERVER_ERROR, "runner_error"),
    }
}

/// A CGI response: header lines, a blank line, the body.
fn cgi_response(out: &[u8]) -> Response {
    let split = out
        .windows(4)
        .position(|w| w == b"\r\n\r\n")
        .map(|i| (i, i + 4))
        .or_else(|| {
            out.windows(2)
                .position(|w| w == b"\n\n")
                .map(|i| (i, i + 2))
        });
    let Some((end, body)) = split else {
        return refuse(StatusCode::BAD_GATEWAY, "runner_error");
    };
    let mut response = Response::new(Body::from(out[body..].to_vec()));
    for line in String::from_utf8_lossy(&out[..end]).lines() {
        let Some((name, value)) = line.split_once(':') else {
            continue;
        };
        let value = value.trim();
        if name.eq_ignore_ascii_case("status") {
            let code = value.split(' ').next().and_then(|c| c.parse().ok());
            if let Some(code) = code.and_then(|c| StatusCode::from_u16(c).ok()) {
                *response.status_mut() = code;
            }
        } else if let (Ok(name), Ok(value)) = (
            header::HeaderName::from_bytes(name.as_bytes()),
            header::HeaderValue::from_str(value),
        ) {
            response.headers_mut().append(name, value);
        }
    }
    response
}
