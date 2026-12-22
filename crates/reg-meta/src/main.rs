//! `reg-meta`: the server, no query CLI (`crates/DESIGN.md`, "Agent and web interface").
//!
//! ```text
//! reg-meta serve --db DIR --port N [--host ADDR] [--public-host HOST]
//!                [--write-limit N] [--mmap-size BYTES] [--catalog NAME] [--feedback]
//! reg-meta --version
//! ```
//!
//! `serve` admits `DIR/reg_meta.db`. `--catalog NAME` additionally admits its pinned
//! `DIR/reg_meta_NAME.db` holdings partner; the default `global` opens the base only.
//! It serves every registered operation and download, `/openapi.json` and MCP at
//! `/mcp` on `--host` (default 127.0.0.1); `/mcp` admits the `Host` header
//! `--public-host` besides the loopback names. With `REG_META_EDGE_TOKEN` set, every
//! route but `GET /healthz` refuses a request whose `x-edge-token` header does not
//! carry it (`limit.rs`). `/mcp` and every POST share one rate limit per client
//! address, keyed with the edge token (`limit.rs`): `--write-limit` tokens (default
//! 60), refilled one a second. `--mmap-size` sets each SQLite connection's
//! `PRAGMA mmap_size` (default 2 GiB, `reg_catalog::DEFAULT_MMAP_SIZE`; 0 disables
//! memory-mapping). Once bound, `serve` prints `listening on ADDR:PORT` on stderr,
//! the port the kernel chose under `--port 0`. A refusal prints the error document on
//! stderr and exits with the code's status. `REG_META_CATALOG_SHA256`, when set, is
//! the base catalog's digest that pair admission checks the partner's pin against
//! instead of hashing the file. `--feedback`, or `REG_META_FEEDBACK=1`, adds the MCP
//! tool `feedback` and the web form's `POST /api/feedback` (`feedback.rs`), and
//! `context` then answers `feedback: true`; `REG_META_FEEDBACK` is otherwise unset or `0`.
//! Concurrent operations are bounded (`lanes.rs`).

mod feedback;
mod lanes;
mod limit;
mod mcp;
mod usage;
mod validator;

use std::convert::Infallible;
use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::path::PathBuf;
use std::sync::Arc;

use axum::Router;
use axum::body::Bytes;
use axum::extract::{DefaultBodyLimit, Path, Query, State};
use axum::http::{HeaderMap, HeaderValue, StatusCode, header};
use axum::middleware::from_fn_with_state;
use axum::response::{IntoResponse, Response};
use axum::routing::{MethodRouter, get, post};
use reg_catalog::ops::{self, Cache, Download, Meta, Operation, Param, Raw, Run, Server, body};
use reg_catalog::{Catalog, DEFAULT_MMAP_SIZE, Error};
use serde_json::{Value, json};
use tokio::sync::{Semaphore, SemaphorePermit};

use crate::feedback::Feedback;
use crate::limit::Limits;
use crate::usage::Usage;
use crate::validator::Validators;

const VERSION: &str = env!("CARGO_PKG_VERSION");

struct Args {
    db: PathBuf,
    catalog: String,
    mmap_size: i64,
    port: u16,
    host: IpAddr,
    public_host: Option<String>,
    write_limit: u64,
    feedback: bool,
}

fn parse_args(mut args: impl Iterator<Item = String>) -> Result<Args, Error> {
    if args.next().as_deref() != Some("serve") {
        return Err(Error::invalid_parameter("mode"));
    }
    let (mut db, mut port, mut catalog) = (None, None, None);
    let (mut host, mut public_host, mut write_limit, mut mmap_size) = (None, None, None, None);
    let mut feedback = false;
    while let Some(flag) = args.next() {
        if flag == "--feedback" {
            feedback = true;
            continue;
        }
        let slot = match flag.as_str() {
            "--db" => &mut db,
            "--catalog" => &mut catalog,
            "--port" => &mut port,
            "--host" => &mut host,
            "--public-host" => &mut public_host,
            "--write-limit" => &mut write_limit,
            "--mmap-size" => &mut mmap_size,
            _ => return Err(Error::invalid_parameter(&flag)),
        };
        *slot = Some(args.next().ok_or_else(|| Error::invalid_parameter(&flag))?);
    }
    Ok(Args {
        feedback,
        port: port
            .and_then(|p| p.parse().ok())
            .ok_or_else(|| Error::invalid_parameter("--port"))?,
        host: match host {
            Some(host) => host
                .parse()
                .map_err(|_| Error::invalid_parameter("--host"))?,
            None => Ipv4Addr::LOCALHOST.into(),
        },
        public_host,
        write_limit: match write_limit {
            Some(limit) => limit
                .parse()
                .ok()
                .filter(|&limit| limit > 0)
                .ok_or_else(|| Error::invalid_parameter("--write-limit"))?,
            None => limit::DEFAULT_BURST,
        },
        db: db.ok_or_else(|| Error::invalid_parameter("--db"))?.into(),
        catalog: catalog.unwrap_or_else(|| "global".to_owned()),
        mmap_size: match mmap_size {
            Some(bytes) => bytes
                .parse()
                .ok()
                .filter(|&bytes| bytes >= 0)
                .ok_or_else(|| Error::invalid_parameter("--mmap-size"))?,
            None => DEFAULT_MMAP_SIZE,
        },
    })
}

/// The base catalog's SHA-256 the image computed when it was built
/// (`reg_webapp/Dockerfile`); unset, pair admission hashes the catalog file at boot.
const CATALOG_SHA256_ENV: &str = "REG_META_CATALOG_SHA256";

/// [`CATALOG_SHA256_ENV`], refused unless 64 lowercase hex digits. Unlike the
/// validator's `REG_META_CONTENT_DIGEST` check (an assert), this is admission, so it
/// refuses with an error document and a stable exit code.
fn catalog_sha256() -> Result<Option<String>, Error> {
    let Ok(digest) = std::env::var(CATALOG_SHA256_ENV) else {
        return Ok(None);
    };
    if reg_core::is_sha256_hex(&digest) {
        Ok(Some(digest))
    } else {
        Err(Error::invalid_parameter(CATALOG_SHA256_ENV))
    }
}

/// Print the refusal's error document on stderr and exit with the code's status.
fn refuse(err: &Error) -> ! {
    eprintln!("{}", serde_json::to_string(err).expect("Error serializes"));
    std::process::exit(err.exit());
}

#[tokio::main]
async fn main() {
    // The release the binary was built in (`scripts/set-version.sh`); `0.0.0-dev` off a release.
    if std::env::args().skip(1).eq(["--version"]) {
        println!("reg-meta {VERSION}");
        return;
    }
    let args = parse_args(std::env::args().skip(1)).unwrap_or_else(|err| refuse(&err));
    let catalog_sha256 = catalog_sha256().unwrap_or_else(|err| refuse(&err));
    let feedback = feedback::enabled(args.feedback).unwrap_or_else(|err| refuse(&err));
    let catalog = Catalog::open_selected(
        &args.db,
        &args.catalog,
        args.mmap_size,
        catalog_sha256.as_deref(),
    )
    .unwrap_or_else(|err| refuse(&err));
    let mut server = Server::new(catalog, VERSION).unwrap_or_else(|err| refuse(&err));
    if feedback {
        server = server.with_feedback();
    }
    let server = Arc::new(server);
    let addr = (args.host, args.port).into();
    serve(server, addr, args.public_host, args.write_limit, feedback).await;
}

async fn serve(
    server: Arc<Server>,
    addr: SocketAddr,
    public_host: Option<String>,
    write_limit: u64,
    feedback: bool,
) {
    let openapi = ops::openapi(VERSION).to_json().expect("OpenAPI serializes");
    let limits = Limits::new(Arc::clone(&server), write_limit);
    let validators = Validators::new(&server);
    // A POST is behind the write limits, as `/mcp` is: the rate limit, then the cap.
    let write = |handler: MethodRouter<Arc<Server>>| -> MethodRouter<Arc<Server>> {
        handler
            .layer::<_, Infallible>(from_fn_with_state(Arc::clone(&limits), limit::guard))
            .layer(DefaultBodyLimit::max(body::MAX_BYTES))
    };
    // A GET is behind its validators, which can answer it without running it. A route
    // layer, so another method's 405 is not one of them.
    let read = |handler: MethodRouter<Arc<Server>>, cache: Cache| -> MethodRouter<Arc<Server>> {
        handler.route_layer(from_fn_with_state(
            (Arc::clone(&validators), cache),
            validator::guard,
        ))
    };
    let mut app = Router::new().route("/openapi.json", get(|| async move { json(openapi) }));
    for op in ops::all() {
        for &route in op.paths {
            let handler = if op.body().is_some() {
                write(post(move |state, query, body| {
                    submit(op, route, state, query, body)
                }))
            } else {
                read(
                    get(move |state, path, query| answer(op, route, state, path, query)),
                    op.cache,
                )
            };
            app = app.route(&axum_route(route), handler);
        }
    }
    for download in ops::downloads() {
        let handler = if download.body().is_some() {
            write(post(move |state, query, body| {
                submit_download(download, state, query, body)
            }))
        } else {
            read(
                get(move |state, path, query| fetch(download, state, path, query)),
                download.cache,
            )
        };
        app = app.route(&axum_route(download.path), handler);
    }
    if feedback {
        // The web form shares the write limits, then has a per-address limit
        // (`Limits::form`) and a day's cap (`feedback.rs`) of its own.
        let form = Feedback::form();
        let handler = post(
            move |State(server): State<Arc<Server>>, headers: HeaderMap, bytes: Bytes| {
                let form = Arc::clone(&form);
                let content_type = headers.get(header::CONTENT_TYPE).cloned();
                async move {
                    let content_type = content_type.as_ref().and_then(|v| v.to_str().ok());
                    form.submit(&server, content_type, &bytes)
                }
            },
        )
        .layer::<_, Infallible>(from_fn_with_state(
            Limits::form(Arc::clone(&server)),
            limit::guard,
        ));
        app = app.route(feedback::ROUTE, write(handler));
    }
    let tool = feedback.then(Feedback::tool);
    let app = app
        .with_state(Arc::clone(&server))
        .merge(mcp::router(server, public_host, Arc::clone(&limits), tool))
        .layer(axum::middleware::from_fn(usage::timing))
        // Outermost, so it also covers the fallback: an unknown path is refused, not 404.
        .layer(from_fn_with_state(limits, limit::edge))
        // After the lock, so outside it: Fly's health check calls the origin directly,
        // without the edge token. Listening means admitted, so 200 is ready.
        .route("/healthz", get(|| async { StatusCode::OK }));
    let listener = tokio::net::TcpListener::bind(addr)
        .await
        .expect("bind the port");
    // One stable line naming the bound address, so `--port 0` is usable: the
    // conformance harness (`ServerPool`) starts servers that way and reads the port
    // from this line (#1529).
    eprintln!(
        "listening on {}",
        listener.local_addr().expect("the bound address")
    );
    // The peer address keys the write rate limit of a request not proven to come
    // through the edge.
    axum::serve(
        listener,
        app.into_make_service_with_connect_info::<SocketAddr>(),
    )
    .await
    .expect("serve");
}

/// A response document: `{data, meta}` with status 200, or `{error, meta}` with the
/// code's status. HTTP and MCP send the same document.
struct Answer {
    status: StatusCode,
    body: Value,
    /// The operation's usage label, sent as [`usage::HEADER`].
    usage: Option<Usage>,
    /// The operation's place in its lane, held as long as this answer: over HTTP until
    /// the response body is serialized, over `/mcp` until the tool result is built,
    /// which rmcp serializes afterwards.
    _permit: Option<SemaphorePermit<'static>>,
}

impl Answer {
    fn new(server: &Server, result: Result<Value, Error>) -> Self {
        let meta = Meta::new(&server.catalog);
        let (status, key, value) = match result {
            Ok(data) => (StatusCode::OK, "data", data),
            Err(err) => (
                StatusCode::from_u16(err.status()).expect("catalogued status"),
                "error",
                json!(err),
            ),
        };
        // `value` is moved in: `json!` would deep-copy a large answer.
        let body = Value::Object(
            [(key.to_owned(), value), ("meta".to_owned(), json!(meta))]
                .into_iter()
                .collect(),
        );
        Self {
            status,
            body,
            usage: None,
            _permit: None,
        }
    }
}

impl IntoResponse for Answer {
    fn into_response(self) -> Response {
        let mut response = (self.status, json(self.body.to_string())).into_response();
        if let Some(usage) = self.usage {
            usage.insert(response.headers_mut());
        }
        response
    }
}

/// Answer a route's parameters with `run` on the blocking pool, once `lane` has room.
/// The permit goes with the work, so a request dropped while it runs does not free it
/// early, and comes back with the result.
async fn call<T: Send + 'static>(
    server: &Arc<Server>,
    lane: &'static Semaphore,
    params: Vec<&'static Param>,
    run: Run<T>,
    query: Vec<(String, String)>,
) -> (Result<T, Error>, SemaphorePermit<'static>) {
    let permit = lane.acquire().await.expect("a lane is never closed");
    let task = Arc::clone(server);
    tokio::task::spawn_blocking(move || (ops::call(&task, &params, run, &query), permit))
        .await
        .expect("operation task")
}

/// Answer `op` for the request's parameters, declared by `params`, with its usage
/// label; `mcp` when an MCP tool call asked.
async fn run(
    server: &Arc<Server>,
    op: &'static Operation,
    params: Vec<&'static Param>,
    query: Vec<(String, String)>,
    mcp: bool,
) -> Answer {
    let lane = lanes::of(op.name, &query);
    let (result, permit) = call(server, lane, params, op.run, query.clone()).await;
    let usage = Usage::of(op, &query, &result, mcp);
    Answer {
        usage: Some(usage),
        _permit: Some(permit),
        ..Answer::new(server, result)
    }
}

fn json(body: String) -> Response {
    ([(header::CONTENT_TYPE, "application/json")], body).into_response()
}

/// The edge worker's cache-generation parameter (`reg_webapp/edge/src/index.ts`):
/// part of the edge cache key, never an operation parameter.
const EDGE_VERSION_PARAM: &str = "__edge_v";

/// An operation-table route as an axum route: `{ref}` spans segments, so it and the
/// segments after it are one wildcard, which [`request_params`] splits again.
fn axum_route(template: &str) -> String {
    template.split_once("{ref}").map_or_else(
        || template.to_owned(),
        |(head, _)| format!("{head}{{*ref}}"),
    )
}

/// A request's parameters: the path's, named by `template`, then the query's
/// without the edge's cache parameter. `{ref}` keeps the segments the names after
/// it leave.
fn request_params(
    template: &str,
    path: Vec<(String, String)>,
    mut query: Vec<(String, String)>,
) -> Vec<(String, String)> {
    query.retain(|(name, _)| name != EDGE_VERSION_PARAM);
    let Some((_, after)) = template.split_once("{ref}") else {
        return [path, query].concat();
    };
    let tail = path.into_iter().map(|(_, tail)| tail).collect::<String>();
    let mut rest = tail.as_str();
    let mut params = Vec::new();
    for name in after
        .rsplit('/')
        .filter_map(|segment| segment.strip_prefix('{')?.strip_suffix('}'))
    {
        let Some((head, last)) = rest.rsplit_once('/') else {
            break;
        };
        params.push((name.to_owned(), last.to_owned()));
        rest = head;
    }
    params.push(("ref".to_owned(), rest.to_owned()));
    [params, query].concat()
}

/// One operation over HTTP: `{data, meta}`, or `{error, meta}` with the code's
/// status. [`validator::guard`] adds the 200's `ETag` and `Cache-Control`.
async fn answer(
    op: &'static Operation,
    route: &'static str,
    State(server): State<Arc<Server>>,
    Path(path): Path<Vec<(String, String)>>,
    Query(query): Query<Vec<(String, String)>>,
) -> Response {
    let params = request_params(route, path, query);
    run(&server, op, op.route_params(route), params, false)
        .await
        .into_response()
}

/// One POST operation over HTTP: its body, capped by [`limit::guard`] and parsed
/// strictly ([`body::parse`]), is the body parameter. Answered `{data, meta}` or
/// `{error, meta}` without cache validators: a POST answer is not cached.
async fn submit(
    op: &'static Operation,
    route: &'static str,
    State(server): State<Arc<Server>>,
    Query(query): Query<Vec<(String, String)>>,
    bytes: Bytes,
) -> Response {
    let body = op.body().expect("a POST operation has a body");
    let params = match posted(body, route, query, &bytes) {
        Ok(params) => params,
        Err(err) => {
            return Answer {
                usage: Some(Usage::refused(op.name, &err)),
                ..Answer::new(&server, Err(err))
            }
            .into_response();
        }
    };
    run(&server, op, op.route_params(route), params, false)
        .await
        .into_response()
}

/// One POST download over HTTP: its body as [`submit`] takes it, answered with the
/// raw bytes and no cache validators, or `{error, meta}` with the code's status.
async fn submit_download(
    download: &'static Download,
    State(server): State<Arc<Server>>,
    Query(query): Query<Vec<(String, String)>>,
    bytes: Bytes,
) -> Response {
    let body = download.body().expect("a POST download has a body");
    let params = match posted(body, download.path, query, &bytes) {
        Ok(params) => params,
        Err(err) => return refusal(&server, err),
    };
    let declared = download.params.iter().collect();
    let (result, _permit) = call(&server, &lanes::QUICK, declared, download.run, params).await;
    match result {
        Ok(raw) => raw_response(download.media_type, raw),
        Err(err) => refusal(&server, err),
    }
}

/// A POST's request parameters: the query's, then its body, parsed strictly
/// ([`body::parse`]), as the parameter `body`; or the error refusing the body.
fn posted(
    body: &Param,
    route: &str,
    query: Vec<(String, String)>,
    bytes: &[u8],
) -> Result<Vec<(String, String)>, Error> {
    let project = body::parse(bytes)?;
    let mut params = request_params(route, Vec::new(), query);
    params.push((body.name.to_owned(), project.to_string()));
    Ok(params)
}

/// `{error, meta}` with the code's status.
fn refusal(server: &Server, err: Error) -> Response {
    Answer::new(server, Err(err)).into_response()
}

/// One download over HTTP: the raw bytes with its media type, or `{error, meta}` with
/// the code's status. [`validator::guard`] adds the 200's `ETag` and `Cache-Control`.
async fn fetch(
    download: &'static Download,
    State(server): State<Arc<Server>>,
    Path(path): Path<Vec<(String, String)>>,
    Query(query): Query<Vec<(String, String)>>,
) -> Response {
    let params = request_params(download.path, path, query);
    let declared = download.params.iter().collect();
    let (result, _permit) = call(&server, &lanes::QUICK, declared, download.run, params).await;
    match result {
        Ok(raw) => raw_response(download.media_type, raw),
        Err(err) => refusal(&server, err),
    }
}

/// A 200 of `raw`'s bytes as `media_type`, with its extra headers.
fn raw_response(media_type: &'static str, raw: Raw) -> Response {
    let mut response = ([(header::CONTENT_TYPE, media_type)], raw.bytes).into_response();
    for (name, value) in raw.headers {
        let value = HeaderValue::from_str(&value).expect("a header value");
        response.headers_mut().insert(name, value);
    }
    response
}
