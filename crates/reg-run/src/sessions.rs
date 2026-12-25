//! Laptop sessions (DESIGN.md, "Sessions"): one per `connect` run (or `packages` run
//! without `connect`), minted over ssh through the tunnel, each with a human token
//! (the CLI's bearer, and what asks for a browser's login codes) and a git token
//! (Basic on `/git/*` only). A browser logs in with a one-time code and gets a
//! browser session of its own, which ends with its laptop session.
//!
//! The control socket also says which gate the runner checks exports with
//! ([`runner_line`]).
//!
//! `serve` alone owns them ([`Sessions`]): `<state>/sessions.json`, 0600, holds each
//! session's id, laptop id, kind, creation time and its tokens' and browser
//! sessions' SHA-256, never a token. Login codes live in memory only. `reg-run tunnel`
//! and `reg-run session` reach it through the `control` socket ([`request`]), which
//! nothing forwards: one line in, one line out.

use std::io::{self, BufRead as _, Write as _};
use std::path::{Path, PathBuf};
use std::sync::Mutex;
use std::time::{Duration, Instant};

use serde::de::DeserializeOwned;
use serde::{Deserialize, Deserializer, Serialize};

use crate::config::GateBinary;
use crate::fsx;
use crate::locked;
use crate::store::now;

/// A session nobody ended ends this long after it was made.
pub const BACKSTOP: Duration = Duration::from_hours(30 * 24);
/// How long a login code stays good, and how many one session may hold unused.
const CODE_LIFE: Duration = Duration::from_secs(60);
const CODES_MAX: usize = 16;
/// The longest control request or answer line.
const LINE_MAX: u64 = 64 << 10;
/// The start of an answer that refuses the request.
pub const REFUSED: &str = "refused: ";
/// The control request for the gate the runner checks exports with, answered with
/// [`gate_answer`].
pub const GATE_REQUEST: &str = "gate";
/// [`runner_line`] when the running runner checks exports with the pinned gate, the
/// only line `update` takes as live.
pub const RUNS_PIN: &str = "runner: runs this gate";

/// The answer to [`GATE_REQUEST`].
#[must_use]
pub fn gate_answer(gate: &GateBinary) -> String {
    format!("{} {}", gate.sha256, gate.version)
}

/// What `reg-run gate` says of the runner at `socket`, beside `pin`, the gate on
/// disk: whether it checks exports with it (DESIGN.md, "The gate pin").
#[must_use]
pub fn runner_line(socket: &Path, pin: &GateBinary) -> String {
    match request(socket, GATE_REQUEST) {
        Ok(answer) if answer == gate_answer(pin) => RUNS_PIN.to_owned(),
        Ok(answer) => match answer.split_once(' ') {
            Some((sha256, version)) if reg_core::is_sha256_hex(sha256) => {
                format!("runner: runs gate {version} (sha256 {sha256}), not this one")
            }
            // A runner of a release before the request refuses it.
            _ => "runner: does not say which gate it runs".to_owned(),
        },
        Err(e) => format!("runner: {e}"),
    }
}

/// What made a session: a new one of a kind ends the laptop's older ones of that
/// kind, so a `packages` run never ends a `connect`'s session, nor the reverse.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum Kind {
    Connect,
    Packages,
}

impl Kind {
    #[must_use]
    pub fn as_str(self) -> &'static str {
        match self {
            Kind::Connect => "connect",
            Kind::Packages => "packages",
        }
    }

    fn parse(text: &str) -> Option<Kind> {
        match text {
            "connect" => Some(Kind::Connect),
            "packages" => Some(Kind::Packages),
            _ => None,
        }
    }
}

impl<'de> Deserialize<'de> for Kind {
    fn deserialize<D: Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        let text = String::deserialize(d)?;
        Kind::parse(&text)
            .ok_or_else(|| serde::de::Error::custom(format!("unknown session kind {text:?}")))
    }
}

/// What is wrong with a session's id, laptop id or creation time, if anything:
/// shared between stored records (`sessions.json`) and listed ones (`session list`).
fn meta_damage(id: &str, laptop: &str, created: u64) -> Option<&'static str> {
    if !is_id(id) {
        Some("a bad id")
    } else if !is_id(laptop) {
        Some("a bad laptop id")
    } else if created > now() {
        Some("a creation time in the future")
    } else {
        None
    }
}

/// A session as `sessions.json` keeps it.
#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Record {
    id: String,
    laptop: String,
    kind: Kind,
    /// Unix seconds.
    created: u64,
    human_sha256: String,
    git_sha256: String,
    /// The browser sessions' SHA-256.
    browsers: Vec<String>,
}

impl Record {
    /// What is wrong with a kept record, if anything.
    fn damage(&self) -> Option<&'static str> {
        if let Some(why) = meta_damage(&self.id, &self.laptop, self.created) {
            Some(why)
        } else if !reg_core::is_sha256_hex(&self.human_sha256)
            || !reg_core::is_sha256_hex(&self.git_sha256)
        {
            Some("a bad token digest")
        } else if !self.browsers.iter().all(|b| reg_core::is_sha256_hex(b)) {
            Some("a bad browser digest")
        } else {
            None
        }
    }

    fn listed(&self) -> Listed {
        Listed {
            id: self.id.clone(),
            laptop: self.laptop.clone(),
            kind: self.kind,
            created: self.created,
        }
    }
}

/// A session as `session list` shows it: no digest.
#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Listed {
    pub id: String,
    pub laptop: String,
    pub kind: Kind,
    /// Unix seconds.
    pub created: u64,
}

impl Listed {
    fn damage(&self) -> Option<&'static str> {
        meta_damage(&self.id, &self.laptop, self.created)
    }
}

/// The control socket's answer to `list`.
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct List {
    sessions: Vec<Listed>,
}

#[derive(Default, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Saved {
    sessions: Vec<Record>,
}

/// A new session's answer: its id (not a secret) and its two tokens, each refused as
/// it is read when malformed.
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Minted {
    #[serde(deserialize_with = "read_id")]
    pub id: String,
    #[serde(deserialize_with = "read_token")]
    pub human: String,
    #[serde(deserialize_with = "read_token")]
    pub git: String,
}

/// `bytes` as `T`, every record a JSON object. Serde reads a record from a positional
/// array too (`[[]]` as a file of no sessions), so the top level must be an object and
/// no array may hold an array: no record here holds one. A field given twice stays
/// refused, as serde refuses it.
///
/// # Errors
/// When `bytes` is not such JSON, or not a `T`.
pub fn read_json<T: DeserializeOwned>(bytes: &[u8]) -> Result<T, String> {
    fn holds_array(value: &serde_json::Value) -> bool {
        match value {
            serde_json::Value::Array(items) => items.iter().any(|i| i.is_array() || holds_array(i)),
            serde_json::Value::Object(fields) => fields.values().any(holds_array),
            _ => false,
        }
    }
    let value: serde_json::Value = serde_json::from_slice(bytes).map_err(|e| e.to_string())?;
    if !value.is_object() || holds_array(&value) {
        return Err("a record that is not a JSON object".into());
    }
    serde_json::from_slice(bytes).map_err(|e| e.to_string())
}

/// A session id as serde reads it: refused unless [`is_id`].
///
/// # Errors
/// When it is not one.
pub fn read_id<'de, D: Deserializer<'de>>(d: D) -> Result<String, D::Error> {
    let id = String::deserialize(d)?;
    if is_id(&id) {
        Ok(id)
    } else {
        Err(serde::de::Error::custom("not a session id"))
    }
}

/// A token as serde reads it: refused unless 256 bits as lowercase hex, the form
/// [`Sessions::mint`] makes. The value is never in the error.
///
/// # Errors
/// When it is not one.
pub fn read_token<'de, D: Deserializer<'de>>(d: D) -> Result<String, D::Error> {
    let token = String::deserialize(d)?;
    if reg_core::is_sha256_hex(&token) {
        Ok(token)
    } else {
        Err(serde::de::Error::custom("not a session token"))
    }
}

struct Code {
    sha256: String,
    session: String,
    until: Instant,
}

struct Inner {
    records: Vec<Record>,
    codes: Vec<Code>,
}

/// The runner's sessions, kept in `<state>/sessions.json`, and its stable id
/// (`<state>/runner-id`), which `packages` keys its laptop lock on.
pub struct Sessions {
    path: PathBuf,
    runner_id: String,
    inner: Mutex<Inner>,
}

/// Seconds a session made at `created` has left before the backstop; 0 once past it.
fn left(created: u64) -> u64 {
    created
        .saturating_add(BACKSTOP.as_secs())
        .saturating_sub(now())
}

/// Whether two digests are equal, compared to the end with no early exit.
fn same(a: &str, b: &str) -> bool {
    a.len() == b.len()
        && a.bytes()
            .zip(b.bytes())
            .fold(0u8, |diff, (x, y)| diff | (x ^ y))
            == 0
}

/// Whether `text` is a laptop id or a session id: 128 bits as lowercase hex.
#[must_use]
pub fn is_id(text: &str) -> bool {
    reg_core::is_lower_hex(text, 32)
}

/// The runner's stable id at `path`, made once (128 bits as lowercase hex, mode
/// 0600) so two ssh names for the same runner share one `packages` lock.
fn load_runner_id(path: &Path) -> Result<String, String> {
    let shown = path.display();
    match std::fs::read_to_string(path) {
        Ok(id) if is_id(id.trim()) => return Ok(id.trim().to_owned()),
        Ok(_) => {
            return Err(format!(
                "{shown} is damaged: remove it and start reg-run serve again"
            ));
        }
        Err(e) if e.kind() != io::ErrorKind::NotFound => return Err(format!("{shown}: {e}")),
        Err(_) => {}
    }
    let id = fsx::random_hex(16).map_err(|e| format!("a runner id: {e}"))?;
    fsx::write_new(path, id.as_bytes(), 0o600).map_err(|e| format!("{shown}: {e}"))?;
    Ok(id)
}

impl Sessions {
    /// The sessions kept in `state` (`sessions.json`, none when it does not exist)
    /// and the runner's stable id (`runner-id`, made once if absent).
    ///
    /// # Errors
    /// When either file cannot be read or is damaged: refused, never replaced, since
    /// replacing `sessions.json` would leave every session a laptop holds alive in no
    /// record.
    pub fn open(state: &Path) -> Result<Sessions, String> {
        let path = state.join("sessions.json");
        let damaged = |why: &dyn std::fmt::Display| {
            format!(
                "{} is damaged ({why}): remove it and start reg-run serve again; each laptop then runs reg-run connect again",
                path.display()
            )
        };
        let saved: Saved = match std::fs::read(&path) {
            Ok(bytes) => read_json(&bytes).map_err(|e| damaged(&e))?,
            Err(e) if e.kind() == io::ErrorKind::NotFound => Saved::default(),
            Err(e) => return Err(format!("{}: {e}", path.display())),
        };
        for (n, record) in saved.sessions.iter().enumerate() {
            if let Some(why) = record.damage() {
                return Err(damaged(&format_args!("session {}: {why}", n + 1)));
            }
        }
        let runner_id = load_runner_id(&state.join("runner-id"))?;
        Ok(Sessions {
            path,
            runner_id,
            inner: Mutex::new(Inner {
                records: saved.sessions,
                codes: Vec::new(),
            }),
        })
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, Inner> {
        locked(&self.inner)
    }

    /// Writes `records` (those past the backstop dropped) and keeps them: on a failed
    /// write nothing changes in memory either. A folder that cannot be flushed once the
    /// file is renamed ends the runner ([`fsx::fatal`]), so it never serves a session
    /// the disk no longer holds.
    fn save(&self, inner: &mut Inner, mut records: Vec<Record>) -> io::Result<()> {
        records.retain(|r| left(r.created) > 0);
        let saved = Saved { sessions: records };
        let bytes = serde_json::to_vec_pretty(&saved).map_err(io::Error::other)?;
        fsx::write_atomic_private(&self.path, &bytes)?;
        let live: Vec<&str> = saved.sessions.iter().map(|r| r.id.as_str()).collect();
        inner.codes.retain(|c| live.contains(&c.session.as_str()));
        inner.records = saved.sessions;
        Ok(())
    }

    /// A new session for `laptop`, ending that laptop's older sessions of `kind`.
    ///
    /// # Errors
    /// When the tokens cannot be made or the sessions written.
    pub fn mint(&self, laptop: &str, kind: Kind) -> io::Result<Minted> {
        let minted = Minted {
            id: fsx::random_hex(16)?,
            human: fsx::random_hex(32)?,
            git: fsx::random_hex(32)?,
        };
        let mut inner = self.lock();
        let mut records: Vec<Record> = inner
            .records
            .iter()
            .filter(|r| !(r.laptop == laptop && r.kind == kind))
            .cloned()
            .collect();
        records.push(Record {
            id: minted.id.clone(),
            laptop: laptop.to_owned(),
            kind,
            created: now(),
            human_sha256: reg_core::sha256_hex(&minted.human),
            git_sha256: reg_core::sha256_hex(&minted.git),
            browsers: Vec::new(),
        });
        self.save(&mut inner, records)?;
        Ok(minted)
    }

    /// Ends session `id`, if it is there.
    ///
    /// # Errors
    /// When the sessions cannot be written.
    pub fn end(&self, id: &str) -> io::Result<()> {
        let mut inner = self.lock();
        let records = inner
            .records
            .iter()
            .filter(|r| r.id != id)
            .cloned()
            .collect();
        self.save(&mut inner, records)
    }

    /// Ends every session: how many had time left.
    ///
    /// # Errors
    /// When the sessions cannot be written.
    pub fn revoke_all(&self) -> io::Result<usize> {
        let mut inner = self.lock();
        let ended = inner.records.iter().filter(|r| left(r.created) > 0).count();
        self.save(&mut inner, Vec::new())?;
        Ok(ended)
    }

    /// The live sessions, oldest first, without their hashes.
    #[must_use]
    pub fn list(&self) -> Vec<Listed> {
        self.lock()
            .records
            .iter()
            .filter(|r| left(r.created) > 0)
            .map(Record::listed)
            .collect()
    }

    /// The live session `pick` finds, by a digest it holds. Every record is compared,
    /// a match or not, so the time taken says nothing of where one was.
    fn find(&self, pick: impl Fn(&Record) -> bool) -> Option<Record> {
        let inner = self.lock();
        let mut found = None;
        for r in &inner.records {
            if pick(r) && found.is_none() {
                found = Some(r);
            }
        }
        found.filter(|r| left(r.created) > 0).cloned()
    }

    /// The live session whose human token is `token`: its id.
    #[must_use]
    pub fn human(&self, token: &str) -> Option<String> {
        let sha = reg_core::sha256_hex(token);
        self.find(|r| same(&r.human_sha256, &sha)).map(|r| r.id)
    }

    /// Whether `token` is a live session's git token.
    #[must_use]
    pub fn git(&self, token: &str) -> bool {
        let sha = reg_core::sha256_hex(token);
        self.find(|r| same(&r.git_sha256, &sha)).is_some()
    }

    /// Whether `id` is a live browser session: the seconds its laptop session has
    /// left.
    #[must_use]
    pub fn browser(&self, id: &str) -> Option<u64> {
        let sha = reg_core::sha256_hex(id);
        self.find(|r| r.browsers.iter().fold(false, |hit, b| hit | same(b, &sha)))
            .map(|r| left(r.created))
    }

    /// A one-time login code for session `session`, good for [`CODE_LIFE`]; `None`
    /// when the session holds [`CODES_MAX`] unused ones.
    ///
    /// # Errors
    /// When the code cannot be made.
    pub fn code(&self, session: &str) -> io::Result<Option<String>> {
        let code = fsx::random_hex(32)?;
        let mut inner = self.lock();
        let now = Instant::now();
        inner.codes.retain(|c| c.until > now);
        if inner.codes.iter().filter(|c| c.session == session).count() >= CODES_MAX {
            return Ok(None);
        }
        inner.codes.push(Code {
            sha256: reg_core::sha256_hex(&code),
            session: session.to_owned(),
            until: now + CODE_LIFE,
        });
        Ok(Some(code))
    }

    /// Burns login code `code`: a new browser session of the code's laptop session,
    /// and the seconds it has left. `None` when the code is unknown, used, expired,
    /// or its session ended.
    ///
    /// # Errors
    /// When the browser session cannot be made or written.
    pub fn login(&self, code: &str) -> io::Result<Option<(String, u64)>> {
        let sha = reg_core::sha256_hex(code);
        let browser = fsx::random_hex(32)?;
        let mut inner = self.lock();
        let now = Instant::now();
        let mut at = None;
        for (i, c) in inner.codes.iter().enumerate() {
            if same(&c.sha256, &sha) && at.is_none() {
                at = Some(i);
            }
        }
        let Some(at) = at else {
            return Ok(None);
        };
        let burnt = inner.codes.swap_remove(at);
        if burnt.until <= now {
            return Ok(None);
        }
        let mut records = inner.records.clone();
        let Some(record) = records
            .iter_mut()
            .find(|r| r.id == burnt.session && left(r.created) > 0)
        else {
            return Ok(None);
        };
        record.browsers.push(reg_core::sha256_hex(&browser));
        let max_age = left(record.created);
        self.save(&mut inner, records)?;
        Ok(Some((browser, max_age)))
    }

    /// One control request's answer (the module's protocol): `id`, `new <laptop>
    /// <kind>`, `end <id>`, `list`, `revoke-all`.
    #[must_use]
    pub fn answer(&self, line: &str) -> String {
        let words: Vec<&str> = line.split(' ').collect();
        let failed = |e: io::Error| format!("{REFUSED}{}: {e}", self.path.display());
        match words[..] {
            ["id"] => self.runner_id.clone(),
            ["new", laptop, kind] if is_id(laptop) => match Kind::parse(kind) {
                Some(kind) => self
                    .mint(laptop, kind)
                    .map_or_else(failed, |m| serde_json::json!(m).to_string()),
                None => format!("{REFUSED}no session kind {kind:?}"),
            },
            ["end", id] if is_id(id) => self.end(id).map_or_else(failed, |()| "ended".into()),
            ["list"] => serde_json::json!(List {
                sessions: self.list()
            })
            .to_string(),
            ["revoke-all"] => self
                .revoke_all()
                .map_or_else(failed, |n| format!("revoked {n}")),
            _ => format!("{REFUSED}not a session request"),
        }
    }
}

/// The control socket's path in the state folder: never forwarded.
#[must_use]
pub fn control_socket(state: &Path) -> PathBuf {
    state.join("sockets/control.sock")
}

/// `line` to the runner's control socket at `socket`, and its one-line answer.
///
/// # Errors
/// When the runner does not answer there.
pub fn request(socket: &Path, line: &str) -> Result<String, String> {
    let no_runner = |e: io::Error| {
        format!(
            "the runner does not answer at {} ({e}): is reg-run serve running?",
            socket.display()
        )
    };
    let mut stream = std::os::unix::net::UnixStream::connect(socket).map_err(no_runner)?;
    stream
        .set_read_timeout(Some(Duration::from_secs(10)))
        .map_err(no_runner)?;
    stream
        .write_all(format!("{line}\n").as_bytes())
        .map_err(no_runner)?;
    let mut answer = String::new();
    io::Read::take(io::BufReader::new(stream), LINE_MAX)
        .read_line(&mut answer)
        .map_err(no_runner)?;
    answer
        .strip_suffix('\n')
        .map(str::to_owned)
        .ok_or_else(|| "the runner closed the control socket before it answered".to_owned())
}

/// `reg-run session list` and `reg-run session revoke --all` on the server.
///
/// # Errors
/// When the runner does not answer or refuses.
pub fn command(state: &Path, revoke: bool) -> Result<(), String> {
    let socket = control_socket(state);
    if revoke {
        let answer = request(&socket, "revoke-all")?;
        if let Some(why) = answer.strip_prefix(REFUSED) {
            return Err(why.to_owned());
        }
        let n = answer
            .strip_prefix("revoked ")
            .and_then(|count| count.parse::<u64>().ok().filter(|n| n.to_string() == count))
            .ok_or_else(|| "the runner's revoke answer is not one this reg-run reads".to_owned())?;
        println!(
            "revoked {n} session(s): each connect stops within 30 s and every browser is logged out"
        );
        return Ok(());
    }
    let answer = request(&socket, "list")?;
    if let Some(why) = answer.strip_prefix(REFUSED) {
        return Err(why.to_owned());
    }
    let listed: List = read_json(answer.as_bytes())
        .map_err(|e| format!("the runner's session list is not one this reg-run reads: {e}"))?;
    for (n, r) in listed.sessions.iter().enumerate() {
        if let Some(why) = r.damage() {
            return Err(format!(
                "the runner's session list is not one this reg-run reads: session {}: {why}",
                n + 1
            ));
        }
    }
    for r in listed.sessions {
        println!(
            "{} {} laptop {} created {} UTC",
            r.id,
            r.kind.as_str(),
            r.laptop,
            crate::serve::utc(r.created),
        );
    }
    Ok(())
}
