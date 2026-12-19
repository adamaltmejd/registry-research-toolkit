//! Laptop sessions (DESIGN.md, "Sessions"): one per `connect` run (or `packages` run
//! without `connect`), minted over ssh through the tunnel, each with a human token
//! (the CLI's bearer, and what asks for a browser's login codes) and a git token
//! (Basic on `/git/*` only). A browser logs in with a one-time code and gets a
//! browser session of its own, which ends with its laptop session.
//!
//! `serve` alone owns them ([`Sessions`]): `<state>/sessions.json`, 0600, holds each
//! session's id, laptop id, kind, creation time and its tokens' and browser
//! sessions' SHA-256, never a token. Login codes live in memory only. `reg-run tunnel`
//! and `reg-run session` reach it through the `control` socket ([`request`]), which
//! nothing forwards: one line in, one line out.

use std::io::{self, BufRead as _, Write as _};
use std::path::{Path, PathBuf};
use std::sync::Mutex;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use serde::{Deserialize, Serialize};

use crate::fsx;

/// A session nobody ended ends this long after it was made.
pub const BACKSTOP: Duration = Duration::from_hours(30 * 24);
/// How long a login code stays good, and how many one session may hold unused.
const CODE_LIFE: Duration = Duration::from_secs(60);
const CODES_MAX: usize = 16;
/// The longest control request or answer line.
const LINE_MAX: u64 = 64 << 10;
/// The start of an answer that refuses the request.
pub const REFUSED: &str = "refused: ";

/// What made a session: a new one of a kind ends the laptop's older ones of that
/// kind, so a `packages` run never ends a `connect`'s session, nor the reverse.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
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

/// A session as `sessions.json` keeps it and `session list` shows it.
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Record {
    pub id: String,
    pub laptop: String,
    pub kind: Kind,
    /// Unix seconds.
    pub created: u64,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    human_sha256: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    git_sha256: String,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    browsers: Vec<String>,
}

#[derive(Default, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Saved {
    sessions: Vec<Record>,
}

/// A new session's answer: its id (not a secret) and its two tokens.
#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Minted {
    pub id: String,
    pub human: String,
    pub git: String,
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

/// The runner's sessions, kept in `<state>/sessions.json`.
pub struct Sessions {
    path: PathBuf,
    inner: Mutex<Inner>,
}

fn now() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| d.as_secs())
}

/// Seconds a session made at `created` has left before the backstop; 0 once past it.
fn left(created: u64) -> u64 {
    (created + BACKSTOP.as_secs()).saturating_sub(now())
}

fn is_hex(text: &str, len: usize) -> bool {
    text.len() == len && text.bytes().all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f'))
}

/// Whether `text` is a laptop id or a session id: 128 bits as lowercase hex.
#[must_use]
pub fn is_id(text: &str) -> bool {
    is_hex(text, 32)
}

impl Sessions {
    /// The sessions kept at `path`; none when it does not exist.
    ///
    /// # Errors
    /// When it cannot be read or is damaged: refused, never replaced, since replacing
    /// it would leave every session a laptop holds alive in no record.
    pub fn open(path: &Path) -> Result<Sessions, String> {
        let saved: Saved = match std::fs::read(path) {
            Ok(bytes) => serde_json::from_slice(&bytes).map_err(|e| {
                format!(
                    "{} is damaged ({e}): remove it and start reg-run serve again; each laptop then runs reg-run connect again",
                    path.display()
                )
            })?,
            Err(e) if e.kind() == io::ErrorKind::NotFound => Saved::default(),
            Err(e) => return Err(format!("{}: {e}", path.display())),
        };
        Ok(Sessions {
            path: path.to_owned(),
            inner: Mutex::new(Inner {
                records: saved.sessions,
                codes: Vec::new(),
            }),
        })
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, Inner> {
        self.inner
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    /// Writes `records` (those past the backstop dropped) and keeps them: on a failed
    /// write nothing changes in memory either.
    fn save(&self, inner: &mut Inner, mut records: Vec<Record>) -> io::Result<()> {
        records.retain(|r| left(r.created) > 0);
        let saved = Saved { sessions: records };
        let bytes = serde_json::to_vec_pretty(&saved).map_err(io::Error::other)?;
        fsx::write_private(&self.path, &bytes)?;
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

    /// Ends every session: how many there were.
    ///
    /// # Errors
    /// When the sessions cannot be written.
    pub fn revoke_all(&self) -> io::Result<usize> {
        let mut inner = self.lock();
        let ended = inner.records.len();
        self.save(&mut inner, Vec::new())?;
        Ok(ended)
    }

    /// The live sessions, oldest first, without their hashes.
    #[must_use]
    pub fn list(&self) -> Vec<Record> {
        self.lock()
            .records
            .iter()
            .filter(|r| left(r.created) > 0)
            .map(|r| Record {
                id: r.id.clone(),
                laptop: r.laptop.clone(),
                kind: r.kind,
                created: r.created,
                human_sha256: String::new(),
                git_sha256: String::new(),
                browsers: Vec::new(),
            })
            .collect()
    }

    /// The live session `pick` finds, by a hash it holds.
    fn find(&self, pick: impl Fn(&Record) -> bool) -> Option<Record> {
        self.lock()
            .records
            .iter()
            .find(|r| left(r.created) > 0 && pick(r))
            .cloned()
    }

    /// The live session whose human token is `token`: its id.
    #[must_use]
    pub fn human(&self, token: &str) -> Option<String> {
        let sha = reg_core::sha256_hex(token);
        self.find(|r| r.human_sha256 == sha).map(|r| r.id)
    }

    /// Whether `token` is a live session's git token.
    #[must_use]
    pub fn git(&self, token: &str) -> bool {
        let sha = reg_core::sha256_hex(token);
        self.find(|r| r.git_sha256 == sha).is_some()
    }

    /// Whether `id` is a live browser session: the seconds its laptop session has
    /// left.
    #[must_use]
    pub fn browser(&self, id: &str) -> Option<u64> {
        let sha = reg_core::sha256_hex(id);
        self.find(|r| r.browsers.contains(&sha))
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
        let Some(at) = inner.codes.iter().position(|c| c.sha256 == sha) else {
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

    /// One control request's answer (the module's protocol): `new <laptop> <kind>`,
    /// `end <id>`, `list`, `revoke-all`.
    #[must_use]
    pub fn answer(&self, line: &str) -> String {
        let words: Vec<&str> = line.split(' ').collect();
        let failed = |e: io::Error| format!("{REFUSED}{e}");
        match words[..] {
            ["new", laptop, kind] if is_id(laptop) => match Kind::parse(kind) {
                Some(kind) => self
                    .mint(laptop, kind)
                    .map_or_else(failed, |m| serde_json::json!(m).to_string()),
                None => format!("{REFUSED}no session kind {kind:?}"),
            },
            ["end", id] if is_id(id) => self.end(id).map_or_else(failed, |()| "ended".into()),
            ["list"] => serde_json::json!({ "sessions": self.list() }).to_string(),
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
        let n = answer
            .strip_prefix("revoked ")
            .ok_or_else(|| answer.trim_start_matches(REFUSED).to_owned())?;
        println!(
            "revoked {n} session(s): each connect stops within 30 s and every browser is logged out"
        );
        return Ok(());
    }
    let answer = request(&socket, "list")?;
    let listed: serde_json::Value =
        serde_json::from_str(&answer).map_err(|_| answer.trim_start_matches(REFUSED).to_owned())?;
    for r in listed["sessions"].as_array().into_iter().flatten() {
        let created = r["created"].as_u64().unwrap_or(0);
        println!(
            "{} {} laptop {} created {} UTC",
            r["id"].as_str().unwrap_or_default(),
            r["kind"].as_str().unwrap_or_default(),
            r["laptop"].as_str().unwrap_or_default(),
            crate::serve::utc(created),
        );
    }
    Ok(())
}
