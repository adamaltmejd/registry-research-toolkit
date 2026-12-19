//! The way out of `reg-run packages`' proxy to a package host: straight to
//! `host:443`, or through the laptop's own HTTP proxy with `CONNECT` when
//! `https_proxy` (or `HTTPS_PROXY`) names one and the host is not in `no_proxy`
//! (or `NO_PROXY`). Only `http://[user:password@]host[:port]`; credentials are
//! sent as `Proxy-Authorization: Basic`. The host allowlist is checked before
//! this is reached: the upstream proxy is a route, never a widening.

use std::io::{Read as _, Write as _};
use std::net::TcpStream;
use std::time::Duration;

use ureq::http::StatusCode;
use ureq::{Proxy, ProxyProtocol};

/// How long the upstream proxy has to answer a `CONNECT`.
const ANSWER: Duration = Duration::from_secs(30);
/// The longest `CONNECT` answer read, headers included.
const MAX_ANSWER: usize = 16 << 10;

/// The laptop's HTTP proxy.
#[derive(Clone, Debug)]
pub struct Upstream {
    /// `host:port`, never the credentials.
    addr: String,
    /// The `Proxy-Authorization: Basic` token.
    auth: Option<String>,
    /// The decoded password, kept out of anything printed.
    password: Option<String>,
    /// `no_proxy`'s entries, lowercased, without a leading dot.
    no_proxy: Vec<String>,
}

impl Upstream {
    /// The proxy the environment names, if any.
    ///
    /// # Errors
    /// A proxy URL this does not support.
    pub fn from_env() -> Result<Option<Upstream>, String> {
        let var = |names: [&str; 2]| {
            names
                .iter()
                .find_map(|n| std::env::var(n).ok().filter(|v| !v.trim().is_empty()))
        };
        let Some(url) = var(["https_proxy", "HTTPS_PROXY"]) else {
            return Ok(None);
        };
        let no_proxy = var(["no_proxy", "NO_PROXY"]).unwrap_or_default();
        Upstream::parse(&url, &no_proxy).map(Some)
    }

    fn parse(url: &str, no_proxy: &str) -> Result<Upstream, String> {
        // Never the URL itself in an error: it may hold a password.
        const BAD: &str = "HTTPS_PROXY is not an http://[user:password@]host[:port] URL (percent-encode a `/`, `?`, `#` or `@` in the password)";
        let url = url.trim();
        // ureq would take a URL with no scheme as http: one is required here. A
        // literal `#` starts a fragment the parser drops, cutting the authority short.
        if url.contains('#')
            || !url
                .get(..7)
                .is_some_and(|s| s.eq_ignore_ascii_case("http://"))
        {
            return Err(BAD.into());
        }
        let proxy = Proxy::new(url).map_err(|_| BAD)?;
        let uri = proxy.uri();
        let authority = uri.authority().ok_or(BAD)?;
        // What follows the host, read raw: the parsed port is none for `h:abc`.
        let host_port = authority.as_str().rsplit('@').next().unwrap_or_default();
        let port = match host_port.strip_prefix(authority.host()).ok_or(BAD)? {
            "" => 80,
            rest => rest
                .strip_prefix(':')
                .and_then(|p| p.parse::<u16>().ok())
                .filter(|&p| p != 0)
                .ok_or(BAD)?,
        };
        if proxy.protocol() != ProxyProtocol::Http
            || authority.host().is_empty()
            || !matches!(uri.path(), "" | "/")
            || uri.query().is_some()
        {
            return Err(BAD.into());
        }
        let (auth, password) = match proxy.username() {
            Some(user) => {
                let password = proxy.password().unwrap_or_default();
                let token = base64(format!("{user}:{password}").as_bytes());
                (
                    Some(token),
                    Some(password.to_owned()).filter(|p| !p.is_empty()),
                )
            }
            None => (None, None),
        };
        let no_proxy = no_proxy
            .split(',')
            .map(|e| e.trim().trim_start_matches('.').to_ascii_lowercase())
            .filter(|e| !e.is_empty())
            .collect();
        Ok(Upstream {
            addr: format!("{}:{port}", authority.host()),
            auth,
            password,
            no_proxy,
        })
    }

    /// Whether `host` is reached straight, not through the proxy.
    fn bypassed(&self, host: &str) -> bool {
        let host = host.to_ascii_lowercase();
        self.no_proxy.iter().any(|e| {
            e == "*"
                || host == *e
                || host
                    .strip_suffix(e.as_str())
                    .is_some_and(|sub| sub.ends_with('.'))
        })
    }

    /// A proxy's reason phrase as printed: printable ASCII, at most 200
    /// characters, with the credential it was sent (or its password) redacted.
    fn shown(&self, reason: &[u8]) -> String {
        // Redacted before it is cut, so no part of a secret is left at the cut.
        let mut text = String::from_utf8_lossy(reason).into_owned();
        for secret in self.auth.iter().chain(&self.password) {
            text = text.replace(secret.as_str(), "[redacted]");
        }
        text.chars()
            .map(|c| {
                if c.is_ascii_graphic() || c == ' ' {
                    c
                } else {
                    '?'
                }
            })
            .take(200)
            .collect()
    }
}

/// A stream to `host:443`, straight or through `upstream`.
///
/// # Errors
/// What failed, naming the host, and the proxy's status line on a refusal.
pub fn connect(upstream: Option<&Upstream>, host: &str) -> Result<TcpStream, String> {
    let Some(up) = upstream.filter(|up| !up.bypassed(host)) else {
        return TcpStream::connect((host, 443)).map_err(|e| format!("{host}:443: {e}"));
    };
    let via = |e: std::io::Error| format!("{host}:443 through the proxy {}: {e}", up.addr);
    let mut stream = TcpStream::connect(&up.addr).map_err(via)?;
    let auth = up.auth.as_ref().map_or_else(String::new, |a| {
        format!("Proxy-Authorization: Basic {a}\r\n")
    });
    let request = format!("CONNECT {host}:443 HTTP/1.1\r\nHost: {host}:443\r\n{auth}\r\n");
    stream.write_all(request.as_bytes()).map_err(via)?;
    stream.set_read_timeout(Some(ANSWER)).map_err(via)?;
    // Byte by byte to the blank line: nothing past the answer is read, so the
    // tunnel's first bytes stay in the stream.
    let mut answer = Vec::new();
    let mut byte = [0u8];
    while !answer.ends_with(b"\r\n\r\n") {
        if answer.len() >= MAX_ANSWER {
            return Err(format!(
                "{host}:443: the proxy {} answered too long",
                up.addr
            ));
        }
        match stream.read(&mut byte).map_err(via)? {
            0 => {
                return Err(format!(
                    "{host}:443: the proxy {} closed the connection",
                    up.addr
                ));
            }
            _ => answer.push(byte[0]),
        }
    }
    stream.set_read_timeout(None).map_err(via)?;
    // The status line ends at the first line break, which must be CRLF.
    let line = match answer.iter().position(|&b| b == b'\r' || b == b'\n') {
        Some(end) if answer[end..].starts_with(b"\r\n") => &answer[..end],
        _ => b"",
    };
    let mut parts = line.splitn(3, |&b| b == b' ');
    let (version, code, reason) = (parts.next(), parts.next(), parts.next());
    let status = code.and_then(|c| StatusCode::from_bytes(c).ok());
    match (version, status) {
        (Some(b"HTTP/1.0" | b"HTTP/1.1"), Some(status)) if status.is_success() => Ok(stream),
        (Some(b"HTTP/1.0" | b"HTTP/1.1"), Some(status)) => Err(format!(
            "{host}:443: the proxy {} refused: {} {}",
            up.addr,
            status.as_u16(),
            up.shown(reason.unwrap_or_default())
        )),
        _ => Err(format!(
            "{host}:443: the proxy {} gave no HTTP status line",
            up.addr
        )),
    }
}

const ALPHABET: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";

/// Standard base64 with padding: a proxy's and git's `Basic` credentials, the login
/// script's hash, and `update`'s uploads.
pub(crate) fn base64(bytes: &[u8]) -> String {
    let mut out = String::with_capacity(bytes.len().div_ceil(3) * 4);
    for chunk in bytes.chunks(3) {
        let n = chunk
            .iter()
            .enumerate()
            .fold(0u32, |n, (i, &b)| n | (u32::from(b) << (16 - 8 * i)));
        for i in 0..4 {
            if i <= chunk.len() {
                out.push(char::from(ALPHABET[((n >> (18 - 6 * i)) & 63) as usize]));
            } else {
                out.push('=');
            }
        }
    }
    out
}

/// [`base64`] read back; `None` for anything it would not write.
pub(crate) fn unbase64(text: &str) -> Option<Vec<u8>> {
    if !text.len().is_multiple_of(4) {
        return None;
    }
    let body = text
        .strip_suffix("==")
        .or_else(|| text.strip_suffix('='))
        .unwrap_or(text);
    let mut out = Vec::with_capacity(body.len() * 3 / 4);
    let (mut n, mut bits) = (0u32, 0);
    for c in body.bytes() {
        let value = ALPHABET.iter().position(|&a| a == c)?;
        n = (n << 6) | u32::try_from(value).ok()?;
        bits += 6;
        if bits >= 8 {
            bits -= 8;
            out.push(u8::try_from((n >> bits) & 0xff).ok()?);
        }
    }
    Some(out)
}
