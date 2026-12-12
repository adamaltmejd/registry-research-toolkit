//! The way out of `reg-run packages`' proxy to a package host: straight to
//! `host:443`, or through the laptop's own HTTP proxy with `CONNECT` when
//! `https_proxy` (or `HTTPS_PROXY`) names one and the host is not in `no_proxy`
//! (or `NO_PROXY`). Only `http://[user:password@]host[:port]`; credentials are
//! sent as `Proxy-Authorization: Basic`. The host allowlist is checked before
//! this is reached: the upstream proxy is a route, never a widening.

use std::io::{Read as _, Write as _};
use std::net::TcpStream;
use std::time::Duration;

/// How long the upstream proxy has to answer a `CONNECT`.
const ANSWER: Duration = Duration::from_secs(30);
/// The longest `CONNECT` answer read, headers included.
const MAX_ANSWER: usize = 16 << 10;

/// The laptop's HTTP proxy.
#[derive(Clone, Debug)]
pub struct Upstream {
    /// `host:port`, never the credentials.
    addr: String,
    /// The `Proxy-Authorization` value.
    auth: Option<String>,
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
        let url = url.trim();
        let rest = url
            .get(..7)
            .filter(|scheme| scheme.eq_ignore_ascii_case("http://"))
            .map(|_| &url[7..])
            .ok_or("HTTPS_PROXY: only an http:// proxy is supported")?;
        let authority = rest.split('/').next().unwrap_or_default();
        let (userinfo, host) = match authority.rsplit_once('@') {
            Some((userinfo, host)) => (Some(userinfo), host),
            None => (None, authority),
        };
        if host.is_empty() {
            return Err("HTTPS_PROXY: the proxy URL names no host".into());
        }
        // A bare host (or bracketed IPv6 address) takes http's port.
        let has_port = host.rsplit_once(':').is_some_and(|(name, port)| {
            !name.is_empty() && !port.is_empty() && !port.contains(']')
        });
        let addr = if has_port {
            host.to_owned()
        } else {
            format!("{host}:80")
        };
        let auth = userinfo.map(|u| {
            let (user, password) = u.split_once(':').unwrap_or((u, ""));
            let pair = [
                percent_decode(user),
                b":".to_vec(),
                percent_decode(password),
            ]
            .concat();
            format!("Basic {}", base64(&pair))
        });
        let no_proxy = no_proxy
            .split(',')
            .map(|e| e.trim().trim_start_matches('.').to_ascii_lowercase())
            .filter(|e| !e.is_empty())
            .collect();
        Ok(Upstream {
            addr,
            auth,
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
    let auth = up
        .auth
        .as_ref()
        .map_or_else(String::new, |a| format!("Proxy-Authorization: {a}\r\n"));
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
    let status = String::from_utf8_lossy(&answer);
    let status = status.lines().next().unwrap_or_default();
    let code = status.split(' ').nth(1).unwrap_or_default();
    if status.starts_with("HTTP/1.") && code.len() == 3 && code.starts_with('2') {
        Ok(stream)
    } else {
        Err(format!(
            "{host}:443: the proxy {} refused: {status}",
            up.addr
        ))
    }
}

fn percent_decode(text: &str) -> Vec<u8> {
    let bytes = text.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        let hex = bytes
            .get(i + 1..i + 3)
            .and_then(|h| std::str::from_utf8(h).ok())
            .and_then(|h| u8::from_str_radix(h, 16).ok());
        match (bytes[i], hex) {
            (b'%', Some(b)) => {
                out.push(b);
                i += 3;
            }
            (b, _) => {
                out.push(b);
                i += 1;
            }
        }
    }
    out
}

fn base64(bytes: &[u8]) -> String {
    const ALPHABET: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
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
