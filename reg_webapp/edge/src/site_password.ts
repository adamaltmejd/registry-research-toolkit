// Site password (reg_webapp/DESIGN.md → "Site password"): with ACCESS=password every
// request needs SITE_PASSWORD, as `Authorization: Bearer <password>` (MCP clients,
// scripts) or as the session cookie the login page sets. A browser navigation without
// either gets the login page; anything else gets a bare 401 that names Bearer.

const LOGIN_PATH = "/__login";
// `__Host-`: the browser keeps it only if Secure, Path=/ and no Domain, so a sibling
// subdomain cannot plant or overwrite it.
const COOKIE = "__Host-site_session";
const SESSION_SECONDS = 30 * 24 * 60 * 60;
// A login form is a password and a path; anything larger is not one.
const MAX_FORM_BYTES = 4096;

const encoder = new TextEncoder();

// The request to forward, with the credential removed, or the response that answers it.
export async function sitePassword(
  request: Request,
  password: string,
): Promise<Request | Response> {
  const url = new URL(request.url);
  if (url.pathname === LOGIN_PATH) {
    // A GET (a reload or a bookmark of the page after a wrong password) goes on to `next`,
    // which shows the page again or, signed in, the site.
    return request.method === "POST"
      ? login(request, url, password)
      : redirect(safeNext(url.searchParams.get("next"), url));
  }
  if (!(await bearerGiven(request, password)) && !(await sessionGiven(request, password))) {
    if (isNavigation(request)) {
      return loginPage(url.host, url.pathname + url.search, false);
    }
    return new Response("Password required", {
      status: 401,
      headers: {
        "cache-control": "no-store",
        "www-authenticate": 'Bearer realm="data", charset="UTF-8"',
      },
    });
  }
  // The password and the session stay at the edge: neither the origin nor the cache
  // key sees them. Other cookies pass as they were.
  const forwarded = new Request(request);
  forwarded.headers.delete("authorization");
  const others = (request.headers.get("cookie") ?? "")
    .split(";")
    .map((c) => c.trim())
    .filter((c) => c !== "" && !c.startsWith(`${COOKIE}=`));
  if (others.length > 0) forwarded.headers.set("cookie", others.join("; "));
  else forwarded.headers.delete("cookie");
  return forwarded;
}

function isNavigation(request: Request): boolean {
  return (
    request.headers.get("sec-fetch-mode") === "navigate" ||
    (request.headers.get("accept") ?? "").includes("text/html")
  );
}

// POST /__login, form-encoded `password` and `next`. Same-origin only, so another
// site cannot sign a visitor in to this one (login CSRF).
async function login(request: Request, url: URL, password: string): Promise<Response> {
  const site = request.headers.get("sec-fetch-site");
  const origin = request.headers.get("origin");
  const sameOrigin = site !== null ? site === "same-origin" : origin === url.origin;
  if (!sameOrigin) return plain(403, "Sign-in must come from this site's own page");
  const type = request.headers.get("content-type") ?? "";
  if (!type.startsWith("application/x-www-form-urlencoded")) {
    return plain(415, "Sign-in takes a form-encoded password");
  }
  const body = await readBounded(request, MAX_FORM_BYTES);
  if (body === null) return plain(413, "Sign-in form too large");
  const form = new URLSearchParams(body);
  const next = safeNext(form.get("next"), url);
  if (!(await equalSecret(form.get("password") ?? "", password))) {
    return loginPage(url.host, next, true);
  }
  const expiry = Math.floor(Date.now() / 1000) + SESSION_SECONDS;
  const value = `${expiry}.${await sign(String(expiry), password)}`;
  const response = redirect(next);
  response.headers.set(
    "set-cookie",
    `${COOKIE}=${value}; Max-Age=${SESSION_SECONDS}; Path=/; Secure; HttpOnly; SameSite=Lax`,
  );
  return response;
}

// `next` as a path on this site, or `/`: a single leading slash (not `//` or `/\`, which
// a browser reads as another host), no control characters, and still this origin once
// resolved. The login path itself is never a destination.
function safeNext(next: string | null, url: URL): string {
  if (!next || !/^\/(?![/\\])/.test(next) || /[\u0000-\u001f\u007f]/.test(next)) return "/";
  const resolved = new URL(next, url.origin);
  if (resolved.origin !== url.origin || resolved.pathname === LOGIN_PATH) return "/";
  // Resolving can collapse a path into `//host` (`/.//host`): check what is sent.
  const path = resolved.pathname + resolved.search;
  return /^\/(?![/\\])/.test(path) ? path : "/";
}

// The body as text, or null past `limit` bytes, read no further than that.
async function readBounded(request: Request, limit: number): Promise<string | null> {
  if (Number(request.headers.get("content-length") ?? 0) > limit) return null;
  if (!request.body) return "";
  const chunks: Uint8Array[] = [];
  let size = 0;
  for await (const chunk of request.body) {
    size += chunk.byteLength;
    if (size > limit) return null;
    chunks.push(chunk);
  }
  return new Blob(chunks).text();
}

async function bearerGiven(request: Request, password: string): Promise<boolean> {
  const header = request.headers.get("authorization") ?? "";
  const [scheme, value] = header.split(" ", 2);
  return scheme.toLowerCase() === "bearer" && value !== undefined && equalSecret(value, password);
}

// The cookie is `<expiry>.<HMAC-SHA256(expiry)>`, keyed by the password: rotating the
// password ends every session. The expiry is checked after the signature.
async function sessionGiven(request: Request, password: string): Promise<boolean> {
  const cookie = (request.headers.get("cookie") ?? "")
    .split(";")
    .map((c) => c.trim())
    .find((c) => c.startsWith(`${COOKIE}=`));
  if (!cookie) return false;
  const [expiry, mac] = cookie.slice(COOKIE.length + 1).split(".", 2);
  if (!/^[0-9]{1,12}$/.test(expiry) || mac === undefined) return false;
  const expected = encoder.encode(await sign(expiry, password));
  const given = encoder.encode(mac);
  if (given.byteLength !== expected.byteLength) return false;
  if (!crypto.subtle.timingSafeEqual(given, expected)) return false;
  return Number(expiry) > Date.now() / 1000;
}

async function sign(data: string, password: string): Promise<string> {
  const key = await crypto.subtle.importKey(
    "raw",
    encoder.encode(password),
    { name: "HMAC", hash: "SHA-256" },
    false,
    ["sign"],
  );
  const mac = new Uint8Array(await crypto.subtle.sign("HMAC", key, encoder.encode(data)));
  return btoa(String.fromCharCode(...mac))
    .replace(/\+/g, "-")
    .replace(/\//g, "_")
    .replace(/=+$/, "");
}

// Both sides hashed first, so the comparison is constant-time over equal lengths.
async function equalSecret(given: string, password: string): Promise<boolean> {
  const digest = (s: string) => crypto.subtle.digest("SHA-256", encoder.encode(s));
  const [a, b] = await Promise.all([digest(given), digest(password)]);
  return crypto.subtle.timingSafeEqual(a, b);
}

function redirect(location: string): Response {
  return new Response(null, {
    status: 303,
    headers: { location, "cache-control": "no-store" },
  });
}

function plain(status: number, text: string): Response {
  return new Response(text, { status, headers: { "cache-control": "no-store" } });
}

function htmlEscape(s: string): string {
  return s.replace(
    /[&<>"']/g,
    (c) => ({ "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;" })[c]!,
  );
}

// The login page: one password field, in the SPA's design language (its tokens copied
// from reg_webapp/frontend/src/tokens.css). It renders on its own: the SPA's bundle and
// fonts sit behind the password too, so the type falls back to the system face.
// simplify: system-ui instead of Schibsted Grotesk; serve the woff2 here if the page
// ever carries more than a field.
function loginPage(host: string, next: string, wrong: boolean): Response {
  const h = htmlEscape(host);
  const error = wrong
    ? `<p class="error" role="alert" id="error"><span aria-hidden="true">✕</span> <span>Wrong password. Check it against the one your data steward sent and try again.</span></p>`
    : "";
  const html = `<!doctype html>
<html lang="en">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<meta name="robots" content="noindex">
<title>Sign in to ${h}</title>
<style>
:root {
  --bg: #fafaf8; --surface: #ffffff; --text: #121412; --text-muted: #5a605c;
  --border: #dadcd9; --accent: #0f6e5c; --accent-hover: #0c5c4d; --accent-fg: #ffffff;
  --accent-bg: #dcefe9; --err: #b3261e; --err-bg: #fbe9e7; --err-border: #f0a8a8;
  --font-ui: "Schibsted Grotesk", system-ui, -apple-system, "Segoe UI", sans-serif;
  --font-mono: "IBM Plex Mono", ui-monospace, "SF Mono", Menlo, monospace;
  --focus-ring: 0 0 0 2px var(--accent-bg), 0 0 0 3px var(--accent);
  color-scheme: light;
}
* { box-sizing: border-box; }
body {
  margin: 0; min-height: 100vh; padding: 12vh 1rem 2rem;
  background: var(--bg); color: var(--text);
  font-family: var(--font-ui); font-size: 0.875rem; line-height: 1.5;
}
main {
  max-width: 24rem; margin: 0 auto; padding: 1rem;
  background: var(--surface); border: 1px solid var(--border); border-radius: 4px;
}
h1 { margin: 0 0 0.5rem; font-size: 1.625rem; font-weight: 700; line-height: 1.1; letter-spacing: -0.03em; }
p { margin: 0 0 1rem; color: var(--text-muted); }
code { font-family: var(--font-mono); font-size: 0.92em; color: var(--text); }
label { display: block; margin-bottom: 0.25rem; font-weight: 500; }
input[type="password"] {
  width: 100%; margin-bottom: 1rem; padding: 0.25rem 0.5rem;
  border: 1px solid var(--border); border-radius: 3px;
  background: var(--surface); color: var(--text); font: inherit; font-size: 0.8125rem;
}
input[type="password"]:focus-visible { outline: none; border-color: var(--accent); box-shadow: var(--focus-ring); }
button {
  padding: 0.5rem 0.75rem; border: 1px solid transparent; border-radius: 3px;
  background: var(--accent); color: var(--accent-fg);
  font: inherit; font-size: 0.8125rem; font-weight: 500; line-height: 1.3; cursor: pointer;
  transition: background 120ms cubic-bezier(0.2, 0, 0, 1);
}
button:hover { background: var(--accent-hover); }
button:focus-visible { outline: none; box-shadow: var(--focus-ring); }
.error {
  display: flex; flex-wrap: wrap; gap: 0.25rem 0.5rem; align-items: baseline; margin: 0 0 1rem; padding: 6px 10px;
  border: 1px solid var(--err-border); border-radius: 4px;
  background: var(--err-bg); color: var(--err); font-size: 0.8125rem; line-height: 1.45;
}
.error > span:last-child { flex: 1 1 14rem; min-width: 0; }
.visually-hidden {
  position: absolute; width: 1px; height: 1px; padding: 0; margin: -1px;
  overflow: hidden; clip: rect(0 0 0 0); white-space: nowrap; border: 0;
}
@media (max-width: 60rem) { input[type="password"] { font-size: 1rem; } }
@media (prefers-reduced-motion: reduce) { button { transition: none; } }
</style>
</head>
<body>
<main>
<h1>Sign in</h1>
<p>Enter the site password for <code>${h}</code>. Your data steward gives it to the researchers who use this site.</p>
${error}
<form method="post" action="${LOGIN_PATH}?next=${htmlEscape(encodeURIComponent(next))}">
<input class="visually-hidden" type="text" name="username" autocomplete="username" value="${h}" readonly tabindex="-1" aria-hidden="true">
<input type="hidden" name="next" value="${htmlEscape(next)}">
<label for="password">Site password</label>
<input type="password" id="password" name="password" autocomplete="current-password" required autofocus${wrong ? ' aria-invalid="true" aria-describedby="error"' : ""}>
<button type="submit">Sign in</button>
</form>
</main>
</body>
</html>
`;
  return new Response(html, {
    status: 401,
    headers: {
      "content-type": "text/html; charset=utf-8",
      "cache-control": "no-store",
      "content-security-policy":
        "default-src 'none'; style-src 'unsafe-inline'; form-action 'self'; frame-ancestors 'none'; base-uri 'none'",
      "referrer-policy": "same-origin",
    },
  });
}
