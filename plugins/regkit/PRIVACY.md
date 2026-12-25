# Privacy Policy

This policy covers the `regkit` plugin, its local tools, the website `https://regkit.se`
and the data stewards' catalogs the plugin author hosts, such as `https://data.swecov.se`.
The plugin is a bundle for Codex and Claude Code. It ships skills and connects to a hosted
register metadata catalog operated by the plugin author: the global catalog at
`https://regkit.se/mcp`. The website is the toolkit's pages and the catalog browser.

## Data handling

- **Queries leave your machine.** When your agent calls a catalog tool, the tool's
  arguments are sent to the hosted server: search terms, register and variable names,
  column names passed to `resolve`, and any `project_data.json` document passed to
  `order`. Do not put personal data or confidential material in these arguments.
  The local tools `reg-mock order` and `reg-mock fetch` call a catalog themselves and send
  it the whole `project_data.json`, from your machine.
  Each call goes to the server it names: in a project that adds a steward's catalog (its
  `steward-catalog` server), a call to it goes to the steward, and a call to the
  plugin's global `catalog`, still available there, goes to the global server.
- The server answers from register metadata only (schemas, value codes, documentation),
  not microdata.
- **Usage statistics.** The hosted catalogs (`https://regkit.se` and each steward catalog
  the plugin author hosts, with their catalog browsers and `/mcp`) record one entry per
  request, kept 3 months,
  read only by the plugin author to see what is used and what fails. An entry holds the
  catalog, the tool or operation, the register or variable ids the request names (for
  the MCP `order` tool, the variables in the project), the search text with any run of
  six or more digits and anything shaped like an email address replaced by `<redacted>`,
  the number of results, the error code, the response status, size and time, whether the
  edge cache answered, the client family read from the User-Agent (for example Claude,
  Cursor, a browser) and the country. It holds no IP address, user id, cookie or raw User-Agent,
  and nothing that links one request to another. Search text is never shown to other
  users. Nothing else from a `project_data.json` is recorded. The regkit.se start page
  itself is not recorded; the catalog API calls it makes (the data holders it lists) are
  counted like any other browsing.
- **The catalog browser** (on regkit.se and the stewards' hosts) handles a project draft in
  three ways:
  - **Kept in the browser.** The draft is saved in the browser's local storage, on your
    machine only.
  - **Sent for checking.** While a project with tables is open, the browser sends the
    whole draft to the catalog's server to check it, about a third of a second after it
    is opened and after each edit. It is recorded only as a usage entry (above) with the
    request statistics: none of the draft's variables or other content, and the draft
    itself is not stored. Keep personal data and confidential material out of a draft
    you open in the hosted browser.
  - **Pick record.** Adding a variable records the variable id, the browser family and
    the country, kept 3 months.

  The `data.swecov.se` website also uses Cloudflare Web Analytics, which sets no cookie.
- **Feedback.** The global catalog's `feedback` tool sends the plugin author a note your
  agent writes, only after you have seen the exact text and agreed. The catalog browser
  on regkit.se has the same as "Report a problem": a form that sends your text with the
  page's address and the catalog version, both shown before you send. In both, runs of
  six or more digits and anything shaped like an email address in the text are replaced
  by `<redacted>`. The note is emailed to the plugin author with the catalog version, the
  client family, the country and the time, and read by a person; it is not stored
  anywhere else. The form takes an email address for a reply if you give one: it goes
  only into that email, so the author can answer, and is not recorded or stored
  anywhere else. The tool has no reply (file an issue for one).

- Apart from that, the catalog server keeps only a short-lived per-client-address
  counter for rate limiting. Cloudflare and Fly.io, which host it, may log requests and
  connection metadata such as IP addresses under their own policies.
- The plugin is designed so that row-level MONA data must not leave MONA. Only aggregate
  statistics may be exported, and the researcher remains responsible for reviewing every
  export before it leaves MONA.

The agent host you run the plugin in (Codex or Claude Code) applies its own data
handling policy to the conversation, including the tool results.

## Contact

Questions can be directed to Adam Altmejd at `adam@altmejd.se`. Bug reports and
documentation fixes are welcome at
<https://github.com/adamaltmejd/regkit/issues>.
