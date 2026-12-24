---
name: catalog-search
description: Query Swedish register metadata (SCB, Socialstyrelsen and other holders)
  through the catalog MCP tools. Use when answering questions about Swedish register
  data — variable definitions, value codes, register schemas, column names, or how data
  is structured across registers and years, or when the user asks to use the plugin
  with a data steward's catalog.
---

# Register metadata queries

The plugin's `catalog` MCP server answers questions about Swedish administrative
registers from the published global catalog (`https://regkit.se/mcp`). Some CLIs name it
`regkit_catalog` and load its tools on demand: look for them before reporting them
missing.

A project whose data comes from a data steward also has the steward's catalog, as its own
`steward-catalog` server with the same query tools (not `feedback`):

- Use `steward-catalog` for what the steward holds, and `catalog` for data outside that.
  Say which catalog each fact came from. A `project_data.json` names its own catalog in
  `catalog` (`project-data` skill).
- A steward answers only for its holdings (plus the shared classifications, value sets,
  codes and documents). `not_found` there means nothing orderable is held under that
  reference, not that the steward lacks it: ask the steward.
- A held table marked `not_orderable` is never entered as a manual source.

To add a steward's catalog, read [data-stewards.md](references/data-stewards.md). `show`
with no `ref` lists a catalog's providers. A catalog holds structural metadata
(registers, tables, variables, value codes, documentation), not microdata.

## Tools

Each tool's parameters are in its MCP schema; this is what each one is for.

  | Tool       | Use it for                                                                                                                                                                                             |
  | ---------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ |
  | `search`   | Free-text search over registers, tables, variables, codes and documents. Start here.                                                                                                                   |
  | `show`     | The summary of any ref: a provider, register, table, variable or classification. No `ref` lists the providers. A provider lists its registers briefly; a register or a table lists its variables 100 at a time: page with `cursor`, or find one by name with `search` and `register`. A set's members are on `show` of the set. A classification (`class/<family>`, listed by `class`) counts the variables that use it and lists them 100 at a time, each with the years and versions it uses: page with `cursor`; its rows are on `segments`. |
  | `segments` | A variable's segments over time: table, period, spelling, type, value set and `state` (`clear`, `ambiguous` or `preliminary`). `evidence=true` adds occurrences.                                       |
  | `values`   | The codes of a value set, by its `value_set` hash (from a segment); several at once with `value_sets` (lists that are versions of one another merge into one table); or the value sets holding a `code` and `label`. |
  | `coverage` | The years a register, table or variable is delivered, with gaps. A register or table lists every release, a very long answer: ask about a variable, or read a table's `period` from `show`.           |
  | `schema`   | `operation`: `schema` (a register's, table's or variable's delivered columns) or `diff` (columns between two periods). Coded variables: page a register's `schema` and read each column's `value_set`. |
  | `resolve`  | Delivered column names (data-file headers) to the variables that deliver them, each match with the tables and years it is delivered under that name: an `ambiguous` name is told apart by those years. Always pass `register`, found by `search` with `type: register`: without it `kon` or `FodAr` matches 20-100 variables. |
  | `graph`    | A ref's relations, narrowed by `kind`: `continues`, `derived_from` or `label_of`. Lineage is `kind=derived_from`.                                                                        |
  | `docs`     | `operation`: `docs_search`, `docs_get` (one documentation entry) or `docs_related` (the documents of a register, table or variable).                                                                   |
  | `order`    | `operation`: `validate`, `order` or (steward catalogs only) `materialize_order` a `project_data.json` (`project` argument); see `project-data`.                                                    |

**A project file on disk** is validated and ordered without retyping it:
`reg-mock order --catalog <catalog-mcp-url> --project project_data.json --operation
validate|order|materialize_order` makes the same `order` call and prints its
`{data, meta}` answer. The URL is the catalog the project's `catalog` names
(`https://regkit.se/mcp` for `global`, `https://<steward-host>/mcp` for a steward, which
may need a credential: [data-stewards.md](references/data-stewards.md), "Stewards behind
a sign-in"). `validate` exits 0 with errors too, so read `data.ok`; a blocked `order` is
a refusal on stderr, exit 2. A large project's answer is long: redirect it to a scratch
file and read that. The `materialize_order` answer is not the order file (`project-data`
skill, step 9). When `reg-mock` cannot make the call (not installed, an installed one
with no `order` yet, which exits 64, no network, no credential), pass the document to the
tool.

**Sensitive data.** `show` and `segments` may mark a variable `sensitive`, and `order`
lists the ordered ones that are marked. The marking is incomplete: a false or absent
`sensitive` does not mean the variable is not sensitive. Never tell a user that a
variable or an order holds no sensitive personal data on the strength of it.

## Conventions

- **Refs.** A `ref` is an FQID (`scb/lisa`, `scb/lisa/kon`) or a bare name: a register,
  table or variable name, matched case-insensitively; a slug matches only where it is
  also the name. A bare name that matches several entities fails with `ambiguous_ref`;
  repeat the call with one of the candidates' FQIDs.
- **Periods.** `period` takes `2019`, `2015..2019`, `LA2019`, `2019-03` or
  `2019-01-01..2019-06-30`. `diff` takes `from` and `to` in the same grammar.
- **Paging.** Open-ended lists return `{"items": [...], "next_cursor": ...}`. Pass
  `next_cursor` back as `cursor`; `limit` defaults to 50 (max 200).

## Responses

A successful call returns `{data, meta}`. `data` is the result; `meta` names the
`api_version` (the API's), the `project_schema_version` (the `project_data.json`
`schema_version` this server's `validate` and `order` admit), the catalog `generation`
and the `catalog_version`, the release the server runs.

A failed call is an MCP tool error carrying `{error, meta}`, where `error` is
`{code, class, message, remediation, fields}`. Act on `code` and follow `remediation`.
These need more than that:

- `not_found` on a steward's catalog: see above.
- `ambiguous_ref`: `fields.candidates` lists the FQIDs to choose from.
- `table_is_register`: the ref is a register with named tables; pick one from
  `fields.tables`.
- `holdings_unavailable`: `materialize_order` on a catalog without holdings (the global
  one); use the steward's catalog.
- `stale_cursor`: the catalog changed; restart the listing without `cursor`.

`catalog_mismatch` is not an error code but a validation finding: the project's `catalog`
names another catalog. `validate` answers it as its one issue, `order` and
`materialize_order` as the one finding of `order_blocked`. Ask the server of the catalog
the project names; don't edit the project's `catalog`.

## Workflow

1. `search` for the concept (Swedish terms usually match best, e.g. `inkomst`).
2. `show` the variable or register FQID from the hit.
3. `segments`, `values` and `coverage` for segments, codes and years.

## Feedback

The global catalog has a `feedback` tool: a short note about the toolkit. A steward's
catalog has none.

- Offer it when a tool answer looks wrong, a variable or value code is missing, or a
  skill step did not work.
- Write the note, show the user the exact text and send it only after they say yes.
  Send nothing they have not seen.
- Never include register values, project contents, or names of people or projects. The
  server replaces runs of six or more digits and anything shaped like an email address with `<redacted>`, but that is a guard,
  not a licence.
- There is no reply. A user who wants one files an issue.

If a tool behaves differently from this page, trust its MCP schema, and send a note with
`feedback` or file an issue at
<https://github.com/adamaltmejd/regkit/issues>.
