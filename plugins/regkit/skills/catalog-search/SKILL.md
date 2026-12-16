---
name: catalog-search
description: Query Swedish register metadata (SCB, Socialstyrelsen and other holders)
  through the catalog MCP tools. Use when answering questions about Swedish register
  data — variable definitions, value codes, register schemas, column names, or how data
  is structured across registers and years, or when the user asks to use the plugin
  with a data steward's catalog.
---

# Register metadata queries

The plugin's `catalog` MCP server (in some CLIs `regkit_catalog`, its tools loaded on
demand: look for them before reporting them missing) answers questions about Swedish administrative
registers from the published global catalog (`https://regkit.se/mcp`). A project
whose data comes from a data steward adds the steward's catalog as its own
`steward-catalog` server, which answers the same catalog query tools (not `feedback`) but only for what the steward holds (plus the shared
classifications, value sets, codes and documents): in such a project use
`steward-catalog` for the steward's holdings and the plugin's `catalog` for data outside
them, saying which catalog each fact came from; a `project_data.json` names its own in
`catalog` (`project-data` skill). A `not_found` there
means nothing orderable is held under that reference, not that the steward lacks it (ask
the steward), and a held table marked `not_orderable` is
not to be entered as a manual source (data-stewards.md). To add one, read [data-stewards.md](references/data-stewards.md).
`show` with no `ref` lists a catalog's providers. A catalog holds structural metadata —
registers, tables, variables, value codes, documentation — not microdata.

## Tools

Each tool's parameters are in its MCP schema; this is what each one is for.

  | Tool       | Use it for                                                                                                                                                                                             |
  | ---------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ |
  | `search`   | Free-text search over registers, tables, variables, codes and documents. Start here.                                                                                                                   |
  | `show`     | The summary of any ref: a provider, register, table or variable. No `ref` lists the providers. A provider lists its registers briefly; a register lists its variables 100 at a time: page with `cursor`, or find one by name with `search` and `register`. A set's members are on `show` of the set. |
  | `segments` | A variable's segments over time: table, period, spelling, type, value set and `state` (`clear`, `ambiguous` or `preliminary`). `evidence=true` adds occurrences.                                       |
  | `values`   | The codes of a value set, by its `value_set` hash (from a segment), or the value sets holding a `code` and `label` (from a `code` search hit).                                                         |
  | `coverage` | The years a register, table or variable is delivered, with gaps.                                                                                                                                       |
  | `schema`   | `operation`: `schema` (a register's, table's or variable's delivered columns) or `diff` (columns between two periods). Coded variables: page a register's `schema` and read each column's `value_set`. |
  | `resolve`  | Delivered column names (data-file headers) to the variables that deliver them, each match with the tables and years it is delivered under that name: an `ambiguous` name is told apart by those years. Always pass `register`, found by `search` with `type: register`: without it `kon` or `FodAr` matches 20-100 variables. |
  | `graph`    | A ref's relations, narrowed by `kind`: `continues`, `derived_from`, `equivalent` or `label_of`. Lineage is `kind=derived_from`.                                                                        |
  | `docs`     | `operation`: `docs_search`, `docs_get` (one documentation entry) or `docs_related` (the documents of a register, table or variable).                                                                   |
  | `order`    | `operation`: `validate`, `order` or (steward catalogs only) `materialize_order` a `project_data.json` (`project` argument); see `project-data`.                                                    |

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
`{code, class, message, remediation, fields}`. Act on `code` and follow `remediation`:

- `ambiguous_ref`: `fields.candidates` lists the FQIDs to choose from.
- `not_found`: search for the entity and use its FQID.
- `retired_ref`: the id was retired in `fields.retired_in`; search for the entity again.
- `table_is_register`: the ref is a register with named tables; pick one from
  `fields.tables`.
- `order_blocked`: `fields.findings` lists every blocking issue of the order.
- `invalid_parameter`, `invalid_ref`, `invalid_period`, `project_invalid`: fix the named
  argument or the project.
- `invalid_cursor`, `stale_cursor`: restart the listing without `cursor`.
- `holdings_unavailable`: `materialize_order` on a catalog without holdings (the global
  one); use the steward's catalog.
- `catalog_mismatch`: the project's `catalog` names another catalog. `validate` answers
  it as its one issue, `order` and `materialize_order` as the one finding of
  `order_blocked`. Ask the server of the catalog the project names; don't edit the
  project's `catalog`.
- `project_unnamed`, `order_manual_only`: `materialize_order` needs a project `name` and
  at least one catalog source.
- `docs_unavailable`: the catalog has no documents.
- `rate_limited`: wait before retrying.
- `catalog_unavailable`, `internal_error`: a server fault; retry later or file an issue.

## Workflow

1. `search` for the concept (Swedish terms usually match best, e.g. `inkomst`).
2. `show` the variable or register FQID from the hit.
3. `segments`, `values` and `coverage` for segments, codes and years.

## Feedback

The global catalog has a `feedback` tool: a short note to the toolkit's maintainer, read
by a person. A steward's catalog has none.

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
<https://github.com/adamaltmejd/registry-research-toolkit/issues>.
