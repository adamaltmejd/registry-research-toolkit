-- The catalog file, schema v8 (crates/DESIGN.md, "The catalog builder").
PRAGMA page_size = 4096;
PRAGMA application_id = 1380271939;      -- 'REGC'
-- user_version: emit sets it from reg_core::CATALOG_SCHEMA_VERSION (= meta schema_version).
PRAGMA encoding = 'UTF-8';

-- Scalar facts. Required keys: schema_version, generation_id, catalog_version,
-- builder_version, sqlite_version, open_start, open_end, curation_digest,
-- period_grammar, delivery_name_grammar.
CREATE TABLE meta (
  key   TEXT PRIMARY KEY,
  value TEXT NOT NULL
) STRICT, WITHOUT ROWID;

-- Pinned inputs. Every locator names one; generation_id hashes these rows.
CREATE TABLE input (
  id         INTEGER PRIMARY KEY,
  name       TEXT NOT NULL UNIQUE,        -- 'demo'
  repo       TEXT NOT NULL,
  commit_sha TEXT NOT NULL,
  path       TEXT NOT NULL,
  sha256     TEXT NOT NULL,
  bytes      INTEGER NOT NULL
) STRICT;

-- Interned text: names, labels, definitions, codes, code labels, evidence.
-- Deduplicated on (lang, body) by the build; no UNIQUE index (it would store every
-- body twice).
CREATE TABLE text (
  id   INTEGER PRIMARY KEY,
  lang TEXT NOT NULL DEFAULT 'sv',
  body TEXT NOT NULL
) STRICT;

-- Folded column names (reg-core fold_identity; NFC is open, crates/DESIGN.md).
-- Identity and header lookup use these.
CREATE TABLE name_fold (
  id     INTEGER PRIMARY KEY,
  folded TEXT NOT NULL UNIQUE
) STRICT;

-- Exact delivered spellings, evidence and display.
CREATE TABLE spelling (
  id      INTEGER PRIMARY KEY,
  exact   TEXT NOT NULL UNIQUE,
  fold_id INTEGER NOT NULL REFERENCES name_fold(id)
) STRICT;
CREATE INDEX spelling_fold ON spelling(fold_id);

-- Curation statements that won at least one field, link or assignment.
CREATE TABLE statement (
  id            INTEGER PRIMARY KEY,
  hash          TEXT NOT NULL UNIQUE,     -- hash of normalized content
  kind          TEXT NOT NULL CHECK (kind IN ('assert','set','link')),
  file          TEXT NOT NULL,            -- curation path, repo-relative
  line          INTEGER NOT NULL,
  evidence_text INTEGER REFERENCES text(id),
  caveat_text   INTEGER REFERENCES text(id)
) STRICT;

CREATE TABLE provider (
  id        INTEGER PRIMARY KEY,
  pid       TEXT NOT NULL UNIQUE,         -- 'demo'
  name_text INTEGER NOT NULL REFERENCES text(id),
  url       TEXT
) STRICT;

CREATE TABLE register (
  id               INTEGER PRIMARY KEY,
  provider_id      INTEGER NOT NULL REFERENCES provider(id),
  pid              TEXT NOT NULL UNIQUE,  -- 'demo/hush'
  name_text        INTEGER NOT NULL REFERENCES text(id),
  description_text INTEGER REFERENCES text(id),
  start            INTEGER NOT NULL,      -- hull of its tables' coverage
  end              INTEGER NOT NULL,
  CHECK (start < end)
) STRICT;
CREATE INDEX register_provider ON register(provider_id);

-- Tables. A timeless table (lookup) has grain 'none' and one span [open_start, open_end).
CREATE TABLE tbl (
  id               INTEGER PRIMARY KEY,
  register_id      INTEGER NOT NULL REFERENCES register(id),
  pid              TEXT NOT NULL UNIQUE,  -- 'demo/hush/individ'; implicit = register pid
  name_text        INTEGER NOT NULL REFERENCES text(id),
  description_text INTEGER REFERENCES text(id),
  role             TEXT NOT NULL CHECK (role IN ('data','codelist')),
  implicit         INTEGER NOT NULL CHECK (implicit IN (0,1)),
  timeless         INTEGER NOT NULL CHECK (timeless IN (0,1)),
  cadence          TEXT CHECK (cadence IN ('year','half','quarter','month','day','irregular')),
  start            INTEGER NOT NULL,      -- coverage hull
  end              INTEGER NOT NULL,
  -- Each delivery holds the table from its start to its own date (curated; DESIGN.md,
  -- "Cumulative tables"): a holdings build keeps the newest steward extract.
  cumulative       INTEGER NOT NULL CHECK (cumulative IN (0,1)),
  CHECK (start < end),
  CHECK (timeless = 0 OR cadence IS NULL),
  CHECK (timeless = 0 OR cumulative = 0)
) STRICT;
CREATE INDEX tbl_register ON tbl(register_id);

CREATE TABLE tbl_span (
  table_id INTEGER NOT NULL REFERENCES tbl(id),
  start    INTEGER NOT NULL,
  end      INTEGER NOT NULL,
  PRIMARY KEY (table_id, start),
  CHECK (start < end)
) STRICT, WITHOUT ROWID;

-- Stated deliveries. Never synthesized. An unparsed release has no period and no
-- primary flag. Among parsed editions of one (table, start, end, qualifier), one is
-- primary.
CREATE TABLE release (
  id               INTEGER PRIMARY KEY,
  table_id         INTEGER NOT NULL REFERENCES tbl(id),
  parse_state      TEXT NOT NULL CHECK (parse_state IN ('parsed','unparsed','curated')),
  start            INTEGER,
  end              INTEGER,
  grain            TEXT CHECK (grain IN ('year','half','quarter','month','day','span')),
  edition          TEXT NOT NULL CHECK (edition IN ('final','unstated','preliminary')),
  qualifier        TEXT NOT NULL DEFAULT '',  -- free text from the name; '' = none
  is_primary       INTEGER CHECK (is_primary IN (0,1)),
  -- 1: a non-primary edition differs from its primary on a key's spellings or type
  -- families (resolve's F7); the order check's `edition_disagreement` reads it.
  edition_disagreement INTEGER NOT NULL CHECK (edition_disagreement IN (0,1)),
  name_text       INTEGER NOT NULL REFERENCES text(id),  -- literal delivery name
  -- The name of the table the reader placed the release in, before curation: an order
  -- names it per era when a merge moved the release (crates/DESIGN.md, "Merged variants").
  delivered_text   INTEGER NOT NULL REFERENCES text(id),
  description_text INTEGER REFERENCES text(id),
  source_key       TEXT NOT NULL,         -- opaque: 'r18774', or 'stmt:<hash>' if asserted
  input_id         INTEGER REFERENCES input(id),  -- NULL only when asserted
  locator          TEXT,
  UNIQUE (table_id, source_key),
  CHECK ((input_id IS NULL) = (locator IS NULL)),
  CHECK ((parse_state = 'unparsed') = (start IS NULL)),
  CHECK ((start IS NULL) = (end IS NULL)),
  CHECK ((start IS NULL) = (grain IS NULL)),
  CHECK ((start IS NULL) = (is_primary IS NULL)),
  CHECK (start IS NULL OR start < end)
) STRICT;
CREATE INDEX release_table ON release(table_id, start);

CREATE TABLE release_population (
  release_id      INTEGER NOT NULL REFERENCES release(id),
  ord             INTEGER NOT NULL,
  name_text       INTEGER NOT NULL REFERENCES text(id),
  definition_text INTEGER REFERENCES text(id),
  ref_day         INTEGER,
  PRIMARY KEY (release_id, ord)
) STRICT, WITHOUT ROWID;

-- Variables: register-scoped. label/definition are the latest primary run, for lists.
CREATE TABLE variable (
  id              INTEGER PRIMARY KEY,
  register_id     INTEGER NOT NULL REFERENCES register(id),
  pid             TEXT NOT NULL UNIQUE,   -- 'demo/hush/alder'
  label_text      INTEGER NOT NULL REFERENCES text(id),
  definition_text INTEGER REFERENCES text(id),
  description_text INTEGER REFERENCES text(id),       -- one curated variable description
  code_spelling   TEXT CHECK (code_spelling = 'undotted'), -- curated; NULL: unknown
  -- Facts of the variable, over all its occurrences; NULL: nothing states them.
  -- What each source said is on occurrence (and its override's source_value).
  sensitive       INTEGER CHECK (sensitive IN (0,1)),
  identifier      INTEGER CHECK (identifier IN (0,1)),
  start          INTEGER NOT NULL,       -- hull of its segments
  end             INTEGER NOT NULL,
  CHECK (start < end)
) STRICT;
CREATE INDEX variable_register ON variable(register_id, pid);

-- Definition runs: descriptive text over time.
CREATE TABLE variable_text (
  variable_id     INTEGER NOT NULL REFERENCES variable(id),
  start           INTEGER NOT NULL,
  end             INTEGER NOT NULL,
  label_text      INTEGER NOT NULL REFERENCES text(id),
  definition_text INTEGER REFERENCES text(id),
  opdef_text      INTEGER REFERENCES text(id),   -- operational definition
  unit_text       INTEGER REFERENCES text(id),
  PRIMARY KEY (variable_id, start),
  CHECK (start < end)
) STRICT, WITHOUT ROWID;

-- A date variable's special values (crates/DESIGN.md, "Date encodings"), in code order.
CREATE TABLE variable_special_value (
  variable_id INTEGER NOT NULL REFERENCES variable(id),
  ord         INTEGER NOT NULL,
  code_text   INTEGER NOT NULL REFERENCES text(id),
  label_text  INTEGER REFERENCES text(id),
  PRIMARY KEY (variable_id, ord)
) STRICT, WITHOUT ROWID;

-- Content-addressed code lists. A classification version's content is one of these.
CREATE TABLE valueset (
  id               INTEGER PRIMARY KEY,
  hash             TEXT NOT NULL UNIQUE,  -- sha256 of the canonical item list
  n_items          INTEGER NOT NULL,
  hierarchical     INTEGER NOT NULL CHECK (hierarchical IN (0,1)),
  -- From curation only (D29), see emit.rs. Deferred: class_version is declared after.
  class_version_id INTEGER REFERENCES class_version(id) DEFERRABLE INITIALLY DEFERRED,
  class_match      TEXT CHECK (class_match IN ('equal','subset')),
  CHECK ((class_version_id IS NULL) = (class_match IS NULL))
) STRICT;

-- The names sources give a value set (a code-list title).
CREATE TABLE valueset_name (
  valueset_id INTEGER NOT NULL REFERENCES valueset(id),
  input_id    INTEGER NOT NULL REFERENCES input(id),
  name_text   INTEGER NOT NULL REFERENCES text(id),
  PRIMARY KEY (valueset_id, input_id, name_text)
) STRICT, WITHOUT ROWID;

CREATE TABLE vs_item (
  valueset_id INTEGER NOT NULL REFERENCES valueset(id),
  ord         INTEGER NOT NULL,           -- 0..n_items-1, canonical order
  code_text   INTEGER NOT NULL REFERENCES text(id),
  label_text  INTEGER REFERENCES text(id),
  level       INTEGER NOT NULL DEFAULT 1,
  parent_ord  INTEGER,
  sentinel    INTEGER NOT NULL DEFAULT 0 CHECK (sentinel IN (0,1)),  -- "unknown" etc.
  PRIMARY KEY (valueset_id, ord)
) STRICT, WITHOUT ROWID;

-- Per-code validity dates are applied at read time and not stored (design D30).

CREATE TABLE class_family (
  id               INTEGER PRIMARY KEY,
  pid              TEXT NOT NULL UNIQUE,  -- 'class/sun'
  kind             TEXT NOT NULL CHECK (kind IN ('classification')),
  name_text        INTEGER NOT NULL REFERENCES text(id),
  publisher_text   INTEGER REFERENCES text(id),
  description_text INTEGER REFERENCES text(id)
) STRICT;

CREATE TABLE class_version (
  id          INTEGER PRIMARY KEY,
  family_id   INTEGER NOT NULL REFERENCES class_family(id),
  pid         TEXT NOT NULL UNIQUE,       -- 'class/sun/2020'
  label_text  INTEGER NOT NULL REFERENCES text(id),
  start       INTEGER NOT NULL,
  end         INTEGER NOT NULL,
  valueset_id INTEGER NOT NULL REFERENCES valueset(id),
  part_text   INTEGER REFERENCES text(id),  -- the line inside a family with several (SUN's 'Utbildningsnivå')
  CHECK (start < end)
) STRICT;
CREATE INDEX class_version_family ON class_version(family_id, start);

-- Segments: maximal runs of one form of a variable in one table. One folded
-- spelling per (variable, table) at a time. spelling_id = exact spelling of the latest
-- primary occurrence.
-- Form fields are NULL where the covering occurrences disagree.
CREATE TABLE segment (
  id               INTEGER PRIMARY KEY,
  variable_id      INTEGER NOT NULL REFERENCES variable(id),
  table_id         INTEGER NOT NULL REFERENCES tbl(id),
  -- In a table with concurrent releases, the primary release whose occurrences it holds
  -- (crates/DESIGN.md, "Concurrent releases"); NULL elsewhere.
  release_id       INTEGER REFERENCES release(id),
  fold_id          INTEGER NOT NULL REFERENCES name_fold(id),
  start            INTEGER NOT NULL,
  end              INTEGER NOT NULL,
  spelling_id      INTEGER NOT NULL REFERENCES spelling(id),
  dtype            TEXT,                  -- published name: 'integer','decimal','text','date',... (reg_frame::dtype_info)
  length           INTEGER,
  date_encoding    TEXT CHECK (date_encoding IN ('date','year','yyyymm','yyyymmdd')),  -- a date held as text or a number
  valueset_id      INTEGER REFERENCES valueset(id),
  class_version_id INTEGER REFERENCES class_version(id),
  coded            TEXT NOT NULL CHECK (coded IN ('yes','no','unknown')),
  role             TEXT NOT NULL CHECK (role IN ('time_start','time_stop','time_point','measure','code','label')),
  row_key          INTEGER NOT NULL CHECK (row_key IN (0,1)),  -- curated (`set row_key`); never from identifier
  state            TEXT NOT NULL CHECK (state IN ('clear','ambiguous','preliminary')),
  CHECK (start < end)
) STRICT;
CREATE UNIQUE INDEX segment_variable ON segment(variable_id, table_id, release_id, start);
CREATE INDEX segment_table    ON segment(table_id, start);
CREATE INDEX segment_fold     ON segment(fold_id);
CREATE INDEX segment_valueset ON segment(valueset_id, variable_id) WHERE valueset_id IS NOT NULL;
CREATE INDEX segment_class    ON segment(class_version_id, variable_id) WHERE class_version_id IS NOT NULL;

-- Occurrences: one column as documented in one period. The atom; evidence.
-- override_mask bits: 0 spelling, 1 dtype, 2 length, 3 date_encoding, 4 valueset,
-- 5 class_version, 6 coded, 7 sensitive, 8 identifier, 9 role, 10 label, 11 definition, 12 opdef, 13 unit, 14 period, 15 table, 16 variable, 17 row_key. Bit set: see override; no override row = the field's default rule.
CREATE TABLE occurrence (
  id               INTEGER PRIMARY KEY,
  table_id         INTEGER NOT NULL REFERENCES tbl(id),
  release_id       INTEGER REFERENCES release(id),
  start            INTEGER,                           -- NULL only when unplaced
  end              INTEGER,
  spelling_id      INTEGER REFERENCES spelling(id),   -- NULL = documented without column
  source_key       TEXT NOT NULL,                     -- opaque: 'v2267', 'n:alder'
  label_text       INTEGER REFERENCES text(id),
  definition_text  INTEGER REFERENCES text(id),
  opdef_text       INTEGER REFERENCES text(id),
  unit_text        INTEGER REFERENCES text(id),
  quality_note_text INTEGER REFERENCES text(id),      -- the provider's, verbatim
  dtype            TEXT,
  length           INTEGER,
  date_encoding    TEXT CHECK (date_encoding IN ('date','year','yyyymm','yyyymmdd')),
  valueset_id      INTEGER REFERENCES valueset(id),
  class_version_id INTEGER REFERENCES class_version(id),
  coded            TEXT NOT NULL CHECK (coded IN ('yes','no','unknown')),
  sensitive        INTEGER CHECK (sensitive IN (0,1)),
  -- What the source's own metadata marks of the column; curation never changes it.
  source_sensitive INTEGER CHECK (source_sensitive IN (0,1)),
  identifier       INTEGER CHECK (identifier IN (0,1)),
  role             TEXT NOT NULL CHECK (role IN ('time_start','time_stop','time_point','measure','code','label')),
  variable_id      INTEGER REFERENCES variable(id),   -- NULL when withheld, unplaced, or a
                                                      -- marker of a key that never has a column
  segment_id       INTEGER REFERENCES segment(id),    -- NULL unless status = 'used'
  status           TEXT NOT NULL CHECK (status IN ('used','withheld','shadowed','gap_marker','rejected','unplaced')),
  override_mask    INTEGER NOT NULL DEFAULT 0,
  CHECK ((start IS NULL) = (end IS NULL)),
  CHECK ((status = 'unplaced') = (start IS NULL)),
  CHECK (start IS NULL OR start < end),
  CHECK ((status = 'used') = (segment_id IS NOT NULL)),
  CHECK (status NOT IN ('withheld','unplaced') OR variable_id IS NULL),
  CHECK (status IN ('withheld','unplaced','gap_marker') OR variable_id IS NOT NULL),
  CHECK (status = 'unplaced' OR (status = 'gap_marker') = (spelling_id IS NULL))
) STRICT;
CREATE INDEX occurrence_segment  ON occurrence(segment_id) WHERE segment_id IS NOT NULL;
CREATE INDEX occurrence_variable ON occurrence(variable_id, start);
CREATE INDEX occurrence_release  ON occurrence(release_id, variable_id) WHERE release_id IS NOT NULL;
CREATE INDEX occurrence_table    ON occurrence(table_id, start);
CREATE INDEX occurrence_key      ON occurrence(table_id, source_key);  -- build and debug only

-- Value sets a source states per population when they differ within one occurrence
-- (design D31). The occurrence's own valueset_id stays NULL until curation sets one, and
-- F6 is raised once per key. Empty in milestone A.
CREATE TABLE occurrence_population_valueset (
  occurrence_id  INTEGER NOT NULL REFERENCES occurrence(id),
  population_ord INTEGER NOT NULL,        -- release_population.ord of the occurrence's release
  valueset_id    INTEGER NOT NULL REFERENCES valueset(id),
  -- several rows for one population are alternatives its source rows disagree on (F6)
  PRIMARY KEY (occurrence_id, population_ord, valueset_id)
) STRICT, WITHOUT ROWID;

-- The operational definitions and units of an occurrence whose source rows disagree on
-- them (crates/DESIGN.md, "Row texts"): a listed field is empty on the occurrence, unless
-- curation set it. Where curation did, the list is evidence.
CREATE TABLE occurrence_row_text (
  occurrence_id INTEGER NOT NULL REFERENCES occurrence(id),
  ord           INTEGER NOT NULL,
  opdef_text    INTEGER REFERENCES text(id),
  unit_text     INTEGER REFERENCES text(id),
  PRIMARY KEY (occurrence_id, ord),
  CHECK (opdef_text IS NOT NULL OR unit_text IS NOT NULL)
) STRICT, WITHOUT ROWID;

-- Non-source winners. subject_kind names the table subject_id points into.
CREATE TABLE override (
  subject_kind TEXT NOT NULL CHECK (subject_kind IN ('occurrence','table','release','variable','register','valueset','class_version','set')),
  subject_id   INTEGER NOT NULL,
  field        TEXT NOT NULL,             -- the closed field schema of `set`
  prov         TEXT NOT NULL CHECK (prov IN ('curated','rule')),
  statement_id INTEGER REFERENCES statement(id),
  rule_code    TEXT,
  value        TEXT,                      -- winning value, rendered
  source_value TEXT,                      -- losing source value; NULL = source silent
  PRIMARY KEY (subject_kind, subject_id, field),
  CHECK ((prov = 'curated') = (statement_id IS NOT NULL)),
  CHECK ((prov = 'rule') = (rule_code IS NOT NULL)),
  CHECK (subject_kind <> 'occurrence' OR field <> 'description')
) STRICT, WITHOUT ROWID;

-- Gaps inside a coverage hull, with a reason (design T5).
CREATE TABLE gap (
  subject_kind TEXT NOT NULL CHECK (subject_kind IN ('table','variable')),
  subject_id   INTEGER NOT NULL,
  table_id     INTEGER NOT NULL REFERENCES tbl(id),
  start        INTEGER NOT NULL,
  end          INTEGER NOT NULL,
  reason       TEXT NOT NULL CHECK (reason IN ('no_release','release_without_column','documented_without_column','ambiguous','withheld')),
  PRIMARY KEY (subject_kind, subject_id, table_id, start),
  CHECK (start < end)
) STRICT, WITHOUT ROWID;

-- Typed edges. Table succession is kind 'continues' between tables, at_start = the
-- day the successor takes over.
CREATE TABLE relation (
  id           INTEGER PRIMARY KEY,
  kind         TEXT NOT NULL CHECK (kind IN ('continues','derived_from','label_of')),
  subject_kind TEXT NOT NULL CHECK (subject_kind IN ('variable','table','register','class_version')),
  subject_id   INTEGER NOT NULL,
  object_kind  TEXT NOT NULL CHECK (object_kind IN ('variable','table','register','class_version')),
  object_id    INTEGER NOT NULL,
  at_start     INTEGER,
  at_end       INTEGER,
  prov         TEXT NOT NULL CHECK (prov IN ('source','curated','rule')),
  statement_id INTEGER REFERENCES statement(id),
  caveat_text  INTEGER REFERENCES text(id),
  UNIQUE (kind, subject_kind, subject_id, object_kind, object_id, at_start),
  CHECK (kind <> 'continues' OR subject_kind = object_kind)
) STRICT;
CREATE INDEX relation_subject ON relation(subject_kind, subject_id, kind);
CREATE INDEX relation_object  ON relation(object_kind, object_id, kind);

-- Series breaks on one entity (crates/DESIGN.md, "Series breaks"): the source's, or
-- curated. A release break is scoped to its release's period; `at` is the break day,
-- when stated; `text_id` NULL when the source says nothing beyond the entity's name.
CREATE TABLE series_break (
  id           INTEGER PRIMARY KEY,
  subject_kind TEXT NOT NULL CHECK (subject_kind IN ('register','table','release','variable')),
  subject_id   INTEGER NOT NULL,
  at           INTEGER,
  text_id      INTEGER REFERENCES text(id),
  prov         TEXT NOT NULL CHECK (prov IN ('source','curated')),
  statement_id INTEGER REFERENCES statement(id),
  CHECK ((prov = 'curated') = (statement_id IS NOT NULL)),
  CHECK (prov = 'source' OR text_id IS NOT NULL)
) STRICT;
CREATE INDEX series_break_subject ON series_break(subject_kind, subject_id);

-- Curated sets (within one register, the picking unit) and tags (cross-register,
-- search only). Authored with `set` on variables (fields `sets`, `tags`).
CREATE TABLE var_set (
  id               INTEGER PRIMARY KEY,
  kind             TEXT NOT NULL CHECK (kind IN ('set','tag')),
  pid              TEXT NOT NULL UNIQUE,  -- 'set/<provider>/<register>/<slug>' or 'tag/<slug>'
  register_id      INTEGER REFERENCES register(id),
  name_text        INTEGER NOT NULL REFERENCES text(id),
  description_text INTEGER REFERENCES text(id),
  CHECK ((kind = 'set') = (register_id IS NOT NULL))
) STRICT;
CREATE INDEX var_set_register ON var_set(register_id) WHERE register_id IS NOT NULL;

CREATE TABLE var_set_member (
  set_id      INTEGER NOT NULL REFERENCES var_set(id),
  variable_id INTEGER NOT NULL REFERENCES variable(id),
  ord         INTEGER NOT NULL,
  PRIMARY KEY (set_id, variable_id)
) STRICT, WITHOUT ROWID;
CREATE INDEX var_set_member_variable ON var_set_member(variable_id);

-- Axis order belongs to the set; facet values are lexical presentation sort keys.
CREATE TABLE var_set_axis (
  set_id INTEGER NOT NULL REFERENCES var_set(id),
  axis TEXT NOT NULL,
  ord INTEGER NOT NULL,
  label_text INTEGER NOT NULL REFERENCES text(id),
  PRIMARY KEY (set_id, axis),
  UNIQUE (set_id, ord)
) STRICT, WITHOUT ROWID;

CREATE TABLE var_set_member_facet (
  set_id INTEGER NOT NULL,
  variable_id INTEGER NOT NULL,
  axis TEXT NOT NULL,
  value TEXT NOT NULL,
  label_text INTEGER NOT NULL REFERENCES text(id),
  PRIMARY KEY (set_id, variable_id, axis),
  FOREIGN KEY (set_id, variable_id) REFERENCES var_set_member(set_id, variable_id),
  FOREIGN KEY (set_id, axis) REFERENCES var_set_axis(set_id, axis)
) STRICT, WITHOUT ROWID;

CREATE TABLE doc (
  id         INTEGER PRIMARY KEY,
  hash       TEXT NOT NULL UNIQUE,        -- sha256 of the original bytes
  kind       TEXT NOT NULL CHECK (kind IN ('parsed','pdf')),
  title_text INTEGER NOT NULL REFERENCES text(id),
  document_title_text INTEGER REFERENCES text(id),  -- the published document's; NULL when unknown
  licence    TEXT NOT NULL,
  bytes      INTEGER NOT NULL,
  url        TEXT,
  input_id   INTEGER REFERENCES input(id),
  content    BLOB,                        -- the original bytes, pdf only (crates/DESIGN.md C-7)
  CHECK ((kind = 'pdf') = (content IS NOT NULL))
) STRICT;

CREATE TABLE doc_section (
  id      INTEGER PRIMARY KEY,            -- rowid for the FTS external content
  doc_id  INTEGER NOT NULL REFERENCES doc(id),
  ord     INTEGER NOT NULL,
  heading TEXT,
  page    INTEGER,
  body    TEXT NOT NULL,
  UNIQUE (doc_id, ord)
) STRICT;

CREATE VIRTUAL TABLE doc_fts USING fts5(
  heading, body,
  content = 'doc_section', content_rowid = 'id',
  tokenize = 'unicode61 remove_diacritics 2'
);

CREATE TABLE doc_link (
  doc_id       INTEGER NOT NULL REFERENCES doc(id),
  subject_kind TEXT NOT NULL CHECK (subject_kind IN ('register','table','variable','class_family','valueset')),
  subject_id   INTEGER NOT NULL,
  page         INTEGER NOT NULL DEFAULT 0,  -- 0 = whole document
  prov         TEXT NOT NULL CHECK (prov IN ('source')),
  PRIMARY KEY (doc_id, subject_kind, subject_id, page)
) STRICT, WITHOUT ROWID;
CREATE INDEX doc_link_subject ON doc_link(subject_kind, subject_id);

-- One public namespace across kinds; bare-name lookup. The only pid -> row id path.
CREATE TABLE ident (
  pid         TEXT PRIMARY KEY,
  kind        TEXT NOT NULL CHECK (kind IN ('provider','register','table','variable','set','tag','class_family','class_version')),
  entity_id   INTEGER NOT NULL,
  register_id INTEGER REFERENCES register(id),
  name_fold   TEXT NOT NULL               -- folded last path segment
) STRICT, WITHOUT ROWID;
CREATE INDEX ident_name ON ident(name_fold, kind);
CREATE UNIQUE INDEX ident_entity ON ident(kind, entity_id);

-- Retired ids: published, never reused, never redirected.
CREATE TABLE ident_retired (
  pid        TEXT PRIMARY KEY,
  kind       TEXT NOT NULL,
  retired_in TEXT NOT NULL,               -- catalog_version that retired it
  reason     TEXT NOT NULL CHECK (reason IN ('merged','split','withdrawn'))
) STRICT, WITHOUT ROWID;

-- Every folded name a variable was ever documented under (any status but withheld).
-- Serves header lookup.
CREATE TABLE alias (
  fold_id     INTEGER NOT NULL REFERENCES name_fold(id),
  variable_id INTEGER NOT NULL REFERENCES variable(id),
  kind        TEXT NOT NULL CHECK (kind IN ('delivered')),
  PRIMARY KEY (fold_id, variable_id)
) STRICT, WITHOUT ROWID;
CREATE INDEX alias_variable ON alias(variable_id);

-- Search: one row per searchable entity; rowid shared with the FTS index.
-- A 'code' row is a distinct (code, label) pair of the referenced value sets; their
-- value sets are in search_code_valueset. sort_key breaks bm25 ties
-- deterministically (pid, or 'code' U+001F 'label').
CREATE TABLE search_item (
  id          INTEGER PRIMARY KEY,
  kind        TEXT NOT NULL CHECK (kind IN ('register','table','variable','code','document')),
  entity_id   INTEGER,                    -- NULL for 'code'
  code_text   INTEGER REFERENCES text(id),      -- 'code' only
  label_text  INTEGER REFERENCES text(id),      -- 'code' only; NULL when the item has no label
  register_id INTEGER REFERENCES register(id),
  start       INTEGER,                    -- coverage hull, for the period filter
  end         INTEGER,
  sort_key    TEXT NOT NULL UNIQUE,
  CHECK ((kind = 'code') = (code_text IS NOT NULL)),
  CHECK ((kind = 'code') = (entity_id IS NULL)),
  CHECK (kind = 'code' OR label_text IS NULL)
) STRICT;

-- A 'code' row's value sets: those some segment references that hold its pair. The
-- drill-down from a code hit (`values?code=`) and its count. It replaces an index on
-- vs_item(code_text, label_text) that covered every value set (107 MB at 0.80.0).
-- simplify: 5.4M rows, about 59 MB at 0.80.0 (90% of vs_item's rows); packing each
-- code row's ids into one value on search_item is the next lever if size matters.
CREATE TABLE search_code_valueset (
  item_id     INTEGER NOT NULL REFERENCES search_item(id),
  valueset_id INTEGER NOT NULL REFERENCES valueset(id),
  PRIMARY KEY (item_id, valueset_id)
) STRICT, WITHOUT ROWID;

CREATE VIRTUAL TABLE search USING fts5(
  name, label, body,                      -- pid + spellings; labels; definitions
  content = '',
  tokenize = 'unicode61 remove_diacritics 2',
  prefix = '2 3'
);

-- Supplementary occurrence text with the primary row's name, label and body as
-- context for AND queries. Keeping a separate corpus preserves primary BM25 scores.
CREATE VIRTUAL TABLE search_description USING fts5(
  name, label, body,
  content = '',
  tokenize = 'unicode61 remove_diacritics 2',
  prefix = '2 3'
);
