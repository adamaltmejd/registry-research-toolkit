//! `show`: the summary of any ref; no ref is the catalog root.

use std::collections::{BTreeMap, BTreeSet};

use rusqlite::{Connection, OptionalExtension};
use serde::Serialize;
use serde_json::Value;
use utoipa::ToSchema;

use super::refs::{self, Entity};
use super::segments::{self, Segment};
use super::shape::{self, DayPeriod, Definitions, Release, ValueSet, ValueSetNames};
use super::show_evidence::{self, VariableEvidence};
use reg_core::SpecialValue;
use reg_core::days::Span;
use reg_core::manifest::CodeSpelling;

use super::{
    Cache, HeldClip, HeldSpace, HeldSpan, Operation, Param, Params, Period, Server, Type,
    component, cursor, flag,
};
use crate::holdings::NotOrderable;
use crate::{Error, rows};

pub const OPERATIONS: &[Operation] = &[
    Operation {
        name: "show",
        paths: &["/api/catalog", "/api/catalog/{ref}"],
        tool: Some("show"),
        description: "Describe a provider, register, table, variable, set or classification by id \
        or name (a set only by `set/<provider>/<register>/<slug>`; it carries each member's \
        whole `segments` list, so no `segments` call per member is needed). A classification \
        (`class/<family>`) or one of its versions lists its versions, each with its part \
        and the versions it succeeds, and counts the variables that use them \
        (`variable_count`). With `limit` it lists those variables in fqid order, `limit` \
        at a time from `cursor` (`next_cursor`), each briefly: fqid, name, the years it \
        uses the classification (`period`) and the versions it uses (`versions`); its \
        rows are on its `segments`. Without `limit` it lists none. `class` lists the classifications \
        with their versions. No `ref` lists the providers, each with its registers. A register or a \
        table lists its variables in fqid order, `limit` at a time from `cursor`, with \
        `variable_count` and `next_cursor`. A table's period with `yearly: true` is one day a \
        year: `start`, then the same month and day each year, the last the day before `end`. \
        Its releases' populations point into `population_definitions` by `definition_index`. \
        A set's segments name their value sets in `value_set_names`, by hash. With `limit` a \
        register leaves out its sets' member lists (`show` of the set \
        has them). With `limit` a provider lists each register briefly (fqid, name, period, \
        `table_count`, `variable_count`); `show` the register for its variables. The MCP \
        tool sends `limit` 100 unless given; over HTTP no `limit` is the whole summary of a \
        register or a table, and of a provider its registers with their descriptions and counts, a \
        classification's variables aside. \
        `search` with `register=<ref>` finds a register's variables by name. Variables show \
        curated metadata, with the provider's text only as a fallback. A variable, and each set member, lists the \
        provider's quality notes on its columns (`quality_notes`). `evidence=true` adds \
        the provider's original texts, column names, curation locators and linked documents.",
        params: &[
            Param::optional("ref", Type::Ref),
            Param::optional("evidence", Type::Boolean),
            Param::optional("limit", Type::Limit).mcp_default("100"),
            Param::optional("cursor", Type::Cursor),
        ],
        cache: Cache::Minute,
        run: show,
        result: component::<Show>,
    },
    Operation {
        name: "rows",
        paths: &["/api/rows/{ref}"],
        tool: None,
        description: "A provider's or register's variable lists as the site lists them: per \
        register, one row per variable in no set and one row per set, holding the set's \
        variables. A row's years are given where another row of its register has its name.",
        params: &[Param::required("ref", Type::Ref)],
        cache: Cache::Minute,
        run: list,
        result: component::<Rows>,
    },
];

/// A provider whose lists together have at most this many rows sends them with its
/// `show`: the site opens them all at once.
const ROWS_WITH_PROVIDER: usize = 200;

/// A series break the provider notes (or curation states) on the entity: what changed and,
/// when stated, from which day. One entry per text; a break the provider states on
/// releases of a table names them.
#[derive(Serialize, ToSchema)]
pub struct ShowSeriesBreak {
    /// The break day, when stated.
    #[serde(skip_serializing_if = "Option::is_none")]
    #[schema(nullable = false)]
    at: Option<String>,
    /// What changed; absent when the provider marks a break without saying more.
    #[serde(skip_serializing_if = "Option::is_none")]
    #[schema(nullable = false)]
    text: Option<String>,
    /// The table's releases the provider states it on, in release order.
    #[serde(skip_serializing_if = "Vec::is_empty")]
    releases: Vec<ShowBreakRelease>,
    /// `source` (the provider's) or `curated`.
    provenance: String,
}

#[derive(Serialize, ToSchema)]
pub struct ShowBreakRelease {
    name: String,
    period: Period,
}

/// One stored break: day, text, provenance, and its release (name, start, end).
type BreakRow = (
    Option<i64>,
    Option<String>,
    String,
    Option<(String, i64, i64)>,
);

/// The breaks on one entity (`kind`, row id), and for a table its releases'.
fn series_breaks(
    server: &Server,
    conn: &Connection,
    kind: &str,
    id: i64,
) -> Result<Vec<ShowSeriesBreak>, Error> {
    let rows: Vec<BreakRow> = rows(
        conn,
        "SELECT b.at, t.body, b.prov, NULL, NULL, NULL FROM series_break b
           LEFT JOIN text t ON t.id = b.text_id
         WHERE b.subject_kind = ?1 AND b.subject_id = ?2
         UNION ALL
         SELECT b.at, t.body, b.prov, n.body, x.start, x.end FROM series_break b
           JOIN release x ON x.id = b.subject_id JOIN text n ON n.id = x.name_text
           LEFT JOIN text t ON t.id = b.text_id
         WHERE ?1 = 'table' AND b.subject_kind = 'release' AND x.table_id = ?2
         ORDER BY 1, 2, 5, 4",
        rusqlite::params![kind, id],
        |row| {
            let name: Option<String> = row.get(3)?;
            Ok((
                row.get(0)?,
                row.get(1)?,
                row.get(2)?,
                name.map(|n| Ok::<_, rusqlite::Error>((n, row.get(4)?, row.get(5)?)))
                    .transpose()?,
            ))
        },
    )?;
    let mut breaks: Vec<ShowSeriesBreak> = Vec::new();
    for (at, text, provenance, release) in rows {
        let at = at.map(super::iso_day);
        let release = release.map(|(name, start, end)| ShowBreakRelease {
            name,
            period: server.period(start, end),
        });
        match breaks.iter_mut().find(|b| {
            b.at == at
                && b.text == text
                && b.provenance == provenance
                && release.is_some()
                && !b.releases.is_empty()
        }) {
            Some(b) => b.releases.extend(release),
            None => breaks.push(ShowSeriesBreak {
                at,
                text,
                releases: release.into_iter().collect(),
                provenance,
            }),
        }
    }
    Ok(breaks)
}

/// A quality note the provider gives some of a variable's columns, and the provider's
/// rows that carry it.
#[derive(Serialize, ToSchema)]
pub struct ShowQualityNote {
    /// Verbatim, line breaks kept.
    text: String,
    places: Vec<ShowNotedColumn>,
}

/// A noted column of a table: the row's label, and the period the row covers (not the
/// years of a fault the text may name).
#[derive(Serialize, ToSchema)]
pub struct ShowNotedColumn {
    table: String,
    column: String,
    #[schema(required = true)]
    label: Option<String>,
    period: Period,
}

/// The variable's quality notes, one per distinct text, ordered by their first place
/// (table, column, label). In steward mode only places in tables that hold the variable
/// (`fqid`); the label is the provider row's, not a curated one.
fn quality_notes(
    server: &Server,
    conn: &Connection,
    variable: i64,
    fqid: &str,
) -> Result<Vec<ShowQualityNote>, Error> {
    type Place = (String, String, Option<String>, String);
    let stated: Vec<(Place, Span)> = rows(
        conn,
        "SELECT t.pid, s.exact,
                CASE WHEN lx.subject_id IS NULL THEN l.body ELSE lx.source_value END,
                n.body, o.start, o.end FROM occurrence o
           JOIN text n ON n.id = o.quality_note_text
           JOIN tbl t ON t.id = o.table_id
           JOIN spelling s ON s.id = o.spelling_id
           LEFT JOIN text l ON l.id = o.label_text
           LEFT JOIN override lx ON lx.subject_kind = 'occurrence' AND lx.subject_id = o.id
             AND lx.field = 'label'
         WHERE o.variable_id = ? AND o.status = 'used'",
        [variable],
        |row| {
            Ok((
                (row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?),
                (row.get(4)?, row.get(5)?),
            ))
        },
    )?;
    // One row split by its code lists' periods is one place again.
    let mut places: BTreeMap<Place, Vec<Span>> = BTreeMap::new();
    for (place, span) in stated {
        if !server.catalog.serves_in(fqid, &place.0) {
            continue;
        }
        places.entry(place).or_default().push(span);
    }
    let mut notes: Vec<ShowQualityNote> = Vec::new();
    for ((table, column, label, text), spans) in places {
        let index = notes
            .iter()
            .position(|n| n.text == text)
            .unwrap_or_else(|| {
                notes.push(ShowQualityNote {
                    text,
                    places: Vec::new(),
                });
                notes.len() - 1
            });
        notes[index].places.extend(
            reg_core::days::merge(spans)
                .into_iter()
                .map(|(start, end)| ShowNotedColumn {
                    table: table.clone(),
                    column: column.clone(),
                    label: label.clone(),
                    period: server.period(start, end),
                }),
        );
    }
    Ok(notes)
}

/// A summary tagged by `kind`. Every kind but `root` and `class_families` carries the resolved `fqid`, so a bare-name request gets the id back.
#[derive(Serialize, ToSchema)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum Show {
    /// On a data holder's catalog, the holder's own providers too.
    Root { providers: Vec<ShowProviderRef> },
    Provider {
        fqid: String,
        name: String,
        /// On a data holder's catalog, the holder's own registers too. Each has its
        /// description and counts without `limit` (the SPA), and is brief on a paged
        /// request (an agent's).
        registers: Vec<ShowProviderEntry>,
    },
    Register {
        fqid: String,
        name: String,
        #[schema(required = true)]
        description: Option<String>,
        period: Period,
        tables: Vec<ShowTable>,
        /// The served variables in fqid order: the page asked for, or all without `limit`.
        variables: Vec<ShowVariableRef>,
        /// How many variables the register serves, over every page.
        variable_count: usize,
        /// The cursor of the next page of `variables`; null on the last.
        #[schema(required = true)]
        next_cursor: Option<String>,
        /// The register's curated sets (groups), in id order.
        sets: Vec<ShowRegisterSet>,
        /// The union of its variables' tags, in public-id order.
        tags: Vec<ShowMembership>,
        /// Names of deliveries with no known period.
        unplaced: Vec<String>,
        /// The register's own series breaks; a table's are on the table. Absent when none.
        #[serde(skip_serializing_if = "Vec::is_empty")]
        series_breaks: Vec<ShowSeriesBreak>,
        /// As on `ShowRegisterRef`.
        #[serde(skip_serializing_if = "std::ops::Not::not")]
        not_orderable: bool,
    },
    Table {
        fqid: String,
        name: String,
        #[schema(required = true)]
        description: Option<String>,
        /// The register's fqid.
        register: String,
        role: String,
        implicit: bool,
        timeless: bool,
        #[schema(required = true)]
        cadence: Option<String>,
        spans: Vec<DayPeriod>,
        /// Absent when none, and on a data holder's catalog.
        #[serde(skip_serializing_if = "Vec::is_empty")]
        releases: Vec<Release>,
        /// Each population definition the releases point to (`definition_index`), once.
        #[serde(skip_serializing_if = "Vec::is_empty")]
        population_definitions: Vec<String>,
        /// Days two or more of the table's releases both deliver: an order over them names
        /// the releases to use (`releases` on the project source). Absent when none. Served
        /// on a data holder's catalog too: the order names these releases there as well.
        #[serde(skip_serializing_if = "Vec::is_empty")]
        shared_release_days: Vec<ShowSharedDays>,
        row_keys: Vec<ShowRowKey>,
        /// The variables in this table in fqid order, each over the years it has here: the
        /// page asked for, or all without `limit`.
        variables: Vec<ShowTableVariable>,
        /// How many variables the table has, over every page.
        variable_count: usize,
        /// The cursor of the next page of `variables`; null on the last.
        #[schema(required = true)]
        next_cursor: Option<String>,
        /// The table's series breaks and its releases'. Absent when none.
        #[serde(skip_serializing_if = "Vec::is_empty")]
        series_breaks: Vec<ShowSeriesBreak>,
        /// As on `ShowTable`.
        #[serde(skip_serializing_if = "Vec::is_empty")]
        not_orderable: Vec<NotOrderable>,
    },
    Set {
        fqid: String,
        name: String,
        /// The curated description; without one, the description every member states
        /// alike.
        #[serde(skip_serializing_if = "Option::is_none")]
        #[schema(nullable = false)]
        description: Option<String>,
        /// The register's fqid.
        register: String,
        axes: Vec<ShowSetAxis>,
        members: Vec<ShowSetMember>,
        /// The names of the value sets the members' segments refer to, by hash.
        #[serde(skip_serializing_if = "ValueSetNames::is_empty")]
        value_set_names: ValueSetNames,
        /// The union of the members' tags, in public-id order.
        tags: Vec<ShowMembership>,
    },
    Variable {
        fqid: String,
        name: String,
        /// The register's fqid.
        register: String,
        /// The whole span; `coverage` has the gaps.
        period: Period,
        /// The curated description.
        #[serde(skip_serializing_if = "Option::is_none")]
        #[schema(nullable = false)]
        description: Option<String>,
        /// The values it may hold in place of a date, as its `segments` rows have them.
        #[serde(skip_serializing_if = "Vec::is_empty")]
        special_values: Vec<SpecialValue>,
        /// How the delivery writes its codes, as its `segments` rows have it.
        #[serde(skip_serializing_if = "Option::is_none")]
        #[schema(nullable = false)]
        code_spelling: Option<CodeSpelling>,
        /// Sensitive personal data (GDPR articles 9 and 10), as its `segments` rows
        /// have it.
        #[serde(skip_serializing_if = "Option::is_none")]
        #[schema(nullable = false)]
        sensitive: Option<bool>,
        /// Names a unit, as its `segments` rows have it.
        #[serde(skip_serializing_if = "Option::is_none")]
        #[schema(nullable = false)]
        identifier: Option<bool>,
        #[serde(skip_serializing_if = "Vec::is_empty")]
        sets: Vec<ShowMembership>,
        #[serde(skip_serializing_if = "Vec::is_empty")]
        tags: Vec<ShowMembership>,
        /// The variable's own series breaks. Absent when none.
        #[serde(skip_serializing_if = "Vec::is_empty")]
        series_breaks: Vec<ShowSeriesBreak>,
        /// The provider's quality notes on its columns. Absent when none.
        #[serde(skip_serializing_if = "Vec::is_empty")]
        quality_notes: Vec<ShowQualityNote>,
        /// Only with `evidence=true`.
        #[serde(skip_serializing_if = "Option::is_none")]
        #[schema(nullable = false)]
        evidence: Option<VariableEvidence>,
    },
    /// The classifications, at ref `class`, in fqid order. On a data holder's catalog
    /// only those the holder's variables use.
    ClassFamilies { families: Vec<ShowClassFamilyRef> },
    /// A classification. Classifications are shared, so every version is listed; on a
    /// data holder's catalog only the holder's variables are.
    ClassFamily {
        fqid: String,
        name: String,
        #[serde(skip_serializing_if = "Option::is_none")]
        #[schema(nullable = false)]
        description: Option<String>,
        /// Who publishes it.
        #[serde(skip_serializing_if = "Option::is_none")]
        #[schema(nullable = false)]
        publisher: Option<String>,
        /// In start order.
        versions: Vec<ShowClassVersion>,
        /// The variables that use it, in fqid order: a page under `limit`, else none.
        variables: Vec<ShowClassUser>,
        /// How many variables use it, over every page.
        variable_count: usize,
        /// The cursor of the next page of `variables`; null on the last, and without
        /// `limit`.
        #[schema(required = true)]
        next_cursor: Option<String>,
    },
    ClassVersion {
        fqid: String,
        name: String,
        /// The version's validity.
        period: Period,
        value_set: ValueSet,
        family: ShowMembership,
        /// The line it belongs to, in a classification with several.
        #[serde(skip_serializing_if = "Option::is_none")]
        #[schema(nullable = false)]
        part: Option<String>,
        /// The versions it directly succeeds, in fqid order.
        succeeds: Vec<String>,
        /// The variables that use this version, in fqid order: a page under `limit`,
        /// else none.
        variables: Vec<ShowClassUser>,
        /// How many variables use this version, over every page.
        variable_count: usize,
        /// The cursor of the next page of `variables`; null on the last, and without
        /// `limit`.
        #[schema(required = true)]
        next_cursor: Option<String>,
    },
}

/// A variable in a table, over the periods it has in that table.
#[derive(Serialize, ToSchema)]
pub struct ShowTableVariable {
    fqid: String,
    name: String,
    /// The periods its segments here cover, merged, in start order. Gaps stay gaps.
    periods: Vec<DayPeriod>,
    /// On a data holder with several databases, those periods per database that holds
    /// the variable here, in config order (`coverage`'s rule).
    #[serde(skip_serializing_if = "Vec::is_empty")]
    databases: Vec<ShowTableDatabase>,
}

/// A variable's periods in a table, in one of the data holder's databases.
#[derive(Serialize, ToSchema)]
pub struct ShowTableDatabase {
    /// The database's id, as `steward_config.spaces` lists it.
    space: String,
    periods: Vec<DayPeriod>,
}

#[derive(Serialize, ToSchema)]
pub struct ShowClassFamilyRef {
    fqid: String,
    name: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    #[schema(nullable = false)]
    description: Option<String>,
    /// How many versions it has.
    version_count: u32,
    /// From the first version's start to the last one's end.
    period: Period,
    /// In start order.
    versions: Vec<ShowClassFamilyVersion>,
}

/// A version in the list of classifications.
#[derive(Serialize, ToSchema)]
pub struct ShowClassFamilyVersion {
    fqid: String,
    name: String,
    /// The version's validity.
    period: Period,
    /// The line it belongs to, in a classification with several.
    #[serde(skip_serializing_if = "Option::is_none")]
    #[schema(nullable = false)]
    part: Option<String>,
}

#[derive(Serialize, ToSchema)]
pub struct ShowClassVersion {
    fqid: String,
    name: String,
    /// The version's validity.
    period: Period,
    value_set: ValueSet,
    /// The line it belongs to, in a classification with several.
    #[serde(skip_serializing_if = "Option::is_none")]
    #[schema(nullable = false)]
    part: Option<String>,
    /// The versions it directly succeeds, in fqid order.
    succeeds: Vec<String>,
    /// Whether any served variable uses this version, over every page.
    used: bool,
}

/// A variable that uses the classification, briefly: its rows are on its `segments`.
#[derive(Serialize, ToSchema)]
pub struct ShowClassUser {
    fqid: String,
    name: String,
    /// The days its rows carry the classification (or the version), in the period
    /// grammar, comma-joined (`2002..2003,2010`), an open end left blank (`2019..`).
    period: String,
    /// The versions those rows carry, in fqid order; on a version, that one.
    versions: Vec<String>,
}

/// A root provider, with its registers as its provider summary lists them, so the
/// root alone draws the whole register list.
#[derive(Serialize, ToSchema)]
pub struct ShowProviderRef {
    fqid: String,
    name: String,
    registers: Vec<ShowRegisterRef>,
}

#[derive(Serialize, ToSchema)]
pub struct ShowRegisterRef {
    fqid: String,
    name: String,
    period: Period,
    /// On a data holder's catalog, `true` when the holder holds the register only in
    /// files no order can draw on yet (each table's `not_orderable` says why). Absent
    /// otherwise.
    #[serde(skip_serializing_if = "std::ops::Not::not")]
    not_orderable: bool,
}

/// A register in a provider's list: brief with `limit`.
#[derive(Serialize, ToSchema)]
#[serde(untagged)]
pub enum ShowProviderEntry {
    Whole(ShowProviderRegister),
    Brief(ShowProviderRegisterBrief),
}

/// A register in a paged provider list: what an agent needs to pick one; its own `show`
/// pages its variables.
#[derive(Serialize, ToSchema)]
pub struct ShowProviderRegisterBrief {
    fqid: String,
    name: String,
    /// The years its dated tables are delivered, in the period grammar (`2001..2019`,
    /// comma-joined across gaps); `_default` when it has only timeless tables.
    period: String,
    /// As on the whole entry.
    table_count: usize,
    variable_count: usize,
    /// As on `ShowRegisterRef`.
    #[serde(skip_serializing_if = "std::ops::Not::not")]
    not_orderable: bool,
}

/// A provider's register as the provider's page shows it.
#[derive(Serialize, ToSchema)]
pub struct ShowProviderRegister {
    fqid: String,
    name: String,
    /// The register's description, as its own `show` carries it.
    description: Option<String>,
    /// The periods its dated tables are delivered, merged, in start order. Gaps stay gaps.
    periods: Vec<Period>,
    /// How many of its tables deliver a listed variable: the tables its own `show`
    /// offers as a filter.
    table_count: usize,
    /// How many variables the register serves.
    variable_count: usize,
    /// How many rows its variable list has: a set's variables are one row (`rows`).
    row_count: usize,
    /// Its list, as `rows` answers it, where the provider's lists are short enough to
    /// send with it; else absent.
    #[serde(skip_serializing_if = "Option::is_none")]
    #[schema(nullable = false)]
    rows: Option<Vec<ListRow>>,
    /// As on `ShowRegisterRef`.
    #[serde(skip_serializing_if = "std::ops::Not::not")]
    not_orderable: bool,
}

/// The variable lists of a provider's registers, or of one register.
#[derive(Serialize, ToSchema)]
pub struct Rows {
    /// The registers in fqid order.
    registers: Vec<RegisterRows>,
}

#[derive(Serialize, ToSchema)]
pub struct RegisterRows {
    fqid: String,
    /// In the order of each row's first variable by fqid.
    rows: Vec<ListRow>,
}

/// One row of a register's variable list: a variable, or a set as one row.
#[derive(Serialize, ToSchema)]
pub struct ListRow {
    /// The last segment of the variable's fqid (`<register>/<slug>`), or of the set's
    /// (`set/<register>/<slug>`, on a row with `members`).
    slug: String,
    name: String,
    /// A variable's period, only where another row of the register has its name.
    #[serde(skip_serializing_if = "Option::is_none")]
    #[schema(nullable = false)]
    period: Option<Period>,
    /// A set's variables, in fqid order; absent on a variable's row.
    #[serde(skip_serializing_if = "Vec::is_empty")]
    members: Vec<ListRowMember>,
}

#[derive(Serialize, ToSchema)]
pub struct ListRowMember {
    /// The last segment of the variable's fqid.
    slug: String,
    name: String,
}

#[derive(Serialize, ToSchema)]
pub struct ShowVariableRef {
    fqid: String,
    name: String,
    period: Period,
    /// The tables the variable appears in.
    tables: Vec<String>,
}

/// A register's table; the implicit one has the register's fqid.
#[derive(Serialize, ToSchema)]
pub struct ShowTable {
    fqid: String,
    name: String,
    role: String,
    implicit: bool,
    timeless: bool,
    #[schema(required = true)]
    cadence: Option<String>,
    period: Period,
    /// The table's series breaks and its releases', as the table's `show` has them.
    /// Absent when none.
    #[serde(skip_serializing_if = "Vec::is_empty")]
    series_breaks: Vec<ShowSeriesBreak>,
    /// As the table's `show` has them. An implicit table's only route: its fqid is
    /// the register's, which `show` answers with the register. Absent when none.
    #[serde(skip_serializing_if = "Vec::is_empty")]
    shared_release_days: Vec<ShowSharedDays>,
    /// On a data holder's catalog, the files the holder holds this table in that no order
    /// can draw on yet, and why. Absent when none.
    #[serde(skip_serializing_if = "Vec::is_empty")]
    not_orderable: Vec<NotOrderable>,
}

/// Days two or more releases of a table share, with those releases.
#[derive(Serialize, ToSchema)]
pub struct ShowSharedDays {
    period: Period,
    /// The releases sharing the days, by name, in start order.
    releases: Vec<String>,
}

/// The row-key column's period in this table.
#[derive(Serialize, ToSchema)]
pub struct ShowRowKey {
    fqid: String,
    spelling: String,
    period: Period,
}

/// A curated set (group) or tag the variable belongs to.
#[derive(Serialize, ToSchema)]
pub struct ShowMembership {
    fqid: String,
    name: String,
}

/// A register's set; `show` at its fqid has the axes and member facets.
#[derive(Serialize, ToSchema)]
pub struct ShowRegisterSet {
    fqid: String,
    name: String,
    /// The members' variable fqids, in public-id order. Absent on a paged request (with
    /// `limit`): `show` of the set lists them.
    #[serde(skip_serializing_if = "Option::is_none")]
    #[schema(nullable = false)]
    members: Option<Vec<String>>,
}

/// A set's distinguishing axis, in curated order.
#[derive(Serialize, ToSchema)]
pub struct ShowSetAxis {
    id: String,
    label: String,
}

#[derive(Serialize, ToSchema)]
pub struct ShowSetMember {
    fqid: String,
    name: String,
    /// The curated description, only where it differs from the set's.
    #[serde(skip_serializing_if = "Option::is_none")]
    #[schema(nullable = false)]
    description: Option<String>,
    /// The member's whole per-period list, as `segments` serves it without evidence.
    segments: Vec<Segment>,
    /// The member's coordinates in the set's axis order.
    facets: Vec<ShowSetFacet>,
    /// The member's series breaks, as its `show` has them. Absent when none.
    #[serde(skip_serializing_if = "Vec::is_empty")]
    series_breaks: Vec<ShowSeriesBreak>,
    /// The member's quality notes, as its `show` has them. Absent when none.
    #[serde(skip_serializing_if = "Vec::is_empty")]
    quality_notes: Vec<ShowQualityNote>,
}

#[derive(Serialize, ToSchema)]
pub struct ShowSetFacet {
    axis: String,
    value: String,
    label: String,
}

fn show(server: &Server, params: &Params) -> Result<Value, Error> {
    let evidence = flag(params, "evidence")?;
    // `limit` is checked on every kind, though only a register's, a table's and a
    // classification's `variables` are paged and a provider turns brief under it. A cursor continues those
    // pages only (a classification has none without `limit`): elsewhere it is
    // invalid_parameter, once its generation is checked before the ref resolves
    // (a cursor whose register a later generation dropped is stale_cursor).
    let limit = params
        .get("limit")
        .map(|_| super::limit(params))
        .transpose()?;
    let cursor = params.get("cursor").is_some();
    let refuse_cursor = || Err(Error::invalid_parameter("cursor"));
    if params.get("ref").is_some_and(|r| *r == "class") {
        if cursor {
            return refuse_cursor();
        }
        let families = class_families(server)?;
        return Ok(serde_json::to_value(Show::ClassFamilies { families }).expect("Show serializes"));
    }
    cursor::fresh(server, params, "cursor")?;
    let conn = match params.get("ref") {
        Some(value) => server.catalog.connect_for_shown_ref(value)?,
        None => server.catalog.connect()?,
    };
    let shown = match params.get("ref") {
        None => {
            if cursor {
                return refuse_cursor();
            }
            let extra = server.catalog.connect_holdings()?;
            let mut providers = provider_refs(&conn)?;
            if let Some(extra) = &extra {
                union_by_fqid(&mut providers, provider_refs(extra)?, |p| &p.fqid);
            }
            providers.retain(|p| server.catalog.shows("provider", &p.fqid));
            let mut registers = served_registers(server, &conn, extra.as_ref(), None)?;
            for provider in &mut providers {
                provider.registers = registers.remove(&provider.fqid).unwrap_or_default();
            }
            Show::Root { providers }
        }
        Some(value) => {
            let entity = refs::resolve(&conn, value)?;
            let paged = match entity.kind.as_str() {
                "register" | "table" => true,
                "class_family" | "class_version" => limit.is_some(),
                _ => false,
            };
            if cursor && !paged {
                return refuse_cursor();
            }
            let offset = cursor::start(server, params, "cursor", CURSOR_SCOPE, usize::MAX)?
                .map_or(0, |(o, _)| o);
            let paging = cursor::Paging {
                limit,
                offset,
                extra: CURSOR_SCOPE,
            };
            match entity.kind.as_str() {
                "provider" => provider(server, limit.is_some(), &conn, &entity)?,
                "register" => register(server, params, &paging, &conn, &entity)?,
                "table" => table(server, params, &paging, &conn, &entity)?,
                "variable" => variable(server, &conn, &entity, evidence)?,
                "set" => set(server, &conn, &entity)?,
                "class_family" => class_family(server, params, &paging, &conn, &entity)?,
                "class_version" => class_version(server, params, &paging, &conn, &entity)?,
                kind => {
                    return Err(Error::internal(format!(
                        "show has no summary for a {kind}."
                    )));
                }
            }
        }
    };
    Ok(serde_json::to_value(shown).expect("Show serializes"))
}

fn provider_refs(conn: &Connection) -> Result<Vec<ShowProviderRef>, Error> {
    Ok(rows(
        conn,
        "SELECT p.pid, n.body FROM provider p JOIN text n ON n.id = p.name_text
             ORDER BY p.pid",
        [],
        |row| {
            Ok(ShowProviderRef {
                fqid: row.get(0)?,
                name: row.get(1)?,
                registers: vec![],
            })
        },
    )?)
}

/// One origin's registers, each with its provider's pid; one provider's when given.
fn register_refs(
    server: &Server,
    conn: &Connection,
    provider: Option<&str>,
) -> Result<Vec<(String, ShowRegisterRef)>, Error> {
    Ok(rows(
        conn,
        "SELECT p.pid, r.pid, n.body, r.start, r.end FROM register r
             JOIN provider p ON p.id = r.provider_id JOIN text n ON n.id = r.name_text
             WHERE ?1 IS NULL OR p.pid = ?1 ORDER BY r.pid",
        [provider],
        |row| {
            let fqid: String = row.get(1)?;
            Ok((
                row.get(0)?,
                ShowRegisterRef {
                    period: server.hull("register", &fqid, row.get(3)?, row.get(4)?),
                    fqid,
                    name: row.get(2)?,
                    not_orderable: false,
                },
            ))
        },
    )?)
}

/// The served registers by provider pid, each list in pid order; one provider's when
/// given. A register in both origins is a steward overlay of the reference one: the
/// reference row carries its official name (the overlay's is its slug).
fn served_registers(
    server: &Server,
    conn: &Connection,
    extra: Option<&Connection>,
    provider: Option<&str>,
) -> Result<BTreeMap<String, Vec<ShowRegisterRef>>, Error> {
    let mut found = register_refs(server, conn, provider)?;
    if let Some(extra) = extra {
        union_by_fqid(
            &mut found,
            register_refs(server, extra, provider)?,
            |(_, r)| &r.fqid,
        );
    }
    let mut by_provider: BTreeMap<String, Vec<ShowRegisterRef>> = BTreeMap::new();
    for (provider, mut register) in found {
        if server.catalog.shows("register", &register.fqid) {
            register.not_orderable = server.catalog.blocked("register", &register.fqid);
            by_provider.entry(provider).or_default().push(register);
        }
    }
    Ok(by_provider)
}

/// Steward mode: the holdings origin's rows join the base list, a pid both origins
/// define keeps the base (reference) row, and the list is re-sorted by pid.
fn union_by_fqid<T>(base: &mut Vec<T>, extra: Vec<T>, fqid: impl Fn(&T) -> &String) {
    let known: BTreeSet<String> = base.iter().map(|row| fqid(row).clone()).collect();
    base.extend(extra.into_iter().filter(|row| !known.contains(fqid(row))));
    base.sort_by(|a, b| fqid(a).cmp(fqid(b)));
}

/// A register's delivered spans, merged: in steward mode the years it is held, else the merged
/// spans of its dated (not timeless) tables.
fn register_spans(server: &Server, conn: &Connection, register: &str) -> Result<Vec<Span>, Error> {
    let spans: Vec<Span> = match server.catalog.held_spans("register", register) {
        Some(held) => held.to_vec(),
        None => rows(
            conn,
            "SELECT s.start, s.end FROM tbl_span s JOIN tbl t ON t.id = s.table_id
               JOIN register r ON r.id = t.register_id
             WHERE r.pid = ? AND NOT t.timeless",
            [register],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )?,
    };
    Ok(reg_core::days::merge(spans))
}

/// A provider and its registers: each with its description and counts without `limit`
/// (the SPA's page and variable column), brief on a paged request, where the
/// register's own `show` pages its variables.
fn provider(
    server: &Server,
    brief: bool,
    conn: &Connection,
    entity: &Entity,
) -> Result<Show, Error> {
    let name = conn.query_row(
        "SELECT n.body FROM provider p JOIN text n ON n.id = p.name_text WHERE p.id = ?",
        [entity.id],
        |row| row.get(0),
    )?;
    let extra = server.catalog.connect_holdings()?;
    let mut listed = 0;
    let mut registers: Vec<ShowProviderEntry> =
        served_registers(server, conn, extra.as_ref(), Some(&entity.pid))?
            .remove(&entity.pid)
            .unwrap_or_default()
            .into_iter()
            .map(|register| {
                // Counted from ids: a large provider's variable rows are most of
                // the time its page took.
                let pids = served_pids(server, conn, extra.as_ref(), &register.fqid)?;
                let table_count =
                    served_table_count(server, conn, extra.as_ref(), &register.fqid, &pids)?;
                let spans = register_spans(server, conn, &register.fqid)?;
                if brief {
                    return Ok(ShowProviderEntry::Brief(ShowProviderRegisterBrief {
                        period: if spans.is_empty() {
                            "_default".to_owned()
                        } else {
                            server.period_text(&spans)
                        },
                        table_count,
                        variable_count: pids.len(),
                        not_orderable: register.not_orderable,
                        fqid: register.fqid,
                        name: register.name,
                    }));
                }
                let sets = served_sets(server, conn, extra.as_ref(), &register.fqid)?;
                let row_count = row_count(&pids, &sets);
                listed += row_count;
                Ok(ShowProviderEntry::Whole(ShowProviderRegister {
                    description: register_description(conn, extra.as_ref(), &register.fqid)?,
                    table_count,
                    variable_count: pids.len(),
                    row_count,
                    rows: None,
                    periods: spans
                        .into_iter()
                        .map(|(start, end)| server.period(start, end))
                        .collect(),
                    not_orderable: register.not_orderable,
                    fqid: register.fqid,
                    name: register.name,
                }))
            })
            .collect::<Result<_, Error>>()?;
    if listed <= ROWS_WITH_PROVIDER {
        for register in &mut registers {
            if let ShowProviderEntry::Whole(register) = register {
                register.rows = Some(register_rows(server, conn, extra.as_ref(), &register.fqid)?);
            }
        }
    }
    Ok(Show::Provider {
        fqid: entity.pid.clone(),
        name,
        registers,
    })
}

/// A register's description from the origin its own `show` reads: the reference row
/// when both origins define the pid (`Catalog::connect_for_ref`), else the steward's.
fn register_description(
    conn: &Connection,
    extra: Option<&Connection>,
    register: &str,
) -> Result<Option<String>, Error> {
    let query = |conn: &Connection| -> Result<Option<Option<String>>, Error> {
        Ok(conn
            .query_row(
                "SELECT d.body FROM register r LEFT JOIN text d ON d.id = r.description_text
                 WHERE r.pid = ?",
                [register],
                |row| row.get(0),
            )
            .optional()?)
    };
    Ok(match (query(conn)?, extra) {
        (Some(description), _) => description,
        (None, Some(extra)) => query(extra)?.flatten(),
        (None, None) => None,
    })
}

fn register(
    server: &Server,
    params: &Params,
    paging: &cursor::Paging,
    conn: &Connection,
    entity: &Entity,
) -> Result<Show, Error> {
    let (name, description, start, end): (String, Option<String>, i64, i64) = conn.query_row(
        "SELECT n.body, d.body, r.start, r.end
         FROM register r JOIN text n ON n.id = r.name_text
           LEFT JOIN text d ON d.id = r.description_text
         WHERE r.id = ?",
        [entity.id],
        |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?)),
    )?;
    let mut tables = register_tables(server, conn, &entity.pid)?;
    let extra = server.catalog.connect_holdings()?;
    // Page the served ids, then load only the page's rows: the page is one pid range.
    let pids = served_pids(server, conn, extra.as_ref(), &entity.pid)?;
    let variable_count = pids.len();
    let (page, next_cursor) = paging.page(server, params, pids);
    let variables = match (page.first(), page.last()) {
        (Some(first), Some(last)) => served_variables(
            server,
            conn,
            extra.as_ref(),
            &entity.pid,
            Some((first, last)),
        )?,
        _ => vec![],
    };
    let mut sets = served_sets(server, conn, extra.as_ref(), &entity.pid)?;
    let mut tags = register_tags(conn, &entity.pid)?;
    // Steward mode: tables the steward defines inside a reference register join it;
    // a pid both origins define keeps the reference row.
    if let Some(extra) = &extra {
        union_by_fqid(
            &mut tables,
            register_tables(server, extra, &entity.pid)?,
            |t| &t.fqid,
        );
        union_by_fqid(&mut tags, register_tags(extra, &entity.pid)?, |t| &t.fqid);
    }
    // Steward mode lists only what the steward holds (`Catalog::serves`). A paged
    // request (`limit`) drops the member lists: the SPA, which folds the list by them,
    // reads the whole list, and an agent reads members on the set's `show`.
    tables.retain(|t| server.catalog.shows("table", &t.fqid));
    if paging.limit.is_some() {
        for set in &mut sets {
            set.members = None;
        }
    }
    // Unplaced names are the provider's releases, not the steward's files
    // (maintainer 2026-11-04), so a steward deployment serves none.
    let unplaced = if server.catalog.steward().is_some() {
        vec![]
    } else {
        rows(
            conn,
            "SELECT DISTINCT n.body
                 FROM release r JOIN tbl t ON t.id = r.table_id
                   JOIN text n ON n.id = r.name_text
                 WHERE t.register_id = ? AND r.parse_state = 'unparsed' ORDER BY n.body",
            [entity.id],
            |row| row.get(0),
        )?
    };
    Ok(Show::Register {
        not_orderable: server.catalog.blocked("register", &entity.pid),
        fqid: entity.pid.clone(),
        name,
        description,
        period: server.hull("register", &entity.pid, start, end),
        tables,
        variables,
        variable_count,
        next_cursor,
        sets,
        tags,
        unplaced,
        series_breaks: series_breaks(server, conn, "register", entity.id)?,
    })
}

/// What `show`'s cursors add to their request context, so another operation's cursor
/// over the same ref is not one of `show`'s.
const CURSOR_SCOPE: &str = "show";

/// A register's sets in one origin, by the register's public id.
fn register_sets(conn: &Connection, register: &str) -> Result<Vec<ShowRegisterSet>, Error> {
    let mut sets: Vec<ShowRegisterSet> = vec![];
    let mut rows = conn.prepare(
        "SELECT s.pid, n.body, v.pid FROM var_set s
         JOIN register r ON r.id = s.register_id JOIN text n ON n.id = s.name_text
         JOIN var_set_member m ON m.set_id = s.id JOIN variable v ON v.id = m.variable_id
         WHERE s.kind = 'set' AND r.pid = ? ORDER BY s.pid, v.pid",
    )?;
    for row in rows.query_map([register], |row| {
        Ok((
            row.get::<_, String>(0)?,
            row.get::<_, String>(1)?,
            row.get::<_, String>(2)?,
        ))
    })? {
        let (fqid, name, member) = row?;
        match sets.last_mut() {
            Some(set) if set.fqid == fqid => set.members.get_or_insert_default().push(member),
            _ => sets.push(ShowRegisterSet {
                fqid,
                name,
                members: Some(vec![member]),
            }),
        }
    }
    Ok(sets)
}

/// The tags of a register's variables in one origin, by the register's public id.
/// Register tags are derived, never curated: a register carries a tag iff one of its
/// variables does.
fn register_tags(conn: &Connection, register: &str) -> Result<Vec<ShowMembership>, Error> {
    Ok(rows(
        conn,
        "SELECT DISTINCT t.pid, n.body FROM variable v
             JOIN register r ON r.id = v.register_id
             JOIN var_set_member m ON m.variable_id = v.id
             JOIN var_set t ON t.id = m.set_id AND t.kind = 'tag'
             JOIN text n ON n.id = t.name_text WHERE r.pid = ? ORDER BY t.pid",
        [register],
        |row| {
            Ok(ShowMembership {
                fqid: row.get(0)?,
                name: row.get(1)?,
            })
        },
    )?)
}

/// A register's served sets, both origins merged, each with its served members: what
/// folds its variables into list rows. Steward mode keeps the held members, and a set
/// goes when fewer than two are held (#2410).
fn served_sets(
    server: &Server,
    conn: &Connection,
    extra: Option<&Connection>,
    register: &str,
) -> Result<Vec<ShowRegisterSet>, Error> {
    let mut sets = register_sets(conn, register)?;
    if let Some(extra) = extra {
        union_by_fqid(&mut sets, register_sets(extra, register)?, |s| &s.fqid);
    }
    for members in sets.iter_mut().filter_map(|set| set.members.as_mut()) {
        members.retain(|member| server.catalog.serves("variable", member));
    }
    sets.retain(|set| server.catalog.serves("set", &set.fqid));
    Ok(sets)
}

/// The set each variable is in, by its id: what folds it into that set's list row.
fn set_of(sets: &[ShowRegisterSet]) -> BTreeMap<&str, &ShowRegisterSet> {
    sets.iter()
        .flat_map(|set| set.members.iter().flatten().map(move |m| (m.as_str(), set)))
        .collect()
}

/// How many rows `list_rows` makes of these variables.
fn row_count(variables: &[String], sets: &[ShowRegisterSet]) -> usize {
    let set_of = set_of(sets);
    let mut folded = BTreeSet::new();
    let alone = variables
        .iter()
        .filter(|variable| match set_of.get(variable.as_str()) {
            Some(set) => {
                folded.insert(&set.fqid);
                false
            }
            None => true,
        })
        .count();
    alone + folded.len()
}

/// A register's variables as list rows: each set one row holding its variables, at its
/// first one's place, and every other variable a row of its own.
fn list_rows(variables: Vec<ShowVariableRef>, sets: &[ShowRegisterSet]) -> Vec<ListRow> {
    let set_of = set_of(sets);
    let slug = |fqid: &str| fqid.rsplit('/').next().unwrap_or(fqid).to_owned();
    let mut rows: Vec<ListRow> = Vec::new();
    let mut row_of: BTreeMap<&str, usize> = BTreeMap::new();
    for variable in variables {
        let Some(set) = set_of.get(variable.fqid.as_str()) else {
            rows.push(ListRow {
                slug: slug(&variable.fqid),
                name: variable.name,
                period: Some(variable.period),
                members: Vec::new(),
            });
            continue;
        };
        let at = *row_of.entry(set.fqid.as_str()).or_insert_with(|| {
            rows.push(ListRow {
                slug: slug(&set.fqid),
                name: set.name.clone(),
                period: None,
                members: Vec::new(),
            });
            rows.len() - 1
        });
        rows[at].members.push(ListRowMember {
            slug: slug(&variable.fqid),
            name: variable.name,
        });
    }
    // The years only where they tell two rows apart.
    let mut named: BTreeMap<String, usize> = BTreeMap::new();
    for row in &rows {
        *named.entry(row.name.clone()).or_default() += 1;
    }
    for row in &mut rows {
        if named[&row.name] == 1 {
            row.period = None;
        }
    }
    rows
}

/// A register's variable list, folded.
fn register_rows(
    server: &Server,
    conn: &Connection,
    extra: Option<&Connection>,
    register: &str,
) -> Result<Vec<ListRow>, Error> {
    let variables = served_variables(server, conn, extra, register, None)?;
    let sets = served_sets(server, conn, extra, register)?;
    Ok(list_rows(variables, &sets))
}

/// `rows`: the list of each of a provider's registers, or of one register.
fn list(server: &Server, params: &Params) -> Result<Value, Error> {
    let value = params["ref"];
    let conn = server.catalog.connect_for_shown_ref(value)?;
    let entity = refs::resolve(&conn, value)?;
    let extra = server.catalog.connect_holdings()?;
    let registers = match entity.kind.as_str() {
        "provider" => served_registers(server, &conn, extra.as_ref(), Some(&entity.pid))?
            .remove(&entity.pid)
            .unwrap_or_default()
            .into_iter()
            .map(|register| register.fqid)
            .collect(),
        "register" => vec![entity.pid],
        kind => {
            return Err(refs::wrong_kind(
                value,
                kind,
                "not a provider or a register",
            ));
        }
    };
    let registers = registers
        .into_iter()
        .map(|fqid| {
            Ok(RegisterRows {
                rows: register_rows(server, &conn, extra.as_ref(), &fqid)?,
                fqid,
            })
        })
        .collect::<Result<_, Error>>()?;
    Ok(serde_json::to_value(Rows { registers }).expect("Rows serializes"))
}

/// A register's served variable ids in pid order, both origins merged: what
/// `served_variables` lists, without loading its rows.
fn served_pids(
    server: &Server,
    conn: &Connection,
    extra: Option<&Connection>,
    register: &str,
) -> Result<Vec<String>, Error> {
    let query = |conn: &Connection| -> Result<Vec<String>, Error> {
        Ok(rows(
            conn,
            "SELECT v.pid FROM variable v JOIN register r ON r.id = v.register_id
             WHERE r.pid = ?",
            [register],
            |row| row.get(0),
        )?)
    };
    let mut pids = query(conn)?;
    if let Some(extra) = extra {
        pids.extend(query(extra)?);
    }
    pids.sort();
    pids.dedup();
    pids.retain(|pid| server.catalog.serves("variable", pid));
    Ok(pids)
}

/// How many of a register's tables a served variable sits in: what the register page's
/// table filter offers. `variables` are its served ids (`served_pids`).
fn served_table_count(
    server: &Server,
    conn: &Connection,
    extra: Option<&Connection>,
    register: &str,
    variables: &[String],
) -> Result<usize, Error> {
    let Some(extra) = extra else {
        // Outside steward mode every variable and membership is served.
        let count: i64 = conn.query_row(
            "SELECT COUNT(DISTINCT s.table_id) FROM register r
             JOIN variable v ON v.register_id = r.id JOIN segment s ON s.variable_id = v.id
             WHERE r.pid = ?",
            [register],
            |row| row.get(0),
        )?;
        return Ok(usize::try_from(count).expect("a count of tables fits"));
    };
    let mut tables = BTreeSet::new();
    for origin in [conn, extra] {
        for (variable, members) in register_memberships(origin, register, None)? {
            if variables.binary_search(&variable).is_ok() {
                tables.extend(
                    members
                        .into_iter()
                        .filter(|table| server.catalog.serves_in(&variable, table)),
                );
            }
        }
    }
    Ok(tables.len())
}

/// A register's served variables, both origins merged: a pid both define keeps the
/// reference row but gains the tables the steward attests it in (a membership the
/// reference member list omits). Steward mode lists only what the steward holds
/// (`Catalog::serves`). With `range`, only the variables whose pid is in it (inclusive).
fn served_variables(
    server: &Server,
    conn: &Connection,
    extra: Option<&Connection>,
    register: &str,
    range: Option<(&str, &str)>,
) -> Result<Vec<ShowVariableRef>, Error> {
    let mut variables = register_variables(server, conn, register, range)?;
    if let Some(extra) = extra {
        let mut steward_variables: BTreeMap<_, _> =
            register_variables(server, extra, register, range)?
                .into_iter()
                .map(|v| (v.fqid.clone(), v))
                .collect();
        for variable in &mut variables {
            if let Some(steward) = steward_variables.remove(&variable.fqid) {
                variable.tables.extend(steward.tables);
                variable.tables.sort();
                variable.tables.dedup();
            }
        }
        variables.extend(steward_variables.into_values());
        variables.sort_by(|a, b| a.fqid.cmp(&b.fqid));
    }
    variables.retain(|v| server.catalog.serves("variable", &v.fqid));
    for variable in &mut variables {
        let fqid = &variable.fqid;
        variable
            .tables
            .retain(|table| server.catalog.serves_in(fqid, table));
    }
    Ok(variables)
}

/// A register's tables in one origin, by the register's public id.
fn register_tables(
    server: &Server,
    conn: &Connection,
    register: &str,
) -> Result<Vec<ShowTable>, Error> {
    let tables: Vec<(i64, ShowTable)> = rows(
        conn,
        "SELECT t.pid, n.body, t.role, t.implicit, t.timeless, t.cadence, t.start, t.end, t.id
             FROM tbl t JOIN register r ON r.id = t.register_id
               JOIN text n ON n.id = t.name_text
             WHERE r.pid = ? ORDER BY t.pid",
        [register],
        |row| {
            let fqid: String = row.get(0)?;
            Ok((
                row.get(8)?,
                ShowTable {
                    period: server.hull("table", &fqid, row.get(6)?, row.get(7)?),
                    not_orderable: server.not_orderable(&fqid),
                    fqid,
                    name: row.get(1)?,
                    role: row.get(2)?,
                    implicit: row.get(3)?,
                    timeless: row.get(4)?,
                    cadence: row.get(5)?,
                    series_breaks: Vec::new(),
                    shared_release_days: Vec::new(),
                },
            ))
        },
    )?;
    tables
        .into_iter()
        .map(|(id, mut table)| {
            table.series_breaks = series_breaks(server, conn, "table", id)?;
            table.shared_release_days = shared_days(server, conn, id)?;
            Ok(table)
        })
        .collect()
}

/// The tables each of a register's variables appears in, in one origin, by public id.
fn register_memberships(
    conn: &Connection,
    register: &str,
    range: Option<(&str, &str)>,
) -> Result<BTreeMap<String, Vec<String>>, Error> {
    let (first, last) = range.unzip();
    let mut members: BTreeMap<String, Vec<String>> = BTreeMap::new();
    for row in conn
        .prepare(
            "SELECT DISTINCT v.pid, t.pid FROM segment s
             JOIN variable v ON v.id = s.variable_id JOIN tbl t ON t.id = s.table_id
             JOIN register r ON r.id = v.register_id
             WHERE r.pid = ?1 AND (?2 IS NULL OR v.pid BETWEEN ?2 AND ?3)
             ORDER BY v.pid, t.pid",
        )?
        .query_map(rusqlite::params![register, first, last], |row| {
            Ok((row.get(0)?, row.get(1)?))
        })?
    {
        let (variable, table) = row?;
        members.entry(variable).or_default().push(table);
    }
    Ok(members)
}

/// A register's variables in one origin, each with the tables it appears in, by the
/// register's public id.
fn register_variables(
    server: &Server,
    conn: &Connection,
    register: &str,
    range: Option<(&str, &str)>,
) -> Result<Vec<ShowVariableRef>, Error> {
    let (first, last) = range.unzip();
    let mut members = register_memberships(conn, register, range)?;
    Ok(rows(
        conn,
        "SELECT v.pid, l.body, v.start, v.end
             FROM variable v JOIN register r ON r.id = v.register_id
               JOIN text l ON l.id = v.label_text
             WHERE r.pid = ?1 AND (?2 IS NULL OR v.pid BETWEEN ?2 AND ?3) ORDER BY v.pid",
        rusqlite::params![register, first, last],
        |row| {
            let fqid: String = row.get(0)?;
            Ok(ShowVariableRef {
                tables: members.remove(&fqid).unwrap_or_default(),
                period: server.hull("variable", &fqid, row.get(2)?, row.get(3)?),
                fqid,
                name: row.get(1)?,
            })
        },
    )?)
}

fn table(
    server: &Server,
    params: &Params,
    paging: &cursor::Paging,
    conn: &Connection,
    entity: &Entity,
) -> Result<Show, Error> {
    type Head = (
        String,
        Option<String>,
        String,
        String,
        bool,
        bool,
        Option<String>,
    );
    let (name, description, register, role, implicit, timeless, cadence): Head = conn.query_row(
        "SELECT n.body, d.body, r.pid, t.role, t.implicit, t.timeless, t.cadence
             FROM tbl t JOIN text n ON n.id = t.name_text
               LEFT JOIN text d ON d.id = t.description_text
               JOIN register r ON r.id = t.register_id
             WHERE t.id = ?",
        [entity.id],
        |row| {
            Ok((
                row.get(0)?,
                row.get(1)?,
                row.get(2)?,
                row.get(3)?,
                row.get(4)?,
                row.get(5)?,
                row.get(6)?,
            ))
        },
    )?;
    let spans = match server.catalog.held_spans("table", &entity.pid) {
        Some(held) => shape::day_periods(server, held),
        None => shape::day_periods(
            server,
            &rows(
                conn,
                "SELECT start, end FROM tbl_span WHERE table_id = ? ORDER BY start",
                [entity.id],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )?,
        ),
    };
    let row_keys = row_keys(server, conn, &entity.pid)?;
    // simplify: every variable is built, then paged; a table has hundreds. Page the ids
    // first, as a register does, if one reaches thousands.
    let variables = table_variables(server, conn, &entity.pid)?;
    let variable_count = variables.len();
    let (variables, next_cursor) = paging.page(server, params, variables);
    let mut definitions = Definitions::default();
    // The provider's releases are not the steward's files (maintainer 2026-11-04).
    let releases = if server.catalog.steward().is_some() {
        vec![]
    } else {
        shape::releases(server, conn, entity.id, &mut definitions)?
    };
    Ok(Show::Table {
        fqid: entity.pid.clone(),
        name,
        description,
        register,
        role,
        implicit,
        timeless,
        cadence,
        spans,
        releases,
        population_definitions: definitions.into_vec(),
        // The release names an order must give (`releases`), so a steward serves
        // them too, unlike the releases themselves.
        shared_release_days: shared_days(server, conn, entity.id)?,
        row_keys,
        variables,
        variable_count,
        next_cursor,
        series_breaks: series_breaks(server, conn, "table", entity.id)?,
        not_orderable: server.not_orderable(&entity.pid),
    })
}

/// The days two or more of table `id`'s primary releases share, with those releases.
fn shared_days(server: &Server, conn: &Connection, id: i64) -> Result<Vec<ShowSharedDays>, Error> {
    Ok(super::order::releases::sharing(conn, id)?
        .into_iter()
        .map(|((lo, hi), releases)| ShowSharedDays {
            period: server.period(lo, hi),
            releases,
        })
        .collect())
}

/// A table's variables, each over the merged periods its segments here hold, from
/// both origins; in steward mode only the pairs the steward places, clipped as
/// `row_keys` clips.
fn table_variables(
    server: &Server,
    conn: &Connection,
    pid: &str,
) -> Result<Vec<ShowTableVariable>, Error> {
    let spans = |conn: &Connection| {
        rows(
            conn,
            "SELECT v.pid, s.start, s.end,
                    (SELECT n.body FROM release r JOIN text n ON n.id = r.name_text
                     WHERE r.id = s.release_id), f.folded
                 FROM segment s JOIN variable v ON v.id = s.variable_id
                   JOIN tbl t ON t.id = s.table_id JOIN name_fold f ON f.id = s.fold_id
                 WHERE t.pid = ?",
            [pid],
            |row| {
                Ok((
                    row.get::<_, String>(0)?,
                    (
                        (row.get(1)?, row.get(2)?),
                        row.get::<_, Option<String>>(3)?,
                        row.get::<_, String>(4)?,
                    ),
                ))
            },
        )
    };
    let mut found: BTreeMap<String, Vec<(Span, Option<String>, String)>> = BTreeMap::new();
    let extra = server.catalog.connect_holdings()?;
    for origin in std::iter::once(conn).chain(extra.as_ref()) {
        for (fqid, segment) in spans(origin)? {
            found.entry(fqid).or_default().push(segment);
        }
    }
    let mut held = extra.as_ref().map(HeldClip::new).transpose()?;
    let mut spans_of: BTreeMap<String, Vec<Span>> = BTreeMap::new();
    let mut by_space: BTreeMap<String, BTreeMap<HeldSpace, Vec<Span>>> = BTreeMap::new();
    for (fqid, segments) in found {
        if !server.catalog.serves_in(&fqid, pid) {
            continue;
        }
        let days: Vec<HeldSpan> = match held.as_mut() {
            Some(held) => {
                let lines: Vec<_> = segments
                    .iter()
                    .map(|(span, release, fold)| (*span, release.as_deref(), fold.as_str()))
                    .collect();
                held.served(pid, &fqid, &lines)?
                    .into_iter()
                    .flatten()
                    .collect()
            }
            None => segments
                .into_iter()
                .map(|(span, _, _)| (None, span))
                .collect(),
        };
        for (space, days) in days {
            if let Some(space) = space {
                by_space
                    .entry(fqid.clone())
                    .or_default()
                    .entry(space)
                    .or_default()
                    .push(days);
            }
            spans_of.entry(fqid.clone()).or_default().push(days);
        }
    }
    let periods = |spans: Vec<Span>| shape::day_periods(server, &reg_core::days::merge(spans));
    let names = refs::names(server, spans_of.keys().map(String::as_str))?;
    spans_of
        .into_iter()
        .map(|(fqid, spans)| {
            Ok(ShowTableVariable {
                name: names.of(refs::Named::Variable, &fqid)?,
                periods: periods(spans),
                databases: by_space
                    .remove(&fqid)
                    .unwrap_or_default()
                    .into_iter()
                    .map(|((_, space), spans)| ShowTableDatabase {
                        space,
                        periods: periods(spans),
                    })
                    .collect(),
                fqid,
            })
        })
        .collect()
}

fn class_family(
    server: &Server,
    params: &Params,
    paging: &cursor::Paging,
    conn: &Connection,
    entity: &Entity,
) -> Result<Show, Error> {
    type Row = (String, String, i64, i64, i64, Option<String>);
    let (name, description, publisher): (String, Option<String>, Option<String>) = conn.query_row(
        "SELECT n.body, d.body, p.body FROM class_family f JOIN text n ON n.id = f.name_text
               LEFT JOIN text d ON d.id = f.description_text
               LEFT JOIN text p ON p.id = f.publisher_text
             WHERE f.id = ?",
        [entity.id],
        |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
    )?;
    let versions: Vec<Row> = rows(
        conn,
        "SELECT c.pid, n.body, c.start, c.end, c.valueset_id, p.body
             FROM class_version c JOIN text n ON n.id = c.label_text
               LEFT JOIN text p ON p.id = c.part_text
             WHERE c.family_id = ? ORDER BY c.start, c.pid",
        [entity.id],
        |row| {
            Ok((
                row.get(0)?,
                row.get(1)?,
                row.get(2)?,
                row.get(3)?,
                row.get(4)?,
                row.get(5)?,
            ))
        },
    )?;
    let mut succeeds = successions(
        conn,
        "WHERE s.family_id = (SELECT id FROM class_family WHERE pid = ?1)",
        &entity.pid,
    )?;
    let pids: BTreeSet<String> = versions.iter().map(|v| v.0.clone()).collect();
    let users = class_users(server, params, paging, &pids)?;
    let versions = versions
        .into_iter()
        .map(|(fqid, name, start, end, valueset, part)| {
            Ok(ShowClassVersion {
                used: users.used.contains(&fqid),
                succeeds: succeeds.remove(&fqid).unwrap_or_default(),
                fqid,
                name,
                period: server.period(start, end),
                value_set: shape::value_set(conn, valueset)?,
                part,
            })
        })
        .collect::<Result<_, Error>>()?;
    Ok(Show::ClassFamily {
        fqid: entity.pid.clone(),
        name,
        description,
        publisher,
        versions,
        variables: users.variables,
        variable_count: users.variable_count,
        next_cursor: users.next_cursor,
    })
}

fn class_version(
    server: &Server,
    params: &Params,
    paging: &cursor::Paging,
    conn: &Connection,
    entity: &Entity,
) -> Result<Show, Error> {
    type Head = (String, i64, i64, i64, String, String, Option<String>);
    let (name, start, end, valueset, family, family_name, part): Head = conn.query_row(
        "SELECT n.body, c.start, c.end, c.valueset_id, f.pid, fam.body, p.body
             FROM class_version c JOIN text n ON n.id = c.label_text
               JOIN class_family f ON f.id = c.family_id
               JOIN text fam ON fam.id = f.name_text
               LEFT JOIN text p ON p.id = c.part_text
             WHERE c.id = ?",
        [entity.id],
        |row| {
            Ok((
                row.get(0)?,
                row.get(1)?,
                row.get(2)?,
                row.get(3)?,
                row.get(4)?,
                row.get(5)?,
                row.get(6)?,
            ))
        },
    )?;
    let succeeds = successions(conn, "WHERE s.pid = ?1", &entity.pid)?
        .remove(&entity.pid)
        .unwrap_or_default();
    let users = class_users(
        server,
        params,
        paging,
        &BTreeSet::from([entity.pid.clone()]),
    )?;
    Ok(Show::ClassVersion {
        fqid: entity.pid.clone(),
        name,
        period: server.period(start, end),
        value_set: shape::value_set(conn, valueset)?,
        family: ShowMembership {
            fqid: family,
            name: family_name,
        },
        part,
        succeeds,
        variables: users.variables,
        variable_count: users.variable_count,
        next_cursor: users.next_cursor,
    })
}

/// The curated succession edges of the class versions `filter` selects (on `s`, the
/// successor, bound to `?1`): each successor's pid with the pids it directly succeeds,
/// in pid order.
fn successions(
    conn: &Connection,
    filter: &str,
    bound: &str,
) -> Result<BTreeMap<String, Vec<String>>, Error> {
    let mut out: BTreeMap<String, Vec<String>> = BTreeMap::new();
    for (subject, object) in rows(
        conn,
        &format!(
            "SELECT s.pid, o.pid FROM relation r
                 JOIN class_version s ON s.id = r.subject_id
                 JOIN class_version o ON o.id = r.object_id
             {filter}
               AND r.kind = 'continues' AND r.subject_kind = 'class_version'
               AND r.object_kind = 'class_version'
             ORDER BY s.pid, o.pid"
        ),
        [bound],
        |row| Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?)),
    )? {
        out.entry(subject).or_default().push(object);
    }
    Ok(out)
}

/// Every classification with a version, or on a data holder's catalog those with a row in a placement
/// the holder holds. Both origins are read by family pid, the way the root reads
/// providers; the first origin's family wins whole, versions included.
fn class_families(server: &Server) -> Result<Vec<ShowClassFamilyRef>, Error> {
    let origins = server.catalog.origins()?;
    let steward = server.catalog.steward().is_some();
    let mut families: BTreeMap<String, ShowClassFamilyRef> = BTreeMap::new();
    for conn in &origins {
        let found = rows(
            conn,
            "SELECT f.pid, n.body, d.body, count(*), min(c.start), max(c.end)
                 FROM class_family f JOIN text n ON n.id = f.name_text
                   LEFT JOIN text d ON d.id = f.description_text
                   JOIN class_version c ON c.family_id = f.id
                 GROUP BY f.id",
            [],
            |row| {
                Ok(ShowClassFamilyRef {
                    fqid: row.get(0)?,
                    name: row.get(1)?,
                    description: row.get(2)?,
                    version_count: row.get(3)?,
                    period: server.period(row.get(4)?, row.get(5)?),
                    versions: Vec::new(),
                })
            },
        )?;
        let mut versions: BTreeMap<String, Vec<ShowClassFamilyVersion>> = BTreeMap::new();
        for (family, version) in rows(
            conn,
            "SELECT f.pid, c.pid, n.body, c.start, c.end, p.body
                 FROM class_version c JOIN class_family f ON f.id = c.family_id
                   JOIN text n ON n.id = c.label_text
                   LEFT JOIN text p ON p.id = c.part_text
                 ORDER BY f.pid, c.start, c.pid",
            [],
            |row| {
                Ok((
                    row.get::<_, String>(0)?,
                    ShowClassFamilyVersion {
                        fqid: row.get(1)?,
                        name: row.get(2)?,
                        period: server.period(row.get(3)?, row.get(4)?),
                        part: row.get(5)?,
                    },
                ))
            },
        )? {
            versions.entry(family).or_default().push(version);
        }
        for mut family in found {
            family.versions = versions.remove(&family.fqid).unwrap_or_default();
            families.entry(family.fqid.clone()).or_insert(family);
        }
    }
    if steward {
        // simplify: a held placement counts whatever its years; scope by held years if
        // a listed classification's page turns up with no variables.
        let mut used = BTreeSet::new();
        for conn in &origins {
            for (family, variable, table) in rows(
                conn,
                "SELECT DISTINCT f.pid, v.pid, t.pid FROM segment s
                     JOIN class_version c ON c.id = s.class_version_id
                     JOIN class_family f ON f.id = c.family_id
                     JOIN variable v ON v.id = s.variable_id
                     JOIN tbl t ON t.id = s.table_id",
                [],
                |row| {
                    Ok((
                        row.get::<_, String>(0)?,
                        row.get::<_, String>(1)?,
                        row.get::<_, String>(2)?,
                    ))
                },
            )? {
                if server.catalog.serves_in(&variable, &table) {
                    used.insert(family);
                }
            }
        }
        families.retain(|fqid, _| used.contains(fqid));
    }
    Ok(families.into_values().collect())
}

/// A classification's variables, as `show` answers them.
struct ClassUsers {
    variables: Vec<ShowClassUser>,
    variable_count: usize,
    next_cursor: Option<String>,
    /// The versions any of them uses, whatever the page.
    used: BTreeSet<String>,
}

/// The served variables whose rows carry one of `versions`. `limit` pages them in fqid
/// order; without it none is listed. Candidates come from both origins by version pid
/// (row ids are per origin). A steward's rows are those of the scoped `segments` list,
/// so only held placements over held years count.
fn class_users(
    server: &Server,
    params: &Params,
    paging: &cursor::Paging,
    versions: &BTreeSet<String>,
) -> Result<ClassUsers, Error> {
    let origins = server.catalog.origins()?;
    let wanted = serde_json::Value::from(versions.iter().cloned().collect::<Vec<_>>()).to_string();
    // Each candidate variable with its rows' versions and days.
    let mut users: BTreeMap<String, Vec<(String, i64, i64)>> = BTreeMap::new();
    for conn in &origins {
        for (variable, row) in rows(
            conn,
            "SELECT v.pid, c.pid, s.start, s.end FROM json_each(?1) x
                 JOIN class_version c ON c.pid = x.value
                 JOIN segment s ON s.class_version_id = c.id
                 JOIN variable v ON v.id = s.variable_id",
            [&wanted],
            |row| {
                Ok((
                    row.get::<_, String>(0)?,
                    (row.get(1)?, row.get(2)?, row.get(3)?),
                ))
            },
        )? {
            users.entry(variable).or_default().push(row);
        }
    }
    users.retain(|fqid, _| server.catalog.serves("variable", fqid));
    // A steward's rows are its held ones, which may carry fewer of a variable's
    // versions and years, or none.
    // simplify: one list per candidate; batch by variable if steward `show` times it.
    if server.catalog.steward().is_some() {
        for (fqid, carried) in &mut users {
            *carried = segments::classified(&origins, fqid)?;
            carried.retain(|(version, ..)| versions.contains(version));
        }
        users.retain(|_, carried| !carried.is_empty());
    }
    let used = users
        .values()
        .flatten()
        .map(|(version, ..)| version.clone())
        .collect();
    let variable_count = users.len();
    let (page, next_cursor) = if paging.limit.is_some() {
        paging.page(server, params, users.into_iter().collect())
    } else {
        (vec![], None)
    };
    let names = refs::names_in(&origins, page.iter().map(|(fqid, _)| fqid.as_str()))?;
    let variables = page
        .into_iter()
        .map(|(fqid, carried)| {
            let days = carried.iter().map(|&(_, start, end)| (start, end));
            let period = server.period_text(&reg_core::days::merge(days.collect()));
            let versions: BTreeSet<String> = carried.into_iter().map(|row| row.0).collect();
            Ok(ShowClassUser {
                name: names.of(refs::Named::Variable, &fqid)?,
                fqid,
                period,
                versions: versions.into_iter().collect(),
            })
        })
        .collect::<Result<_, Error>>()?;
    Ok(ClassUsers {
        variables,
        variable_count,
        next_cursor,
        used,
    })
}

/// A table's row keys, the ones its orders carry: on the reference catalog the
/// segments curated as row keys; in steward mode the steward's declared keys of the
/// tables serving it, in every database (`ops/order/rows.rs`).
fn row_keys(server: &Server, conn: &Connection, pid: &str) -> Result<Vec<ShowRowKey>, Error> {
    let mut found: Vec<(i64, String, String, i64)> = if server.catalog.steward().is_some() {
        let attached = server.catalog.connect()?;
        server.catalog.attach_holdings(&attached)?;
        // A key column split by release or file is one row key here.
        let mut spans: BTreeMap<(String, String), Vec<(i64, i64)>> = BTreeMap::new();
        for k in super::order::rows::steward_keys(server, &attached, pid, None)?.iter() {
            spans
                .entry((k.variable.clone(), k.spelling.clone()))
                .or_default()
                .push((k.start, k.end));
        }
        spans
            .into_iter()
            .flat_map(|((variable, spelling), spans)| {
                reg_core::days::merge(spans)
                    .into_iter()
                    .map(move |(start, end)| (start, variable.clone(), spelling.clone(), end))
            })
            .collect()
    } else {
        rows(
            conn,
            "SELECT v.pid, sp.exact, s.start, s.end
                 FROM segment s JOIN variable v ON v.id = s.variable_id
                   JOIN spelling sp ON sp.id = s.spelling_id
                   JOIN tbl t ON t.id = s.table_id
                 WHERE t.pid = ? AND s.row_key = 1",
            [pid],
            |row| {
                Ok((
                    row.get(2)?,
                    row.get::<_, String>(0)?,
                    row.get::<_, String>(1)?,
                    row.get(3)?,
                ))
            },
        )?
    };
    found.sort();
    found.dedup();
    let row_keys = found
        .into_iter()
        .map(|(start, fqid, spelling, end)| ShowRowKey {
            fqid,
            spelling,
            period: server.period(start, end),
        })
        .collect();
    Ok(row_keys)
}

fn variable(
    server: &Server,
    conn: &Connection,
    entity: &Entity,
    include_evidence: bool,
) -> Result<Show, Error> {
    type Head = (String, Option<String>, String, i64, i64);
    let (name, description, register, start, end): Head = conn.query_row(
        "SELECT l.body, c.body, r.pid, v.start, v.end
         FROM variable v JOIN text l ON l.id = v.label_text
           LEFT JOIN text c ON c.id = v.description_text
           JOIN register r ON r.id = v.register_id
         WHERE v.id = ?",
        [entity.id],
        |row| {
            Ok((
                row.get(0)?,
                row.get(1)?,
                row.get(2)?,
                row.get(3)?,
                row.get(4)?,
            ))
        },
    )?;
    // Not `conn`: on a steward it is the entity's origin, which may be either of the two.
    let origins = server.catalog.origins()?;
    let special_values = segments::special_values(&origins, &entity.pid)?;
    let code_spelling = segments::code_spelling(&origins, &entity.pid)?;
    let (sensitive, identifier) = segments::flags(&origins, &entity.pid)?;
    Ok(Show::Variable {
        fqid: entity.pid.clone(),
        name,
        register,
        period: server.hull("variable", &entity.pid, start, end),
        description,
        special_values,
        code_spelling,
        sensitive,
        identifier,
        sets: memberships(conn, entity.id, "set")?
            .into_iter()
            .filter(|set| server.catalog.serves("set", &set.fqid))
            .collect(),
        tags: memberships(conn, entity.id, "tag")?,
        series_breaks: series_breaks(server, conn, "variable", entity.id)?,
        quality_notes: quality_notes(server, conn, entity.id, &entity.pid)?,
        evidence: include_evidence
            .then(|| show_evidence::load(server, conn, entity))
            .transpose()?,
    })
}

fn memberships(conn: &Connection, variable: i64, kind: &str) -> Result<Vec<ShowMembership>, Error> {
    Ok(rows(
        conn,
        "SELECT s.pid, n.body FROM var_set_member m JOIN var_set s ON s.id = m.set_id
             JOIN text n ON n.id = s.name_text
             WHERE m.variable_id = ? AND s.kind = ? ORDER BY s.pid",
        rusqlite::params![variable, kind],
        |row| {
            Ok(ShowMembership {
                fqid: row.get(0)?,
                name: row.get(1)?,
            })
        },
    )?)
}

/// Members by their facet values in axis order, then name, then fqid; values and
/// names number-aware (`reg_core::natural_cmp`), so "2" comes before "10".
fn by_axes(axes: &[ShowSetAxis], a: &ShowSetMember, b: &ShowSetMember) -> std::cmp::Ordering {
    fn value<'m>(member: &'m ShowSetMember, axis: &str) -> Option<&'m str> {
        member
            .facets
            .iter()
            .find(|f| f.axis == axis)
            .map(|f| f.value.as_str())
    }
    axes.iter()
        .map(|axis| match (value(a, &axis.id), value(b, &axis.id)) {
            (Some(x), Some(y)) => reg_core::natural_cmp(x, y),
            (x, y) => x.cmp(&y),
        })
        .find(|order| !order.is_eq())
        .unwrap_or_else(|| reg_core::natural_cmp(&a.name, &b.name))
        .then_with(|| a.fqid.cmp(&b.fqid))
}

fn set(server: &Server, conn: &Connection, entity: &Entity) -> Result<Show, Error> {
    let (name, description, register): (String, Option<String>, String) = conn.query_row(
        "SELECT n.body, d.body, r.pid FROM var_set s
         JOIN text n ON n.id = s.name_text
         LEFT JOIN text d ON d.id = s.description_text
         JOIN register r ON r.id = s.register_id WHERE s.id = ?",
        [entity.id],
        |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
    )?;
    let axes: Vec<ShowSetAxis> = rows(
        conn,
        "SELECT a.axis, l.body FROM var_set_axis a
         JOIN text l ON l.id = a.label_text WHERE a.set_id = ? ORDER BY a.ord",
        [entity.id],
        |row| {
            Ok(ShowSetAxis {
                id: row.get(0)?,
                label: row.get(1)?,
            })
        },
    )?;
    let mut value_set_names = ValueSetNames::default();
    let mut members = set_members(server, conn, entity, &mut value_set_names)?;
    members.sort_by(|(_, a), (_, b)| by_axes(&axes, a, b));
    // The curated description, else one every member states alike, is sent once.
    let description = description.or_else(|| {
        let (_, first) = members.first()?;
        let shared = first.description.as_ref()?;
        members
            .iter()
            .all(|(_, m)| m.description.as_ref() == Some(shared))
            .then(|| shared.clone())
    });
    for (_, member) in &mut members {
        if member.description == description {
            member.description = None;
        }
    }
    let tags = rows(
        conn,
        "SELECT DISTINCT t.pid, n.body FROM var_set_member m
         JOIN var_set_member tm ON tm.variable_id = m.variable_id
         JOIN var_set t ON t.id = tm.set_id AND t.kind = 'tag'
         JOIN text n ON n.id = t.name_text WHERE m.set_id = ? ORDER BY t.pid",
        [entity.id],
        |row| {
            Ok(ShowMembership {
                fqid: row.get(0)?,
                name: row.get(1)?,
            })
        },
    )?;
    Ok(Show::Set {
        fqid: entity.pid.clone(),
        name,
        description,
        register,
        axes,
        members: members.into_iter().map(|(_, member)| member).collect(),
        value_set_names,
        tags,
    })
}

/// A set's members with their descriptions, facets and per-period lists; in steward
/// mode only the held members, each over its held columns and years.
fn set_members(
    server: &Server,
    conn: &Connection,
    entity: &Entity,
    value_set_names: &mut ValueSetNames,
) -> Result<Vec<(i64, ShowSetMember)>, Error> {
    let mut texts = conn.prepare(
        "SELECT l.body, d.body FROM variable v
         JOIN text l ON l.id = v.label_text
         LEFT JOIN text d ON d.id = v.description_text
         WHERE v.id = ?",
    )?;
    let mut members = refs::set_members(server, conn, entity)?
        .into_iter()
        .map(|(id, fqid)| {
            let (name, description) =
                texts.query_row([id], |row| Ok((row.get(0)?, row.get(1)?)))?;
            let quality_notes = quality_notes(server, conn, id, &fqid)?;
            Ok((
                id,
                ShowSetMember {
                    fqid,
                    name,
                    description,
                    segments: vec![],
                    facets: vec![],
                    series_breaks: series_breaks(server, conn, "variable", id)?,
                    quality_notes,
                },
            ))
        })
        .collect::<Result<Vec<_>, Error>>()?;
    let mut facets = conn.prepare(
        "SELECT f.axis, f.value, l.body FROM var_set_member_facet f
         JOIN var_set_axis a ON a.set_id = f.set_id AND a.axis = f.axis
         JOIN text l ON l.id = f.label_text
         WHERE f.set_id = ? AND f.variable_id = ? ORDER BY a.ord",
    )?;
    let origins = server.catalog.origins()?;
    // simplify: one segments list per member; batch by variable id if a set reaches
    // hundreds of members.
    for (id, member) in &mut members {
        member.segments = segments::all(server, &origins, &member.fqid, value_set_names)?;
        member.facets = facets
            .query_map(rusqlite::params![entity.id, *id], |row| {
                Ok(ShowSetFacet {
                    axis: row.get(0)?,
                    value: row.get(1)?,
                    label: row.get(2)?,
                })
            })?
            .collect::<rusqlite::Result<_>>()?;
    }
    Ok(members)
}
