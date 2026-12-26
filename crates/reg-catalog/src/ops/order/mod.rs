//! `validate` and `order`: the order check over the catalog
//! (crates/DESIGN.md, "The logical order"). One function, [`check`], answers both
//! operations (through [`checked`], which adds the holdings stage on a steward
//! server), which is what makes their results identical, except that a successful
//! `order` adds one note on the whole order, `sensitive_variables` ([`sensitive`]).
//!
//! The check, per source: resolve the table (`refs::table`) and the bindings' ids; check
//! the period against the table (`_default` exactly on a timeless table); follow the
//! table's dated `continues` successors, each day going to the table whose `at_start`
//! window holds it, and report an undated one (`table_succession_undated`, S5) instead
//! of following it; settle the year unit of the source's tables ([`Unit`]); then per
//! binding clip the request to the variable's segments (`window.rs`), split it by form
//! and collect the window findings.
//!
//! Findings are ordered per source, then per binding (the source's own findings first),
//! then by code and period start. A finding's `path` is the
//! field it is about (`/sources/0/table`, `/sources/0/period`,
//! `/sources/0/bindings/1/variable`, `/sources/0/bindings/1/classification`), the
//! binding for a window finding (`/sources/0/bindings/1`), the source for an undated
//! succession, for `quality_note`, one finding per table and text, and for
//! `coverage_end_unstated`, which is one finding per table and days,
//! among the source's own.

mod absent;
mod breaks;
mod eras;
mod filter;
mod materialize;
mod notes;
pub(super) mod releases;
pub(crate) mod rows;
mod window;
mod words;

pub(crate) use rows::StewardKeys;

use std::collections::BTreeSet;

use reg_core::project::{
    Binding, CatalogSource, ColumnType, ManualSource, ProjectData, Source, StudyWindow,
};
use reg_core::{Interval, IssueLevel, merge, overlap};
use rusqlite::Connection;
use serde::Serialize;
use utoipa::{PartialSchema, ToSchema};
use utoipa::openapi::{Ref, RefOr, Schema};

use serde_json::Value;

use super::refs::{Named, Names};
use super::{
    Cache, Operation, Param, Params, Period, Server, Type, component, interval, iso_day, refs,
};
use crate::{Code, Error, rows};

pub const OPERATIONS: &[Operation] = &[
    Operation {
        name: "validate",
        paths: &["/api/project/validate"],
        tool: Some("order"),
        description: "Check a project_data.json: every problem with its level. Always 200; `ok` \
            is true when `order` would succeed. `coverage_end_unstated` is one finding per \
            table and period, its variables in `related_fqids`; `quality_note` (a warning) is \
            one per provider note and table.",
        params: &[Param::required("project", Type::Project)],
        cache: Cache::Revalidate,
        run: validate,
        result: component::<Validation>,
    },
    Operation {
        name: "order",
        paths: &["/api/project/order"],
        tool: Some("order"),
        description: "What a project_data.json would order: per requested variable, the table, \
            period and column name, the periods that cannot be delivered, the row keys and any \
            warnings (`coverage_end_unstated` is one per table and period, its variables in \
            `related_fqids`; `quality_note` is one per provider note and table); or \
            `order_blocked` listing every problem.",
        params: &[Param::required("project", Type::Project)],
        cache: Cache::Revalidate,
        run: order,
        result: component::<LogicalOrder>,
    },
    Operation {
        name: "materialize_order",
        paths: &["/api/project/materialize"],
        tool: Some("order"),
        description: "The MONA order file for a project_data.json on this data holder's tables: \
            one file per table and delivery, with its columns, row keys, row filter, \
            undeliverable periods and warnings (`coverage_end_unstated` is one per table and \
            period, its variables in `related_fqids`; `quality_note` is one per provider note and \
            table); or `order_blocked` listing every problem.",
        params: &[Param::required("project", Type::Project)],
        cache: Cache::Revalidate,
        run: materialize::materialize,
        result: component::<reg_core::manifest::Manifest>,
    },
];

/// `validate`'s result: `ok` exactly when no issue is an `error`.
#[derive(Serialize, ToSchema)]
pub struct Validation {
    ok: bool,
    issues: Vec<NamedIssue>,
}

/// The `project` body as a JSON object.
fn project(params: &Params) -> Result<Value, Error> {
    serde_json::from_str::<Value>(params["project"])
        .ok()
        .filter(Value::is_object)
        .ok_or_else(|| Error::invalid_parameter("project"))
}

/// The structural issues, then (when none is an error) the order check's findings.
fn validate(server: &Server, params: &Params) -> Result<Value, Error> {
    let issues = match reg_core::project::check(&project(params)?) {
        // A structural issue names nothing in the catalog.
        Err(result) => (result.issues.into_iter())
            .map(|issue| NamedIssue::unnamed_issue(Issue::from(issue)))
            .collect(),
        Ok(project) => match checked(server, &project)? {
            Ok(order) => order.findings,
            Err(findings) => named_issues(server, findings)?,
        },
    };
    let ok = !issues.iter().any(|named| named.issue.blocks());
    Ok(serde_json::to_value(Validation { ok, issues }).expect("Validation serializes"))
}

/// The logical order, `project_invalid` with the structural issues, or `order_blocked`
/// with every finding.
fn order(server: &Server, params: &Params) -> Result<Value, Error> {
    let project = structural(&project(params)?)?;
    match checked(server, &project)? {
        Ok(mut order) => {
            let undeclared = undeclared(server, &project, &order)?;
            order.findings.extend(undeclared);
            order.findings.push(sensitive(&order.entries));
            Ok(serde_json::to_value(order).expect("LogicalOrder serializes"))
        }
        Err(findings) => Err(blocked(server, findings)?),
    }
}

/// `row_key_undeclared`: an info per source and table the order draws entries from but
/// carries no row key for, because none is curated (or declared by the steward). Like
/// `sensitive_variables` it describes the file, not a fault in the project, so only
/// `order` gives it (maintainer ruling 2026-11-14), after the check's findings.
fn undeclared(
    server: &Server,
    project: &ProjectData,
    order: &LogicalOrder,
) -> Result<Vec<NamedIssue>, Error> {
    let mut found = Vec::new();
    for (index, source) in project.sources.iter().enumerate() {
        let name = source.name();
        let keyed: BTreeSet<&str> = order
            .row_keys
            .iter()
            .filter(|k| k.source == name)
            .map(|k| k.table.as_str())
            .collect();
        let tables: BTreeSet<&str> = order
            .entries
            .iter()
            .filter(|e| e.source == name)
            .map(|e| e.table.as_str())
            .collect();
        for table in tables.difference(&keyed) {
            found.push(Issue {
                source: Some(name.to_owned()),
                table: Some((*table).to_owned()),
                ..Issue::new(
                    IssueLevel::Info,
                    "row_key_undeclared",
                    format!("/sources/{index}"),
                    format!(
                        "{table} has no stated row identifier, so its file carries only the columns you choose"
                    ),
                )
            });
        }
    }
    named_issues(server, found)
}

/// `sensitive_variables`: one info on every order, with each ordered variable marked
/// sensitive in `related_fqids` and its entries' column names in `columns`, both in the
/// entries' order. The message only counts them: a reader is
/// shown names, never ids, and can fold a long list. The marking is incomplete, so an
/// order with none marked says that too rather than nothing. It informs the ethics
/// application rather than asking for a change to the file, so only `order` gives it
/// (maintainer ruling 2026-11-13). The catalog states no category, so the note names
/// none.
fn sensitive(entries: &[OrderEntry]) -> NamedIssue {
    let mut variables: Vec<String> = Vec::new();
    let mut columns: Vec<String> = Vec::new();
    for entry in entries.iter().filter(|e| e.sensitive) {
        if !variables.contains(&entry.variable) {
            variables.push(entry.variable.clone());
        }
        if !columns.contains(&entry.spelling) {
            columns.push(entry.spelling.clone());
        }
    }
    let marks = match variables.len() {
        0 => "none of them".to_owned(),
        1 => "1 variable as possibly sensitive".to_owned(),
        n => format!("{n} variables as possibly sensitive"),
    };
    let issue = Issue {
        related_fqids: variables,
        ..Issue::new(
            IssueLevel::Info,
            "sensitive_variables",
            "",
            format!(
                "The catalog's marking of sensitive personal data (GDPR articles 9 and 10) \
                 is incomplete, so check every ordered variable; it marks {marks}. Research \
                 on sensitive personal data needs approval from the Swedish Ethical Review \
                 Authority (Etikprövningsmyndigheten)."
            ),
        )
    };
    NamedIssue {
        columns,
        ..NamedIssue::unnamed_issue(issue)
    }
}

/// The logical order with every non-blocking finding, or every finding that blocks it.
/// A steward server also runs the holdings stage of `materialize_order`, so `validate`
/// and `order` refuse exactly what it would block (an unheld variable is
/// `mapping_missing`) and carry its warnings on success (#2194).
fn checked(
    server: &Server,
    project: &ProjectData,
) -> Result<Result<LogicalOrder, Vec<Issue>>, Error> {
    let mut order = match check(server, project)? {
        Ok(order) => order,
        Err(findings) => return Ok(Err(findings)),
    };
    // A project with no catalog source has nothing for the holdings to place, and no
    // database to choose.
    let catalog = project.sources.iter().any(|s| s.catalog().is_some());
    if let (true, Some(held), Some(steward)) = (
        catalog,
        server.catalog.connect_holdings()?,
        server.catalog.steward(),
    ) {
        match materialize::manifest(server, &held, steward, project, &order)? {
            Ok(manifest) => delivered(server, &mut order, manifest)?,
            Err(findings) => return Ok(Err(findings)),
        }
    }
    Ok(Ok(order))
}

/// The logical order cut to what the steward's files deliver: the order file's clips
/// replace the logical ones (they start from the same requests), each entry keeps only
/// its binding's delivered days in its own release under the file column's own name
/// ([`held_names`]), and each row key the days its table's entries of its release
/// keep, so a `coverage_gap` is not reported as delivered.
fn delivered(
    server: &Server,
    order: &mut LogicalOrder,
    manifest: reg_core::manifest::Manifest,
) -> Result<(), Error> {
    let open = server.open;
    let ordered = |entry: &OrderEntry| {
        manifest
            .clips
            .iter()
            .find(|c| c.source == entry.source && c.binding == entry.binding)
            .map(|c| reg_core::days::merge(c.ordered.iter().map(|p| p.days(open)).collect()))
    };
    // The file column names each binding's days are delivered under.
    let columns = |entry: &OrderEntry| -> Vec<((i64, i64), &str)> {
        manifest
            .files
            .iter()
            .flat_map(|file| &file.columns)
            .flat_map(|column| column.refs.iter().map(move |r| (r, column.name.as_str())))
            .filter(|(r, _)| {
                r.source == entry.source
                    && r.binding == Some(entry.binding)
                    && r.table == entry.table
                    && r.variable.as_deref() == Some(entry.variable.as_str())
                    && r.release == entry.release
            })
            .map(|(r, name)| (r.period.days(open), name))
            .collect()
    };
    order.entries = std::mem::take(&mut order.entries)
        .into_iter()
        .flat_map(|entry| {
            let whole = [entry.period.days(open)];
            let mut days = match ordered(&entry) {
                None => whole.to_vec(),
                Some(days) => reg_core::days::overlap(&whole, &days),
            };
            let columns = columns(&entry);
            // Only the days a file column delivers: a gap no clip reports (one inside
            // a delivered requested year, #2409) is still not listed as delivered, and
            // an entry no column delivers (an unheld table successor's) drops.
            let delivered = reg_core::days::merge(columns.iter().map(|c| c.0).collect());
            days = reg_core::days::overlap(&days, &delivered);
            days.into_iter()
                .flat_map(|piece| held_names(piece, &columns, &entry.spelling))
                .map(|((lo, hi), spelling)| OrderEntry {
                    period: server.period(lo, hi),
                    spelling,
                    ..entry.clone()
                })
                .collect::<Vec<_>>()
        })
        .collect();
    delivered_keys(server, order);
    let names = refs::names(
        server,
        manifest
            .clips
            .iter()
            .map(|c| c.variable.as_str())
            .chain(manifest.findings.iter().flat_map(issue_refs)),
    )?;
    order.clips = manifest
        .clips
        .into_iter()
        .map(|c| {
            let unit = order.unit(&c.source);
            let pinned = order
                .clips
                .iter()
                .find(|l| l.source == c.source && l.binding == c.binding)
                .map_or_else(Vec::new, |l| l.pinned.clone());
            Ok(OrderClip {
                variable_name: names.of(Named::Variable, &c.variable)?,
                source: c.source,
                variable: c.variable,
                ordered: clip_ordered(
                    server,
                    unit,
                    &c.requested
                        .iter()
                        .map(|p| p.days(server.open))
                        .collect::<Vec<_>>(),
                    &reg_core::days::merge(c.ordered.iter().map(|p| p.days(server.open)).collect()),
                    &pinned,
                ),
                requested: c.requested,
                binding: c.binding,
                pinned,
            })
        })
        .collect::<Result<_, Error>>()?;
    order.findings = manifest
        .findings
        .into_iter()
        .map(|issue| NamedIssue::name(issue, &names))
        .collect();
    order.keep_read_tables();
    Ok(())
}

/// Each row identifier cut to the days some entry of its table, in its release, is
/// delivered over.
fn delivered_keys(server: &Server, order: &mut LogicalOrder) {
    order.row_keys = std::mem::take(&mut order.row_keys)
        .into_iter()
        .flat_map(|keys| {
            let days = reg_core::days::merge(
                order
                    .entries
                    .iter()
                    .filter(|e| {
                        e.source == keys.source
                            && e.table == keys.table
                            && e.release == keys.release
                    })
                    .map(|e| e.period.days(server.open))
                    .collect(),
            );
            reg_core::days::overlap(&[keys.period.days(server.open)], &days)
                .into_iter()
                .map(|(lo, hi)| OrderRowKeys {
                    period: server.period(lo, hi),
                    ..keys.clone()
                })
                .collect::<Vec<_>>()
        })
        .collect();
}

/// The stretches of `piece` by the file column name delivering them (#2409): a held
/// file can name the column otherwise than the catalog (`AvgAr` for `avgar`), and the
/// name can change between files. A stretch several differently named columns deliver
/// at once (a slot family's members) keeps the catalog `spelling`. Adjacent stretches
/// under one name join.
fn held_names(
    (lo, hi): (i64, i64),
    columns: &[((i64, i64), &str)],
    spelling: &str,
) -> Vec<((i64, i64), String)> {
    let mut cuts: Vec<i64> = columns
        .iter()
        .flat_map(|&((a, b), _)| [a, b])
        .filter(|&d| lo < d && d < hi)
        .chain([lo, hi])
        .collect();
    cuts.sort_unstable();
    cuts.dedup();
    let mut out: Vec<((i64, i64), String)> = Vec::new();
    for window in cuts.windows(2) {
        let (a, b) = (window[0], window[1]);
        let names: BTreeSet<&str> = columns
            .iter()
            .filter(|&&((c, d), _)| c <= a && b <= d)
            .map(|&(_, name)| name)
            .collect();
        let name = match names.len() {
            1 => names.into_iter().next().expect("one name"),
            _ => spelling,
        };
        match out.last_mut() {
            Some(((_, end), last)) if *end == a && last == name => *end = b,
            _ => out.push(((a, b), name.to_owned())),
        }
    }
    out
}

/// `catalog_mismatch` when the project's `catalog` is not this server's: its steward
/// id, or `global` with no holdings. reg-core keeps no list of stewards, so this is
/// also the only check that the named one exists. [`check`] reports it alone: every
/// other finding would answer for a catalog the project is not on.
fn catalog_mismatch(server: &Server, project: &ProjectData) -> Option<Issue> {
    let here = server.catalog.id();
    (project.catalog != here).then(|| {
        Issue::new(
            IssueLevel::Error,
            "catalog_mismatch",
            "/catalog",
            format!(
                "This project is for the {0} catalog, and this is the {1} catalog. \
                 Check and order it on the {0} catalog.",
                reg_core::quote(&project.catalog),
                reg_core::quote(&here)
            ),
        )
    })
}

/// The structurally valid project, or `project_invalid` with its issues.
fn structural(value: &Value) -> Result<ProjectData, Error> {
    reg_core::project::check(value).map_err(|result| {
        let issues: Vec<Issue> = result.issues.into_iter().map(Issue::from).collect();
        Error::new(
            Code::ProjectInvalid,
            format!(
                "The project is structurally invalid ({} issues).",
                issues.len()
            ),
            vec![serde_json::to_value(issues).expect("issues serialize")],
        )
    })
}

/// `order_blocked` with every finding, named. The message counts the errors, which block,
/// apart from the warnings and notes listed with them.
///
/// # Errors
///
/// [`refs::names`]'s.
fn blocked(server: &Server, findings: Vec<Issue>) -> Result<Error, Error> {
    let errors = findings
        .iter()
        .filter(|f| f.level == IssueLevel::Error)
        .count();
    let findings = named_issues(server, findings)?;
    Ok(Error::new(
        Code::OrderBlocked,
        format!(
            "The order is blocked by errors ({errors} of {} findings).",
            findings.len()
        ),
        vec![serde_json::to_value(findings).expect("findings serialize")],
    ))
}

pub use reg_core::issue::Issue;
use reg_core::issue::OrderQualityNote;

/// A finding with the names of the catalog entities it is about, next to their ids.
/// The MONA order file carries the bare `Issue`: names are for readers.
#[derive(Serialize)]
pub struct NamedIssue {
    #[serde(flatten)]
    issue: Issue,
    variable_name: Option<String>,
    table_name: Option<String>,
    successor_name: Option<String>,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    columns: Vec<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    quality_note: Option<OrderQualityNote>,
}

/// What `columns` holds in a served finding.
const COLUMNS: &str = "The column names, as the order gives them, that a \
    `coverage_end_unstated` or a `quality_note` is about, or that `sensitive_variables` \
    marks. Absent when none.";

/// `NamedIssue`'s fields and their descriptions, after `Issue`'s.
const ISSUE_NAMES: [(&str, &str); 3] = [
    (
        "variable_name",
        "The name of `variable`, as `show` gives it; `null` when `variable` is null or \
         names no catalog variable.",
    ),
    (
        "table_name",
        "The name of `table`; `null` when `table` is null or names no catalog table.",
    ),
    (
        "successor_name",
        "The name of `successor_fqid`; `null` when that is null.",
    ),
];

/// What `related_fqids` holds in a served finding; `Issue`'s own text names only the
/// `period_clipped` use.
const RELATED: &str = "The other variables a finding is about: those a `period_clipped` names \
    as having data on its days (the same delivered column, or linked by succession), in the \
    order its message names them, those a `coverage_end_unstated` covers (its `variable` \
    is `null`), in the order the source requests them, those whose columns a \
    `quality_note` names (its `variable` is `null`), in id order, or those \
    `sensitive_variables` marks, in the order of the entries. Absent when none.";

/// `Issue`'s object with the name fields added. Not `allOf` over `Issue`: its
/// `additionalProperties: false` (`deny_unknown_fields`) would refuse the names.
impl utoipa::PartialSchema for NamedIssue {
    fn schema() -> RefOr<Schema> {
        use utoipa::openapi::schema::{ArrayBuilder, ObjectBuilder, SchemaType, Type};
        let RefOr::T(Schema::Object(mut object)) = Issue::schema() else {
            unreachable!("Issue's schema is an inline object");
        };
        object.description = Some(
            "A located finding with the names of the catalog entities it is about. The MONA \
             order file carries the bare `Issue`."
                .into(),
        );
        let Some(RefOr::T(Schema::Array(related))) = object.properties.get_mut("related_fqids")
        else {
            unreachable!("Issue lists related_fqids");
        };
        related.description = Some(RELATED.into());
        for (name, description) in ISSUE_NAMES {
            object.properties.insert(
                name.into(),
                ObjectBuilder::new()
                    .schema_type(SchemaType::from_iter([Type::String, Type::Null]))
                    .description(Some(description))
                    .into(),
            );
            object.required.push(name.into());
        }
        object.properties.insert(
            "columns".into(),
            ArrayBuilder::new()
                .items(ObjectBuilder::new().schema_type(Type::String))
                .description(Some(COLUMNS))
                .into(),
        );
        object.properties.insert(
            "quality_note".into(),
            Ref::from_schema_name(OrderQualityNote::name()).into(),
        );
        RefOr::T(Schema::Object(object))
    }
}

impl ToSchema for NamedIssue {
    fn schemas(schemas: &mut Vec<(String, RefOr<Schema>)>) {
        <Issue as ToSchema>::schemas(schemas);
        schemas.push((OrderQualityNote::name().into(), OrderQualityNote::schema()));
        <OrderQualityNote as ToSchema>::schemas(schemas);
    }
}

impl NamedIssue {
    /// A finding that names nothing in the catalog.
    fn unnamed_issue(issue: Issue) -> Self {
        Self {
            issue,
            variable_name: None,
            table_name: None,
            successor_name: None,
            columns: Vec::new(),
            quality_note: None,
        }
    }

    fn name(mut issue: Issue, names: &Names) -> Self {
        let of = |kind, fqid: &Option<String>| fqid.as_ref().and_then(|f| names.get(kind, f));
        Self {
            variable_name: of(Named::Variable, &issue.variable),
            table_name: of(Named::Table, &issue.table),
            // A replaced variable's successor, or an undated succession's table.
            successor_name: of(Named::Variable, &issue.successor_fqid)
                .or_else(|| of(Named::Table, &issue.successor_fqid)),
            columns: std::mem::take(&mut issue.columns),
            quality_note: issue.quality_note.take(),
            issue,
        }
    }
}

/// The ids a finding names.
fn issue_refs(issue: &Issue) -> impl Iterator<Item = &str> {
    [&issue.variable, &issue.table, &issue.successor_fqid]
        .into_iter()
        .flatten()
        .map(String::as_str)
}

/// `findings` named with one [`refs::names`] read.
fn named_issues(server: &Server, findings: Vec<Issue>) -> Result<Vec<NamedIssue>, Error> {
    let names = refs::names(server, findings.iter().flat_map(issue_refs))?;
    Ok(findings
        .into_iter()
        .map(|issue| NamedIssue::name(issue, &names))
        .collect())
}

#[derive(Serialize, ToSchema)]
pub struct LogicalOrder {
    catalog: OrderCatalog,
    project: OrderProject,
    /// Per source, per requested variable in request order, then by period start.
    entries: Vec<OrderEntry>,
    /// Per source, then by period start.
    row_keys: Vec<OrderRowKeys>,
    /// The columns entered by hand, per source and binding, not checked against the
    /// catalog: a steward's order file extracts a catalog source's by name; a manual
    /// source's the data manager adds by hand.
    manual: Vec<OrderManual>,
    /// Every period that cannot be delivered, also when the order succeeds.
    clips: Vec<OrderClip>,
    /// The non-blocking findings (level `warning` or `info`).
    findings: Vec<NamedIssue>,
    /// The school-year tables (delivered 1 July to 30 June) among those `entries` and
    /// `row_keys` read, by public id. A year of such a table is a school year.
    school_year_tables: Vec<String>,
    /// The sources whose gaps are reported in school years.
    #[serde(skip)]
    school_sources: BTreeSet<String>,
}

impl LogicalOrder {
    /// The year unit source `source`'s gaps are reported in.
    fn unit(&self, source: &str) -> Unit {
        Unit {
            school: self.school_sources.contains(source),
        }
    }

    /// Cut `school_year_tables` to the tables the rows read.
    fn keep_read_tables(&mut self) {
        let read: BTreeSet<&str> = self
            .entries
            .iter()
            .map(|e| e.table.as_str())
            .chain(self.row_keys.iter().map(|k| k.table.as_str()))
            .collect();
        self.school_year_tables
            .retain(|t| read.contains(t.as_str()));
    }
}

/// The catalog generation an order was checked against (`meta`).
#[derive(Serialize, ToSchema)]
pub struct OrderCatalog {
    generation_id: String,
    catalog_version: String,
    schema_version: String,
}

/// The project an order was checked for.
#[derive(Serialize, ToSchema)]
pub struct OrderProject {
    name: String,
    schema_version: String,
    regkit_version: String,
    /// A hash of the project document.
    project_hash: String,
}

/// One stretch of one requested variable in one table.
#[derive(Clone, Serialize, ToSchema)]
pub struct OrderEntry {
    /// The project source's name.
    source: String,
    /// The variable's position in the source.
    binding: usize,
    provider: String,
    register: String,
    /// The table that serves the period.
    table: String,
    /// The table's name, as `show` gives it.
    table_name: String,
    /// The name of the table the provider delivered the period in, before any merge or
    /// rename (crates/DESIGN.md, "Merged variants"); `table_name` for a table with no
    /// releases.
    delivered_table: String,
    /// On a day two primary releases of the table share, the release this entry is
    /// delivered in (one entry per release the source names); `null` elsewhere.
    #[schema(required = true)]
    release: Option<String>,
    variable: String,
    /// The variable's name, as `show` gives it.
    variable_name: String,
    /// The requested period cut to what the table has; `{start: null, end: null}` for a timeless table.
    period: Period,
    /// The exact column name: on a steward server the name the steward's files use
    /// over this period, else the catalog's.
    spelling: String,
    #[serde(rename = "type")]
    #[schema(required = true)]
    dtype: Option<String>,
    #[schema(required = true)]
    length: Option<i64>,
    #[schema(required = true)]
    value_set: Option<OrderValueSet>,
    /// A class version's public id.
    #[schema(required = true)]
    classification: Option<String>,
    /// The variable is marked sensitive; read only by `order`'s `sensitive_variables`
    /// finding.
    #[serde(skip)]
    sensitive: bool,
}

/// An entry's value set by its content hash.
#[derive(Clone, Serialize, ToSchema)]
pub struct OrderValueSet {
    hash: String,
    n_items: i64,
}

/// A column entered by hand: the catalog does not describe it.
#[derive(Clone, Serialize, ToSchema)]
pub struct OrderManual {
    /// The project source's name.
    source: String,
    /// The column's position in the source.
    binding: usize,
    /// The catalog table of a source that has one; `null` for a source entered by hand.
    #[schema(required = true)]
    table: Option<String>,
    /// A source entered by hand: who delivers it, as the project names them.
    #[schema(required = true)]
    provider_name: Option<String>,
    #[schema(required = true)]
    register_name: Option<String>,
    /// The column name as the delivery spells it.
    column: String,
    #[serde(rename = "type")]
    dtype: String,
    /// The source's requested periods, unclipped; `{start: null, end: null}` for a
    /// timeless source.
    period: Vec<Period>,
}

/// A serving table's row-key columns over a period.
#[derive(Clone, Serialize, ToSchema)]
pub struct OrderRowKeys {
    source: String,
    table: String,
    /// The table's name.
    table_name: String,
    /// The name of the table the provider delivered the period in, as for an entry.
    delivered_table: String,
    /// The release, as for an entry.
    #[schema(required = true)]
    release: Option<String>,
    period: Period,
    columns: Vec<RowKeyColumn>,
}

/// A row-key column: its variable and the spelling it is delivered under.
#[derive(Clone, Serialize, ToSchema)]
pub struct RowKeyColumn {
    variable: String,
    /// The variable's name.
    variable_name: String,
    spelling: String,
}

/// A requested variable that covers less than the requested period.
#[derive(Serialize, ToSchema)]
pub struct OrderClip {
    source: String,
    variable: String,
    /// The variable's name.
    variable_name: String,
    requested: Vec<Period>,
    /// The requested days less the years with no delivery and the days a classification
    /// pin removes: otherwise a requested year delivered on some day reads as ordered
    /// whole.
    ordered: Vec<Period>,
    /// The variable's position in the source.
    #[serde(skip)]
    binding: usize,
    /// The requested days the binding's classification pin removes, as day numbers. A
    /// steward's clips, cut again to its files, still leave them out.
    #[serde(skip)]
    pinned: Vec<(i64, i64)>,
}

/// A resolved table with what the check reads of it.
#[derive(Clone)]
struct Table {
    id: i64,
    pid: String,
    register: String,
    provider: String,
    timeless: bool,
    /// The end of its coverage hull (a day number).
    end: i64,
}

/// A table that serves part of a source: its window (inclusive ISO days) and the
/// requested days in it.
#[derive(Clone)]
struct Serving {
    table: Table,
    requested: Vec<Interval>,
}

/// An undated table succession the request would need: (successor pid, continued
/// table pid, the requested days past the continued table's coverage end).
type Undated = (String, String, Interval);

/// [`serving`]'s answer: the serving tables, the undated successions the request would
/// need and the ids of the whole succession chain.
type Routed = (Vec<Serving>, Vec<Undated>, Vec<i64>);

/// What one source contributes.
#[derive(Default)]
struct Checked {
    findings: Vec<Issue>,
    entries: Vec<OrderEntry>,
    row_keys: Vec<OrderRowKeys>,
    clips: Vec<OrderClip>,
    /// The school-year tables among its serving tables, by public id.
    school_tables: Vec<String>,
    unit: Unit,
}

/// The order check of a structurally valid project: the logical order with its
/// non-blocking findings, or every finding (the blocking ones at level `error`) when
/// something blocks.
///
/// # Errors
///
/// `internal_error` when a catalog query fails; never for a finding.
pub fn check(
    server: &Server,
    project: &ProjectData,
) -> Result<Result<LogicalOrder, Vec<Issue>>, Error> {
    match catalog_mismatch(server, project) {
        Some(mismatch) => Ok(Err(vec![mismatch])),
        None => order_check(server, project),
    }
}

/// [`check`] on the project's own catalog.
fn order_check(
    server: &Server,
    project: &ProjectData,
) -> Result<Result<LogicalOrder, Vec<Issue>>, Error> {
    let conn = server.catalog.connect()?;
    // Steward mode reads the composed view (crates/DESIGN.md, "Three questions, three
    // scopes"): a source whose table only the holdings DB defines is checked on that
    // origin, so its row ids never meet base ones; row keys stay pid-keyed on `conn`.
    let held = server.catalog.connect_holdings()?;
    if held.is_some() {
        server.catalog.attach_holdings(&conn)?;
    }
    // Row keys come from the chosen database's tables, as the files do; its findings
    // are the holdings stage's to report.
    let space = materialize::database(server, project).0;
    let mut findings = Vec::new();
    let mut entries = Vec::new();
    let mut row_keys = Vec::new();
    let mut clips = Vec::new();
    let mut manual = Vec::new();
    let mut school_tables = BTreeSet::new();
    let mut school_sources = BTreeSet::new();
    for (index, source) in project.sources.iter().enumerate() {
        manual.extend(manual_items(server, source));
        let source = match source {
            Source::Catalog(source) => source,
            Source::Manual(source) => {
                findings.push(manual_source(index, source));
                continue;
            }
        };
        let (origin, composed) = match &held {
            Some(held)
                if refs::table(&conn, &source.table).is_err()
                    && refs::table(held, &source.table).is_ok() =>
            {
                (held, false)
            }
            _ => (&conn, held.is_some()),
        };
        let checked = check_source(
            server,
            origin,
            &conn,
            space.as_deref(),
            composed,
            index,
            source,
        )?;
        findings.extend(checked.findings);
        entries.extend(checked.entries);
        row_keys.extend(checked.row_keys);
        clips.extend(checked.clips);
        school_tables.extend(checked.school_tables);
        if checked.unit.school {
            school_sources.insert(source.name.clone());
        }
    }
    findings.extend(outside_window(project));
    if project.sources.is_empty() {
        // A valid draft, but nothing to order (reg-core DESIGN.md, "An empty project").
        findings.push(Issue::new(
            IssueLevel::Error,
            "project_empty",
            "/sources",
            "The project has no sources, so there is nothing to order.",
        ));
    }
    if findings.iter().any(Issue::blocks) {
        return Ok(Err(findings));
    }
    let findings = name_order(server, &mut entries, &mut row_keys, &mut clips, findings)?;
    eras::split(server, &conn, held.is_some(), &mut entries, &mut row_keys)?;
    let mut order = LogicalOrder {
        catalog: OrderCatalog {
            generation_id: server.catalog.generation().to_owned(),
            catalog_version: server.catalog.meta("catalog_version").to_owned(),
            schema_version: server.catalog.meta("schema_version").to_owned(),
        },
        project: OrderProject {
            name: project.name.clone(),
            schema_version: project.schema_version.clone(),
            regkit_version: project.regkit_version.clone(),
            project_hash: reg_core::project::project_hash(project),
        },
        entries,
        row_keys,
        manual,
        clips,
        findings,
        school_year_tables: school_tables.into_iter().collect(),
        school_sources,
    };
    order.keep_read_tables();
    Ok(Ok(order))
}

/// `source_outside_window`, per source. Editing the study window never rewrites a
/// source's period; a source left wholly outside it blocks (reg-core DESIGN.md,
/// "Logical selection").
fn outside_window(project: &ProjectData) -> Vec<Issue> {
    let Some(window) = project.window.as_ref().and_then(StudyWindow::interval) else {
        return Vec::new();
    };
    let mut findings = Vec::new();
    for (index, source) in project.sources.iter().enumerate() {
        let Some(items) = source.period().items() else {
            continue;
        };
        if overlap(&items, std::slice::from_ref(&window)).is_empty() {
            findings.push(Issue {
                source: Some(source.name().to_owned()),
                ..Issue::new(
                    IssueLevel::Error,
                    "source_outside_window",
                    format!("/sources/{index}/period"),
                    format!(
                        "{}'s period lies wholly outside the study window {}..{}; change the \
                         period or the window.",
                        source.name(),
                        &window.0[..4],
                        &window.1[..4]
                    ),
                )
            });
        }
    }
    findings
}

/// A manual source's one finding: it has no catalog check.
fn manual_source(index: usize, source: &ManualSource) -> Issue {
    let columns: Vec<&str> = source
        .bindings
        .iter()
        .map(|b| b.manual.column.as_str())
        .collect();
    Issue {
        source: Some(source.name.clone()),
        ..Issue::new(
            IssueLevel::Info,
            "manual_item",
            format!("/sources/{index}"),
            format!(
                "{} ({}, {}) is entered by hand, so nothing about it or its columns ({}) was \
                 checked against the catalog.",
                source.name,
                source.manual.provider,
                source.manual.register,
                columns.join(", ")
            ),
        )
    }
}

/// A catalog source's one `manual_item` warning naming its columns entered by hand, if it
/// has any: a steward's order file extracts them by name, unchecked (crates/DESIGN.md,
/// "Manual columns").
fn manual_columns(index: usize, source: &CatalogSource) -> Option<Issue> {
    let columns: Vec<String> = source
        .bindings
        .iter()
        .filter_map(|b| match b {
            Binding::Manual(m) if m.manual.column_type == ColumnType::Identifier => {
                Some(format!("{} (an identifier)", m.manual.column))
            }
            Binding::Manual(m) => Some(m.manual.column.clone()),
            Binding::Catalog(_) => None,
        })
        .collect();
    if columns.is_empty() {
        return None;
    }
    Some(Issue {
        source: Some(source.name.clone()),
        table: Some(source.table.clone()),
        ..Issue::new(
            IssueLevel::Warning,
            "manual_item",
            format!("/sources/{index}"),
            format!(
                "Not described by the catalog, so not checked; a steward's order file takes \
                 each from its data by name: {}.",
                columns.join(", ")
            ),
        )
    })
}

/// The source's columns entered by hand, for the order's `manual` list, over the
/// source's requested periods (one open period for `_default`).
fn manual_items(server: &Server, source: &Source) -> Vec<OrderManual> {
    let periods: Vec<Period> = match source.period().intervals() {
        Some(items) => items.iter().map(|i| period(server, i)).collect(),
        None => vec![Period::default()],
    };
    let (table, origin) = match source {
        Source::Catalog(s) => (Some(&s.table), None),
        Source::Manual(s) => (None, Some(&s.manual)),
    };
    source
        .manual_columns()
        .map(|(binding, column)| OrderManual {
            source: source.name().to_owned(),
            binding,
            table: table.cloned(),
            provider_name: origin.map(|o| o.provider.clone()),
            register_name: origin.map(|o| o.register.clone()),
            column: column.manual.column.clone(),
            dtype: column.manual.column_type.as_str().to_owned(),
            period: periods.clone(),
        })
        .collect()
}

/// Name an order's rows and findings with one [`refs::names`] read: the rows are built
/// with empty names until here.
fn name_order(
    server: &Server,
    entries: &mut [OrderEntry],
    row_keys: &mut [OrderRowKeys],
    clips: &mut [OrderClip],
    findings: Vec<Issue>,
) -> Result<Vec<NamedIssue>, Error> {
    let names = refs::names(
        server,
        entries
            .iter()
            .flat_map(|e| [e.table.as_str(), e.variable.as_str()])
            .chain(row_keys.iter().flat_map(|k| {
                std::iter::once(k.table.as_str())
                    .chain(k.columns.iter().map(|c| c.variable.as_str()))
            }))
            .chain(clips.iter().map(|c| c.variable.as_str()))
            .chain(findings.iter().flat_map(issue_refs)),
    )?;
    for entry in entries.iter_mut() {
        entry.table_name = names.of(Named::Table, &entry.table)?;
        entry.variable_name = names.of(Named::Variable, &entry.variable)?;
    }
    for keys in row_keys.iter_mut() {
        keys.table_name = names.of(Named::Table, &keys.table)?;
        for column in &mut keys.columns {
            column.variable_name = names.of(Named::Variable, &column.variable)?;
        }
    }
    for clip in clips.iter_mut() {
        clip.variable_name = names.of(Named::Variable, &clip.variable)?;
    }
    Ok(findings
        .into_iter()
        .map(|issue| NamedIssue::name(issue, &names))
        .collect())
}

/// One source on its table's origin `conn`: its own findings, then each binding's.
/// Row keys read `keys`, the base connection.
#[allow(clippy::too_many_lines)]
fn check_source(
    server: &Server,
    conn: &Connection,
    keys: &Connection,
    space: Option<&str>,
    composed: bool,
    index: usize,
    source: &CatalogSource,
) -> Result<Checked, Error> {
    let at = |field: &str| format!("/sources/{index}/{field}");
    let issue = |level, code: &str, path: String, message: String| Issue {
        source: Some(source.name.clone()),
        ..Issue::new(level, code, path, message)
    };
    let mut own: Vec<Issue> = manual_columns(index, source).into_iter().collect();
    let table = match table_ref(conn, &source.table)? {
        Ok(table) => Some(table),
        Err((code, message)) => {
            own.push(issue(IssueLevel::Error, code, at("table"), message));
            None
        }
    };
    let table_pid = table.as_ref().map(|t| t.pid.clone());
    let located = |mut issue: Issue| {
        issue.table.clone_from(&table_pid);
        issue
    };
    let items = match requested(server, source, table.as_ref()) {
        Ok(items) => items,
        Err((code, message)) => {
            own.push(located(issue(
                IssueLevel::Error,
                code,
                at("period"),
                message,
            )));
            None
        }
    };
    let mut checked = Checked::default();
    let (Some(table), Some(items)) = (table, items) else {
        // Every finding at once: the bindings' ids still resolve.
        own.sort_by_key(Issue::key);
        checked.findings = own;
        for (b, binding) in source.catalog_bindings() {
            let mut found = window::refs(
                conn,
                composed,
                index,
                b,
                source,
                binding,
                table_pid.as_deref(),
            )?
            .1;
            found.sort_by_key(Issue::key);
            checked.findings.extend(found);
        }
        return Ok(checked);
    };
    let requested = merge(items.clone());
    let (named, refused) = releases::named(server, conn, &table, index, source, &requested)?;
    own.extend(refused);
    let (serving, undated, chain) = serving(server, conn, table, &requested)?;
    for (successor, continued, past) in undated {
        let mut finding = issue(
            IssueLevel::Info,
            "table_succession_undated",
            format!("/sources/{index}"),
            format!(
                "{continued} is replaced by {successor} without a stated date, so its data for {} is not \
                 followed into {successor}",
                span(server, &past)
            ),
        );
        finding.table = Some(continued);
        finding.period = Some(period(server, &past));
        finding.successor_fqid = Some(successor);
        own.push(finding);
    }
    own.extend(breaks::source(
        server,
        conn,
        &serving,
        &|level, table, message| {
            let mut finding = issue(level, "series_break", format!("/sources/{index}"), message);
            finding.table = Some(table.to_owned());
            finding
        },
    )?);
    own.sort_by_key(Issue::key);
    let mut own_count = own.len();
    checked.findings = own;
    let table_pid = table_pid.unwrap_or_default();
    // School years only when every table serving the source is a school-year one.
    for s in &serving {
        if releases::school_year(server, conn, s.table.id, composed)? {
            checked.school_tables.push(s.table.pid.clone());
        }
    }
    checked.unit = Unit {
        school: !serving.is_empty() && checked.school_tables.len() == serving.len(),
    };
    let scope = window::Scope {
        server,
        conn,
        index,
        source,
        table: &table_pid,
        serving: &serving,
        chain: &chain,
        requested: &requested,
        named: &named,
        composed,
        unit: checked.unit,
    };
    // The days every column has data on and none shares its column on.
    let mut clear = requested.clone();
    for (b, binding) in source.catalog_bindings() {
        let outcome = window::binding(&scope, b, binding)?;
        clear = overlap(&clear, &outcome.clear);
        let mut found = outcome.findings;
        found.extend(filter::check(
            conn,
            composed,
            (source.name.as_str(), index, b),
            binding,
            &outcome.coding,
        )?);
        found.sort_by_key(Issue::key);
        checked.findings.extend(found);
        checked.entries.extend(outcome.entries);
        checked.clips.extend(outcome.clip);
    }
    checked.findings.extend(releases::ambiguous(
        server, conn, index, source, &serving, &named,
    )?);
    let (row_keys, mut keyed, unclear) =
        rows::row_keys(server, keys, conn, space, index, source, &serving, &named)?;
    rows::unbound(&mut keyed, &checked.findings);
    keyed.sort_by_key(Issue::key);
    checked.findings.extend(keyed);
    // A shorter period helps only where it could leave every column data and no window
    // ambiguous, row keys included; a timeless table's period cannot be shortened.
    if !serving.iter().any(|s| s.table.timeless)
        && !reg_core::days::minus(&days(&clear), &unclear).is_empty()
    {
        for finding in &mut checked.findings {
            if finding.code == "ambiguous_window" {
                finding.message.push_str("; pick a shorter period");
            }
        }
    }
    // A data holder's catalog names only held columns and days: there the holdings stage
    // adds the notes and the findings' column names.
    let ordered: Vec<notes::Ordered> = if server.catalog.steward().is_some() {
        Vec::new()
    } else {
        checked
            .entries
            .iter()
            .map(|e| notes::Ordered {
                source: index,
                source_name: &source.name,
                variable: &e.variable,
                table: &e.table,
                days: e.period.days(server.open),
                column: &e.spelling,
            })
            .collect()
    };
    let noted = notes::findings(server, conn, ordered.iter().copied())?;
    let added = noted.len();
    checked.findings.splice(own_count..own_count, noted);
    own_count += added;
    checked.findings[..own_count].sort_by_key(Issue::key);
    group_unstated(&mut checked.findings, own_count);
    name_unstated(server, &mut checked.findings, &ordered);
    checked.row_keys = row_keys;
    Ok(checked)
}

/// One `coverage_end_unstated` per table and days, among the source's own findings (the
/// first `own`), naming its variables in `related_fqids`: an open provider end is a fact
/// about the table, met by every column ordered from it.
fn group_unstated(findings: &mut Vec<Issue>, own: usize) {
    let mut rest = Vec::with_capacity(findings.len());
    let mut grouped: Vec<Issue> = Vec::new();
    for mut finding in findings.split_off(own) {
        if finding.code != "coverage_end_unstated" {
            rest.push(finding);
            continue;
        }
        let variable = finding
            .variable
            .take()
            .expect("a variable's window finding");
        if let Some(group) = grouped
            .iter_mut()
            .find(|g| (&g.table, &g.period) == (&finding.table, &finding.period))
        {
            if !group.related_fqids.contains(&variable) {
                group.related_fqids.push(variable);
            }
            continue;
        }
        let table = finding.table.as_deref().expect("a window's table");
        let days = finding.period.as_ref().expect("a window's days");
        finding.message = format!(
            "{table}: the provider states no end year, so data for {} is not confirmed",
            words::plain(std::slice::from_ref(days))
        );
        // The source's path, `/sources/<i>`: a binding's ends in its index.
        if let Some(at) = finding.path.find("/bindings/") {
            finding.path.truncate(at);
        }
        finding.related_fqids = vec![variable];
        grouped.push(finding);
    }
    if !grouped.is_empty() {
        findings.extend(grouped);
        findings.sort_by_key(Issue::key);
    }
    findings.extend(rest);
}

/// Give each `coverage_end_unstated` its `columns`: the names `ordered` has for its
/// variables in its source and table over its days, variable by variable.
fn name_unstated(server: &Server, findings: &mut [Issue], ordered: &[notes::Ordered]) {
    for finding in findings {
        if finding.code != "coverage_end_unstated" {
            continue;
        }
        let days = finding
            .period
            .as_ref()
            .expect("a window's days")
            .days(server.open);
        for variable in &finding.related_fqids {
            for one in ordered {
                if one.variable == variable
                    && finding.source.as_deref() == Some(one.source_name)
                    && finding.table.as_deref() == Some(one.table)
                    && !reg_core::days::overlap(&[one.days], &[days]).is_empty()
                    && !finding.columns.iter().any(|c| c == one.column)
                {
                    finding.columns.push(one.column.to_owned());
                }
            }
        }
    }
}

/// The days of each period item (`None` when the table did not resolve; one item, the
/// open sentinel, for `_default`), or the finding that refuses the period: `_default`
/// anywhere but on a timeless table and a dated period on one.
fn requested(
    server: &Server,
    source: &CatalogSource,
    table: Option<&Table>,
) -> Result<Option<Vec<Interval>>, (&'static str, String)> {
    match (table, source.period.items()) {
        (None, _) => Ok(None),
        (Some(t), None) if !t.timeless => Err((
            "period_default_on_dated_table",
            format!(
                "\"_default\" is a timeless table's period; {} is dated.",
                t.pid
            ),
        )),
        (Some(t), Some(_)) if t.timeless => Err((
            "period_on_timeless_table",
            format!("{} is timeless; its period is \"_default\".", t.pid),
        )),
        (Some(_), None) => Ok(Some(vec![(
            iso_day(server.open.0),
            iso_day(server.open.1 - 1),
        )])),
        (Some(_), Some(intervals)) => Ok(Some(intervals)),
    }
}

/// The table a source names, or the finding that refuses it: `fqid_unresolved`,
/// `retired_ref` ("retired in <version>") or `table_is_register` listing the tables.
fn table_ref(
    conn: &Connection,
    value: &str,
) -> Result<Result<Table, (&'static str, String)>, Error> {
    let id = match refs::table(conn, value) {
        Ok(id) => id,
        Err(err) => return refused(conn, value, "table", &err).map(Err),
    };
    let table = conn.query_row(
        "SELECT t.pid, r.pid, p.pid, t.timeless, t.end
         FROM tbl t JOIN register r ON r.id = t.register_id JOIN provider p ON p.id = r.provider_id
         WHERE t.id = ?",
        [id],
        |row| {
            Ok(Table {
                id,
                pid: row.get(0)?,
                register: row.get(1)?,
                provider: row.get(2)?,
                timeless: row.get(3)?,
                end: row.get(4)?,
            })
        },
    )?;
    Ok(Ok(table))
}

/// The finding for a ref `refs` refused, naming what was expected (`what`); a catalog
/// failure stays an error.
fn refused(
    conn: &Connection,
    value: &str,
    what: &str,
    err: &Error,
) -> Result<(&'static str, String), Error> {
    match err.kind() {
        Code::TableIsRegister => {
            let tables: Vec<String> = rows(
                conn,
                "SELECT t.pid FROM tbl t JOIN register r ON r.id = t.register_id
                     WHERE r.pid = ? ORDER BY t.pid",
                [value],
                |row| row.get(0),
            )?;
            Ok((
                "table_is_register",
                format!(
                    "{value} is a register; name one of its tables: {}.",
                    tables.join(", ")
                ),
            ))
        }
        Code::RetiredRef => {
            let retired_in: String = conn.query_row(
                "SELECT retired_in FROM ident_retired WHERE pid = ?",
                [value],
                |row| row.get(0),
            )?;
            Ok((
                "retired_ref",
                format!("{value} was retired in catalog {retired_in}."),
            ))
        }
        Code::NotFound | Code::InvalidRef | Code::AmbiguousRef => Ok((
            "fqid_unresolved",
            format!("{value} names no {what} in the catalog."),
        )),
        _ => Err(Error::internal(format!("Resolving {value:?} failed."))),
    }
}

/// The tables that serve `requested` from `table`: the table itself, then its dated
/// `continues` successors, followed transitively; each day goes to the table whose
/// `at_start` window holds it. Also each undated succession whose successor the request
/// would need (it reaches past the table's coverage end inside the table's window), as
/// [`Undated`]; it is not followed: no day is inferred from coverage.
/// Last, the ids of the whole chain (the table and every dated successor), whether or
/// not it serves a requested day.
fn serving(
    server: &Server,
    conn: &Connection,
    table: Table,
    requested: &[Interval],
) -> Result<Routed, Error> {
    let mut chain = vec![(server.open.0, table)];
    let mut seen = BTreeSet::from([chain[0].1.id]);
    let mut undated = Vec::new();
    let mut next = 0;
    let mut successors = conn.prepare(
        "SELECT r.subject_id, r.at_start, t.pid FROM relation r JOIN tbl t ON t.id = r.subject_id
         WHERE r.kind = 'continues' AND r.subject_kind = 'table' AND r.object_kind = 'table'
           AND r.object_id = ?
         ORDER BY r.at_start IS NULL, r.at_start, t.pid",
    )?;
    while next < chain.len() {
        let rows: Vec<(i64, Option<i64>, String)> = successors
            .query_map([chain[next].1.id], |row| {
                Ok((row.get(0)?, row.get(1)?, row.get(2)?))
            })?
            .collect::<rusqlite::Result<_>>()?;
        for (subject, at_start, pid) in rows {
            match at_start {
                None => undated.push((chain[next].1.id, pid)),
                Some(at) if seen.insert(subject) => {
                    if let Ok(Ok(successor)) = table_ref(conn, &pid) {
                        chain.push((at, successor));
                    }
                }
                Some(_) => {}
            }
        }
        next += 1;
    }
    chain.sort_by_key(|(from, _)| *from);
    let ids = chain.iter().map(|(_, t)| t.id).collect();
    let ends: Vec<i64> = chain
        .iter()
        .skip(1)
        .map(|(from, _)| *from)
        .chain([server.open.1])
        .collect();
    let mut serving = Vec::new();
    let mut gone = Vec::new();
    for ((from, table), to) in chain.into_iter().zip(ends) {
        if from >= to {
            continue;
        }
        let window = (iso_day(from), iso_day(to - 1));
        for (object, successor) in &undated {
            if *object == table.id && table.end < to {
                let past = overlap(
                    requested,
                    &[(iso_day(table.end.max(from)), window.1.clone())],
                );
                if let (Some(first), Some(last)) = (past.first(), past.last()) {
                    let past = (first.0.clone(), last.1.clone());
                    gone.push((successor.clone(), table.pid.clone(), past));
                }
            }
        }
        let part = overlap(requested, &[window]);
        if !part.is_empty() {
            serving.push(Serving {
                table,
                requested: part,
            });
        }
    }
    Ok((serving, gone, ids))
}

/// The year unit gaps are reported in: school years (from 1 July) when every table
/// serving the source is a school-year one ([`releases::school_year`]), else calendar
/// years, the default.
#[derive(Clone, Copy, Default)]
pub(super) struct Unit {
    school: bool,
}

impl Unit {
    /// The unit holding a day, as the year it starts in.
    pub(super) fn year(self, d: i64) -> i32 {
        let iso = iso_day(d);
        let y: i32 = iso[..4].parse().expect("an ISO year");
        let before = if self.school { "07" } else { "01" };
        if iso[5..7] < *before { y - 1 } else { y }
    }

    /// The days of the unit starting in year `y`, half-open.
    pub(super) fn days(self, y: i32) -> Option<(i64, i64)> {
        let month_day = if self.school { "07-01" } else { "01-01" };
        let start = |y: i32| reg_core::iso_day_number(&format!("{y:04}-{month_day}"));
        start(y).zip(start(y + 1))
    }
}

/// The parts of `gaps` (half-open day numbers, ascending) an order reports, in the
/// source's [`Unit`]. A unit the request covers whole and `delivered` reaches on some
/// day reads as delivered, and no whole unit fills its gap, so a finding or clip would
/// name a year that comes (`reg_webapp/frontend/DESIGN.md` → Time, #2389; #2409). A unit
/// the request covers whole and nothing delivers is reported whole, so a gap of data
/// held on one day of the year (a 31 December snapshot) names its year (#2392).
///
/// A request for whole calendar years cuts a school year at each end. The half it asks
/// for is judged by its calendar year: unreported where that year has delivery, else its
/// school year is named.
pub(super) fn reported_gaps(
    unit: Unit,
    gaps: &[(i64, i64)],
    requested: &[(i64, i64)],
    delivered: &[(i64, i64)],
) -> Vec<(i64, i64)> {
    use reg_core::days::{covered, merge, minus, overlap};
    let delivered = merge(delivered.to_vec());
    // Only a unit at a gap's edge can be partly a gap; one inside is a gap whole.
    let mut quiet = Vec::new();
    let mut empty = Vec::new();
    for &(lo, hi) in gaps {
        for y in [unit.year(lo), unit.year(hi - 1)] {
            let Some(span) = unit.days(y) else {
                continue;
            };
            if covered(&[span], requested) {
                if overlap(&[span], &delivered).is_empty() {
                    empty.push(span);
                } else {
                    quiet.push(span);
                }
            } else if unit.school {
                // The calendar years the school year lies in, where requested whole.
                for (from, to) in [y, y + 1]
                    .into_iter()
                    .filter_map(|c| Unit::default().days(c))
                    .filter(|&year| covered(&[year], requested))
                {
                    if !overlap(&[(from, to)], &delivered).is_empty() {
                        quiet.extend(overlap(&[span], &[(from, to)]));
                    } else if overlap(&[span], &delivered).is_empty() {
                        empty.push(span);
                    }
                }
            }
        }
    }
    let mut reported = minus(gaps, &merge(quiet));
    reported.extend(empty);
    merge(reported)
}

/// The days `entries` deliver, merged (inclusive ISO intervals; an open end is the
/// server's sentinel).
pub(super) fn entry_days(server: &Server, entries: &[OrderEntry]) -> Vec<Interval> {
    merge(
        entries
            .iter()
            .map(|e| {
                let (lo, hi) = e.period.days(server.open);
                interval(lo, hi)
            })
            .collect(),
    )
}

/// An [`OrderClip`]'s `ordered`: the requested days (half-open day numbers) less the gaps an
/// order reports ([`reported_gaps`]). A requested year `delivered` reaches on some day,
/// such as a 31 December snapshot, reads as ordered whole, so `requested` less `ordered`
/// names only the years with no delivery (#2392). The days a classification pin removes
/// (`pinned`) count as data for that rule and are then left out, however few.
pub(super) fn clip_ordered(
    server: &Server,
    unit: Unit,
    requested: &[(i64, i64)],
    delivered: &[(i64, i64)],
    pinned: &[(i64, i64)],
) -> Vec<Period> {
    use reg_core::days::{merge, minus};
    let requested = merge(requested.to_vec());
    let had = merge([delivered, pinned].concat());
    let missing = minus(&requested, &had);
    let left = minus(&requested, &reported_gaps(unit, &missing, &requested, &had));
    minus(&left, pinned)
        .into_iter()
        .map(|(lo, hi)| server.period(lo, hi))
        .collect()
}

/// [`reported_gaps`] over inclusive ISO intervals.
pub(super) fn reported_intervals(
    unit: Unit,
    gaps: &[Interval],
    requested: &[Interval],
    delivered: &[Interval],
) -> Vec<Interval> {
    reported_gaps(unit, &days(gaps), &days(requested), &days(delivered))
        .into_iter()
        .map(|(lo, hi)| interval(lo, hi))
        .collect()
}

/// Inclusive ISO intervals as half-open day numbers.
pub(super) fn days(v: &[Interval]) -> Vec<(i64, i64)> {
    v.iter().map(|(lo, hi)| (day(lo), day(hi) + 1)).collect()
}

/// The day number of an ISO day.
fn day(iso: &str) -> i64 {
    reg_core::iso_day_number(iso).expect("an ISO day")
}

/// A result period of an inclusive ISO interval.
fn period(server: &Server, (lo, hi): &Interval) -> Period {
    server.period(day(lo), day(hi) + 1)
}

/// An inclusive ISO interval in plain words ([`words::plain`]).
fn span(server: &Server, interval: &Interval) -> String {
    words::plain(&[period(server, interval)])
}
