//! `materialize_order`: the logical order bound to the serving steward's physical
//! holdings, written as the MONA order file (crates/DESIGN.md, "From a logical order to
//! physical files" and "MONA order file").
//!
//! After the logical check, each entry meets `holding_mapping` by public ids. Every
//! placement that holds part of it is selected (all partition members), except a
//! projection's copy of what its parent also holds. Placements group into one file
//! per holding table; ordered columns, and the manual columns of a catalog source
//! ([`manual_columns`]), come in logical request order (slot members by index), then the
//! table's declared keys over the file's days. The file's row filter
//! is the union of its requested days, at the encoding's grain. Every refusal is a
//! located finding; nothing partial is returned.

use std::collections::{BTreeMap, BTreeSet};
use std::fmt::Write as _;

use reg_core::IssueLevel;
use reg_core::days::{Span, merge, minus, overlap};
use reg_core::manifest::{
    CODE_FILTER_MAX, CatalogIdentity, Clip, CodeFilter, Column, Encoding, File, HoldingsIdentity,
    MANIFEST_VERSION, Manifest, Mode, PARAMS_MAX, ProjectIdentity, Provenance, Range, Ref, Role,
    RowFilter, Slot, Storage, StorageFamily, safe_file_name, stata_name,
};
use reg_core::placement::{LANE, Placement};
use reg_core::project::{CatalogSource, ColumnType, ExtractFormat, ManualColumn, ProjectData};
use rusqlite::{Connection, Row, named_params};
use serde_json::Value;

use super::{
    Issue, LogicalOrder, OrderClip, OrderEntry, check, notes, project, reported_gaps, words,
};
use crate::holdings::Steward;
use crate::ops::{Params, Server, iso_day};
use crate::{Code, Error, rows};

/// `POST /api/project/materialize`.
pub(super) fn materialize(server: &Server, params: &Params) -> Result<Value, Error> {
    let project = super::structural(&project(params)?)?;
    // Before any other refusal: a project on another catalog is answered by that
    // catalog's server, whatever this one holds.
    if let Some(mismatch) = super::catalog_mismatch(server, &project) {
        return Err(super::blocked(server, vec![mismatch])?);
    }
    let (Some(held), Some(steward)) =
        (server.catalog.connect_holdings()?, server.catalog.steward())
    else {
        return Err(Error::new(
            Code::HoldingsUnavailable,
            "This server has no tables to order from, so it cannot produce an order file.",
            vec![],
        ));
    };
    if project.name.trim().is_empty() {
        return Err(Error::new(
            Code::ProjectUnnamed,
            "The project has no name; the order file's provenance needs one.",
            vec![],
        ));
    }
    if !project.sources.is_empty() && project.sources.iter().all(|s| s.catalog().is_none()) {
        return Err(Error::new(
            Code::OrderManualOnly,
            "Every column of the project is entered by hand, so there is nothing for the \
             extract runner; send the order's manual list to the data manager.",
            vec![],
        ));
    }
    let result = match check(server, &project)? {
        Ok(order) => manifest(server, &held, steward, &project, &order)?,
        Err(findings) => Err(findings),
    };
    match result {
        Ok(manifest) => Ok(serde_json::to_value(manifest).expect("Manifest serializes")),
        Err(findings) => Err(super::blocked(server, findings)?),
    }
}

/// The order file of a project's logical order, or every finding that blocks it: the
/// logical check's, then the holdings stage's. `validate` and `order` run this on a
/// steward server too (`super::checked`), so they refuse exactly what `materialize`
/// would.
pub(super) fn manifest(
    server: &Server,
    held: &Connection,
    steward: Steward,
    project: &ProjectData,
    order: &LogicalOrder,
) -> Result<Result<Manifest, Vec<Issue>>, Error> {
    let provenance = Provenance {
        mode: Mode::StewardHoldings,
        steward: steward.owner.clone(),
        catalog: CatalogIdentity {
            release: server.catalog.meta("catalog_version").to_owned(),
            schema: server.catalog.meta("schema_version").to_owned(),
            generation: server.catalog.generation().to_owned(),
        },
        holdings: HoldingsIdentity {
            owner: steward.owner,
            generation: steward.holdings_generation,
        },
        base_generation: steward.catalog_generation,
        project: ProjectIdentity {
            schema_version: project.schema_version.clone(),
            project_hash: reg_core::project::project_hash(project),
            name: project.name.clone(),
        },
    };
    build(server, held, project, order, provenance)
}

/// A physical table with what a file needs of it.
struct Holding {
    physical_name: String,
    /// The name findings use (`holdings::TABLE_LABEL`).
    label: String,
    schema_name: Option<String>,
    file_name: String,
    delivery: Option<String>,
    partition: Option<String>,
    projection: Option<String>,
    /// (column id, name, encoding).
    period_column: Option<(i64, String, String)>,
    /// A spell table's end column (crates/DESIGN.md, "Spell overlap"): its file is
    /// resolved over the whole delivery, as an unfiltered file is.
    period_end_column: Option<String>,
    keys: String,
    held: Vec<Span>,
}

/// A physical column's stored facts.
struct Stored {
    name: String,
    ordinal: i64,
    storage: Storage,
    slot: Option<Slot>,
    lopnr: bool,
    packed: Option<String>,
    /// The steward's reason when its holdings decline to offer the column (`unmap`).
    declined: Option<String>,
}

/// A file being assembled: its columns by id, with the ordering key of each.
#[derive(Default)]
struct Draft {
    /// The first logical appearance: (source, binding, entry).
    first: (usize, usize, usize),
    /// Per source index, the requested days the file serves.
    days: BTreeMap<usize, Vec<Span>>,
    /// The catalog tables the file serves entries of.
    tables: BTreeSet<String>,
    /// The days those tables deliver ([`delivered`]), read before the file is checked.
    delivered: Vec<Span>,
    /// Column id -> (ordering key, role, refs).
    columns: BTreeMap<i64, (ColumnKey, Role, Vec<Ref>)>,
    /// The first binding path a file refusal is located at.
    path: String,
    source: String,
}

/// Per source index, days.
type SourceDays = BTreeMap<usize, Vec<Span>>;

/// Ordered columns first (by source, binding, entry, slot index, ordinal), then keys
/// in declaration order.
type ColumnKey = (u8, usize, usize, usize, i64, i64);

/// Per (source, binding): its variable, requested days and held days by release (the
/// entry's `release`; `None` off shared days).
type Bindings = BTreeMap<(usize, usize), (String, Vec<Span>, BTreeMap<Option<String>, Vec<Span>>)>;

#[allow(clippy::too_many_lines)]
fn build(
    server: &Server,
    held: &Connection,
    project: &ProjectData,
    order: &LogicalOrder,
    provenance: Provenance,
) -> Result<Result<Manifest, Vec<Issue>>, Error> {
    let open = server.open;
    let index: BTreeMap<&str, usize> = project
        .sources
        .iter()
        .enumerate()
        .map(|(i, s)| (s.name(), i))
        .collect();
    let (space, mut findings) = database(server, project);
    let space = space.as_deref();
    let mut drafts: BTreeMap<i64, Draft> = BTreeMap::new();
    let mut bindings = Bindings::new();
    // The holdings gap findings of an entry of one release, with that release: a shared
    // day another release delivers does not hide them ([`clip`]).
    let mut lane_gaps: Vec<(Issue, String)> = Vec::new();
    for (e, entry) in order.entries.iter().enumerate() {
        let s = index[entry.source.as_str()];
        let days = entry.period.days(open);
        let placements = placements(
            held,
            &entry.table,
            &entry.variable,
            days,
            entry.release.as_deref(),
            space,
        )?;
        // Keyed by the project binding's own variable, which its logical clip is
        // recorded under.
        let binding = bindings.entry((s, entry.binding)).or_insert_with(|| {
            (
                project
                    .catalog_binding(s, entry.binding)
                    .expect("an entry comes from a catalog binding")
                    .variable
                    .clone(),
                vec![],
                BTreeMap::new(),
            )
        });
        binding.1.push(days);
        let lane_held = binding.2.entry(entry.release.clone()).or_default();
        for p in &placements {
            let piece = (days.0.max(p.days.0), days.1.min(p.days.1));
            lane_held.push(piece);
            let draft = drafts.entry(p.holding).or_insert_with(|| Draft {
                first: (s, entry.binding, e),
                path: format!("/sources/{s}/bindings/{}", entry.binding),
                source: entry.source.clone(),
                ..Draft::default()
            });
            draft.days.entry(s).or_default().push(piece);
            draft.tables.insert(entry.table.clone());
            let stored = stored(held, p.column)?;
            let slot_index = stored
                .slot
                .as_ref()
                .and_then(|slot| slot.index.parse::<i64>().ok())
                .unwrap_or(0);
            let key = (0, s, entry.binding, e, slot_index, stored.ordinal);
            let column = draft
                .columns
                .entry(p.column)
                .or_insert_with(|| (key, Role::Ordered, vec![]));
            column.0 = column.0.min(key);
            column.2.push(reference(server, entry, piece));
            if let Some(caveat) = &p.caveat {
                findings.push(Issue {
                    source: Some(entry.source.clone()),
                    variable: Some(entry.variable.clone()),
                    table: Some(entry.table.clone()),
                    period: Some(server.period(piece.0, piece.1)),
                    ..Issue::new(
                        IssueLevel::Warning,
                        "mapping_caveat",
                        format!("/sources/{s}/bindings/{}", entry.binding),
                        format!(
                            "{} in {} for {}: {caveat}",
                            entry.variable,
                            entry.table,
                            span(server, piece)
                        ),
                    )
                });
            }
        }
        let before = findings.len();
        gaps(
            held,
            server,
            s,
            entry,
            days,
            space,
            &placements,
            &mut findings,
        )?;
        if let Some(release) = &entry.release {
            lane_gaps.extend(
                findings[before..]
                    .iter()
                    .map(|f| (f.clone(), release.clone())),
            );
        }
    }
    // Per source, every day it requested of any table: a file's rows outside these are
    // extra, whichever file serves the rest.
    let mut asked: BTreeMap<usize, Vec<Span>> = BTreeMap::new();
    for (&(s, _), (_, requested, _)) in &bindings {
        asked.entry(s).or_default().extend(requested);
    }
    for days in asked.values_mut() {
        *days = merge(std::mem::take(days));
    }
    not_in_database(
        held,
        server,
        &index,
        project,
        order,
        &bindings,
        space,
        &mut findings,
    )?;
    let clips = clip(
        server,
        order,
        &project.sources,
        &mut bindings,
        &lane_gaps,
        &mut findings,
    );
    let format = project.extract_format;
    let base = server.catalog.connect()?;
    let mut files = Vec::new();
    let mut names: BTreeMap<String, String> = BTreeMap::new();
    let mut unordered = Unordered::new();
    // Per source, the days some file of the order serves it.
    let mut placed: BTreeMap<usize, Vec<Span>> = BTreeMap::new();
    for (s, days) in drafts.values().flat_map(|d| &d.days) {
        placed.entry(*s).or_default().extend(days);
    }
    for days in placed.values_mut() {
        *days = merge(std::mem::take(days));
    }
    for (holding_id, mut draft) in drafts {
        let holding = holding(held, holding_id)?;
        let at = |code: &str, message: String| Issue {
            source: Some(draft.source.clone()),
            ..Issue::new(IssueLevel::Error, code, draft.path.clone(), message)
        };
        if let Err(reason) = safe_file_name(&holding.file_name) {
            findings.push(at(
                "file_name_unsafe",
                format!(
                    "The stored file name {:?} of table {:?} is {reason}.",
                    holding.file_name, holding.label
                ),
            ));
        }
        if let Some(other) = names.insert(holding.file_name.to_lowercase(), holding.label.clone()) {
            findings.push(at(
                "file_name_unsafe",
                format!(
                    "Tables {other:?} and {:?} name files that differ only in case.",
                    holding.label
                ),
            ));
        }
        if holding.schema_name.is_none() {
            findings.push(at(
                "physical_schema_missing",
                format!("Table {:?} has no single stored schema.", holding.label),
            ));
        }
        for days in draft.days.values_mut() {
            *days = merge(std::mem::take(days));
        }
        draft.delivered = delivered(&base, held, &draft.tables)?;
        keys(
            server,
            held,
            holding_id,
            &holding,
            &project.sources,
            &mut draft,
            &mut findings,
        )?;
        manual_columns(
            server,
            held,
            holding_id,
            &project.sources,
            &mut draft,
            &mut findings,
        )?;
        let row_filter = row_filter(
            server,
            &holding,
            &draft,
            (&asked, &placed),
            &project.sources,
            &mut findings,
        );
        let scanned = extracted(&holding, &draft, open.1);
        let mut owners: BTreeMap<String, Owners> = BTreeMap::new();
        let mut columns: Vec<(ColumnKey, Column)> = Vec::new();
        for (column_id, (key, role, mut refs)) in std::mem::take(&mut draft.columns) {
            let stored = stored(held, column_id)?;
            if refs.iter().any(|r| r.binding.is_some()) {
                owners.insert(stored.name.clone(), owners_of(held, column_id)?);
            }
            refs.sort_by(|a, b| {
                (
                    index[a.source.as_str()],
                    a.binding.is_none(),
                    a.binding,
                    &a.period.start,
                )
                    .cmp(&(
                        index[b.source.as_str()],
                        b.binding.is_none(),
                        b.binding,
                        &b.period.start,
                    ))
            });
            columns.push((
                key,
                Column {
                    stata_name: (format == ExtractFormat::Dta)
                        .then(|| stata_name(&stored.name))
                        .flatten(),
                    name: stored.name,
                    storage: stored.storage,
                    role,
                    refs,
                    slot: stored.slot,
                    lopnr: stored.lopnr,
                    packed: stored.packed,
                    declined: (role == Role::Manual).then_some(stored.declined).flatten(),
                },
            ));
        }
        columns.sort_by_key(|(key, _)| *key);
        note_unordered(
            &mut unordered,
            &columns,
            &owners,
            &index,
            &on_delivered(&scanned, &draft.delivered),
            open,
        );
        let code_filter = code_filter(
            &project.sources,
            &index,
            &columns,
            row_filter.as_ref(),
            &Held {
                server,
                order,
                owners: &owners,
                scanned: &scanned,
                days: &draft.days,
                asked: &asked,
                delivered: &draft.delivered,
                open,
            },
            &mut findings,
        );
        files.push((
            draft.first,
            File {
                name: holding.file_name,
                schema: holding.schema_name.unwrap_or_default(),
                table: holding.physical_name,
                delivery: holding.delivery,
                partition: holding.partition,
                projection: holding.projection,
                row_filter,
                code_filter,
                columns: columns.into_iter().map(|(_, c)| c).collect(),
            },
        ));
    }
    files.sort_by(|a, b| (a.0, &a.1.name).cmp(&(b.0, &b.1.name)));
    check_steward_delivery(project, &files, &mut findings);
    // Over what the files deliver, under their column names; a key column no binding
    // orders is none of the researcher's columns.
    let ordered: Vec<notes::Ordered> = files
        .iter()
        .flat_map(|(_, file)| &file.columns)
        .flat_map(|column| column.refs.iter().map(move |r| (&column.name, r)))
        .filter(|(_, r)| r.binding.is_some())
        .filter_map(|(column, r)| {
            Some(notes::Ordered {
                source: index[r.source.as_str()],
                source_name: &r.source,
                variable: r.variable.as_deref()?,
                table: &r.table,
                days: r.period.days(open),
                column,
            })
        })
        .collect();
    findings.extend(notes::findings(server, &base, ordered.iter().copied())?);
    let mut physical: Vec<Issue> = findings;
    for issue in &mut physical {
        say_still_held(server, &unordered, &order.clips, issue);
    }
    physical.sort_by(|a, b| (&a.path, a.key()).cmp(&(&b.path, b.key())));
    let mut all: Vec<Issue> = Vec::new();
    for finding in &order.findings {
        if absent_unheld(server, &project.sources, &clips, &finding.issue) {
            continue;
        }
        if !held_as_stated(server, held, project, space, &finding.issue)? {
            let mut issue = finding.issue.clone();
            say_still_held(server, &unordered, &order.clips, &mut issue);
            all.push(issue);
        }
    }
    all.extend(physical);
    super::name_unstated(server, &mut all, &ordered);
    if all.iter().any(Issue::blocks) {
        return Ok(Err(all));
    }
    Ok(Ok(Manifest {
        version: MANIFEST_VERSION,
        extract_format: format,
        provenance,
        files: files.into_iter().map(|(_, f)| f).collect(),
        clips,
        findings: all,
    }))
}

/// Per binding's finding path and held column name, one entry per file that has the
/// column: the days it reads but does not order as that binding's variable, and who the
/// column's accepted mappings say owns its rows.
type Unordered = BTreeMap<(String, String), Vec<(Vec<Span>, Owners)>>;

/// Add a file's columns to [`Unordered`]: the days it reads (`read`) less those each
/// binding's references order.
fn note_unordered(
    unordered: &mut Unordered,
    columns: &[(ColumnKey, Column)],
    owners: &BTreeMap<String, Owners>,
    index: &BTreeMap<&str, usize>,
    read: &[Span],
    open: (i64, i64),
) {
    for (_, column) in columns {
        let mut ordered: BTreeMap<(usize, usize), Vec<Span>> = BTreeMap::new();
        for r in &column.refs {
            if let Some(b) = r.binding {
                ordered
                    .entry((index[r.source.as_str()], b))
                    .or_default()
                    .push(r.period.days(open));
            }
        }
        for ((s, b), days) in ordered {
            unordered
                .entry((format!("/sources/{s}/bindings/{b}"), column.name.clone()))
                .or_default()
                .push((minus(read, &merge(days)), owners[&column.name].clone()));
        }
    }
}

/// A finding that says days are not ordered or delivered also says which of the
/// variable's columns a file still has rows of then: the column is not empty there. Over
/// days a binding's classification pin removes (`pins`), a column the steward gives the
/// variable then holds it under other codes; any other may hold another variable.
fn say_still_held(server: &Server, unordered: &Unordered, pins: &[OrderClip], issue: &mut Issue) {
    let gap = [
        "period_clipped",
        "coverage_gap",
        "column_window_unavailable",
    ];
    let missing: Vec<Span> = issue
        .period
        .iter()
        .chain(&issue.stretches)
        .map(|p| p.days(server.open))
        .collect();
    let (true, false, Some(variable)) = (
        gap.contains(&issue.code.as_str()),
        missing.is_empty(),
        &issue.variable,
    ) else {
        return;
    };
    let pinned = pins.iter().any(|c| {
        issue.source.as_ref() == Some(&c.source)
            && issue.path.ends_with(&format!("/bindings/{}", c.binding))
            && !overlap(&c.pinned, &missing).is_empty()
    });
    for ((path, column), files) in unordered {
        if *path != issue.path {
            continue;
        }
        let read = merge(files.iter().flat_map(|(days, _)| days.clone()).collect());
        // Judged stretch by stretch: the column can be the variable's alone in one and
        // not in another.
        let (own, other): (Vec<Span>, Vec<Span>) =
            overlap(&read, &missing).into_iter().partition(|&still| {
                pinned
                    && files
                        .iter()
                        .all(|(days, owners)| owners.alone(variable, &overlap(days, &[still])))
            });
        let others = format!(
            "what it holds then is not ordered as {variable} and may be another variable's values"
        );
        for (still, holds) in [
            (own, "their codes are not the pinned classification's"),
            (other, others.as_str()),
        ] {
            if !still.is_empty() {
                write!(
                    issue.message,
                    " The order still has the column {column} with rows from {}; {holds}.",
                    plain(server, &still)
                )
                .expect("a String write");
            }
        }
    }
}

/// A steward's order file already names every catalog source's files, format and stored
/// columns; refuse any `delivery` or `stored` fact the manifest also gives. `delivery.period`
/// is permitted when no materialized file of the source carries a `row_filter` (a table
/// without a period column, replacing #2670 item 2's manifest v10). Manual sources have no
/// manifest files and keep their delivery facts.
fn check_steward_delivery(
    project: &ProjectData,
    files: &[((usize, usize, usize), File)],
    findings: &mut Vec<Issue>,
) {
    for (s, source) in project.sources.iter().enumerate() {
        let Some(catalog) = source.catalog() else {
            continue;
        };
        let has_row_filter = files.iter().any(|(_, file)| {
            file.row_filter.is_some()
                && file
                    .columns
                    .iter()
                    .flat_map(|c| &c.refs)
                    .any(|r| r.source == catalog.name)
        });
        for conflict in catalog.steward_delivery_conflicts(has_row_filter) {
            findings.push(Issue {
                source: Some(catalog.name.clone()),
                table: Some(catalog.table.clone()),
                ..Issue::new(
                    IssueLevel::Error,
                    "delivery_in_manifest",
                    format!("/sources/{s}/{}", conflict.field_path),
                    conflict.message,
                )
            });
        }
    }
}

/// A logical `variable_absent_from_files` in a year its binding's clip removes whole: the
/// logical check names files missing inside a year the catalog delivers in part, and the
/// steward holds none of that year (#2603).
fn absent_unheld(
    server: &Server,
    sources: &[reg_core::project::Source],
    clips: &[Clip],
    f: &Issue,
) -> bool {
    let Some(period) = f
        .period
        .as_ref()
        .filter(|_| f.code == "variable_absent_from_files")
    else {
        return false;
    };
    clips.iter().any(|c| {
        sources
            .iter()
            .position(|s| s.name() == c.source)
            .is_some_and(|s| f.path == format!("/sources/{s}/bindings/{}", c.binding))
            && overlap(
                &[period.days(server.open)],
                &c.ordered
                    .iter()
                    .map(|p| p.days(server.open))
                    .collect::<Vec<_>>(),
            )
            .is_empty()
    })
}

/// Whether `issue` is a `binding_type_differs` whose binding's type override is of the
/// storage family of every steward column that holds its days (maintainer G14): the
/// project then matches the file it gets, and the catalog type is not what it reads.
fn held_as_stated(
    server: &Server,
    held: &Connection,
    project: &ProjectData,
    space: Option<&str>,
    issue: &Issue,
) -> Result<bool, Error> {
    let (true, Some(table), Some(variable), Some(period)) = (
        issue.code == "binding_type_differs",
        &issue.table,
        &issue.variable,
        &issue.period,
    ) else {
        return Ok(false);
    };
    let stated = project
        .sources
        .iter()
        .enumerate()
        .filter_map(|(s, source)| Some((s, source.catalog()?)))
        .flat_map(|(s, source)| {
            let at = move |b| format!("/sources/{s}/bindings/{b}");
            source
                .catalog_bindings()
                .map(move |(b, binding)| (at(b), binding))
        })
        .find(|(path, _)| *path == issue.path)
        .and_then(|(_, binding)| binding.column_type)
        .and_then(ColumnType::storage_family);
    let Some(stated) = stated else {
        return Ok(false);
    };
    let placements = placements(held, table, variable, period.days(server.open), None, space)?;
    if placements.is_empty() {
        return Ok(false);
    }
    for p in &placements {
        let storage = stored(held, p.column)?.storage;
        if storage.dtype.as_deref().and_then(StorageFamily::of) != Some(stated) {
            return Ok(false);
        }
    }
    Ok(true)
}

/// A binding's reference to the days of `entry` a column holds.
fn reference(server: &Server, entry: &OrderEntry, (lo, hi): Span) -> Ref {
    Ref {
        source: entry.source.clone(),
        binding: Some(entry.binding),
        table: entry.table.clone(),
        variable: Some(entry.variable.clone()),
        release: entry.release.clone(),
        period: server.period(lo, hi),
        spelling: entry.spelling.clone(),
    }
}

/// The database the order draws from, or the finding that leaves it unchosen: `None`
/// with a `database_required` or `database_unknown` error, and then placements are
/// not filtered by database. A single-database steward needs no `linkage`; one that
/// names its implicit database is accepted.
pub(super) fn database(server: &Server, project: &ProjectData) -> (Option<String>, Vec<Issue>) {
    let spaces = server.catalog.spaces().unwrap_or_default();
    // The id first, as `linkage.database` takes it: a name may carry its own
    // parenthesis ("Name (Gloss)"), so "Name (id)" read as "Name (Gloss) (id)".
    let names = || {
        spaces
            .iter()
            .map(|s| format!("{:?} for {}", s.id, s.name))
            .collect::<Vec<_>>()
            .join(", ")
    };
    match &project.linkage {
        None if spaces.len() > 1 => (
            None,
            vec![Issue::new(
                IssueLevel::Error,
                "database_required",
                "/linkage",
                format!(
                    "The data is kept in {} databases, each with its own person key: {}. Choose \
                     the one this project draws from in linkage.database, and make a \
                     separate project for each database.",
                    spaces.len(),
                    names()
                ),
            )],
        ),
        None => (spaces.first().map(|s| s.id.clone()), vec![]),
        Some(linkage) if spaces.iter().any(|s| s.id == linkage.database) => {
            (Some(linkage.database.clone()), vec![])
        }
        Some(linkage) => (
            None,
            vec![Issue::new(
                IssueLevel::Error,
                "database_unknown",
                "/linkage/database",
                format!(
                    "There is no database {:?}. The databases are: {}.",
                    linkage.database,
                    names()
                ),
            )],
        ),
    }
}

/// Each binding no placement in the chosen database holds on any day, though another
/// database holds one of its entries over the requested days, is `not_in_database`,
/// naming those databases; it replaces the binding's gap warnings, which [`clip`] would
/// otherwise turn into `mapping_missing`. A binding the chosen database holds in part
/// keeps its `coverage_gap`. An order never draws from two databases, so a project
/// merged from two databases' projects refuses here (crates/DESIGN.md, "Linkage
/// spaces").
#[allow(clippy::too_many_arguments)]
fn not_in_database(
    held: &Connection,
    server: &Server,
    index: &BTreeMap<&str, usize>,
    project: &ProjectData,
    order: &LogicalOrder,
    bindings: &Bindings,
    space: Option<&str>,
    findings: &mut Vec<Issue>,
) -> Result<(), Error> {
    let Some(space) = space else {
        return Ok(());
    };
    for (&(s, b), (variable, _, holds)) in bindings {
        if holds.values().any(|days| !days.is_empty()) {
            continue;
        }
        let mut elsewhere: BTreeSet<(i64, String)> = BTreeSet::new();
        for entry in order
            .entries
            .iter()
            .filter(|e| index[e.source.as_str()] == s && e.binding == b)
        {
            let days = entry.period.days(server.open);
            elsewhere.extend(rows(
                held,
                &format!(
                    "SELECT s.ord, s.name FROM holding_space s WHERE s.id <> :space AND EXISTS(
                     SELECT 1 FROM holding_mapping m JOIN holding_column c ON c.id = m.column_id
                       JOIN holding_table h ON h.id = c.holding_id
                     WHERE h.space = s.id AND m.table_pid = :table AND m.variable_pid = :variable
                       AND m.start < :hi AND m.end > :lo AND {LANE})"
                ),
                named_params! {
                    ":table": entry.table,
                    ":variable": entry.variable,
                    ":lo": days.0,
                    ":hi": days.1,
                    ":space": space,
                    ":release": entry.release,
                },
                |r| Ok((r.get(0)?, r.get(1)?)),
            )?);
        }
        if elsewhere.is_empty() {
            continue;
        }
        let path = format!("/sources/{s}/bindings/{b}");
        findings.retain(|f| {
            f.path != path
                || !["coverage_gap", "column_window_unavailable"].contains(&f.code.as_str())
        });
        let chosen: String = held.query_row(
            "SELECT name FROM holding_space WHERE id = ?",
            [space],
            |r| r.get(0),
        )?;
        let source = project.sources[s]
            .catalog()
            .expect("a binding with holdings is a catalog source's");
        // "for the requested period" only when the chosen database holds the column
        // in some other years.
        let held_other_years = order
            .entries
            .iter()
            .filter(|e| index[e.source.as_str()] == s && e.binding == b)
            .map(|e| {
                lane_rows(
                    held,
                    e,
                    Some(space),
                    "SELECT 1 FROM holding_mapping m JOIN holding_column c ON c.id = m.column_id
                       JOIN holding_table h ON h.id = c.holding_id
                     WHERE h.space = :space AND m.table_pid = :table
                       AND m.variable_pid = :variable AND {LANE} LIMIT 1",
                    |_| Ok(()),
                )
            })
            .collect::<Result<Vec<_>, _>>()?
            .iter()
            .any(|found| !found.is_empty());
        let when = if held_other_years {
            " for the requested period"
        } else {
            ""
        };
        let names: Vec<&str> = elsewhere.iter().map(|(_, name)| name.as_str()).collect();
        findings.push(Issue {
            source: Some(source.name.clone()),
            variable: Some(variable.clone()),
            table: Some(source.table.clone()),
            ..Issue::new(
                IssueLevel::Error,
                "not_in_database",
                path,
                format!(
                    "{variable} in {} is not in the database {chosen}{when}. It is in: {}. \
                     Make a separate project for each database.",
                    source.table,
                    names.join(", ")
                ),
            )
        });
    }
    Ok(())
}

/// The rows of `sql` for `entry` in database `space` (every database when `None`), with
/// `:table`, `:variable`, `:space` and `:release` bound and `{LANE}` spelled out.
fn lane_rows<T>(
    held: &Connection,
    entry: &OrderEntry,
    space: Option<&str>,
    sql: &str,
    map: impl FnMut(&rusqlite::Row<'_>) -> rusqlite::Result<T>,
) -> rusqlite::Result<Vec<T>> {
    rows(
        held,
        &sql.replace("{LANE}", LANE),
        named_params! {
            ":table": entry.table,
            ":variable": entry.variable,
            ":space": space,
            ":release": entry.release,
        },
        map,
    )
}

/// The accepted placements of (table, variable) over `days` in database `space`
/// (every database when `None`); a projection keeps only the days its parent does not
/// also place, and only those inside the request. An entry of one release (a shared day
/// of a concurrent table) is placed only in the files that state that release.
fn placements(
    held: &Connection,
    table: &str,
    variable: &str,
    days: Span,
    release: Option<&str>,
    space: Option<&str>,
) -> Result<Vec<Placement>, Error> {
    let found: Vec<Placement> = rows(
        held,
        &reg_core::placement::placements_sql(),
        named_params! {
            ":table": table,
            ":variable": variable,
            ":lo": days.0,
            ":hi": days.1,
            ":space": space,
            ":release": release,
        },
        |r| {
            Ok(Placement {
                holding: r.get(0)?,
                projection_of: r.get(1)?,
                column: r.get(2)?,
                days: (r.get(3)?, r.get(4)?),
                caveat: r.get(5)?,
                carried: r.get(6)?,
            })
        },
    )?;
    Ok(reg_core::placement::select(found, days))
}

fn holding(held: &Connection, id: i64) -> Result<Holding, Error> {
    let mut holding = held.query_row(
        &format!(
            "SELECT h.physical_name, h.schema_name, h.file_name, h.delivery, h.partition,
                h.projection_token, p.id, p.name, h.period_encoding, h.key_requirements,
                {}, e.name
             FROM holding_table h LEFT JOIN holding_column p ON p.id = h.period_column_id
             LEFT JOIN holding_column e ON e.id = h.period_end_column_id
             WHERE h.id = ?",
            crate::holdings::TABLE_LABEL
        ),
        [id],
        |r| {
            Ok(Holding {
                physical_name: r.get(0)?,
                schema_name: r.get(1)?,
                file_name: r.get(2)?,
                delivery: r.get(3)?,
                partition: r.get(4)?,
                projection: r.get(5)?,
                period_column: match (r.get(6)?, r.get(7)?, r.get(8)?) {
                    (Some(id), Some(column), Some(encoding)) => Some((id, column, encoding)),
                    _ => None,
                },
                keys: r.get(9)?,
                label: r.get(10)?,
                period_end_column: r.get(11)?,
                held: vec![],
            })
        },
    )?;
    holding.held = rows(
        held,
        "SELECT start, end FROM holding_period WHERE holding_id = ? ORDER BY start",
        [id],
        |r| Ok((r.get(0)?, r.get(1)?)),
    )?;
    holding.held = merge(std::mem::take(&mut holding.held));
    Ok(holding)
}

/// Who owns a held column's rows: each variable (FQID) it is mapped to and the days,
/// and the days a blocked placement left to rival owners (a notice with candidates;
/// one without days covers the whole delivery).
#[derive(Clone)]
struct Owners {
    mapped: Vec<(String, Span)>,
    contested: Vec<Span>,
}

impl Owners {
    /// Whether the column's mappings give every day of `days` to `variable` and to no
    /// other, and no rival owners contest one.
    fn alone(&self, variable: &str, days: &[Span]) -> bool {
        let of = |same: bool| {
            let mapped = self.mapped.iter().filter(|(v, _)| (v == variable) == same);
            merge(mapped.map(|(_, days)| *days).collect())
        };
        minus(days, &of(true)).is_empty()
            && overlap(days, &of(false)).is_empty()
            && overlap(days, &self.contested).is_empty()
    }
}

fn owners_of(held: &Connection, column: i64) -> Result<Owners, Error> {
    let mapped = held
        .prepare("SELECT variable_pid, start, end FROM holding_mapping WHERE column_id = ?")?
        .query_map([column], |r| Ok((r.get(0)?, (r.get(1)?, r.get(2)?))))?
        .collect::<Result<_, _>>()?;
    let contested = held
        .prepare(
            "SELECT n.start, n.end FROM holding_notice n WHERE n.column_id = ?
               AND EXISTS(SELECT 1 FROM holding_notice_candidate c WHERE c.notice_id = n.id)",
        )?
        .query_map([column], |r| {
            Ok((
                r.get::<_, Option<i64>>(0)?.unwrap_or(i64::MIN),
                r.get::<_, Option<i64>>(1)?.unwrap_or(i64::MAX),
            ))
        })?
        .collect::<Result<_, _>>()?;
    Ok(Owners {
        mapped,
        contested: merge(contested),
    })
}

/// The binding of `source` that carries a code filter (the project allows one).
fn filtered_binding(
    source: &reg_core::project::Source,
) -> Option<(usize, &reg_core::project::CodeFilter)> {
    source.catalog().and_then(|c| {
        c.catalog_bindings()
            .find_map(|(b, binding)| binding.filter.as_ref().map(|f| (b, f)))
    })
}

/// The `holding_column` fields [`stored_row`] reads, in its order.
const STORED: &str = "name, ordinal, storage_type, length, precision, scale, slot_family,
    slot_kind, slot_index, lopnr, packed, CASE WHEN disposition = 'unmap' THEN reason END";

fn stored_row(r: &Row) -> rusqlite::Result<Stored> {
    Ok(Stored {
        name: r.get(0)?,
        ordinal: r.get(1)?,
        storage: Storage {
            dtype: r.get(2)?,
            length: r.get(3)?,
            precision: r.get(4)?,
            scale: r.get(5)?,
        },
        slot: match (r.get::<_, Option<String>>(7)?, r.get(8)?) {
            (Some(kind), Some(index)) => Some(Slot {
                family: r.get(6)?,
                kind,
                index,
            }),
            _ => None,
        },
        lopnr: r.get(9)?,
        packed: r.get(10)?,
        declined: r.get(11)?,
    })
}

fn stored(held: &Connection, column: i64) -> Result<Stored, Error> {
    Ok(held.query_row(
        &format!("SELECT {STORED} FROM holding_column WHERE id = ?"),
        [column],
        stored_row,
    )?)
}

/// One span of days in plain words ([`words::plain`]).
fn span(server: &Server, (lo, hi): Span) -> String {
    words::plain(&[server.period(lo, hi)])
}

/// Spans of days in plain words ([`words::plain`]).
fn plain(server: &Server, days: &[Span]) -> String {
    let periods: Vec<_> = days.iter().map(|&(lo, hi)| server.period(lo, hi)).collect();
    words::plain(&periods)
}

/// The holdings findings for the days of `entry` no placement holds. A contested cell
/// (a publish-time `ambiguous_delivered_owners` notice naming this variable among its
/// rivals) is `mapping_missing` and blocks; a day inside a routing table's delivery
/// that only a column window leaves out is `column_window_unavailable`; any other is a
/// `coverage_gap`. Whether the last two block is decided per binding in [`clip`].
#[allow(clippy::too_many_arguments)]
fn gaps(
    held: &Connection,
    server: &Server,
    source: usize,
    entry: &OrderEntry,
    days: Span,
    space: Option<&str>,
    placements: &[Placement],
    findings: &mut Vec<Issue>,
) -> Result<(), Error> {
    let covered: Vec<Span> = merge(
        placements
            .iter()
            .map(|p| (days.0.max(p.days.0), days.1.min(p.days.1)))
            .collect(),
    );
    let missing = minus(&[days], &covered);
    if missing.is_empty() {
        return Ok(());
    }
    let days_of = |r: &rusqlite::Row<'_>| -> rusqlite::Result<Span> { Ok((r.get(0)?, r.get(1)?)) };
    let contested: Vec<Span> = merge(lane_rows(
        held,
        entry,
        space,
        "SELECT n.start, n.end FROM holding_notice n
             JOIN holding_notice_candidate c ON c.notice_id = n.id
             JOIN holding_table h ON h.id = n.holding_id
             WHERE n.code = 'ambiguous_delivered_owners'
               AND c.table_pid = :table AND c.variable_pid = :variable
               AND (:space IS NULL OR h.space = :space) AND {LANE}",
        days_of,
    )?);
    let windowed: Vec<Span> = merge(lane_rows(
        held,
        entry,
        space,
        "SELECT DISTINCT p.start, p.end FROM holding_period p
               JOIN holding_table h ON h.id = p.holding_id
             WHERE (:space IS NULL OR h.space = :space) AND {LANE}
               AND EXISTS(SELECT 1 FROM holding_mapping m JOIN holding_column c ON c.id = m.column_id
               WHERE c.holding_id = p.holding_id AND m.table_pid = :table
                 AND m.variable_pid = :variable AND m.window IS NOT NULL)",
        days_of,
    )?);
    let mut issue = |level, code: &str, piece: Span, message: String| {
        findings.push(Issue {
            source: Some(entry.source.clone()),
            variable: Some(entry.variable.clone()),
            table: Some(entry.table.clone()),
            period: Some(server.period(piece.0, piece.1)),
            ..Issue::new(
                level,
                code,
                format!("/sources/{source}/bindings/{}", entry.binding),
                message,
            )
        });
    };
    for piece in overlap(&missing, &contested) {
        issue(
            IssueLevel::Error,
            "mapping_missing",
            piece,
            format!(
                "{} in {} cannot be ordered for {}: it is not clear whether its column \
                 there holds this variable or another one. Leave out those years.",
                entry.variable,
                entry.table,
                span(server, piece)
            ),
        );
    }
    let rest = minus(&missing, &contested);
    for piece in overlap(&rest, &windowed) {
        issue(
            IssueLevel::Warning,
            "column_window_unavailable",
            piece,
            gap_message(
                "column_window_unavailable",
                &entry.variable,
                &entry.table,
                entry.release.as_deref(),
                server,
                piece,
            ),
        );
    }
    for piece in minus(&rest, &windowed) {
        issue(
            IssueLevel::Warning,
            "coverage_gap",
            piece,
            gap_message(
                "coverage_gap",
                &entry.variable,
                &entry.table,
                entry.release.as_deref(),
                server,
                piece,
            ),
        );
    }
    Ok(())
}

/// A `coverage_gap` or `column_window_unavailable` message over `days` in words; [`clip`]
/// rewrites it when it reports only part of the gap.
fn gap_message(
    code: &str,
    variable: &str,
    table: &str,
    release: Option<&str>,
    server: &Server,
    (lo, hi): Span,
) -> String {
    let days = words::plain_none(&[server.period(lo, hi)]);
    let table = release.map_or_else(
        || table.to_owned(),
        |name| format!("the release \"{name}\" of {table}"),
    );
    if code == "column_window_unavailable" {
        format!("The column for {variable} in {table} does not cover {days}.")
    } else {
        format!("There is no data on {variable} in {table} for {days}.")
    }
}

/// Per binding: a binding no placement holds at all blocks (its gaps become errors,
/// `coverage_gap` as `mapping_missing`); each binding delivered over less than its
/// request (logical availability and physical possession together) is a clip. A gap of
/// one release's entry (`lane_gaps`) is judged by what that release delivers with the
/// days no release shares, never by another release's file on the same day.
#[allow(clippy::too_many_lines)]
fn clip(
    server: &Server,
    order: &LogicalOrder,
    sources: &[reg_core::project::Source],
    bindings: &mut Bindings,
    lane_gaps: &[(Issue, String)],
    findings: &mut Vec<Issue>,
) -> Vec<Clip> {
    let open = server.open;
    let mut clips = Vec::new();
    for (&(s, b), (variable, _, holds)) in bindings.iter_mut() {
        let path = format!("/sources/{s}/bindings/{b}");
        let by_release = std::mem::take(holds);
        let held = merge(by_release.values().flatten().copied().collect());
        // A release's delivery: its own entries' days and those of no release.
        let lane = |name: &String| -> Vec<Span> {
            merge(
                [None, Some(name.clone())]
                    .iter()
                    .filter_map(|key| by_release.get(key))
                    .flatten()
                    .copied()
                    .collect(),
            )
        };
        let source = sources[s].name();
        // The source's own request, not the logical entries: those are already cut to
        // catalog coverage, and the logical check may have left that cut unreported.
        let asked = match sources[s].period().items() {
            Some(items) => merge(
                items
                    .iter()
                    .map(|(lo, hi)| (super::day(lo), super::day(hi) + 1))
                    .collect(),
            ),
            None => vec![open],
        };
        let unit = order.unit(source);
        // A gap inside a requested year the binding delivers in part is not reported
        // (#2409), judged over the whole binding: its entries can split mid-year
        // ([`reported_gaps`]).
        let gap =
            |f: &Issue| ["coverage_gap", "column_window_unavailable"].contains(&f.code.as_str());
        let mut kept = Vec::with_capacity(findings.len());
        let mut release_clipped = false;
        for f in std::mem::take(findings) {
            let Some(piece) = (f.path == path && gap(&f))
                .then(|| f.period.as_ref().map(|p| p.days(open)))
                .flatten()
            else {
                kept.push(f);
                continue;
            };
            let release = lane_gaps.iter().find(|(g, _)| *g == f).map(|(_, r)| r);
            let delivered = release.map_or_else(|| held.clone(), lane);
            let reported = reported_gaps(unit, &[piece], &asked, &delivered);
            release_clipped |= release.is_some() && !reported.is_empty();
            for sub in reported {
                let mut part = f.clone();
                if sub != piece {
                    part.message = gap_message(
                        &part.code,
                        part.variable.as_deref().unwrap_or_default(),
                        part.table.as_deref().unwrap_or_default(),
                        release.map(String::as_str),
                        server,
                        sub,
                    );
                    part.period = Some(server.period(sub.0, sub.1));
                }
                // Two pieces in one unit nothing delivers both report the unit.
                if !kept.contains(&part) {
                    kept.push(part);
                }
            }
        }
        *findings = kept;
        for f in findings.iter_mut().filter(|f| f.path == path) {
            // A gap says what the researcher can do only here, where its level is
            // decided: nothing when other years are delivered, else change the request.
            let gap = ["coverage_gap", "column_window_unavailable"].contains(&f.code.as_str());
            if held.is_empty() {
                f.level = IssueLevel::Error;
                if f.code == "coverage_gap" {
                    "mapping_missing".clone_into(&mut f.code);
                }
            }
            if gap {
                f.message.push_str(if held.is_empty() {
                    " Choose other years, or remove the variable from the project."
                } else {
                    " That part of the period will not be delivered."
                });
            }
        }
        // Days a pin removes are clipped however the rest of their year is held.
        let pinned = order
            .clips
            .iter()
            .any(|c| c.source == source && c.binding == b && !c.pinned.is_empty());
        if pinned
            || release_clipped
            || !reported_gaps(unit, &minus(&asked, &held), &asked, &held).is_empty()
        {
            let periods = |days: &[Span]| days.iter().map(|&(a, z)| server.period(a, z)).collect();
            clips.push(Clip {
                source: source.to_owned(),
                binding: b,
                variable: variable.clone(),
                requested: periods(&asked),
                ordered: periods(&held),
            });
        }
    }
    clips
}

/// Add each declared key of the holding over the days the file extracts: the key column joins
/// once, as `carried` when the table carries its parent's copy, else `row_key`; a
/// column a binding already orders stays `ordered`. A key on hold, uncovered or placed
/// in two columns blocks the order. A declaration with `period_key = "column"` adds
/// the physical period column as a `row_key` without references.
#[allow(clippy::too_many_lines)]
fn keys(
    server: &Server,
    held: &Connection,
    holding_id: i64,
    holding: &Holding,
    sources: &[reg_core::project::Source],
    draft: &mut Draft,
    findings: &mut Vec<Issue>,
) -> Result<(), Error> {
    let requirements: Vec<Value> = serde_json::from_str(&holding.keys)
        .map_err(|_| Error::internal("The row identifier data is invalid."))?;
    let mut columns = held.prepare(
        "SELECT c.id, m.table_pid, m.start, m.end, m.carried, c.name, m.caveat
         FROM holding_mapping m JOIN holding_column c ON c.id = m.column_id
         WHERE c.holding_id = ? AND m.variable_pid = ? ORDER BY c.ordinal, m.start",
    )?;
    // Keys are resolved over the rows the file extracts, not only the requested days:
    // the row filter widens to the encoding's grain, and an unfiltered file extracts
    // its whole delivery. Only days its tables deliver hold rows: a calendar-year file
    // of a table delivered each autumn needs no key for the spring.
    let extracted = on_delivered(&extracted(holding, draft, server.open.1), &draft.delivered);
    let per_source: Vec<usize> = draft.days.keys().copied().collect();
    for (r, requirement) in requirements.iter().enumerate() {
        let scope = match requirement["period"].as_str() {
            None => vec![(i64::MIN, i64::MAX)],
            Some(period) => reg_core::placement::period_spans(period)
                .map_err(|_| Error::internal("The row identifier data is invalid."))?,
        };
        let variables = reg_core::placement::key_variables(requirement);
        for s in &per_source {
            let days = overlap(&extracted, &scope);
            if days.is_empty() {
                continue;
            }
            let block = |code: &str, message: String| Issue {
                source: Some(sources[*s].name().to_owned()),
                ..Issue::new(IssueLevel::Error, code, format!("/sources/{s}"), message)
            };
            if !requirement["hold"].is_null() {
                findings.push(block(
                    "held_key_missing",
                    format!(
                        "Table {:?} cannot be ordered: its row identifier is not available. \
                         Leave this table out.",
                        holding.label
                    ),
                ));
                continue;
            }
            for (v, variable) in variables.iter().enumerate() {
                let found: Vec<KeyMapping> = columns
                    .query_map(rusqlite::params![holding_id, variable], |row| {
                        Ok((
                            row.get(0)?,
                            row.get(1)?,
                            (row.get(2)?, row.get(3)?),
                            row.get(4)?,
                            row.get(5)?,
                            row.get(6)?,
                        ))
                    })?
                    .collect::<rusqlite::Result<_>>()?;
                let over: Vec<_> = found
                    .iter()
                    .filter(|(_, _, d, ..)| !overlap(&days, &[*d]).is_empty())
                    .collect();
                // Two columns are ambiguous only over a day both place the key; a key
                // in one column for some years and another for the rest is not.
                let distinct: BTreeSet<i64> = over
                    .iter()
                    .enumerate()
                    .flat_map(|(i, a)| over[i + 1..].iter().map(move |b| (a, b)))
                    .filter(|(a, b)| {
                        a.0 != b.0 && !overlap(&overlap(&days, &[a.2]), &[b.2]).is_empty()
                    })
                    .flat_map(|(a, b)| [a.0, b.0])
                    .collect();
                let covered = merge(over.iter().map(|(_, _, d, ..)| *d).collect());
                let uncovered = minus(&days, &covered);
                if !distinct.is_empty() {
                    let mut issue = block(
                        "held_key_ambiguous",
                        format!(
                            "Table {:?} has {} columns that could be its row identifier \
                             {variable}, so it cannot be ordered for the years requested. \
                             Leave out those years.",
                            holding.label,
                            distinct.len()
                        ),
                    );
                    issue.variable = Some((*variable).to_owned());
                    findings.push(issue);
                    continue;
                }
                if let Some(&piece) = uncovered.first() {
                    let mut issue = block(
                        "held_key_missing",
                        format!(
                            "Table {:?} has no column for its row identifier {variable} \
                             for {}, so those years cannot be ordered. Leave them out.",
                            holding.label,
                            words::plain_none(&[server.period(piece.0, piece.1)])
                        ),
                    );
                    issue.variable = Some((*variable).to_owned());
                    issue.period = Some(server.period(piece.0, piece.1));
                    findings.push(issue);
                    continue;
                }
                for (column, table, d, carried, name, caveat) in over {
                    let entry = draft.columns.entry(*column).or_insert_with(|| {
                        let role = if *carried {
                            Role::Carried
                        } else {
                            Role::RowKey
                        };
                        ((1, r, v, 0, 0, 0), role, vec![])
                    });
                    // A source whose binding orders this key column already references
                    // it; every other source sharing the file still needs the key.
                    if entry.1 == Role::Ordered
                        && entry
                            .2
                            .iter()
                            .any(|r| r.source == sources[*s].name() && r.binding.is_some())
                    {
                        continue;
                    }
                    for piece in overlap(&days, &[*d]) {
                        // A bound key reported its caveat at the binding (it stays
                        // `ordered` above); an added key reports it at the source.
                        if let Some(caveat) = caveat {
                            findings.push(Issue {
                                source: Some(sources[*s].name().to_owned()),
                                variable: Some((*variable).to_owned()),
                                table: Some(table.clone()),
                                period: Some(server.period(piece.0, piece.1)),
                                ..Issue::new(
                                    IssueLevel::Warning,
                                    "mapping_caveat",
                                    format!("/sources/{s}"),
                                    format!(
                                        "{variable} in {table} for {}: {caveat}",
                                        span(server, piece)
                                    ),
                                )
                            });
                        }
                        entry.2.push(Ref {
                            source: sources[*s].name().to_owned(),
                            binding: None,
                            table: table.clone(),
                            variable: Some((*variable).to_owned()),
                            release: None,
                            period: server.period(piece.0, piece.1),
                            spelling: name.clone(),
                        });
                    }
                }
            }
            // The physical period column is a held row key wherever an active
            // declaration supplies its time from it; it places no logical variable.
            if reg_core::placement::key_reads_period_column(requirement)
                && let Some((column, ..)) = &holding.period_column
            {
                draft
                    .columns
                    .entry(*column)
                    .or_insert_with(|| ((1, r, variables.len(), 0, 0, 0), Role::RowKey, vec![]));
            }
        }
    }
    Ok(())
}

/// Each manual binding of a catalog source the file serves, as a `manual` column
/// (crates/DESIGN.md, "Manual columns"): the held column its name folds to
/// ([`reg_core::fold_identity`]), placed by its binding among the ordered columns, with
/// one reference per span of the source's days here. A name the file lacks or holds
/// twice blocks, as does a column the holdings map (bind the variable instead) or one
/// already in the file, each refusal once across the source's files; a column the steward declines (`unmap`) or stores in another type family than
/// stated is a warning ([`manual_warnings`]).
/// simplify: a column missing from some of a source's files refuses the source, not
/// clipped; adopt the `coverage_gap` partial rule with a manual clip if researchers hit it.
fn manual_columns(
    server: &Server,
    held: &Connection,
    holding_id: i64,
    sources: &[reg_core::project::Source],
    draft: &mut Draft,
    findings: &mut Vec<Issue>,
) -> Result<(), Error> {
    let wanted: Vec<(usize, &CatalogSource, usize, &ManualColumn)> = draft
        .days
        .keys()
        .filter_map(|&s| Some((s, sources[s].catalog()?)))
        .flat_map(|(s, source)| {
            sources[s]
                .manual_columns()
                .map(move |(b, m)| (s, source, b, &m.manual))
        })
        .collect();
    if wanted.is_empty() {
        return Ok(());
    }
    let columns = rows(
        held,
        &format!("SELECT {STORED}, id FROM holding_column WHERE holding_id = ? ORDER BY ordinal"),
        [holding_id],
        |r| Ok((r.get(12)?, stored_row(r)?)),
    )?;
    for (s, source, b, manual) in wanted {
        let days = draft.days[&s].clone();
        let issue = |level, code: &str, message: String| Issue {
            source: Some(source.name.clone()),
            table: Some(source.table.clone()),
            ..Issue::new(level, code, format!("/sources/{s}/bindings/{b}"), message)
        };
        let mut refuse = |code: &str, message: String| {
            let error = issue(IssueLevel::Error, code, message);
            // A source spanning several files (partitions, yearly tables) meets the same
            // refusal in each.
            if !findings.contains(&error) {
                findings.push(error);
            }
        };
        let held_as = held_column(&columns, manual, &source.table, &plain(server, &days));
        let (id, column) = match held_as {
            Ok(&(id, ref column)) => (id, column),
            Err((code, message)) => {
                refuse(code, message);
                continue;
            }
        };
        let mapped: bool = held.query_row(
            "SELECT EXISTS(SELECT 1 FROM holding_mapping WHERE column_id = ?)",
            [id],
            |r| r.get(0),
        )?;
        let existing = draft
            .columns
            .get(&id)
            .map(|c| c.1)
            .filter(|role| *role != Role::Manual);
        if mapped || existing.is_some() {
            refuse(
                "manual_column_orderable",
                orderable_message(held, server, manual, id, source, &days, existing)?,
            );
            continue;
        }
        for warning in manual_warnings(manual, column, &source.table) {
            let warning = issue(IssueLevel::Warning, warning.0, warning.1);
            if !findings.contains(&warning) {
                findings.push(warning);
            }
        }
        let key = (0, s, b, 0, 0, column.ordinal);
        let entry = draft
            .columns
            .entry(id)
            .or_insert_with(|| (key, Role::Manual, vec![]));
        entry.0 = entry.0.min(key);
        entry.2.extend(days.iter().map(|&(lo, hi)| Ref {
            source: source.name.clone(),
            binding: Some(b),
            table: source.table.clone(),
            variable: None,
            release: None,
            period: server.period(lo, hi),
            spelling: manual.column.clone(),
        }));
    }
    Ok(())
}

/// The one held column a manual binding names by the identity fold, or why there is none:
/// the file lacks the name, or holds it twice (a case-sensitive table with `ID` and `Id`).
fn held_column<'a>(
    columns: &'a [(i64, Stored)],
    manual: &ManualColumn,
    table: &str,
    years: &str,
) -> Result<&'a (i64, Stored), (&'static str, String)> {
    let key = reg_core::fold_identity(&manual.column);
    let matching: Vec<&(i64, Stored)> = columns
        .iter()
        .filter(|(_, c)| reg_core::fold_identity(&c.name) == key)
        .collect();
    match matching.as_slice() {
        [column] => Ok(column),
        [] => Err((
            "manual_column_missing",
            format!(
                "{} is not in the steward's data of {table} for {years}. Narrow the period to \
                 the years that have it, or order those years in a second source on the same \
                 table.",
                manual.column
            ),
        )),
        several => Err((
            "manual_column_ambiguous",
            format!(
                "{} names {} columns of the steward's data of {table} for {years}: {}. Ask \
                 the steward which one the project means.",
                manual.column,
                several.len(),
                several
                    .iter()
                    .map(|(_, c)| c.name.as_str())
                    .collect::<Vec<_>>()
                    .join(", ")
            ),
        )),
    }
}

/// Why a manual column the order cannot take is refused, and what to do instead, for a
/// column the file already has (`existing`: ordered, a row key, a carried key or the
/// period column) or one the holdings map: remove the binding; bind the variable whose mapping
/// for the source's table covers every requested day; bind a variable for the years its
/// mapping covers and ask the steward about the rest; or ask the steward, when the
/// column holds a variable only in other years or tables.
fn orderable_message(
    held: &Connection,
    server: &Server,
    manual: &ManualColumn,
    column: i64,
    source: &CatalogSource,
    days: &[Span],
    existing: Option<Role>,
) -> Result<String, Error> {
    let named = format!("{} in {}", manual.column, source.table);
    if let Some(role) = existing {
        let what = if role == Role::Ordered {
            "a catalog variable the project orders"
        } else {
            "a row identifier or the period column"
        };
        return Ok(format!(
            "{named} is already in the order file, as {what}. Remove the manual binding; \
             the order already includes this column."
        ));
    }
    // Each variable the column holds for the source's table, with the requested days its
    // mappings cover.
    let mut covered: BTreeMap<String, Vec<Span>> = BTreeMap::new();
    for (variable, start, end) in rows(
        held,
        "SELECT variable_pid, start, end FROM holding_mapping
         WHERE column_id = ? AND table_pid = ?",
        rusqlite::params![column, source.table],
        |r| Ok((r.get::<_, String>(0)?, r.get(1)?, r.get(2)?)),
    )? {
        covered.entry(variable).or_default().push((start, end));
    }
    let covered: Vec<(String, Vec<Span>)> = covered
        .into_iter()
        .map(|(variable, spans)| (variable, overlap(days, &merge(spans))))
        .filter(|(_, spans)| !spans.is_empty())
        .collect();
    let whole: Vec<&str> = covered
        .iter()
        .filter(|(_, spans)| minus(days, spans).is_empty())
        .map(|(variable, _)| variable.as_str())
        .collect();
    Ok(if !whole.is_empty() {
        format!(
            "{named} is the catalog variable {}. Bind the variable instead of entering the \
             column by hand.",
            whole.join(", ")
        )
    } else if !covered.is_empty() {
        let parts: Vec<String> = covered
            .iter()
            .map(|(variable, spans)| format!("{variable} for {}", plain(server, spans)))
            .collect();
        format!(
            "{named} holds the catalog variable {}, not the whole period, so it cannot be \
             entered by hand. Bind the variable for those years, and ask the steward about \
             the rest.",
            parts.join(", ")
        )
    } else {
        format!(
            "{named} holds a catalog variable in other years or tables, but none for {}, so \
             it cannot be entered by hand. Ask the steward about those years.",
            plain(server, days)
        )
    })
}

/// The warnings (code, message) on a manual column the file holds: the steward declines
/// to offer it, quoting its reason; its stated type is of another storage family than
/// the held one, or other than `identifier` on a löpnummer.
fn manual_warnings(
    manual: &ManualColumn,
    column: &Stored,
    table: &str,
) -> Vec<(&'static str, String)> {
    let mut warnings = Vec::new();
    if let Some(reason) = &column.declined {
        warnings.push((
            "manual_column_unmapped",
            format!(
                "The steward declined to offer {} in {table}: {}. The order extracts it \
                 only because the project names it by hand, so the approval must cover it.",
                column.name,
                reason.trim_end_matches('.')
            ),
        ));
    }
    // A löpnummer is a person or unit number whatever its storage, written as int64: only
    // a stated `identifier` matches it, so a stated integer still names it as one.
    let differs = if column.lopnr {
        manual.column_type != ColumnType::Identifier
    } else {
        matches!(
            (
                manual.column_type.storage_family(),
                column.storage.dtype.as_deref().and_then(StorageFamily::of),
            ),
            (Some(stated), Some(held)) if stated != held
        )
    };
    if differs {
        let stored = if column.lopnr {
            "a person or unit number (a löpnummer, written as a 64-bit integer)"
        } else {
            column.storage.dtype.as_deref().unwrap_or_default()
        };
        warnings.push((
            "manual_type_differs",
            format!(
                "{} in {table} is stated as {}, but the steward stores it as {stored}, and \
                 the extract keeps the stored type. State the type the data has, so mock \
                 data matches it.",
                manual.column,
                manual.column_type.as_str()
            ),
        ));
    }
    warnings
}

/// A key's mapping: (column id, table, days, carried, column name, caveat).
type KeyMapping = (i64, String, Span, bool, String, Option<String>);

/// The held days a file extracts: its requested days widened to the period column's
/// grain, or the whole delivery when it has no period column (the row filter's rule)
/// or is a spell table, whose kept spells reach outside the requested days.
fn extracted(holding: &Holding, draft: &Draft, open_end: i64) -> Vec<Span> {
    let union = merge(draft.days.values().flatten().copied().collect());
    match &holding.period_column {
        _ if holding.held.is_empty() => union,
        _ if holding.period_end_column.is_some() => holding.held.clone(),
        None => holding.held.clone(),
        Some((_, _, encoding)) => {
            let encoding = Encoding::parse(encoding).expect("an admitted encoding");
            overlap(
                &union
                    .iter()
                    .map(|&d| widen(encoding, d, open_end))
                    .collect::<Vec<_>>(),
                &holding.held,
            )
        }
    }
}

/// The days the catalog delivers any of `tables` (`tbl_span`, what coverage reads), each
/// read on its origin as the logical check resolves it: the base catalog, else the
/// holdings database for a table only it defines.
fn delivered(
    base: &Connection,
    held: &Connection,
    tables: &BTreeSet<String>,
) -> Result<Vec<Span>, Error> {
    const SPANS: &str = "SELECT s.start, s.end FROM tbl_span s JOIN tbl t ON t.id = s.table_id
                         WHERE t.pid = ?";
    let mut days = Vec::new();
    for table in tables {
        let found = rows(base, SPANS, [table], |r| Ok((r.get(0)?, r.get(1)?)))?;
        if found.is_empty() {
            days.extend(rows(held, SPANS, [table], |r| Ok((r.get(0)?, r.get(1)?)))?);
        } else {
            days.extend(found);
        }
    }
    Ok(merge(days))
}

/// `days` on the delivered days. No delivered day read leaves `days` whole, so a
/// missing span never switches a check off.
fn on_delivered(days: &[Span], delivered: &[Span]) -> Vec<Span> {
    if delivered.is_empty() {
        days.to_vec()
    } else {
        overlap(days, delivered)
    }
}

/// The first and last held day numbers rounded to an encoding's grain. The open end has
/// no next unit to round to and stays.
fn widen(encoding: Encoding, (lo, hi): Span, open_end: i64) -> Span {
    let start = |iso: &str| -> String {
        match encoding {
            Encoding::Year => format!("{}-01-01", &iso[..4]),
            Encoding::Yyyymm => format!("{}-01", &iso[..7]),
            Encoding::Date | Encoding::Yyyymmdd => iso.to_owned(),
        }
    };
    let next = |iso: &str| -> String {
        // The first day of the next grain unit after the inclusive last day.
        match encoding {
            Encoding::Year => {
                let y: i64 = iso[..4].parse().expect("an ISO year");
                format!("{:04}-01-01", y + 1)
            }
            Encoding::Yyyymm => {
                reg_core::add_iso_months(&format!("{}-01", &iso[..7]), 1).expect("an ISO month")
            }
            Encoding::Date | Encoding::Yyyymmdd => reg_core::next_iso_day(iso),
        }
    };
    let end = if hi >= open_end {
        hi
    } else {
        super::day(&next(&iso_day(hi - 1)))
    };
    (super::day(&start(&iso_day(lo))), end)
}

/// The file's row filter: the union of its sources' requested days, widened to the
/// encoding's grain, within the held days, every finite bound written, also at the edge
/// of the stated delivery. A request that covers every held day writes the upper bound
/// only and keeps rows without a readable period, or no filter when the delivery has no
/// stated end. A table without a period column is extracted whole, which is reported
/// when the request is narrower; sources sharing a filtered file are told that each of
/// its columns is extracted over the union. The findings name the extra days the file's
/// tables deliver, never the physical file or its delivery code (#2409).
#[allow(clippy::too_many_lines)]
fn row_filter(
    server: &Server,
    holding: &Holding,
    draft: &Draft,
    (asked, placed): (&SourceDays, &SourceDays),
    sources: &[reg_core::project::Source],
    findings: &mut Vec<Issue>,
) -> Option<RowFilter> {
    let union = merge(draft.days.values().flatten().copied().collect());
    let spans = |days: &[Span]| plain(server, days);
    // Of the days a file reads beyond those it serves source `s`: the extra ones (not
    // requested, or served by another file, so their rows come twice; a requested day no
    // file serves is reported as a gap), and what to say of the twice.
    let extra = |s: usize, beyond: Vec<Span>| {
        let twice = overlap(&beyond, &placed[&s]);
        let extra = on_delivered(
            &minus(&beyond, &minus(&asked[&s], &placed[&s])),
            &draft.delivered,
        );
        let twice = on_delivered(&twice, &draft.delivered);
        let note = if twice.is_empty() {
            String::new()
        } else {
            format!(
                " Another file of the order also covers {}, so rows from then come in both.",
                spans(&twice)
            )
        };
        (extra, note)
    };
    let mut info = |s: usize, code: &str, message: String| {
        let issue = Issue {
            source: Some(sources[s].name().to_owned()),
            ..Issue::new(IssueLevel::Info, code, format!("/sources/{s}"), message)
        };
        // Two files of one source can add the same days.
        if !findings.contains(&issue) {
            findings.push(issue);
        }
    };
    let Some((_, column, encoding)) = &holding.period_column else {
        for (s, days) in &draft.days {
            let (extra, twice) = extra(*s, minus(&holding.held, days));
            if !extra.is_empty() {
                info(
                    *s,
                    "rows_unfiltered",
                    format!(
                        "Rows from {} are included because this table has no year column.{twice}",
                        spans(&extra),
                    ),
                );
            }
        }
        return None;
    };
    let encoding = Encoding::parse(encoding).expect("an admitted encoding");
    let widened = merge(
        union
            .iter()
            .map(|&d| widen(encoding, d, server.open.1))
            .collect(),
    );
    // A source is told when the grain adds held days around its own request that no
    // source asked for; days another source asked for are `row_filter_union`'s.
    for (s, days) in &draft.days {
        let around = merge(
            days.iter()
                .map(|&d| widen(encoding, d, server.open.1))
                .collect(),
        );
        let (extra, twice) = extra(*s, overlap(&minus(&around, &union), &holding.held));
        if !extra.is_empty() {
            let unit = match encoding {
                Encoding::Year => "year",
                Encoding::Yyyymm => "month",
                Encoding::Date | Encoding::Yyyymmdd => "day",
            };
            info(
                *s,
                "row_filter_widened",
                format!(
                    "Rows from {} are included because this table's rows are selected \
                     by whole {unit}s.{twice}",
                    spans(&extra),
                ),
            );
        }
    }
    let ranges = overlap(&widened, &holding.held);
    if draft.days.len() > 1 {
        for (s, days) in &draft.days {
            if *days != union {
                info(
                    *s,
                    "row_filter_union",
                    format!(
                        "This table shares its file with another table of the project, so \
                         its columns are delivered for {}.",
                        spans(&union)
                    ),
                );
            }
        }
    }
    // A request for the whole delivery cuts only what is later than stated, so a later
    // year in the table is not delivered, while a row from before the stated start, or
    // without a readable period, is not lost to a wrong statement or a missing date. An
    // open end leaves nothing to cut.
    if minus(&holding.held, &ranges).is_empty() {
        let &(_, end) = holding.held.last()?;
        return (end < server.open.1).then(|| RowFilter {
            column: column.clone(),
            end_column: holding.period_end_column.clone(),
            encoding,
            ranges: vec![Range {
                from: None,
                to: Some(iso_day(end - 1)),
            }],
            keep_undated: true,
        });
    }
    // A kept spell can begin before the request or end after it: its rows reach every
    // held day the source did not ask for, as an unfiltered file's do.
    if holding.period_end_column.is_some() {
        for s in draft.days.keys() {
            if !on_delivered(&minus(&holding.held, &asked[s]), &draft.delivered).is_empty() {
                info(
                    *s,
                    "rows_spell_overlap",
                    "Spells that overlap your period are included, with the days they cover \
                     outside it."
                        .to_owned(),
                );
            }
        }
    }
    Some(RowFilter {
        column: column.clone(),
        end_column: holding.period_end_column.clone(),
        encoding,
        ranges: ranges
            .iter()
            .map(|&(lo, hi)| Range {
                from: (lo > server.open.0).then(|| iso_day(lo)),
                to: (hi < server.open.1).then(|| iso_day(hi - 1)),
            })
            .collect(),
        keep_undated: false,
    })
}

/// What the code filter's checks read of a file: the owners of each column placing a
/// filtered binding, the days the runner reads, those the file serves per source, those
/// each source asked of any file, those its tables deliver, and the open window.
struct Held<'a> {
    server: &'a Server,
    order: &'a LogicalOrder,
    owners: &'a BTreeMap<String, Owners>,
    scanned: &'a [Span],
    days: &'a SourceDays,
    asked: &'a SourceDays,
    delivered: &'a [Span],
    open: (i64, i64),
}

/// The file's code filter (crates/DESIGN.md, "Row filters by code"): each source with an
/// ordered column in the file and a filtered binding filters on the column placing that
/// binding here; the file keeps their union when every such source filters one column.
/// A source that binds only a key of the file counts as unfiltered.
/// simplify: entries are bound as parameters, not loaded into a temporary table
/// ([`CODE_FILTER_MAX`], [`PARAMS_MAX`]); load them into a table if a real order needs more.
fn code_filter(
    sources: &[reg_core::project::Source],
    index: &BTreeMap<&str, usize>,
    columns: &[(ColumnKey, Column)],
    row_filter: Option<&RowFilter>,
    held: &Held<'_>,
    findings: &mut Vec<Issue>,
) -> Option<CodeFilter> {
    let mut own: BTreeMap<usize, Option<CodeFilter>> = BTreeMap::new();
    let mut blocked = false;
    for &s in columns
        .iter()
        .flat_map(|(_, c)| &c.refs)
        .filter(|r| r.binding.is_some())
        .map(|r| &index[r.source.as_str()])
        .collect::<BTreeSet<_>>()
    {
        match source_filter(&sources[s], s, columns, held) {
            Ok(filter) => {
                own.insert(s, filter);
            }
            Err(issue) => {
                findings.push(*issue);
                blocked = true;
            }
        }
    }
    if blocked {
        return None;
    }
    let union = CodeFilter::union(own.values().map(Option::as_ref));
    if let Some(union) = &union {
        let entries = union.codes.len() + union.prefixes.len();
        let bounds: usize = row_filter.map_or(0, |f| {
            f.ranges
                .iter()
                .map(|r| usize::from(r.from.is_some()) + usize::from(r.to.is_some()))
                .sum()
        });
        // A packed column binds its separator once more.
        let separator = usize::from(
            columns
                .iter()
                .any(|(_, c)| c.name == union.column && c.packed.is_some()),
        );
        if entries > CODE_FILTER_MAX || entries + bounds + separator > PARAMS_MAX {
            too_large(
                sources,
                own.keys().copied(),
                (entries, bounds, separator),
                findings,
            );
            return None;
        }
    }
    let info = |s: usize, code: &str, message: String| Issue {
        source: Some(sources[s].name().to_owned()),
        ..Issue::new(IssueLevel::Info, code, format!("/sources/{s}"), message)
    };
    for (&s, filter) in &own {
        let Some(filter) = filter else { continue };
        match &union {
            Some(union) if union != filter => {
                let issue = info(
                    s,
                    "code_filter_union",
                    format!(
                        "This table shares its file with another table of the project, so \
                         the file keeps rows with the codes {}.",
                        filter_words(union)
                    ),
                );
                if !findings.contains(&issue) {
                    findings.push(issue);
                }
            }
            Some(_) => {}
            None => {
                let issue = info(
                    s,
                    "code_filter_dropped",
                    "This table shares its file with another table of the project that \
                     keeps other rows, so the file's rows are not selected by code."
                        .into(),
                );
                if !findings.contains(&issue) {
                    findings.push(issue);
                }
            }
        }
    }
    union
}

/// The blocking finding of each filtering source whose file's filter is past the limits.
fn too_large(
    sources: &[reg_core::project::Source],
    filtering: impl Iterator<Item = usize>,
    (entries, bounds, separator): (usize, usize, usize),
    findings: &mut Vec<Issue>,
) {
    let separator = if separator > 0 {
        " and the packed column's separator"
    } else {
        ""
    };
    for s in filtering {
        findings.push(Issue {
            source: Some(sources[s].name().to_owned()),
            ..Issue::new(
                IssueLevel::Error,
                "filter_too_large",
                format!("/sources/{s}"),
                format!(
                    "A file of this table would be selected by {entries} codes and \
                     prefixes and {bounds} period bounds{separator}; at most {CODE_FILTER_MAX} \
                     codes and prefixes and {PARAMS_MAX} in all are supported. Use \
                     shorter prefixes."
                ),
            )
        });
    }
}

/// The code filter of one source's filtered binding, on the one column of the file that
/// places it, or the blocking finding when no single column can hold it.
fn source_filter(
    source: &reg_core::project::Source,
    s: usize,
    columns: &[(ColumnKey, Column)],
    held: &Held<'_>,
) -> Result<Option<CodeFilter>, Box<Issue>> {
    let Some((b, filter)) = filtered_binding(source) else {
        return Ok(None);
    };
    let name = source.name();
    let placing: Vec<&Column> = columns
        .iter()
        .map(|(_, c)| c)
        .filter(|c| {
            c.refs
                .iter()
                .any(|r| r.source == name && r.binding == Some(b))
        })
        .collect();
    let error = |code: &str, message: String| {
        Box::new(Issue {
            source: Some(name.to_owned()),
            ..Issue::new(
                IssueLevel::Error,
                code,
                format!("/sources/{s}/bindings/{b}/filter"),
                message,
            )
        })
    };
    let column = match placing.as_slice() {
        [column] => *column,
        [] => {
            return Err(error(
                "filter_column_missing",
                "A file of this table does not hold the filtered variable, so its rows \
                 cannot be selected by code. Narrow the period to the years that hold it."
                    .into(),
            ));
        }
        _ => {
            return Err(error(
                "filter_column_split",
                "A file of this table holds the filtered variable in more than one \
                 column, so its rows cannot be selected by one of them. Narrow the \
                 period to the years one column covers."
                    .into(),
            ));
        }
    };
    if let Some((code, message)) = refusal(column, filter, (name, b), held) {
        return Err(error(code, message));
    }
    // The filter drops every row the column holds nothing of, in all the file's columns:
    // it must hold the variable wherever the file serves the source, less a gap inside a
    // requested year it holds in part ([`reported_gaps`]).
    let covered = merge(
        column
            .refs
            .iter()
            .filter(|r| r.source == name && r.binding == Some(b))
            .map(|r| r.period.days(held.open))
            .collect(),
    );
    let without = on_delivered(&minus(&held.days[&s], &covered), held.delivered);
    let unit = held.order.unit(name);
    let without = reported_gaps(unit, &without, &held.asked[&s], &covered);
    if !without.is_empty() {
        return Err(error(
            "filter_column_missing",
            format!(
                "A file of this table does not hold the filtered variable for {}, so \
                 selecting its rows by code would drop every row from then, in all its \
                 columns. Narrow the period to the years that hold it, or remove the filter.",
                plain(held.server, &without)
            ),
        ));
    }
    Ok(Some(CodeFilter::new(
        &column.name,
        filter.codes.iter().map(String::as_str),
        filter.prefixes.iter().map(String::as_str),
    )))
}

/// Why the column placing a filtered binding cannot be filtered by its codes, if it cannot.
fn refusal(
    column: &Column,
    filter: &reg_core::project::CodeFilter,
    (name, b): (&str, usize),
    held: &Held<'_>,
) -> Option<(&'static str, String)> {
    // The runner filters every row it reads, so a column that holds another variable
    // in some of them (by the holdings' mappings over those days, requested or not)
    // would lose those rows to this variable's codes. The variable's own are the
    // mappings that serve its references.
    let refs: Vec<(i64, i64)> = column
        .refs
        .iter()
        .filter(|r| r.source == name && r.binding == Some(b))
        .map(|r| r.period.days(held.open))
        .collect();
    let owners = held.owners.get(&column.name);
    let mapped = owners.map_or(&[][..], |o| o.mapped.as_slice());
    let own: BTreeSet<&str> = column
        .refs
        .iter()
        .filter(|r| r.source == name && r.binding == Some(b))
        .filter_map(|r| r.variable.as_deref())
        .chain(
            mapped
                .iter()
                .filter(|(_, d)| refs.iter().any(|r| d.0 < r.1 && r.0 < d.1))
                .map(|(v, _)| v.as_str()),
        )
        .collect();
    if column
        .refs
        .iter()
        .filter(|r| r.binding.is_some())
        .filter_map(|r| r.variable.as_deref())
        .chain(
            mapped
                .iter()
                .filter(|(_, d)| !overlap(&[*d], held.scanned).is_empty())
                .map(|(v, _)| v.as_str()),
        )
        .any(|v| !own.contains(v))
    {
        return Some((
            "filter_column_mixed",
            format!(
                "The held column {} holds another variable in other rows this file reads, \
                 so its rows cannot be selected by this variable's codes. Remove the \
                 filter.",
                column.name
            ),
        ));
    }
    // Rows whose owner the holdings could not settle may hold another variable.
    if owners.is_some_and(|o| !overlap(&o.contested, held.scanned).is_empty()) {
        return Some((
            "filter_column_mixed",
            format!(
                "The held column {} has rows this file reads whose variable the holdings \
                 could not settle, so its rows cannot be selected by this variable's \
                 codes. Remove the filter.",
                column.name
            ),
        ));
    }
    stored_refusal(column, filter)
}

/// Why the column's held kind cannot take the filter: a löpnummer is a key, not a code
/// (packed or not); a packed column's entry holding its separator would match across two
/// codes; and the storage must be one the runner filters.
fn stored_refusal(
    column: &Column,
    filter: &reg_core::project::CodeFilter,
) -> Option<(&'static str, String)> {
    if column.lopnr {
        return Some((
            "filter_variable_not_coded",
            format!(
                "The held column {} is a person or unit number, so its rows cannot be \
                 selected by code. Remove the filter.",
                column.name
            ),
        ));
    }
    if let Some(separator) = &column.packed
        && let Some(entry) = filter
            .codes
            .iter()
            .chain(&filter.prefixes)
            .find(|e| e.contains(separator.as_str()))
    {
        return Some((
            "filter_storage",
            format!(
                "The held column {} holds several codes separated by {separator:?}, so the \
                 entry {entry:?}, which contains it, would match across two codes. Remove the \
                 entry.",
                column.name
            ),
        ));
    }
    let fits = column
        .storage
        .dtype
        .as_deref()
        .is_some_and(|sql| CodeFilter::selects(sql, &filter.codes, &filter.prefixes));
    if !fits {
        return Some((
            "filter_storage",
            format!(
                "The held column {} is stored as {}, which a code filter can select by \
                 exact codes of at most 18 digits only if it is tinyint, smallint, int or \
                 bigint, by exact codes below 2^53 only if it is float, by any code only \
                 if it is char, varchar, nchar or nvarchar, and not at all otherwise. \
                 Remove the filter or the entries it cannot hold.",
                column.name,
                column.storage.dtype.as_deref().unwrap_or("an unknown type")
            ),
        ));
    }
    None
}

/// A code filter's entries in words: `N05*, N06A*, R03AC02`.
fn filter_words(filter: &CodeFilter) -> String {
    // A long union is named by its first entries and its size, so each finding stays short.
    const SHOWN: usize = 10;
    let mut all: Vec<String> = filter.prefixes.iter().map(|p| format!("{p}*")).collect();
    all.extend(filter.codes.iter().cloned());
    all.sort();
    if all.len() > SHOWN {
        return format!("{}, … ({} in all)", all[..SHOWN].join(", "), all.len());
    }
    all.join(", ")
}
