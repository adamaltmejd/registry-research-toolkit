//! Variable source evidence, separate from the default curated summary.

use std::collections::BTreeMap;

use rusqlite::{Connection, Row};
use serde::Serialize;
use utoipa::ToSchema;

use super::docs::{self, RelatedDocument};
use super::refs::Entity;
use super::segments::StatementLocation;
use super::{Period, Server};
use crate::{Error, rows};

/// The provider's texts and the curated values behind them.
#[derive(Serialize, ToSchema)]
pub struct VariableEvidence {
    texts: Vec<ProviderText>,
    source_only: Vec<ProviderTextSource>,
    spellings: Vec<EvidenceSpelling>,
    statements: Vec<CurationStatement>,
    documents: Vec<RelatedDocument>,
}

/// One provider text, the years it covers and the deliveries it comes from.
#[derive(Serialize, ToSchema)]
pub struct ProviderText {
    text: String,
    periods: Vec<Period>,
    sources: Vec<ProviderTextSource>,
}

#[derive(Clone, Serialize, ToSchema)]
pub struct ProviderTextSource {
    #[serde(skip_serializing_if = "Option::is_none")]
    field: Option<&'static str>,
    table: String,
    period: Period,
    status: String,
    source_key: String,
    #[schema(required = true)]
    spelling: Option<String>,
    #[schema(required = true)]
    label: Option<String>,
    #[schema(required = true)]
    unit: Option<String>,
}

/// A column name the variable is known by (case ignored).
#[derive(Serialize, ToSchema)]
pub struct EvidenceSpelling {
    spelling: String,
    kind: String,
}

/// A curated statement that supplied a field of this variable.
#[derive(Serialize, ToSchema)]
pub struct CurationStatement {
    field: String,
    #[schema(required = true)]
    value: Option<String>,
    statement: StatementLocation,
    #[schema(required = true)]
    caveat: Option<String>,
}

// An override row distinguishes a silent source (NULL) from no override. COALESCE
// would incorrectly present newly curated wording as the provider's original text.
const SOURCE_ROWS: &str = "SELECT o.id, t.pid AS table_pid, o.start, o.end, o.status,
    o.source_key,
    CASE WHEN spx.subject_id IS NULL THEN sp.exact ELSE spx.source_value END AS spelling,
    CASE WHEN lx.subject_id IS NULL THEN l.body ELSE lx.source_value END AS label,
    CASE WHEN dx.subject_id IS NULL THEN d.body ELSE dx.source_value END AS definition,
    CASE WHEN ox.subject_id IS NULL THEN op.body ELSE ox.source_value END AS operational_definition,
    CASE WHEN ux.subject_id IS NULL THEN u.body ELSE ux.source_value END AS unit,
    CASE WHEN ox.subject_id IS NOT NULL THEN op.body END AS curated_operational_definition,
    (SELECT n.body FROM segment s JOIN release r ON r.id = s.release_id
       JOIN text n ON n.id = r.name_text WHERE s.id = o.segment_id) AS segment_release
 FROM occurrence o
   JOIN tbl t ON t.id = o.table_id
   LEFT JOIN spelling sp ON sp.id = o.spelling_id
   LEFT JOIN text l ON l.id = o.label_text
   LEFT JOIN text d ON d.id = o.definition_text
   LEFT JOIN text op ON op.id = o.opdef_text
   LEFT JOIN text u ON u.id = o.unit_text
   LEFT JOIN override spx ON spx.subject_kind = 'occurrence' AND spx.subject_id = o.id
     AND spx.field = 'spelling'
   LEFT JOIN override lx ON lx.subject_kind = 'occurrence' AND lx.subject_id = o.id
     AND lx.field = 'label'
   LEFT JOIN override dx ON dx.subject_kind = 'occurrence' AND dx.subject_id = o.id
     AND dx.field = 'definition'
   LEFT JOIN override ox ON ox.subject_kind = 'occurrence' AND ox.subject_id = o.id
     AND ox.field = 'operational_definition'
   LEFT JOIN override ux ON ux.subject_kind = 'occurrence' AND ux.subject_id = o.id
     AND ux.field = 'unit'
 WHERE o.variable_id = ?1";

struct SourceRow {
    id: i64,
    start: i64,
    end: i64,
    definition: Option<String>,
    operational_definition: Option<String>,
    source: ProviderTextSource,
}

fn source_row(server: &Server, row: &Row<'_>) -> rusqlite::Result<SourceRow> {
    Ok(SourceRow {
        id: row.get(0)?,
        start: row.get(2)?,
        end: row.get(3)?,
        definition: row.get(8)?,
        operational_definition: row.get(9)?,
        source: ProviderTextSource {
            field: None,
            table: row.get(1)?,
            period: server.period(row.get(2)?, row.get(3)?),
            status: row.get(4)?,
            source_key: row.get(5)?,
            spelling: row.get(6)?,
            label: row.get(7)?,
            unit: row.get(10)?,
        },
    })
}

/// What one source row states of the operational definition and unit, where the rows of
/// an occurrence disagree on either (`occurrence_row_text`).
type RowText = (Option<String>, Option<String>);

/// The variable's row texts by occurrence.
fn row_texts(conn: &Connection, variable: i64) -> Result<BTreeMap<i64, Vec<RowText>>, Error> {
    let mut out = BTreeMap::<i64, Vec<RowText>>::new();
    for (occurrence, text) in rows(
        conn,
        "SELECT t.occurrence_id, d.body, u.body FROM occurrence o
           JOIN occurrence_row_text t ON t.occurrence_id = o.id
           LEFT JOIN text d ON d.id = t.opdef_text
           LEFT JOIN text u ON u.id = t.unit_text
         WHERE o.variable_id = ? ORDER BY t.occurrence_id, t.ord",
        [variable],
        |row| Ok((row.get(0)?, (row.get(1)?, row.get(2)?))),
    )? {
        out.entry(occurrence).or_default().push(text);
    }
    Ok(out)
}

/// `items` without repeats, in order of first appearance.
fn distinct<T: PartialEq>(items: impl Iterator<Item = T>) -> Vec<T> {
    let mut out = Vec::new();
    for item in items {
        if !out.contains(&item) {
            out.push(item);
        }
    }
    out
}

/// A used occurrence's provider wording: its table, `[start, end)` and its distinct
/// source texts (definition, then each operational definition its rows state), one per
/// line; `None` when the source is silent. Source values, never a curated correction,
/// except that a curated operational definition stands for the several texts it replaces.
pub(super) struct Wording {
    pub table: String,
    /// The name of the release its segment is of, in a table with parallel files.
    pub release: Option<String>,
    pub start: i64,
    pub end: i64,
    pub text: Option<String>,
}

/// The variable's used occurrences' wordings, latest first, then in source order.
pub(super) fn wordings(conn: &Connection, variable: i64) -> Result<Vec<Wording>, Error> {
    let listed = row_texts(conn, variable)?;
    Ok(rows(
        conn,
        &format!(
            "{SOURCE_ROWS} AND o.status = 'used'
             ORDER BY o.start DESC, o.end DESC, t.pid, o.source_key, spelling, o.id"
        ),
        [variable],
        |row| {
            let definition: Option<String> = row.get(8)?;
            let stated: Option<String> = row.get(9)?;
            let curated: Option<String> = row.get(11)?;
            let several = listed
                .get(&row.get(0)?)
                .map_or_default(|texts| distinct(texts.iter().filter_map(|t| t.0.as_deref())));
            let operational = if several.is_empty() {
                Vec::from_iter(stated.as_deref())
            } else {
                curated.as_deref().map_or(several, |text| vec![text])
            };
            Ok(Wording {
                table: row.get(1)?,
                release: row.get(12)?,
                start: row.get(2)?,
                end: row.get(3)?,
                text: reg_core::provider_wording(definition.as_deref(), &operational),
            })
        },
    )?)
}

/// A provider text with one occurrence's sources of it.
type Stated<'a> = (&'a str, Vec<ProviderTextSource>);

/// One occurrence's provider texts and their sources, and the sources that state no text.
/// Where the occurrence's source rows disagree (`listed`), each operational definition
/// is a text and each source carries its row's unit.
fn stated<'a>(
    row: &'a SourceRow,
    listed: Option<&'a [RowText]>,
) -> (Vec<Stated<'a>>, Vec<ProviderTextSource>) {
    // The operational definition and unit of each source row behind the occurrence.
    let (own, unit) = (
        row.operational_definition.as_deref(),
        row.source.unit.as_deref(),
    );
    let facts = listed.map_or_else(
        || vec![(own, unit)],
        |texts| {
            texts
                .iter()
                .map(|(d, u)| (d.as_deref().or(own), u.as_deref().or(unit)))
                .collect()
        },
    );
    let operational = distinct(facts.iter().filter_map(|f| f.0));
    let texts = reg_core::provider_texts(row.definition.as_deref(), &operational);
    let shown = |text: Option<&str>| {
        texts
            .iter()
            .any(|&(field, t)| field == "operational_definition" && Some(t) == text)
    };
    // The units of the rows whose text is not listed below: the definition's to carry.
    let unshown = distinct(facts.iter().filter(|f| !shown(f.0)).map(|f| f.1));
    let source = |field, unit: Option<&str>| {
        let mut source = row.source.clone();
        source.field = field;
        source.unit = unit.map(str::to_owned);
        source
    };
    let mut silent = Vec::new();
    if !texts.iter().any(|&(field, _)| field == "definition") {
        silent.extend(
            unshown
                .iter()
                .filter(|unit| texts.is_empty() || unit.is_some())
                .map(|&unit| source(None, unit)),
        );
    }
    let stated = texts
        .iter()
        .map(|&(field, text)| {
            let mut units = if field == "definition" {
                unshown.clone()
            } else {
                distinct(facts.iter().filter(|f| f.0 == Some(text)).map(|f| f.1))
            };
            if units.is_empty() {
                units.push(unit);
            }
            let sources = units.into_iter().map(|unit| source(Some(field), unit));
            (text, sources.collect())
        })
        .collect();
    (stated, silent)
}

/// All source occurrences, including shadowed evidence, in table/period/key order.
pub(super) fn load(
    server: &Server,
    conn: &Connection,
    entity: &Entity,
) -> Result<VariableEvidence, Error> {
    let listed = row_texts(conn, entity.id)?;
    let rows = rows(
        conn,
        &format!("{SOURCE_ROWS} ORDER BY t.pid, o.start, o.end, o.source_key, spelling, o.id"),
        [entity.id],
        |row| source_row(server, row),
    )?;
    let mut text_indices = BTreeMap::new();
    let mut grouped: Vec<(ProviderText, Vec<reg_core::days::Span>)> = Vec::new();
    let mut source_only = Vec::new();
    for row in &rows {
        let (texts, silent) = stated(row, listed.get(&row.id).map(Vec::as_slice));
        source_only.extend(silent);
        for (text, sources) in texts {
            let index = *text_indices
                .entry(reg_core::wording_key(text))
                .or_insert_with(|| {
                    grouped.push((
                        ProviderText {
                            text: text.to_owned(),
                            periods: Vec::new(),
                            sources: Vec::new(),
                        },
                        Vec::new(),
                    ));
                    grouped.len() - 1
                });
            let (group, spans) = &mut grouped[index];
            group.sources.extend(sources);
            spans.push((row.start, row.end));
        }
    }
    let texts = grouped
        .into_iter()
        .map(|(mut text, spans)| {
            text.periods = reg_core::days::merge(spans)
                .into_iter()
                .map(|(start, end)| server.period(start, end))
                .collect();
            text
        })
        .collect();
    let spellings = crate::rows(
        conn,
        "SELECT f.folded, a.kind FROM alias a JOIN name_fold f ON f.id = a.fold_id
             WHERE a.variable_id = ? ORDER BY f.folded",
        [entity.id],
        |row| {
            Ok(EvidenceSpelling {
                spelling: row.get(0)?,
                kind: row.get(1)?,
            })
        },
    )?;
    Ok(VariableEvidence {
        texts,
        source_only,
        spellings,
        statements: statements(conn, entity.id)?,
        documents: docs::related_documents(
            conn,
            &entity.kind,
            rusqlite::types::Value::Integer(entity.id),
        )?,
    })
}

fn statements(conn: &Connection, variable: i64) -> Result<Vec<CurationStatement>, Error> {
    Ok(rows(
        conn,
        "WITH decisions AS (
               SELECT field, value, statement_id FROM override
               WHERE subject_kind = 'variable' AND subject_id = ?1
               UNION
               SELECT x.field, x.value, x.statement_id FROM occurrence o
                 JOIN override x ON x.subject_kind = 'occurrence' AND x.subject_id = o.id
               WHERE o.variable_id = ?1)
             SELECT x.field, x.value, s.file, s.line, c.body
             FROM decisions x JOIN statement s ON s.id = x.statement_id
               LEFT JOIN text c ON c.id = s.caveat_text
             ORDER BY s.file, s.line, x.field, x.value",
        [variable],
        |row| {
            Ok(CurationStatement {
                field: row.get(0)?,
                value: row.get(1)?,
                statement: StatementLocation {
                    file: row.get(2)?,
                    line: row.get(3)?,
                },
                caveat: row.get(4)?,
            })
        },
    )?)
}
