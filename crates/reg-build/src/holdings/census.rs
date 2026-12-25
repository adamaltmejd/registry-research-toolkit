//! The steward's census in the holdings build (crates/DESIGN.md, "Steward facts"): the
//! binding of the census file to the pinned storage export and delivery label, the
//! refusals of `[[lopnr]]` and `[[packed]]` entries the census contradicts, the
//! worklist of proposals for review, and the `census_keys`, `census_periods`,
//! `census_lopnr` and `census_packed` lists the coordinator copies into the census
//! settings. Nothing here authors an entry.
use std::collections::{BTreeMap, BTreeSet};
use std::path::Path;

use reg_core::days::{self, Span};
use reg_readers::census::{Census, KeyColumn, SEPARATORS};
use reg_readers::holdings::Table;
use rusqlite::Connection;
use serde_json::{Value, json};

use super::input;
use crate::error::{Result, rows};

/// The census measures that show a value `extract.R`'s int64 reading refuses.
const LOPNR_FAILS: [&str; 5] = [
    "not_bigint",
    "not_whole",
    "beyond_exact",
    "spaces",
    "not_digits",
];
/// The encodings a period proposal tries, most specific first.
const ENCODINGS: [&str; 4] = ["date", "yyyymmdd", "yyyymm", "year"];

/// The pinned census, bound to its storage export and delivery, with no contradicted
/// entry.
pub(super) struct Admitted {
    census: Census,
    /// One line per `[[lopnr]]` column whose values convert but lose a leading zero.
    pub warnings: Vec<String>,
}

/// Read and bind the pinned census, refusing a stale one or an entry it contradicts.
/// `None` without a census input. Called by the build and by `verify`, which so
/// re-derives every refusal from the pinned files.
pub(super) fn admit(
    root: &Path,
    config: &input::Config,
    tables: &[Table],
) -> Result<Option<Admitted>> {
    let (Some(census), Some(extract_config)) =
        (&config.inputs.census, &config.inputs.extract_config)
    else {
        return Ok(None);
    };
    let census = reg_readers::census::read(&input::path(root, census)?)?;
    let settings: Value = serde_json::from_str(
        &std::fs::read_to_string(input::path(root, extract_config)?)
            .map_err(|_| "holdings_extract_config_invalid: unreadable")?,
    )
    .map_err(|_| "holdings_extract_config_invalid: malformed JSON")?;
    let Some(label) = settings["census"]["delivery"]
        .as_str()
        .filter(|s| !s.is_empty())
    else {
        return Err(
            "holdings_extract_config_invalid: census.delivery is not a non-empty string".into(),
        );
    };
    let export = crate::sha256_file(&input::path(root, &config.inputs.storage_export)?)?.0;
    if census.storage_export_sha256 != export {
        return Err("holdings_census_stale: the census was taken beside another storage export than inputs.storage_export".into());
    }
    if census.delivery != label {
        return Err("holdings_census_stale: the census's delivery label differs from census.delivery in inputs.extract_config".into());
    }
    let held: BTreeSet<(&str, &str)> = tables
        .iter()
        .map(|t| (t.storage_schema.as_str(), t.name.as_str()))
        .collect();
    if let Some(object) = census
        .objects
        .iter()
        .find(|((s, o), _)| !held.contains(&(s.as_str(), o.as_str())))
        .map(|(_, object)| object)
    {
        return Err(format!(
            "census: row={}: holdings_census_stale: an object the storage export does not hold",
            object.row
        )
        .into());
    }
    let mut warnings = Vec::new();
    for table in tables {
        let Some(object) = census
            .objects
            .get(&(table.storage_schema.clone(), table.name.clone()))
            .filter(|o| o.ok)
        else {
            continue;
        };
        for column in &table.columns {
            let Some(measures) = object.columns.get(&column.name) else {
                continue;
            };
            let positive = |m: &str| measures.get(m).is_some_and(|&n| n > 0);
            if let Some(n) = column.lopnr {
                if LOPNR_FAILS.iter().any(|m| positive(m)) {
                    return Err(format!(
                        "config:lopnr={n}: holdings_lopnr_census: the census shows values of a column the entry marks that do not convert to int64"
                    )
                    .into());
                }
                if positive("leading_zeros") {
                    warnings.push(format!(
                        "warning: config:lopnr={n}: holdings_lopnr_leading_zeros: the census shows values of a marked column written with a leading zero, which convert without it; two keys may collide"
                    ));
                }
            }
            if let (Some(n), Some(name)) = (
                column.packed_entry,
                separator_name(column.packed.as_deref()),
            ) && positive(&format!("empty_token:{name}"))
            {
                return Err(format!(
                        "config:packed={n}: holdings_packed_census: the census shows values of a column the entry marks with an empty code between, before or after its separator"
                    )
                    .into());
            }
        }
    }
    Ok(Some(Admitted { census, warnings }))
}

/// The census's name of a packed separator; `None` for one it does not profile.
fn separator_name(separator: Option<&str>) -> Option<&'static str> {
    SEPARATORS
        .iter()
        .find(|(_, s)| Some(*s) == separator)
        .map(|(name, _)| *name)
}

/// One held table as the census lists read it.
struct Held {
    id: i64,
    schema: String,
    table: String,
    delivery: Option<String>,
    period: Option<(String, String)>,
    spell: bool,
}

fn held(db: &Connection) -> Result<Vec<Held>> {
    rows(
        db,
        "SELECT t.id,t.schema_name,t.physical_name,t.delivery,c.name,t.period_encoding,
                t.period_end_column_id IS NOT NULL
         FROM holding_table t LEFT JOIN holding_column c ON c.id=t.period_column_id
         ORDER BY t.schema_name,t.physical_name",
        [],
        |r| {
            let column: Option<String> = r.get(4)?;
            let encoding: Option<String> = r.get(5)?;
            Ok(Held {
                id: r.get(0)?,
                schema: r.get(1)?,
                table: r.get(2)?,
                delivery: r.get(3)?,
                period: column.zip(encoding),
                spell: r.get(6)?,
            })
        },
    )
}

/// Each held table's declared row keys as physical columns. Per unheld key, and per
/// stretch of its period (all of its mappings' days without one) over which the same
/// columns supply it: its entity then time variables' columns mapped there, by
/// ordinal, then the period column where the key reads it. So a key whose variable
/// moves from one column to another (a rename between deliveries) is one list per
/// column, never a composite of both. Identical lists in one table are one.
// simplify: the census checks each list over the whole object, rows of the days other
// columns supply included; scope the check by period if those false nulls or
// duplicates show up.
fn keys(db: &Connection, table: i64) -> Result<Vec<Vec<KeyColumn>>> {
    let (stored, period): (String, Option<(String, bool)>) = db.query_row(
        "SELECT t.key_requirements,c.name,c.lopnr FROM holding_table t
         LEFT JOIN holding_column c ON c.id=t.period_column_id WHERE t.id=?",
        [table],
        |r| {
            let name: Option<String> = r.get(1)?;
            Ok((r.get(0)?, name.zip(r.get::<_, Option<bool>>(2)?)))
        },
    )?;
    let stored: Vec<Value> = serde_json::from_str(&stored)?;
    let mut mapped = db.prepare(
        "SELECT c.ordinal,c.name,c.lopnr,m.start,m.end FROM holding_column c
         JOIN holding_mapping m ON m.column_id=c.id
         WHERE c.holding_id=?1 AND m.variable_pid=?2",
    )?;
    let mut out: Vec<Vec<KeyColumn>> = Vec::new();
    for key in stored.iter().filter(|k| k["hold"].is_null()) {
        let scope = key["period"]
            .as_str()
            .map(super::compile::periods)
            .transpose()?;
        // (variable position, ordinal, column, the days it supplies the key).
        let mut supplied: Vec<(usize, i64, KeyColumn, Span)> = Vec::new();
        for (position, variable) in reg_core::placement::key_variables(key).iter().enumerate() {
            for row in mapped.query_map(rusqlite::params![table, variable], |r| {
                Ok((
                    r.get::<_, i64>(0)?,
                    KeyColumn {
                        name: r.get(1)?,
                        lopnr: r.get(2)?,
                    },
                    (r.get::<_, i64>(3)?, r.get::<_, i64>(4)?),
                ))
            })? {
                let (ordinal, column, span) = row?;
                let spans = match &scope {
                    Some(scope) => days::overlap(&[span], scope),
                    None => vec![span],
                };
                for span in spans {
                    supplied.push((position, ordinal, column.clone(), span));
                }
            }
        }
        supplied.sort_by_key(|s| (s.0, s.1));
        let bounds: BTreeSet<i64> = supplied.iter().flat_map(|s| [s.3.0, s.3.1]).collect();
        let bounds: Vec<i64> = bounds.into_iter().collect();
        for stretch in bounds.windows(2) {
            let mut columns: Vec<KeyColumn> = Vec::new();
            for (_, _, column, span) in &supplied {
                if span.0 <= stretch[0] && stretch[1] <= span.1 && !columns.contains(column) {
                    columns.push(column.clone());
                }
            }
            if columns.is_empty() {
                continue;
            }
            if reg_core::placement::key_reads_period_column(key)
                && let Some((name, lopnr)) = &period
            {
                let column = KeyColumn {
                    name: name.clone(),
                    lopnr: *lopnr,
                };
                if !columns.contains(&column) {
                    columns.push(column);
                }
            }
            if !out.contains(&columns) {
                out.push(columns);
            }
        }
    }
    Ok(out)
}

fn key_json(columns: &[KeyColumn]) -> Value {
    columns
        .iter()
        .map(|c| json!({"name": c.name, "lopnr": c.lopnr}))
        .collect()
}

/// The census settings lists, by build report key: `census_keys`, `census_periods`,
/// `census_lopnr` and `census_packed`, in the shapes of `census.keys`, `census.periods`,
/// `census.lopnr` and `census.packed` in `extract-config.json`, so the coordinator copies
/// them in. The last two are the marked columns, the only ones the census profiles as
/// keys or packed codes.
pub(super) fn settings(db: &Connection) -> Result<Vec<(&'static str, Value)>> {
    let mut keys_out = Vec::new();
    let mut periods = Vec::new();
    for table in held(db)? {
        for columns in keys(db, table.id)? {
            keys_out.push(json!({
                "schema": table.schema,
                "table": table.table,
                "columns": key_json(&columns),
            }));
        }
        if let (Some((column, encoding)), Some(_)) = (&table.period, &table.delivery) {
            periods.push(json!({
                "schema": table.schema,
                "table": table.table,
                "column": column,
                "encoding": encoding,
            }));
        }
    }
    let marked = |sql: &str| -> Result<Vec<Value>> {
        rows(db, sql, [], |r| {
            let mut item = json!({"schema": r.get::<_, String>(0)?, "table": r.get::<_, String>(1)?, "column": r.get::<_, String>(2)?});
            if let Some(separator) = r.get::<_, Option<String>>(3)? {
                item["separator"] = json!(separator);
            }
            Ok(item)
        })
    };
    let lopnr = marked(
        "SELECT t.schema_name,t.physical_name,c.name,NULL FROM holding_column c
         JOIN holding_table t ON t.id=c.holding_id WHERE c.lopnr
         ORDER BY t.schema_name,t.physical_name,c.ordinal",
    )?;
    let packed = marked(
        "SELECT t.schema_name,t.physical_name,c.name,c.packed FROM holding_column c
         JOIN holding_table t ON t.id=c.holding_id WHERE c.packed IS NOT NULL
         ORDER BY t.schema_name,t.physical_name,c.ordinal",
    )?;
    Ok(vec![
        ("census_keys", Value::Array(keys_out)),
        ("census_periods", Value::Array(periods)),
        ("census_lopnr", Value::Array(lopnr)),
        ("census_packed", Value::Array(packed)),
    ])
}

/// The years an authored delivery touches.
fn delivery_years(delivery: &str) -> Result<BTreeSet<i32>> {
    let mut years = BTreeSet::new();
    for (lo, hi) in super::compile::bounds(delivery)? {
        let year = |iso: &str| iso.get(..4).and_then(|y| y.parse::<i32>().ok());
        let (Some(lo), Some(hi)) = (year(&lo), year(&hi)) else {
            return Err("inventory_window_invalid: invalid period spelling".into());
        };
        years.extend(lo..=hi);
    }
    Ok(years)
}

/// Years rendered in the delivery grammar, consecutive years as one range.
fn render_years(years: &BTreeSet<i32>) -> String {
    reg_core::render(&reg_core::merge(
        years
            .iter()
            .map(|y| (format!("{y:04}-01-01"), format!("{y:04}-12-31")))
            .collect(),
    ))
}

/// The census worklist for the build report (ruling 5: proposals for a reviewed steward
/// PR, never applied), in table then column order. No `[[lopnr]]` or `[[packed]]`
/// proposal: the census profiles only the columns those entries already mark
/// (maintainer 2026-12-07), and which columns are keys is the catalog's identifier flag.
pub(super) fn worklist(db: &Connection, admitted: &Admitted) -> Result<Value> {
    let census = &admitted.census;
    let mut out: BTreeMap<&str, Vec<Value>> =
        ["period_encoding", "delivery", "row_keys", "coverage"]
            .into_iter()
            .map(|k| (k, Vec::new()))
            .collect();
    let mut push = |list: &'static str, item: Value| out.get_mut(list).expect("list").push(item);
    for table in held(db)? {
        let at = json!({"schema": table.schema, "table": table.table});
        let with = |extra: Value| {
            let mut item = at.clone();
            item.as_object_mut()
                .expect("object")
                .extend(extra.as_object().expect("object").clone());
            item
        };
        let Some(object) = census
            .objects
            .get(&(table.schema.clone(), table.table.clone()))
        else {
            push("coverage", with(json!({"kind": "object_missing"})));
            continue;
        };
        if !object.ok {
            push("coverage", with(json!({"kind": "object_failed"})));
            continue;
        }
        let columns: Vec<(String, bool, Option<String>)> = rows(
            db,
            "SELECT name,lopnr,packed FROM holding_column WHERE holding_id=? ORDER BY ordinal",
            [table.id],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
        )?;
        for (name, lopnr, packed) in &columns {
            let Some(measures) = object.columns.get(name) else {
                push(
                    "coverage",
                    with(json!({"kind": "column_missing", "column": name})),
                );
                continue;
            };
            let count = |m: &str| measures.get(m).copied();
            // A packed column without its separator's `empty_token` has no evidence
            // either way: a separator the census does not profile, or a census mapped
            // from another source that lacks the measure.
            if let Some(separator) = packed
                && separator_name(Some(separator))
                    .is_none_or(|n| count(&format!("empty_token:{n}")).is_none())
            {
                push(
                    "coverage",
                    with(json!({"kind": "separator_unprofiled", "column": name})),
                );
            }
            // Likewise a marked key without `not_bigint`, which census.R counts on every
            // storage it profiles as a key: it is not in the census settings' `lopnr`.
            if *lopnr && count("not_bigint").is_none() {
                push(
                    "coverage",
                    with(json!({"kind": "lopnr_unprofiled", "column": name})),
                );
            }
        }
        if let Some((column, encoding)) = &table.period
            && let Some(measures) = object.columns.get(column)
        {
            period_items(&table, column, encoding, measures, &mut push, &with)?;
        }
        for key in keys(db, table.id)? {
            match object.keys.get(&key) {
                None => push(
                    "coverage",
                    with(json!({"kind": "key_unchecked", "columns": key_json(&key)})),
                ),
                Some(&(duplicate_rows, key_nulls)) if duplicate_rows > 0 || key_nulls > 0 => push(
                    "row_keys",
                    with(json!({
                        "columns": key_json(&key),
                        "duplicate_rows": duplicate_rows,
                        "key_nulls": key_nulls,
                    })),
                ),
                Some(_) => {}
            }
        }
    }
    let mut report = serde_json::Map::new();
    report.insert("delivery_label".into(), json!(census.delivery));
    report.insert("database".into(), json!(census.database));
    for (list, items) in out {
        report.insert(list.into(), Value::Array(items));
    }
    Ok(Value::Object(report))
}

/// A declared period column's encoding proposal, its delivery years and their coverage.
fn period_items(
    table: &Held,
    column: &str,
    encoding: &str,
    measures: &BTreeMap<String, u64>,
    push: &mut impl FnMut(&'static str, Value),
    with: &impl Fn(Value) -> Value,
) -> Result<()> {
    let count = |m: &str| measures.get(m).copied();
    if count(&format!("not_read:{encoding}")).is_some_and(|n| n > 0) {
        // `extract.R` reads any whole number as a year, so `year` also needs the shape.
        let proposed = ENCODINGS.iter().find(|&&e| {
            e != encoding
                && count(&format!("not_read:{e}")) == Some(0)
                && (e != "year" || count("not_year4") == Some(0))
        });
        push(
            "period_encoding",
            with(json!({"column": column, "encoding": encoding, "proposed": proposed})),
        );
    }
    let prefix = format!("year:{encoding}:");
    let years: BTreeSet<i32> = measures
        .iter()
        .filter(|(_, n)| **n > 0)
        .filter_map(|(m, _)| m.strip_prefix(&prefix)?.parse().ok())
        .collect();
    if years.is_empty() {
        let values = count("values");
        if values != Some(0) {
            // The census counts these failures on its period columns only. All values
            // failing and no year under any encoding: the column holds none. Otherwise
            // the census settings' periods list predates the declaration.
            let failed = if encoding == "year" {
                count("not_year4")
            } else {
                count(&format!("not_read:{encoding}"))
            };
            let kind = if failed.is_some()
                && failed == values
                && !measures.keys().any(|m| m.starts_with("year:"))
            {
                "period_holds_no_years"
            } else {
                "period_years_unread"
            };
            push(
                "coverage",
                with(json!({"kind": kind, "column": column, "encoding": encoding})),
            );
        }
        return Ok(());
    }
    // A spell table's period column is the spell start: its years miss the years a
    // spell runs through, so its delivery stays with the documents.
    if let (false, Some(delivery)) = (table.spell, &table.delivery)
        && delivery_years(delivery)? != years
    {
        push(
            "delivery",
            with(json!({"authored": delivery, "proposed": render_years(&years)})),
        );
    }
    Ok(())
}

/// The worklist's counts as one warning line, beside the orderability warnings.
pub(super) fn summary(worklist: &Value) -> String {
    let n = |list: &str| worklist[list].as_array().map_or(0, Vec::len);
    format!(
        "warning: holdings: census worklist: period_encoding {}, delivery {}, row_keys {}, coverage {}",
        n("period_encoding"),
        n("delivery"),
        n("row_keys"),
        n("coverage")
    )
}
