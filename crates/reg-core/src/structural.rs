//! The structural validator of `project_data.json`: every rule checkable from the
//! document alone (`crates/reg-core/DESIGN.md`).
//!
//! It reads the raw JSON tree, not the [`crate::project`] types, because it must
//! report on documents those types cannot hold, and it accumulates every issue rather
//! than stopping at the first. Issues come out in the Python validator's order.
//!
//! Each message is a fixed template filled with the offending values; a quoted value
//! is a string in single quotes, each character but `"` escaped with Rust's
//! `char::escape_debug` (not Python `repr`). The oracle is
//! `crates/reg-core/tests/project/corpus/`, whose cases pin the quoting and these
//! other intentional differences from the retired Python validator:
//!
//! - Periods go through the period grammar, so an int year outside 1900..=2099 is an
//!   `invalid_period`, and list bounds are calendar-exact (February ends on the 28th
//!   in a common year).
//! - FQID segments are exactly `[A-Za-z0-9_-]+`; Python's `$` also let one trailing
//!   newline through.
//! - An int is a JSON integer that fits `i64`.
//!
//! `"_default"` is a period like any other here: whether it fits the table is a catalog
//! rule (`period_default_on_dated_table`).

use std::collections::BTreeMap;

use serde_json::{Map, Value};

use crate::grammar::{Date, PeriodToken, iso};
use crate::manifest::{CODE_ENTRY_MAX, CodeFilter, Encoding, safe_file_name, safe_relative_path};
use crate::project::{
    ColumnType, DateFormat, DecimalMark, ExtractFormat, LineEnd, MissingText, Quote, Separator,
    StatisticsClass, StoredType, StrEnum, TextEncoding, TextExtension, Unit,
};
use crate::special::SpecialValue;
use crate::validation::{IssueLevel, ValidationIssue, ValidationResult};

const PROJECT_REQUIRED: [&str; 6] = [
    "schema_version",
    "regkit_version",
    "catalog",
    "name",
    "extract_format",
    "sources",
];
const PROJECT_OPTIONAL: [&str; 3] = ["panels", "window", "linkage"];
const SOURCE_KEYS: [&str; 9] = [
    "name", "table", "manual", "period", "releases", "unit", "unit_key", "delivery", "bindings",
];
const DELIVERY_KEYS: [&str; 5] = ["path", "file", "files", "layout", "period"];
const DELIVERY_LAYOUT_KEYS: [&str; 9] = [
    "extension",
    "separator",
    "header",
    "encoding",
    "line_end",
    "quote",
    "missing",
    "decimal",
    "date",
];
const DELIVERY_PERIOD_KEYS: [&str; 3] = ["column", "end_column", "encoding"];
const MANUAL_ORIGIN_KEYS: [&str; 2] = ["provider", "register"];
const MANUAL_BINDING_KEYS: [&str; 4] = ["manual", "display_name", "stored", "statistics"];
const MANUAL_COLUMN_KEYS: [&str; 3] = ["column", "type", "codes"];
const MANUAL_CODE_KEYS: [&str; 3] = ["code", "label", "sentinel"];
const MANUAL_STORED_KEYS: [&str; 1] = ["type"];
const STORED_KEYS: [&str; 4] = ["name", "type", "date_encoding", "special_values"];
const SPECIAL_VALUE_KEYS: [&str; 2] = ["code", "label"];
const BINDING_KEYS: [&str; 8] = [
    "variable",
    "follow_successor",
    "type",
    "display_name",
    "classification",
    "filter",
    "stored",
    "statistics",
];
const FILTER_KEYS: [&str; 2] = ["codes", "prefixes"];
const PANEL_KEYS: [&str; 3] = ["panel_id", "members", "comment"];
const WINDOW_KEYS: [&str; 2] = ["from", "to"];
const LINKAGE_KEYS: [&str; 1] = ["database"];

const PERIOD_FORMS: &str =
    "(YYYY, YYYY-MM, YYYY-MM-DD, HTYYYY, VTYYYY, LA<YYYY>, YYYY-Q[1-4], YYYY-H[12])";

/// Run the structural rules over a parsed `project_data.json`. A non-object root is an
/// `invalid_root` issue, never a panic.
#[must_use]
pub fn validate_structural(data: &Value) -> ValidationResult {
    let mut issues = Issues::default();
    match data.as_object() {
        None => issues.error(
            "invalid_root",
            String::new(),
            "project_data.json root must be an object".into(),
        ),
        Some(root) => {
            check_top_level(root, &mut issues);
            check_window(get(root, "window"), &mut issues);
            check_linkage(get(root, "linkage"), &mut issues);
            check_sources(get(root, "sources"), &mut issues);
            check_panels(get(root, "panels"), get(root, "sources"), &mut issues);
        }
    }
    ValidationResult { issues: issues.0 }
}

#[derive(Default)]
struct Issues(Vec<ValidationIssue>);

impl Issues {
    fn error(&mut self, code: &'static str, path: String, message: String) {
        self.0.push(ValidationIssue {
            level: IssueLevel::Error,
            code,
            path,
            message,
            successor_fqid: None,
        });
    }
}

/// `key`'s value unless absent or `null` (Python's `dict.get(key) is None`).
fn get<'a>(map: &'a Map<String, Value>, key: &str) -> Option<&'a Value> {
    map.get(key).filter(|v| !v.is_null())
}

/// A string quoted for a message (see the module documentation); exported as
/// [`crate::quote`] for the semantic layer's messages.
#[must_use]
pub fn q(s: &str) -> String {
    let mut quoted = String::from("'");
    for c in s.chars() {
        if c == '"' {
            quoted.push(c);
        } else {
            quoted.extend(c.escape_debug());
        }
    }
    quoted.push('\'');
    quoted
}

/// Strings quoted for a message as a list: `['a', 'b']`.
pub fn quoted_list<'a>(items: impl IntoIterator<Item = &'a str>) -> String {
    let items: Vec<String> = items.into_iter().map(q).collect();
    format!("[{}]", items.join(", "))
}

/// The allowed values of a closed enum, sorted, for a message.
fn allowed(values: impl IntoIterator<Item = &'static str>) -> String {
    let mut values: Vec<&str> = values.into_iter().collect();
    values.sort_unstable();
    quoted_list(values)
}

/// An RFC 6901 reference token.
fn jp_escape(token: &str) -> String {
    token.replace('~', "~0").replace('/', "~1")
}

/// An int: a JSON integer that fits `i64` (never a bool or a float).
fn int(v: &Value) -> Option<i64> {
    v.as_i64()
}

fn check_unexpected_keys(
    map: &Map<String, Value>,
    allowed: &[&str],
    base: &str,
    label: &str,
    issues: &mut Issues,
) {
    // `serde_json::Map` iterates in key order, as Python's `sorted(...)` does.
    for key in map.keys().filter(|k| !allowed.contains(&k.as_str())) {
        issues.error(
            "unexpected_field",
            format!("{base}/{}", jp_escape(key)),
            format!("unexpected key {} on {label}", q(key)),
        );
    }
}

/// `field`'s value if present and not `null`; otherwise reports
/// `missing_required_field` or `invalid_field_type`.
fn required<'a>(
    map: &'a Map<String, Value>,
    field: &str,
    base: &str,
    label: &str,
    issues: &mut Issues,
) -> Option<&'a Value> {
    match map.get(field) {
        None => {
            issues.error(
                "missing_required_field",
                format!("{base}/{field}"),
                format!("{label} is required"),
            );
            None
        }
        Some(Value::Null) => {
            issues.error(
                "invalid_field_type",
                format!("{base}/{field}"),
                format!("{label} must not be null"),
            );
            None
        }
        Some(v) => Some(v),
    }
}

/// A required field that must be a string.
fn required_string<'a>(
    map: &'a Map<String, Value>,
    field: &str,
    base: &str,
    label: &str,
    issues: &mut Issues,
) -> Option<&'a str> {
    let value = required(map, field, base, label, issues)?;
    let s = value.as_str();
    if s.is_none() {
        issues.error(
            "invalid_field_type",
            format!("{base}/{field}"),
            format!("{label} must be a string"),
        );
    }
    s
}

/// An optional field that, when present and not `null`, must be a string.
fn optional_string(
    map: &Map<String, Value>,
    field: &str,
    base: &str,
    label: &str,
    issues: &mut Issues,
) {
    if get(map, field).is_some_and(|v| !v.is_string()) {
        issues.error(
            "invalid_field_type",
            format!("{base}/{field}"),
            format!("{label} must be a string"),
        );
    }
}

// --- FQIDs --------------------------------------------------------------

// Not `grammar::Fqid`: its slugs are lowercase kebab-case, while the frozen corpus
// accepts underscores and the reserved `_default` (`hush_type`, `.../_default`).

fn fqid_segment(s: &str) -> bool {
    !s.is_empty()
        && s.bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'_' || b == b'-')
}

/// `<provider>/<register>/<name>`, the provider neither `class` nor `set`.
fn three_part(s: &str) -> Option<Vec<&str>> {
    let segs: Vec<&str> = s.split('/').collect();
    (segs.len() == 3 && !matches!(segs[0], "class" | "set") && segs.iter().all(|s| fqid_segment(s)))
        .then_some(segs)
}

/// A table's public id: `<provider>/<register>` or `<provider>/<register>/<table>`,
/// the provider neither `class` nor `set`.
fn table_parts(s: &str) -> Option<Vec<&str>> {
    let segs: Vec<&str> = s.split('/').collect();
    ((2..=3).contains(&segs.len())
        && !matches!(segs[0], "class" | "set")
        && segs.iter().all(|s| fqid_segment(s)))
    .then_some(segs)
}

fn classification_fqid(s: &str) -> bool {
    let segs: Vec<&str> = s.split('/').collect();
    segs.len() == 3 && segs[0] == "class" && segs.iter().all(|s| fqid_segment(s))
}

// --- Periods ------------------------------------------------------------

/// A period endpoint: an int year or a period-token string, through the grammar.
fn endpoint(v: &Value) -> Option<PeriodToken> {
    match v {
        Value::Number(_) => PeriodToken::parse(&int(v)?.to_string()),
        Value::String(s) => PeriodToken::parse(s),
        _ => None,
    }
}

/// A `{"from", "to"}` object with valid endpoints, as its first and last day.
fn period_range(v: &Value) -> Option<(Date, Date)> {
    let map = v.as_object()?;
    if map.len() != 2 {
        return None;
    }
    let from = endpoint(map.get("from")?)?;
    let to = endpoint(map.get("to")?)?;
    Some((from.bounds().0, to.bounds().1))
}

/// One segment of a source period (an endpoint or a range; not a nested list), as its
/// first and last day.
fn segment(v: &Value) -> Option<(Date, Date)> {
    endpoint(v)
        .map(PeriodToken::bounds)
        .or_else(|| period_range(v))
}

/// The structural rules of one `Source.period` on its own, with paths relative to
/// the period (`""`, `/0`): what the project check applies at
/// `/sources/<i>/period`. [`crate::project::SourcePeriod::from_value`] runs it.
#[must_use]
pub(crate) fn validate_source_period(period: &Value) -> ValidationResult {
    let mut issues = Issues::default();
    check_period(period, String::new(), &mut issues);
    ValidationResult { issues: issues.0 }
}

fn check_period(period: &Value, path: String, issues: &mut Issues) {
    if period == "_default" || endpoint(period).is_some() {
        return;
    }
    let message = match period {
        Value::Number(_) if int(period).is_some() => {
            format!("period year {period} must be from 1900 to 2099")
        }
        Value::String(s) => format!(
            "period string {} must match a period grammar form {PERIOD_FORMS}",
            q(s)
        ),
        Value::Object(_) if period_range(period).is_some() => return,
        Value::Object(_) => "period object must be {'from': ..., 'to': ...} with int or \
                             period-token endpoints"
            .into(),
        Value::Array(list) => return check_period_list(list, &path, issues),
        _ => "period must be an int, a period-token string, a {'from','to'} range object, \
              or a list of those segment forms"
            .into(),
    };
    issues.error("invalid_period", path, message);
}

/// The list form (an interrupted series): non-empty, every member a segment, each
/// member not inverted, members sorted ascending and not overlapping (adjacent is
/// fine).
fn check_period_list(list: &[Value], path: &str, issues: &mut Issues) {
    if list.is_empty() {
        issues.error(
            "invalid_period",
            path.to_owned(),
            "period list must be non-empty (a list period is an interrupted series of segments)"
                .into(),
        );
        return;
    }
    let bounds: Vec<Option<(Date, Date)>> = list.iter().map(segment).collect();
    for (i, b) in bounds.iter().enumerate() {
        if b.is_none() {
            issues.error(
                "invalid_period",
                format!("{path}/{i}"),
                "period list member must be an int year, a period-token string, or a \
                 {'from','to'} range object (a nested list is not a segment)"
                    .into(),
            );
        }
    }
    // Ordering needs every member valid; the issues above already fail the document.
    let Some(bounds) = bounds.into_iter().collect::<Option<Vec<_>>>() else {
        return;
    };
    let mut inverted = false;
    for (i, &(lo, hi)) in bounds.iter().enumerate() {
        if lo > hi {
            inverted = true;
            issues.error(
                "invalid_period",
                format!("{path}/{i}"),
                format!(
                    "period list member {i} is an inverted range (starts {}, ends {})",
                    iso(lo),
                    iso(hi)
                ),
            );
        }
    }
    if inverted {
        return;
    }
    for (i, pair) in bounds.windows(2).enumerate() {
        let ((prev_lo, prev_hi), (lo, _)) = (pair[0], pair[1]);
        let (prev, i) = (i, i + 1);
        let message = if lo < prev_lo {
            format!(
                "period list members must be sorted ascending: member {i} starts {}, before \
                 member {prev} ({})",
                iso(lo),
                iso(prev_lo)
            )
        } else if lo <= prev_hi {
            format!(
                "period list members must not overlap: member {i} starts {}, inside member \
                 {prev} (ends {})",
                iso(lo),
                iso(prev_hi)
            )
        } else {
            continue;
        };
        issues.error("invalid_period", format!("{path}/{i}"), message);
    }
}

// --- Top level ----------------------------------------------------------

fn check_top_level(root: &Map<String, Value>, issues: &mut Issues) {
    let keys: Vec<&str> = PROJECT_REQUIRED
        .into_iter()
        .chain(PROJECT_OPTIONAL)
        .collect();
    check_unexpected_keys(root, &keys, "", "project root", issues);
    for field in PROJECT_REQUIRED {
        match root.get(field) {
            None => issues.error(
                "missing_required_field",
                format!("/{field}"),
                format!("required top-level field {} is missing", q(field)),
            ),
            Some(Value::Null) => issues.error(
                "invalid_field_type",
                format!("/{field}"),
                format!("{field} must not be null"),
            ),
            Some(_) => {}
        }
    }
    for field in PROJECT_OPTIONAL {
        if root.get(field) == Some(&Value::Null) {
            issues.error(
                "invalid_field_type",
                format!("/{field}"),
                format!("{field} must not be null when present"),
            );
        }
    }
    for field in [
        "schema_version",
        "regkit_version",
        "catalog",
        "name",
        "extract_format",
    ] {
        if get(root, field).is_some_and(|v| !v.is_string()) {
            issues.error(
                "invalid_field_type",
                format!("/{field}"),
                format!("{field} must be a string"),
            );
        }
    }
    // `global` is itself a slug. reg-core keeps no list of stewards: whether the id is
    // the serving catalog's is `catalog_mismatch`, in reg-catalog.
    if let Some(catalog) = get(root, "catalog").and_then(Value::as_str)
        && !crate::is_slug(catalog)
    {
        issues.error(
            "invalid_slug",
            "/catalog".into(),
            format!(
                "catalog must be 'global' or a steward id (a lowercase slug); got {}",
                q(catalog)
            ),
        );
    }
    if let Some(format) = get(root, "extract_format").and_then(Value::as_str)
        && ExtractFormat::parse(format).is_none()
    {
        issues.error(
            "invalid_enum_value",
            "/extract_format".into(),
            format!(
                "extract_format must be one of {}; got {}",
                allowed(ExtractFormat::ALL.iter().map(|v| v.as_str())),
                q(format)
            ),
        );
    }
}

/// The optional `linkage`: a closed `{"database": <string>}`. Whether the database is
/// one of the steward's is a holdings rule (`database_unknown`).
fn check_linkage(linkage: Option<&Value>, issues: &mut Issues) {
    let Some(linkage) = linkage else { return };
    let Some(map) = linkage.as_object() else {
        issues.error(
            "invalid_field_type",
            "/linkage".into(),
            "linkage must be an object {'database': <id>}".into(),
        );
        return;
    };
    check_unexpected_keys(map, &LINKAGE_KEYS, "/linkage", "linkage", issues);
    required_string(map, "database", "/linkage", "linkage 'database'", issues);
}

/// The optional study window: a closed `{"from", "to"}` of int years, `to >= from`.
fn check_window(window: Option<&Value>, issues: &mut Issues) {
    let Some(window) = window else { return };
    let Some(map) = window.as_object() else {
        issues.error(
            "invalid_field_type",
            "/window".into(),
            "window must be an object {'from': <year>, 'to': <year>}".into(),
        );
        return;
    };
    check_unexpected_keys(map, &WINDOW_KEYS, "/window", "window", issues);
    let mut years = [None, None];
    for (year, field) in years.iter_mut().zip(WINDOW_KEYS) {
        let label = format!("window {}", q(field));
        let Some(value) = required(map, field, "/window", &label, issues) else {
            continue;
        };
        *year = int(value);
        if year.is_none() {
            issues.error(
                "invalid_field_type",
                format!("/window/{field}"),
                format!("{label} must be an integer year"),
            );
        }
    }
    if let [Some(from), Some(to)] = years
        && to < from
    {
        issues.error(
            "invalid_window",
            "/window".into(),
            format!("window 'to' ({to}) must be >= 'from' ({from})"),
        );
    }
}

// --- Sources ------------------------------------------------------------

fn check_sources(sources: Option<&Value>, issues: &mut Issues) {
    let Some(sources) = sources else { return };
    let Some(sources) = sources.as_array() else {
        issues.error(
            "invalid_field_type",
            "/sources".into(),
            "sources must be an array".into(),
        );
        return;
    };
    let mut names: Vec<(&str, usize)> = Vec::new();
    for (i, source) in sources.iter().enumerate() {
        let base = format!("/sources/{i}");
        match source.as_object() {
            Some(source) => check_source(source, &base, i, &mut names, issues),
            None => issues.error(
                "invalid_field_type",
                base,
                "source must be an object".into(),
            ),
        }
    }
}

#[allow(clippy::too_many_lines)]
fn check_source<'a>(
    source: &'a Map<String, Value>,
    base: &str,
    index: usize,
    names: &mut Vec<(&'a str, usize)>,
    issues: &mut Issues,
) {
    check_unexpected_keys(source, &SOURCE_KEYS, base, "source", issues);
    if let Some(name) = required_string(source, "name", base, "source 'name'", issues) {
        match names.iter().find(|(n, _)| *n == name) {
            Some((_, first)) => issues.error(
                "duplicate_source_name",
                format!("{base}/name"),
                format!("source name {} duplicates /sources/{first}", q(name)),
            ),
            None => names.push((name, index)),
        }
    }

    // A catalog source names a `table`, a manual one carries `manual`: by key, so an
    // explicit `null` counts as present and can never reach a type neither variant reads.
    let kind = match (source.contains_key("table"), source.contains_key("manual")) {
        (true, false) => Some(Kind::Catalog),
        (false, true) => Some(Kind::Manual),
        (both, _) => {
            issues.error(
                "source_kind",
                base.to_owned(),
                if both {
                    "source has both 'table' and 'manual': a source is a catalog table or \
                     entered by hand, not both"
                } else {
                    "source needs 'table' (a catalog table) or 'manual' (data the catalog \
                     does not document, entered by hand)"
                }
                .into(),
            );
            None
        }
    };

    // The table's provider/register prefix scopes every binding FQID.
    let mut parts = None;
    match kind {
        Some(Kind::Catalog) => {
            let table = required_string(source, "table", base, "source 'table'", issues);
            parts = table.and_then(table_parts);
            if let (Some(table), None) = (table, &parts) {
                issues.error(
                    "invalid_fqid",
                    format!("{base}/table"),
                    format!(
                        "table must be a 2- or 3-part public id <provider>/<register>[/<table>]; got {}",
                        q(table)
                    ),
                );
            }
        }
        Some(Kind::Manual) => check_manual_origin(source, base, issues),
        None => {}
    }

    let mut period_timeless = None;
    if let Some(period) = required(source, "period", base, "source 'period'", issues) {
        let before = issues.0.len();
        check_period(period, format!("{base}/period"), issues);
        if issues.0.len() == before {
            period_timeless = Some(period == "_default");
        }
    }
    if let Some(releases) = source.get("releases") {
        if kind == Some(Kind::Manual) {
            issues.error(
                "unexpected_field",
                format!("{base}/releases"),
                "a source entered by hand has no catalog releases to name".into(),
            );
        } else {
            check_releases(releases, &format!("{base}/releases"), issues);
        }
    }
    check_unit(source, base, issues);
    if let Some(delivery) = source.get("delivery") {
        check_delivery(
            delivery,
            &format!("{base}/delivery"),
            period_timeless,
            issues,
        );
    }

    let Some(bindings) = required(source, "bindings", base, "source 'bindings'", issues) else {
        return;
    };
    let Some(bindings) = bindings.as_array() else {
        issues.error(
            "invalid_field_type",
            format!("{base}/bindings"),
            "source 'bindings' must be an array".into(),
        );
        return;
    };
    if bindings.is_empty() {
        issues.error(
            "empty_bindings",
            format!("{base}/bindings"),
            "source must have at least one column".into(),
        );
        return;
    }
    let prefix = parts.as_ref().map(|p| &p[..2]);
    let mut display_names: Vec<(&str, String)> = Vec::new();
    let mut columns: Vec<(&str, String)> = Vec::new();
    let mut catalog_bindings = 0;
    let mut filtered: Option<String> = None;
    for (j, binding) in bindings.iter().enumerate() {
        let binding_base = format!("{base}/bindings/{j}");
        let Some(binding) = binding.as_object() else {
            issues.error(
                "invalid_field_type",
                binding_base,
                "binding must be an object".into(),
            );
            continue;
        };
        match (
            binding.contains_key("variable"),
            binding.contains_key("manual"),
        ) {
            (true, true) => issues.error(
                "binding_kind",
                binding_base.clone(),
                "binding has both 'variable' and 'manual': a column is a catalog variable \
                 or entered by hand, not both"
                    .into(),
            ),
            (false, false) => issues.error(
                "binding_kind",
                binding_base.clone(),
                "binding needs 'variable' (a catalog variable) or 'manual' (a column the \
                 catalog does not document, entered by hand)"
                    .into(),
            ),
            (true, false) if kind == Some(Kind::Manual) => issues.error(
                "binding_kind",
                format!("{binding_base}/variable"),
                "a source entered by hand holds only columns entered by hand: a catalog \
                 variable needs a source with its 'table'"
                    .into(),
            ),
            (true, false) => {
                catalog_bindings += 1;
                check_binding(binding, &binding_base, prefix, issues);
                if binding.contains_key("filter") {
                    match &filtered {
                        Some(first) => issues.error(
                            "filter_multiple",
                            format!("{binding_base}/filter"),
                            format!(
                                "a source filters rows by one variable only; {first} already \
                                 has a filter"
                            ),
                        ),
                        None => filtered = Some(binding_base.clone()),
                    }
                }
            }
            (false, true) => {
                if let Some(column) = check_manual_binding(binding, &binding_base, issues) {
                    let path = format!("{binding_base}/manual/column");
                    match columns
                        .iter()
                        .find(|(c, _)| crate::fold_identity(c) == crate::fold_identity(column))
                    {
                        Some((_, prior)) => issues.error(
                            "duplicate_manual_column",
                            path,
                            format!("column {} duplicates the one at {prior}", q(column)),
                        ),
                        None => columns.push((column, path)),
                    }
                }
            }
        }
        let Some(dn) = binding.get("display_name").and_then(Value::as_str) else {
            continue;
        };
        let path = format!("{binding_base}/display_name");
        match display_names.iter().find(|(n, _)| *n == dn) {
            Some((_, prior)) => issues.error(
                "display_name_collision",
                path,
                format!("display_name {} duplicates the one at {prior}", q(dn)),
            ),
            None => display_names.push((dn, path)),
        }
    }
    // Every binding an object of one kind, all of them by hand: the source has no catalog
    // column, so nothing would check its period or give it row keys and a file.
    let all_manual = bindings.iter().all(|b| {
        b.as_object()
            .is_some_and(|b| b.contains_key("manual") && !b.contains_key("variable"))
    });
    if kind == Some(Kind::Catalog) && catalog_bindings == 0 && all_manual {
        issues.error(
            "catalog_source_unbound",
            format!("{base}/bindings"),
            "a catalog source needs at least one catalog variable; a source whose columns \
             are all entered by hand is a manual source (replace 'table' with 'manual')"
                .into(),
        );
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Kind {
    Catalog,
    Manual,
}

/// A required string field that must also be non-blank.
fn non_blank<'a>(
    map: &'a Map<String, Value>,
    field: &str,
    base: &str,
    label: &str,
    issues: &mut Issues,
) -> Option<&'a str> {
    let value = required_string(map, field, base, label, issues)?;
    if value.trim().is_empty() {
        issues.error(
            "invalid_field_type",
            format!("{base}/{field}"),
            format!("{label} must be a non-blank string"),
        );
        return None;
    }
    Some(value)
}

/// A catalog source's `releases`: a non-empty array of non-blank release names, each
/// once under the identity fold, as the order check matches a name folded when no name
/// matches exactly.
/// simplify: the catalog keeps primary release names distinct exactly (check 9c), not
/// folded, so a table with two names that differ only in case could not name both; none
/// does on 0.86.0. Fold check 9c if one appears.
fn check_releases(releases: &Value, rbase: &str, issues: &mut Issues) {
    let Some(names) = releases.as_array().filter(|r| !r.is_empty()) else {
        issues.error(
            "invalid_field_type",
            rbase.into(),
            "source 'releases' must be a non-empty array of release names".into(),
        );
        return;
    };
    let mut seen: Vec<(String, usize)> = Vec::new();
    for (k, name) in names.iter().enumerate() {
        let Some(name) = name.as_str().filter(|n| !n.trim().is_empty()) else {
            issues.error(
                "invalid_field_type",
                format!("{rbase}/{k}"),
                "a release name must be a non-blank string".into(),
            );
            continue;
        };
        let folded = crate::fold_identity(name);
        match seen.iter().find(|(f, _)| *f == folded) {
            Some((_, first)) => issues.error(
                "duplicate_release",
                format!("{rbase}/{k}"),
                format!("release {} duplicates {rbase}/{first}", q(name)),
            ),
            None => seen.push((folded, k)),
        }
    }
}

/// A manual source's closed `{"provider", "register"}`: free-text names, not ids.
fn check_manual_origin(source: &Map<String, Value>, base: &str, issues: &mut Issues) {
    let Some(manual) = required(source, "manual", base, "source 'manual'", issues) else {
        return;
    };
    let mbase = format!("{base}/manual");
    let Some(manual) = manual.as_object() else {
        issues.error(
            "invalid_field_type",
            mbase,
            "source 'manual' must be an object {'provider': <name>, 'register': <name>}".into(),
        );
        return;
    };
    check_unexpected_keys(
        manual,
        &MANUAL_ORIGIN_KEYS,
        &mbase,
        "source 'manual'",
        issues,
    );
    for field in MANUAL_ORIGIN_KEYS {
        non_blank(
            manual,
            field,
            &mbase,
            &format!("source manual {}", q(field)),
            issues,
        );
    }
}

/// A manual binding: a closed `{manual, display_name}` whose `manual` is a closed
/// `{column, type, codes}`. The column name, when it is a non-blank string.
fn check_manual_binding<'a>(
    binding: &'a Map<String, Value>,
    base: &str,
    issues: &mut Issues,
) -> Option<&'a str> {
    // `follow_successor`, `classification` and the binding `type` name catalog facts,
    // so they are unknown keys here, `null` included.
    check_unexpected_keys(
        binding,
        &MANUAL_BINDING_KEYS,
        base,
        "manual binding",
        issues,
    );
    optional_string(
        binding,
        "display_name",
        base,
        "binding 'display_name'",
        issues,
    );
    let manual = required(binding, "manual", base, "binding 'manual'", issues)?;
    let mbase = format!("{base}/manual");
    let Some(manual) = manual.as_object() else {
        issues.error(
            "invalid_field_type",
            mbase,
            "binding 'manual' must be an object {'column': <name>, 'type': <type>, \
             'codes': [...]}"
                .into(),
        );
        return None;
    };
    check_unexpected_keys(
        manual,
        &MANUAL_COLUMN_KEYS,
        &mbase,
        "binding 'manual'",
        issues,
    );
    let column = non_blank(manual, "column", &mbase, "manual 'column'", issues);
    let typ = required_string(manual, "type", &mbase, "manual 'type'", issues);
    if let Some(typ) = typ
        && ColumnType::parse(typ).is_none()
    {
        issues.error(
            "invalid_enum_value",
            format!("{mbase}/type"),
            format!(
                "manual type must be one of {}; got {}",
                allowed(ColumnType::ALL.iter().map(|v| v.as_str())),
                q(typ)
            ),
        );
    }
    if let Some(codes) = manual.get("codes") {
        let identifier = typ == Some(ColumnType::Identifier.as_str());
        check_manual_codes(codes, &format!("{mbase}/codes"), identifier, issues);
    }
    if let Some(stored) = binding.get("stored") {
        check_manual_stored(stored, &format!("{base}/stored"), issues);
    }
    if let Some(statistics) = binding.get("statistics") {
        let identifier = typ == Some(ColumnType::Identifier.as_str());
        check_statistics(
            statistics,
            &format!("{base}/statistics"),
            identifier,
            issues,
        );
    }
    column
}

/// Optional closed `unit` and `unit_key` on a source.
fn check_unit(source: &Map<String, Value>, base: &str, issues: &mut Issues) {
    let has_unit = match source.get("unit") {
        None => false,
        Some(Value::Null) => {
            issues.error(
                "invalid_field_type",
                format!("{base}/unit"),
                "source 'unit' must not be null when present".into(),
            );
            false
        }
        Some(Value::String(u)) => {
            if Unit::parse(u).is_none() {
                issues.error(
                    "invalid_enum_value",
                    format!("{base}/unit"),
                    format!(
                        "source unit must be one of {}; got {}",
                        allowed(Unit::ALL.iter().map(|v| v.as_str())),
                        q(u)
                    ),
                );
                false
            } else {
                true
            }
        }
        Some(_) => {
            issues.error(
                "invalid_field_type",
                format!("{base}/unit"),
                "source 'unit' must be a string".into(),
            );
            false
        }
    };
    match source.get("unit_key") {
        None => {}
        Some(Value::Null) => issues.error(
            "invalid_field_type",
            format!("{base}/unit_key"),
            "source 'unit_key' must not be null when present".into(),
        ),
        Some(Value::String(k)) if !k.trim().is_empty() => {
            if !has_unit && !source.contains_key("unit") {
                issues.error(
                    "unit_key_without_unit",
                    format!("{base}/unit_key"),
                    "source 'unit_key' requires source 'unit'".into(),
                );
            }
        }
        Some(_) => issues.error(
            "invalid_field_type",
            format!("{base}/unit_key"),
            "source 'unit_key' must be a non-blank string".into(),
        ),
    }
}

/// A source's optional closed `delivery` block: subfolder `path`, `file` stem pattern,
/// per-year `files` map, delimited text `layout`, and `period` columns.
#[allow(clippy::too_many_lines)]
fn check_delivery(
    delivery: &Value,
    dbase: &str,
    period_timeless: Option<bool>,
    issues: &mut Issues,
) {
    let Some(map) = delivery.as_object() else {
        issues.error(
            "invalid_field_type",
            dbase.into(),
            "source 'delivery' must be an object".into(),
        );
        return;
    };
    check_unexpected_keys(map, &DELIVERY_KEYS, dbase, "source 'delivery'", issues);
    if map.is_empty() {
        issues.error(
            "delivery_empty",
            dbase.into(),
            "source 'delivery' needs at least one of 'path', 'file', 'files', 'layout' or 'period'"
                .into(),
        );
        return;
    }
    if let Some(path) = map.get("path") {
        let ppath = format!("{dbase}/path");
        match path.as_str().filter(|s| !s.trim().is_empty()) {
            None => issues.error(
                "invalid_field_type",
                ppath,
                "delivery 'path' must be a non-blank string".into(),
            ),
            Some(s) => {
                if let Err(reason) = safe_relative_path(s) {
                    issues.error(
                        "delivery_path_invalid",
                        ppath,
                        format!("delivery 'path' {} is invalid: {reason}", q(s)),
                    );
                }
            }
        }
    }
    if let Some(file) = map.get("file") {
        let fpath = format!("{dbase}/file");
        match file.as_str().filter(|s| !s.trim().is_empty()) {
            None => issues.error(
                "invalid_field_type",
                fpath,
                "delivery 'file' must be a non-blank string".into(),
            ),
            Some(pattern) => {
                let has_year = pattern.contains("{year}");
                let sample = pattern.replace("{year}", "2020");
                if sample.contains(['{', '}']) {
                    issues.error(
                        "delivery_file_pattern",
                        fpath,
                        "delivery 'file' supports only the '{year}' placeholder".into(),
                    );
                } else if period_timeless == Some(true) && has_year {
                    issues.error(
                        "delivery_file_pattern",
                        fpath,
                        "a timeless source's delivery 'file' must not contain '{year}'".into(),
                    );
                } else if period_timeless == Some(false) && !has_year {
                    issues.error(
                        "delivery_file_pattern",
                        fpath,
                        "a dated source's delivery 'file' must contain '{year}'".into(),
                    );
                } else if let Err(reason) = safe_file_name(&sample) {
                    issues.error(
                        "file_name_invalid",
                        fpath,
                        format!("delivery 'file' {} is invalid: {reason}", q(pattern)),
                    );
                }
            }
        }
    }
    if let Some(files) = map.get("files") {
        let fpath = format!("{dbase}/files");
        match files.as_object().filter(|m| !m.is_empty()) {
            None => issues.error(
                "invalid_field_type",
                fpath,
                "delivery 'files' must be a non-empty object mapping 4-digit years to file names"
                    .into(),
            ),
            Some(entries) => {
                if period_timeless == Some(true) {
                    issues.error(
                        "delivery_file_pattern",
                        fpath.clone(),
                        "a timeless source uses delivery 'file', not delivery 'files'".into(),
                    );
                }
                for (year_key, stem) in entries {
                    let kpath = format!("{fpath}/{}", jp_escape(year_key));
                    if !matches!(PeriodToken::parse(year_key), Some(PeriodToken::Year(_))) {
                        issues.error(
                            "invalid_period",
                            kpath.clone(),
                            format!(
                                "delivery 'files' key {} must be a 4-digit year from 1900 to 2099",
                                q(year_key)
                            ),
                        );
                    }
                    match stem.as_str().filter(|s| !s.trim().is_empty()) {
                        None => issues.error(
                            "invalid_field_type",
                            kpath,
                            "delivery 'files' value must be a non-blank string".into(),
                        ),
                        Some(s) => {
                            if let Err(reason) = safe_file_name(s) {
                                issues.error(
                                    "file_name_invalid",
                                    kpath,
                                    format!("delivery file name {} is invalid: {reason}", q(s)),
                                );
                            }
                        }
                    }
                }
            }
        }
    }
    if let Some(layout) = map.get("layout") {
        check_delivery_layout(layout, &format!("{dbase}/layout"), issues);
    }
    if let Some(period) = map.get("period") {
        check_delivery_period(period, &format!("{dbase}/period"), issues);
    }
}

fn check_optional_enum<T: StrEnum>(
    map: &Map<String, Value>,
    field: &str,
    lbase: &str,
    label: &str,
    issues: &mut Issues,
) -> Option<T> {
    match map.get(field) {
        None => None,
        Some(Value::Null) => {
            issues.error(
                "invalid_field_type",
                format!("{lbase}/{field}"),
                format!("{label} must not be null when present"),
            );
            None
        }
        Some(Value::String(s)) => {
            if let Some(v) = T::parse(s) {
                Some(v)
            } else {
                issues.error(
                    "invalid_enum_value",
                    format!("{lbase}/{field}"),
                    format!(
                        "{label} must be one of {}; got {}",
                        allowed(T::ALL.iter().copied().map(T::as_str)),
                        q(s)
                    ),
                );
                None
            }
        }
        Some(_) => {
            issues.error(
                "invalid_field_type",
                format!("{lbase}/{field}"),
                format!("{label} must be a string"),
            );
            None
        }
    }
}

fn check_delivery_layout(layout: &Value, lbase: &str, issues: &mut Issues) {
    let Some(map) = layout.as_object() else {
        issues.error(
            "invalid_field_type",
            lbase.into(),
            "delivery 'layout' must be an object".into(),
        );
        return;
    };
    check_unexpected_keys(
        map,
        &DELIVERY_LAYOUT_KEYS,
        lbase,
        "delivery 'layout'",
        issues,
    );
    check_optional_enum::<TextExtension>(map, "extension", lbase, "layout 'extension'", issues);
    let sep =
        check_optional_enum::<Separator>(map, "separator", lbase, "layout 'separator'", issues);
    if map.get("header").is_some_and(|v| !v.is_boolean()) {
        issues.error(
            "invalid_field_type",
            format!("{lbase}/header"),
            "layout 'header' must be a boolean".into(),
        );
    }
    check_optional_enum::<TextEncoding>(map, "encoding", lbase, "layout 'encoding'", issues);
    check_optional_enum::<LineEnd>(map, "line_end", lbase, "layout 'line_end'", issues);
    check_optional_enum::<Quote>(map, "quote", lbase, "layout 'quote'", issues);
    check_optional_enum::<MissingText>(map, "missing", lbase, "layout 'missing'", issues);
    let dec = check_optional_enum::<DecimalMark>(map, "decimal", lbase, "layout 'decimal'", issues);
    check_optional_enum::<DateFormat>(map, "date", lbase, "layout 'date'", issues);
    if dec == Some(DecimalMark::Comma) && sep.unwrap_or_default() == Separator::Comma {
        issues.error(
            "layout_decimal_separator",
            lbase.into(),
            "a comma decimal mark cannot be used with a comma separator".into(),
        );
    }
}

fn check_delivery_period(period: &Value, pbase: &str, issues: &mut Issues) {
    let Some(map) = period.as_object() else {
        issues.error(
            "invalid_field_type",
            pbase.into(),
            "delivery 'period' must be an object {'column': <name>, 'end_column': <name>, 'encoding': <encoding>}"
                .into(),
        );
        return;
    };
    check_unexpected_keys(
        map,
        &DELIVERY_PERIOD_KEYS,
        pbase,
        "delivery 'period'",
        issues,
    );
    let col = non_blank(map, "column", pbase, "delivery period 'column'", issues);
    if let Some(end_val) = map.get("end_column") {
        let epath = format!("{pbase}/end_column");
        match end_val.as_str().filter(|s| !s.trim().is_empty()) {
            None => issues.error(
                "invalid_field_type",
                epath,
                "delivery period 'end_column' must be a non-blank string".into(),
            ),
            Some(end_col) => {
                if let Some(col) = col
                    && crate::fold_identity(end_col) == crate::fold_identity(col)
                {
                    issues.error(
                        "delivery_period_same_column",
                        epath,
                        format!(
                            "delivery period 'end_column' {} must differ from 'column' {}",
                            q(end_col),
                            q(col)
                        ),
                    );
                }
            }
        }
    }
    if let Some(enc) = required_string(map, "encoding", pbase, "delivery period 'encoding'", issues)
        && Encoding::parse(enc).is_none()
    {
        issues.error(
            "invalid_enum_value",
            format!("{pbase}/encoding"),
            format!(
                "delivery period encoding must be one of {}; got {}",
                allowed(Encoding::ALL.iter().map(|v| v.as_str())),
                q(enc)
            ),
        );
    }
}

fn check_stored(stored: &Value, sbase: &str, issues: &mut Issues) {
    let Some(map) = stored.as_object() else {
        issues.error(
            "invalid_field_type",
            sbase.into(),
            "binding 'stored' must be an object {'name': <name>, 'type': <stored_type>, \
             'date_encoding': <encoding>, 'special_values': [...]}"
                .into(),
        );
        return;
    };
    check_unexpected_keys(map, &STORED_KEYS, sbase, "binding 'stored'", issues);
    if map.is_empty() {
        issues.error(
            "stored_empty",
            sbase.into(),
            "binding 'stored' needs 'name', 'type', 'date_encoding' or 'special_values'".into(),
        );
        return;
    }
    if let Some(name) = map.get("name")
        && name.as_str().is_none_or(|s| s.trim().is_empty())
    {
        issues.error(
            "invalid_field_type",
            format!("{sbase}/name"),
            "stored 'name' must be a non-blank string".into(),
        );
    }
    check_optional_enum::<StoredType>(map, "type", sbase, "stored 'type'", issues);
    if let Some(value) = map.get("date_encoding")
        && value.as_str().and_then(Encoding::parse).is_none()
    {
        issues.error(
            "invalid_enum_value",
            format!("{sbase}/date_encoding"),
            format!(
                "stored 'date_encoding' must be one of {}",
                allowed(Encoding::ALL.iter().map(|v| v.as_str()))
            ),
        );
    }
    if let Some(values) = map.get("special_values") {
        check_special_values(values, &format!("{sbase}/special_values"), issues);
    }
}

/// A `stored.special_values` list: closed `{code, label}` objects, each code once; empty
/// when the delivery holds none.
fn check_special_values(values: &Value, vbase: &str, issues: &mut Issues) {
    let Some(values) = values.as_array() else {
        issues.error(
            "invalid_field_type",
            vbase.into(),
            "stored 'special_values' must be an array of {'code', 'label'} objects".into(),
        );
        return;
    };
    let mut seen: BTreeMap<&str, usize> = BTreeMap::new();
    for (k, value) in values.iter().enumerate() {
        let kbase = format!("{vbase}/{k}");
        let Some(value) = value.as_object() else {
            issues.error(
                "invalid_field_type",
                kbase,
                "a special value must be an object {'code', 'label'}".into(),
            );
            continue;
        };
        check_unexpected_keys(value, &SPECIAL_VALUE_KEYS, &kbase, "special value", issues);
        optional_string(value, "label", &kbase, "special value 'label'", issues);
        let Some(code) = non_blank(value, "code", &kbase, "special value 'code'", issues) else {
            continue;
        };
        if !SpecialValue::is_code(code) {
            issues.error(
                "invalid_special_value",
                format!("{kbase}/code"),
                format!(
                    "a special value is digits in year-month-day order (0, 99999999, \
                     19000101) or the form YYYYMM00, YYYY0000 or YYYY00; got {}",
                    q(code)
                ),
            );
        } else if let Some(first) = seen.insert(code, k) {
            issues.error(
                "duplicate_code",
                format!("{kbase}/code"),
                format!("code {} duplicates {vbase}/{first}", q(code)),
            );
        }
    }
}

fn check_manual_stored(stored: &Value, sbase: &str, issues: &mut Issues) {
    let Some(map) = stored.as_object() else {
        issues.error(
            "invalid_field_type",
            sbase.into(),
            "binding 'stored' must be an object {'type': <stored_type>}".into(),
        );
        return;
    };
    check_unexpected_keys(
        map,
        &MANUAL_STORED_KEYS,
        sbase,
        "manual binding 'stored'",
        issues,
    );
    if let Some(typ) = required_string(map, "type", sbase, "stored 'type'", issues)
        && StoredType::parse(typ).is_none()
    {
        issues.error(
            "invalid_enum_value",
            format!("{sbase}/type"),
            format!(
                "stored 'type' must be one of {}; got {}",
                allowed(StoredType::ALL.iter().map(|v| v.as_str())),
                q(typ)
            ),
        );
    }
}

fn check_statistics(statistics: &Value, spath: &str, identifier: bool, issues: &mut Issues) {
    match statistics {
        Value::Null => issues.error(
            "invalid_field_type",
            spath.into(),
            "binding 'statistics' must not be null when present".into(),
        ),
        Value::String(s) => {
            if StatisticsClass::parse(s).is_none() {
                issues.error(
                    "invalid_enum_value",
                    spath.into(),
                    format!(
                        "binding statistics must be one of {}; got {}",
                        allowed(StatisticsClass::ALL.iter().map(|v| v.as_str())),
                        q(s)
                    ),
                );
            } else if identifier {
                issues.error(
                    "identifier_statistics",
                    spath.into(),
                    "an identifier column takes no statistics override: its values must not be \
                     exported"
                        .into(),
                );
            }
        }
        _ => issues.error(
            "invalid_field_type",
            spath.into(),
            "binding 'statistics' must be a string".into(),
        ),
    }
}

/// A manual column's `codes`: a non-empty array of closed `{code, label, sentinel}`
/// objects, each code once, and none on an identifier column.
fn check_manual_codes(codes: &Value, cbase: &str, identifier: bool, issues: &mut Issues) {
    let Some(codes) = codes.as_array().filter(|c| !c.is_empty()) else {
        issues.error(
            "invalid_field_type",
            cbase.into(),
            "manual 'codes' must be a non-empty array of {'code', 'label', 'sentinel'} objects"
                .into(),
        );
        return;
    };
    // Codes listed for an identifier would be real ids, and the project leaves MONA.
    if identifier {
        issues.error(
            "identifier_codes",
            cbase.into(),
            "an identifier column lists no codes: they would be real ids, and the project \
             is sent outside MONA"
                .into(),
        );
    }
    let mut seen: Vec<(&str, usize)> = Vec::new();
    for (k, code) in codes.iter().enumerate() {
        let kbase = format!("{cbase}/{k}");
        let Some(code) = code.as_object() else {
            issues.error(
                "invalid_field_type",
                kbase,
                "a manual code must be an object {'code', 'label', 'sentinel'}".into(),
            );
            continue;
        };
        check_unexpected_keys(code, &MANUAL_CODE_KEYS, &kbase, "manual code", issues);
        optional_string(code, "label", &kbase, "code 'label'", issues);
        if get(code, "sentinel").is_some_and(|v| !v.is_boolean()) {
            issues.error(
                "invalid_field_type",
                format!("{kbase}/sentinel"),
                "code 'sentinel' must be a boolean".into(),
            );
        }
        let Some(value) = non_blank(code, "code", &kbase, "code 'code'", issues) else {
            continue;
        };
        match seen.iter().find(|(c, _)| *c == value) {
            Some((_, first)) => issues.error(
                "duplicate_code",
                format!("{kbase}/code"),
                format!("code {} duplicates {cbase}/{first}", q(value)),
            ),
            None => seen.push((value, k)),
        }
    }
}

#[allow(clippy::too_many_lines)]
fn check_binding(
    binding: &Map<String, Value>,
    base: &str,
    prefix: Option<&[&str]>,
    issues: &mut Issues,
) {
    check_unexpected_keys(binding, &BINDING_KEYS, base, "binding", issues);
    if binding
        .get("follow_successor")
        .is_some_and(|value| !value.is_boolean())
    {
        issues.error(
            "invalid_field_type",
            format!("{base}/follow_successor"),
            "follow_successor must be a boolean".into(),
        );
    }
    if let Some(variable) = required_string(binding, "variable", base, "binding 'variable'", issues)
    {
        match three_part(variable) {
            None => issues.error(
                "invalid_fqid",
                format!("{base}/variable"),
                format!(
                    "binding 'variable' must be a 3-segment binding FQID \
                     <provider>/<register>/<slug>; got {}",
                    q(variable)
                ),
            ),
            Some(segs) => {
                if let Some(prefix) = prefix
                    && segs[..2] != *prefix
                {
                    issues.error(
                        "fqid_table_mismatch",
                        format!("{base}/variable"),
                        format!(
                            "binding FQID prefix {} must equal the source table prefix {}",
                            quoted_list(segs[..2].iter().copied()),
                            quoted_list(prefix.iter().copied())
                        ),
                    );
                }
            }
        }
    }

    // The optional catalog type override: absent is the catalog type, `null` is refused
    // like the root's optional fields.
    match binding.get("type") {
        Some(Value::Null) => issues.error(
            "invalid_field_type",
            format!("{base}/type"),
            "binding 'type' must not be null when present".into(),
        ),
        Some(Value::String(typ)) if ColumnType::parse(typ).is_none() => issues.error(
            "invalid_enum_value",
            format!("{base}/type"),
            format!(
                "binding type must be one of {}; got {}",
                allowed(ColumnType::ALL.iter().map(|v| v.as_str())),
                q(typ)
            ),
        ),
        None | Some(Value::String(_)) => {}
        Some(_) => issues.error(
            "invalid_field_type",
            format!("{base}/type"),
            "binding 'type' must be a string".into(),
        ),
    }

    optional_string(
        binding,
        "display_name",
        base,
        "binding 'display_name'",
        issues,
    );

    match get(binding, "classification") {
        None => {}
        Some(Value::String(pin)) if classification_fqid(pin) => {}
        Some(Value::String(pin)) => issues.error(
            "invalid_fqid",
            format!("{base}/classification"),
            format!(
                "classification must be a 3-segment classification id \
                 class/<family>/<version>; got {}",
                q(pin)
            ),
        ),
        Some(_) => issues.error(
            "invalid_field_type",
            format!("{base}/classification"),
            "classification must be a string".into(),
        ),
    }
    if let Some(filter) = binding.get("filter") {
        check_filter(filter, &format!("{base}/filter"), issues);
    }
    if let Some(stored) = binding.get("stored") {
        check_stored(stored, &format!("{base}/stored"), issues);
    }
    if let Some(statistics) = binding.get("statistics") {
        let identifier = binding
            .get("type")
            .and_then(Value::as_str)
            .is_some_and(|t| t == ColumnType::Identifier.as_str());
        check_statistics(
            statistics,
            &format!("{base}/statistics"),
            identifier,
            issues,
        );
    }
}

/// A catalog binding's `filter`: a closed `{codes, prefixes}` with at least one entry,
/// each a non-blank printable-ASCII string, none repeated within its list. ASCII because
/// the runner binds them as parameters, and a non-ASCII value has not been shown to reach
/// SQL Server intact from R on MONA (crates/DESIGN.md, "Row filters by code").
fn check_filter(filter: &Value, fbase: &str, issues: &mut Issues) {
    let Some(filter) = filter.as_object() else {
        issues.error(
            "invalid_field_type",
            fbase.into(),
            "binding 'filter' must be an object {'codes': [...], 'prefixes': [...]}".into(),
        );
        return;
    };
    check_unexpected_keys(filter, &FILTER_KEYS, fbase, "binding 'filter'", issues);
    let mut entries = 0;
    for field in FILTER_KEYS {
        let Some(list) = filter.get(field) else {
            continue;
        };
        let lbase = format!("{fbase}/{field}");
        let Some(list) = list.as_array() else {
            issues.error(
                "invalid_field_type",
                lbase,
                format!("filter {} must be an array of strings", q(field)),
            );
            continue;
        };
        entries += list.len();
        let mut seen: BTreeMap<&str, usize> = BTreeMap::new();
        for (k, entry) in list.iter().enumerate() {
            let Some(entry) = entry.as_str().filter(|e| CodeFilter::entry_ok(e)) else {
                issues.error(
                    "invalid_field_type",
                    format!("{lbase}/{k}"),
                    format!(
                        "a filter entry must be a non-blank string of at most \
                         {CODE_ENTRY_MAX} printable ASCII characters"
                    ),
                );
                continue;
            };
            match seen.get(entry) {
                Some(first) => issues.error(
                    "filter_duplicate",
                    format!("{lbase}/{k}"),
                    format!("filter entry {} duplicates {lbase}/{first}", q(entry)),
                ),
                None => {
                    seen.insert(entry, k);
                }
            }
        }
    }
    if entries == 0 {
        issues.error(
            "filter_empty",
            fbase.into(),
            "binding 'filter' needs at least one code or prefix".into(),
        );
    }
}

// --- Panels -------------------------------------------------------------

/// Panel-spanning state.
struct Panels<'a> {
    /// The source names, `None` when `/sources` is not an array, so names cannot resolve.
    sources: Option<Vec<&'a str>>,
    /// Source name to the first panel that references it.
    source_panel: Vec<(&'a str, String)>,
    panel_ids: Vec<(&'a str, usize)>,
}

/// The source names (a duplicated name once), when `/sources` is an array.
fn source_names(sources: Option<&Value>) -> Option<Vec<&str>> {
    let mut names: Vec<&str> = Vec::new();
    for name in sources?
        .as_array()?
        .iter()
        .filter_map(|source| source.get("name").and_then(Value::as_str))
    {
        if !names.contains(&name) {
            names.push(name);
        }
    }
    Some(names)
}

fn check_panels(panels: Option<&Value>, sources: Option<&Value>, issues: &mut Issues) {
    let Some(panels) = panels else { return };
    let Some(panels) = panels.as_array() else {
        issues.error(
            "invalid_field_type",
            "/panels".into(),
            "panels must be an array".into(),
        );
        return;
    };
    let mut state = Panels {
        sources: source_names(sources),
        source_panel: Vec::new(),
        panel_ids: Vec::new(),
    };
    for (pi, panel) in panels.iter().enumerate() {
        let base = format!("/panels/{pi}");
        match panel.as_object() {
            Some(panel) => check_panel(panel, &base, pi, &mut state, issues),
            None => issues.error("invalid_field_type", base, "panel must be an object".into()),
        }
    }
}

fn check_panel<'a>(
    panel: &'a Map<String, Value>,
    base: &str,
    index: usize,
    state: &mut Panels<'a>,
    issues: &mut Issues,
) {
    check_unexpected_keys(panel, &PANEL_KEYS, base, "panel", issues);
    if let Some(id) = required_string(panel, "panel_id", base, "panel 'panel_id'", issues) {
        match state.panel_ids.iter().find(|(p, _)| *p == id) {
            Some((_, first)) => issues.error(
                "duplicate_panel_id",
                format!("{base}/panel_id"),
                format!("panel_id {} duplicates /panels/{first}", q(id)),
            ),
            None => state.panel_ids.push((id, index)),
        }
    }
    optional_string(panel, "comment", base, "panel 'comment'", issues);

    let Some(members) = required(panel, "members", base, "panel 'members'", issues) else {
        return;
    };
    let Some(members) = members.as_array() else {
        issues.error(
            "invalid_field_type",
            format!("{base}/members"),
            "panel 'members' must be an array".into(),
        );
        return;
    };
    if members.is_empty() {
        issues.error(
            "empty_members",
            format!("{base}/members"),
            "panel must have at least one member".into(),
        );
        return;
    }
    for (mi, member) in members.iter().enumerate() {
        let mbase = format!("{base}/members/{mi}");
        match member.as_str() {
            Some(source) => check_member_source(source, &mbase, base, state, issues),
            None => issues.error(
                "invalid_field_type",
                mbase,
                "panel member must be a string (source name)".into(),
            ),
        }
    }
}

/// The member's source: defined in `/sources`, and in at most one panel.
fn check_member_source<'a>(
    source: &'a str,
    mbase: &str,
    pbase: &str,
    state: &mut Panels<'a>,
    issues: &mut Issues,
) {
    // Resolved before the cross-panel rule, so an undefined source reused across
    // panels is only `panel_member_unknown_source`. With `/sources` malformed, names
    // cannot resolve and that error is already reported.
    let Some(sources) = &state.sources else {
        return;
    };
    if !sources.contains(&source) {
        issues.error(
            "panel_member_unknown_source",
            mbase.to_owned(),
            format!(
                "panel member references source {} which is not defined in /sources",
                q(source)
            ),
        );
        return;
    }

    // At most one panel per source; two members of one panel sharing a source is a
    // different condition.
    match state.source_panel.iter().find(|(n, _)| *n == source) {
        None => state.source_panel.push((source, pbase.to_owned())),
        Some((_, prior)) if prior != pbase => issues.error(
            "source_referenced_by_multiple_panels",
            mbase.to_owned(),
            format!(
                "source {} already referenced by panel at {prior}",
                q(source)
            ),
        ),
        Some(_) => {}
    }
}
