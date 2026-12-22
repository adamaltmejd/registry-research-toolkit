//! `values`: a value set's items by content, several value sets as merged tables, or
//! the value sets that hold a (code, label) pair.

use std::collections::{BTreeMap, HashMap, HashSet};

use rusqlite::{Connection, OptionalExtension};
use serde::Serialize;
use serde_json::Value;
use utoipa::ToSchema;
use utoipa::openapi::{RefOr, Schema, schema::AnyOfBuilder};

use super::families::{self, FamilyRow};
use super::shape::{self, ValueSetRef};
use super::{
    Cache, Components, Operation, Param, Params, Server, Type, component, cursor, hash, limit, refs,
};
use crate::{Code, Error, rows};

pub const OPERATIONS: &[Operation] = &[Operation {
    name: "values",
    paths: &["/api/values"],
    tool: Some("values"),
    description: "The codes and labels of a value set, by `value_set` hash or `classification`. \
        `parent` steps through a hierarchy one level at a time; `q` searches it. Or give \
        `value_sets` (up to 200 hashes) to read many lists at once, for example all of one \
        variable's: lists that are versions of one another come as one family with one table \
        of (code, label) rows, each row naming the lists that hold it. Or give `code` (and \
        `label`) to find the value sets that contain it. The blank code is a code like any \
        other. `compare` with `classification` lists the codes added, removed and \
        relabelled from the `compare` version to the `classification` version.",
    params: &[
        Param::optional("value_set", Type::Hash),
        Param::optional("value_sets", Type::Strings),
        Param::optional("classification", Type::Ref),
        Param::optional("compare", Type::Ref),
        Param::optional("code", Type::String),
        Param::optional("label", Type::String),
        Param::optional("level", Type::String),
        Param::optional("parent", Type::String),
        Param::optional("q", Type::String),
        Param::optional("limit", Type::Limit),
        Param::optional("cursor", Type::Cursor),
    ],
    cache: Cache::Minute,
    run: values,
    result,
}];

/// One value set's items, several value sets' families, the value sets that hold a pair,
/// or two versions' code changes. `anyOf`, not `oneOf`: an empty page (`items: []`) fits
/// more than one.
fn result(components: &mut Components) -> RefOr<Schema> {
    let items = component::<ValueItemsPage>(components);
    let families = component::<ValueFamilies>(components);
    let sets = component::<ValueSetsPage>(components);
    let changes = component::<ValueChangesPage>(components);
    RefOr::T(Schema::AnyOf(
        AnyOfBuilder::new()
            .item(items)
            .item(families)
            .item(sets)
            .item(changes)
            .build(),
    ))
}

/// The code changes from the `compare` version to the `classification` version.
#[derive(Serialize, ToSchema)]
pub struct ValueChangesPage {
    /// Added, then removed, then relabelled; by code within each.
    items: Vec<ValueChange>,
    #[schema(required = true)]
    next_cursor: Option<String>,
    /// Over the whole comparison.
    counts: ValueChangeCounts,
    /// The version compared to, the newer side.
    classification: String,
    /// The version compared from, the older side.
    compare: String,
}

#[derive(Clone, Serialize, ToSchema)]
pub struct ValueChange {
    /// May be `""`: a real code.
    code: String,
    /// The label in `classification`; `null` for a removed code.
    #[schema(required = true)]
    label: Option<String>,
    /// The label in `compare`; `null` for an added code.
    #[schema(required = true)]
    previous_label: Option<String>,
    change: Change,
}

/// In page order.
#[derive(Clone, Copy, Serialize, ToSchema)]
#[serde(rename_all = "snake_case")]
pub enum Change {
    Added,
    Removed,
    Relabelled,
}

#[derive(Serialize, ToSchema)]
pub struct ValueChangeCounts {
    added: usize,
    removed: usize,
    relabelled: usize,
}

#[derive(Serialize, ToSchema)]
pub struct ValueItemsPage {
    items: Vec<ValueItem>,
    #[schema(required = true)]
    next_cursor: Option<String>,
    value_set: ValueSetRef,
    /// The items matching `q` in the whole set; the set's size without `q`.
    total: i64,
}

#[derive(Serialize, ToSchema)]
pub struct ValueFamilies {
    /// By the first of `value_sets` each holds.
    families: Vec<ValueFamily>,
}

/// Lists that are versions of one another (more than half of each one's (code, label)
/// pairs are in the other, over chains of such lists), as one table. A hierarchical set
/// is a family of its own with no rows: read it by `value_set`.
#[derive(Serialize, ToSchema)]
pub struct ValueFamily {
    /// The family's lists, in the order they were asked for.
    value_sets: Vec<ValueSetRef>,
    /// The distinct codes over the family's lists, or among the rows matching `q`.
    codes: i64,
    /// The codes with a row that not every list of the family holds.
    differing: usize,
    /// Codes by number, so `2` comes before `10`. Without `q`, runs of numbers are one
    /// row each.
    items: Vec<FamilyRow>,
    /// The rows in the whole table, or those matching `q`.
    total: usize,
    /// The rows after `items`: the same request with `value_sets` set to this family's
    /// hashes, in this order, and this as `cursor`.
    #[schema(required = true)]
    next_cursor: Option<String>,
}

#[derive(Serialize, ToSchema)]
pub struct ValueSetsPage {
    items: Vec<ValueSetRef>,
    #[schema(required = true)]
    next_cursor: Option<String>,
}

#[derive(Clone, Serialize, ToSchema)]
pub struct ValueItem {
    /// May be `""`: a real item.
    code: String,
    #[schema(required = true)]
    label: Option<String>,
    level: i64,
    /// The parent's code.
    #[schema(required = true)]
    parent: Option<String>,
    sentinel: bool,
    /// `null` for a flat set.
    #[schema(required = true)]
    child_count: Option<i64>,
}

/// The mode parameters, in the order a conflict names the later one.
const MODES: [&str; 4] = ["value_set", "value_sets", "classification", "code"];

fn values(server: &Server, params: &Params) -> Result<Value, Error> {
    let present = |name: &str| params.get(name).is_some();
    // `compare` goes with `classification` alone, so it names itself first.
    if present("compare")
        && (!present("classification")
            || [
                "value_set",
                "value_sets",
                "code",
                "label",
                "level",
                "parent",
                "q",
            ]
            .into_iter()
            .any(present))
    {
        return Err(Error::invalid_parameter("compare"));
    }
    let modes: Vec<&str> = MODES.into_iter().filter(|m| present(m)).collect();
    match modes.as_slice() {
        [] => return Err(Error::invalid_parameter("value_set")),
        [_] => {}
        [.., later] => return Err(Error::invalid_parameter(later)),
    }
    if present("label") && !present("code") {
        return Err(Error::invalid_parameter("label"));
    }
    if present("code")
        && let Some(applied) = ["level", "parent", "q"].into_iter().find(|p| present(p))
    {
        return Err(Error::invalid_parameter(applied));
    }
    if present("value_sets") {
        if let Some(applied) = ["level", "parent"].into_iter().find(|p| present(p)) {
            return Err(Error::invalid_parameter(applied));
        }
        return merged(server, params);
    }
    let by_hash = hash(params, "value_set")?;
    let level = params
        .get("level")
        .map(|level| {
            level
                .parse::<i64>()
                .map_err(|_| Error::invalid_parameter("level"))
        })
        .transpose()?;
    let conn = if let Some(hash) = by_hash {
        server.catalog.connect_for_hash("valueset", hash)?
    } else if let Some(value) = params.get("classification") {
        server.catalog.connect_for_ref(value)?
    } else {
        server.catalog.connect()?
    };
    let page = if let Some(&code) = params.get("code") {
        pair(server, &conn, params, code)?
    } else if let Some(&from) = params.get("compare") {
        changes(server, &conn, params, params["classification"], from)?
    } else {
        let valueset_id = match by_hash {
            Some(hash) => by_content(&conn, hash)?,
            None => classification_set(&conn, params["classification"])?,
        };
        content(server, &conn, params, valueset_id, level)?
    };
    Ok(page)
}

/// The id of the value set with `hash`.
fn by_content(conn: &Connection, hash: &str) -> Result<i64, Error> {
    conn.query_row("SELECT id FROM valueset WHERE hash = ?", [hash], |row| {
        row.get(0)
    })
    .optional()?
    .ok_or_else(|| unknown_hash(hash))
}

fn unknown_hash(hash: &str) -> Error {
    Error::new(
        Code::NotFound,
        format!("No value set has hash {hash}."),
        vec![hash.into()],
    )
}

/// The id of the value set of the class version `given` names.
fn classification_set(conn: &Connection, given: &str) -> Result<i64, Error> {
    Ok(class_version(conn, given)?.1)
}

/// The pid of the class version `given` names, and its value set's id.
fn class_version(conn: &Connection, given: &str) -> Result<(String, i64), Error> {
    let version = refs::expect(
        conn,
        given,
        &["class_version"],
        "not a classification version",
    )?;
    let valueset = conn.query_row(
        "SELECT valueset_id FROM class_version WHERE id = ?",
        [version.id],
        |row| row.get(0),
    )?;
    Ok((version.pid, valueset))
}

/// The codes added, removed and relabelled from class version `from` to `to`, by exact
/// code (the blank code is a code). Each version is read in its own origin.
fn changes(
    server: &Server,
    conn: &Connection,
    params: &Params,
    to: &str,
    from: &str,
) -> Result<Value, Error> {
    let limit = limit(params)?;
    let after = position(server, params)?
        .map(|p| {
            p.parse::<usize>()
                .map_err(|_| cursor::invalid("Cursor is malformed."))
        })
        .transpose()?;
    let (to_pid, to_set) = class_version(conn, to)?;
    let from_conn = server.catalog.connect_for_ref(from)?;
    let (from_pid, from_set) = class_version(&from_conn, from)?;
    // Codes are unique in a set and `ord` is their bytewise order, so the maps iterate
    // in the order `values` lists a set's items.
    let labels = |conn: &Connection, set: i64| -> Result<BTreeMap<String, Option<String>>, Error> {
        Ok(load_items(conn, set, false)?
            .into_iter()
            .map(|(item, _)| (item.code, item.label))
            .collect())
    };
    let new = labels(conn, to_set)?;
    let mut old = labels(&from_conn, from_set)?;
    let (mut added, mut relabelled) = (Vec::new(), Vec::new());
    for (code, label) in new {
        match old.remove(&code) {
            None => added.push(ValueChange {
                code,
                label,
                previous_label: None,
                change: Change::Added,
            }),
            Some(previous) if previous != label => relabelled.push(ValueChange {
                code,
                label,
                previous_label: previous,
                change: Change::Relabelled,
            }),
            Some(_) => {}
        }
    }
    let removed: Vec<ValueChange> = old
        .into_iter()
        .map(|(code, previous)| ValueChange {
            code,
            label: None,
            previous_label: previous,
            change: Change::Removed,
        })
        .collect();
    let counts = ValueChangeCounts {
        added: added.len(),
        removed: removed.len(),
        relabelled: relabelled.len(),
    };
    let all: Vec<ValueChange> = added.into_iter().chain(removed).chain(relabelled).collect();
    let mut page: Vec<usize> = (0..all.len())
        .filter(|&index| after.is_none_or(|after| index > after))
        .take(limit + 1)
        .collect();
    let next_cursor = cursor::next(&mut page, limit, |last| {
        Some(cursor::token(server, params, "", limit, &last.to_string()))
    });
    Ok(serde_json::to_value(ValueChangesPage {
        items: page.into_iter().map(|index| all[index].clone()).collect(),
        next_cursor,
        counts,
        classification: to_pid,
        compare: from_pid,
    })
    .expect("a page serializes"))
}

/// One decoded keyset position, or `None` for the first page.
fn position(server: &Server, params: &Params) -> Result<Option<String>, Error> {
    Ok(cursor::start(server, params, "cursor", "", usize::MAX)?.map(|(_, position)| position))
}

/// A value set's items in `ord` order (so an item's index is its `ord`), each with its
/// parent's `ord`, the parent's code and, for a hierarchical set, its child count.
///
/// The set is bounded by `n_items` and has no text index, so it is read whole by its
/// primary-key prefix.
fn load_items(
    conn: &Connection,
    valueset_id: i64,
    hierarchical: bool,
) -> Result<Vec<(ValueItem, Option<usize>)>, Error> {
    let mut items: Vec<(ValueItem, Option<usize>)> = rows(
        conn,
        "SELECT c.body, l.body, i.level, i.parent_ord, i.sentinel
             FROM vs_item i
               JOIN text c ON c.id = i.code_text
               LEFT JOIN text l ON l.id = i.label_text
             WHERE i.valueset_id = ? ORDER BY i.ord",
        [valueset_id],
        |row| {
            Ok((
                ValueItem {
                    code: row.get(0)?,
                    label: row.get(1)?,
                    level: row.get(2)?,
                    parent: None,
                    sentinel: row.get(4)?,
                    child_count: hierarchical.then_some(0),
                },
                row.get::<_, Option<i64>>(3)?
                    .and_then(|ord| usize::try_from(ord).ok()),
            ))
        },
    )?;
    for ord in 0..items.len() {
        if let Some(parent) = items[ord].1 {
            items[ord].0.parent = Some(items[parent].0.code.clone());
            if let Some(count) = items[parent].0.child_count.as_mut() {
                *count += 1;
            }
        }
    }
    Ok(items)
}

/// A value set's items in `ord` order, filtered, as a page with the set and `total`.
fn content(
    server: &Server,
    conn: &Connection,
    params: &Params,
    valueset_id: i64,
    level: Option<i64>,
) -> Result<Value, Error> {
    let limit = limit(params)?;
    let after = position(server, params)?
        .map(|p| {
            p.parse::<usize>()
                .map_err(|_| cursor::invalid("Cursor is malformed."))
        })
        .transpose()?;
    let (n_items, hierarchical): (i64, bool) = conn.query_row(
        "SELECT n_items, hierarchical FROM valueset WHERE id = ?",
        [valueset_id],
        |row| Ok((row.get(0)?, row.get(1)?)),
    )?;
    let items = load_items(conn, valueset_id, hierarchical)?;
    let parents: Vec<Option<usize>> = items.iter().map(|(_, parent)| *parent).collect();
    let codes: Vec<String> = items.iter().map(|(item, _)| item.code.clone()).collect();

    let query = params.get("q").filter(|q| !q.is_empty());
    let selected: Vec<usize> = if let Some(q) = query {
        // A search reads the set flat, ignoring `level` and `parent`.
        let needle = reg_core::fold_identity(q);
        (0..items.len())
            .filter(|&ord| {
                let item = &items[ord].0;
                reg_core::fold_identity(&item.code).contains(&needle)
                    || item
                        .label
                        .as_deref()
                        .is_some_and(|l| reg_core::fold_identity(l).contains(&needle))
            })
            .collect()
    } else {
        // An empty `parent` is the roots, a code its first item's children; an unknown
        // code has none.
        let parent = params
            .get("parent")
            .map(|parent| (!parent.is_empty()).then(|| codes.iter().position(|c| c == parent)));
        (0..items.len())
            .filter(|&ord| {
                level.is_none_or(|level| items[ord].0.level == level)
                    && match parent {
                        None => true,
                        Some(None) => parents[ord].is_none(),
                        Some(Some(Some(wanted))) => parents[ord] == Some(wanted),
                        Some(Some(None)) => false,
                    }
            })
            .collect()
    };
    let total = if query.is_some() {
        i64::try_from(selected.len()).expect("a count fits i64")
    } else {
        n_items
    };
    let mut page: Vec<usize> = selected
        .into_iter()
        .filter(|&ord| after.is_none_or(|after| ord > after))
        .take(limit + 1)
        .collect();
    let next_cursor = cursor::next(&mut page, limit, |last| {
        Some(cursor::token(server, params, "", limit, &last.to_string()))
    });
    let items = page.into_iter().map(|ord| items[ord].0.clone()).collect();
    Ok(serde_json::to_value(ValueItemsPage {
        items,
        next_cursor,
        value_set: shape::value_set_ref(conn, valueset_id)?,
        total,
    })
    .expect("a page serializes"))
}

/// The id a text has over every list of one request, and its body: the origins intern
/// their texts apart.
#[derive(Default)]
struct Texts {
    bodies: Vec<String>,
    ids: HashMap<String, u32>,
}

/// No label.
const NO_TEXT: u32 = u32::MAX;

impl Texts {
    /// `conn`'s texts `wanted`, by its own ids.
    fn read(&mut self, conn: &Connection, wanted: &[i64]) -> Result<HashMap<i64, u32>, Error> {
        let list = serde_json::to_string(wanted).expect("ids serialize");
        let read: Vec<(i64, String)> = rows(
            conn,
            "SELECT id, body FROM text WHERE id IN (SELECT value FROM json_each(?))",
            [list],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )?;
        Ok(read
            .into_iter()
            .map(|(local, body)| {
                let id = *self.ids.entry(body).or_insert_with_key(|body| {
                    self.bodies.push(body.clone());
                    u32::try_from(self.bodies.len() - 1).expect("a request's texts fit u32")
                });
                (local, id)
            })
            .collect())
    }
}

/// One `vs_item`: its code and label text ids, and its sentinel flag.
type Item = (i64, Option<i64>, bool);

/// One asked-for value set.
struct Listed {
    origin: usize,
    id: i64,
    set: ValueSetRef,
    /// Its items' pair keys (the code's text id above the label's), sorted, each with
    /// its sentinel flag; `None` for a hierarchical set, which is not merged.
    items: Option<Vec<(u64, bool)>>,
}

/// The value sets `value_sets` as families, each with a page of its merged table.
fn merged(server: &Server, params: &Params) -> Result<Value, Error> {
    let limit = limit(params)?;
    let after = position(server, params)?
        .map(|p| {
            p.parse::<usize>()
                .map_err(|_| cursor::invalid("Cursor is malformed."))
        })
        .transpose()?;
    let mut hashes = params.list("value_sets").to_vec();
    if hashes.iter().any(|hash| !reg_core::is_sha256_hex(hash)) {
        return Err(Error::invalid_parameter("value_sets"));
    }
    let mut seen = HashSet::new();
    hashes.retain(|hash| seen.insert(*hash));
    let mut texts = Texts::default();
    let lists = listed(server, &hashes, &mut texts)?;
    let keys: Vec<Option<Vec<u64>>> = lists
        .iter()
        .map(|list| {
            list.items
                .as_ref()
                .map(|items| items.iter().map(|(key, _)| *key).collect())
        })
        .collect();
    let query = params
        .get("q")
        .filter(|q| !q.is_empty())
        .map(|q| reg_core::fold_identity(q));
    let families = families::families(&keys)
        .into_iter()
        .map(|members| {
            let (items, codes, differing) = table(&lists, &members, &texts);
            let (items, codes) = match &query {
                // A search finds single codes; only the whole table reads runs.
                Some(needle) => {
                    let found: Vec<FamilyRow> = items
                        .into_iter()
                        .filter(|row| {
                            reg_core::fold_identity(&row.code).contains(needle)
                                || row
                                    .label
                                    .as_deref()
                                    .is_some_and(|l| reg_core::fold_identity(l).contains(needle))
                        })
                        .collect();
                    let codes = found.iter().map(|row| &row.code);
                    let codes = codes.collect::<HashSet<_>>().len();
                    (found, codes)
                }
                None => (families::collapse(items), codes),
            };
            let total = items.len();
            let start = after.map_or(0, |after| after + 1);
            let mut page: Vec<(usize, FamilyRow)> = items
                .into_iter()
                .enumerate()
                .skip(start)
                .take(limit + 1)
                .collect();
            // A cursor continues one family's request, so it is issued for that one.
            let mut own = Params {
                values: params.values.clone(),
                cursors: params.cursors.clone(),
            };
            own.values
                .insert("value_sets", members.iter().map(|&m| hashes[m]).collect());
            let next_cursor = cursor::next(&mut page, limit, |(last, _)| {
                Some(cursor::token(server, &own, "", limit, &last.to_string()))
            });
            // A hierarchical set has its size and no rows.
            let codes = match lists[members[0]].items {
                Some(_) => i64::try_from(codes).expect("a count fits i64"),
                None => lists[members[0]].set.n_items,
            };
            ValueFamily {
                value_sets: members.iter().map(|&m| lists[m].set.clone()).collect(),
                codes,
                differing,
                items: page.into_iter().map(|(_, row)| row).collect(),
                total,
                next_cursor,
            }
        })
        .collect();
    Ok(serde_json::to_value(ValueFamilies { families }).expect("a page serializes"))
}

/// The value sets with `hashes`, in order, each from the origin that has it.
fn listed(server: &Server, hashes: &[&str], texts: &mut Texts) -> Result<Vec<Listed>, Error> {
    let mut origins = vec![server.catalog.connect()?];
    origins.extend(server.catalog.connect_holdings()?);
    let mut lists = Vec::with_capacity(hashes.len());
    for &hash in hashes {
        let mut found = None;
        for (origin, conn) in origins.iter().enumerate() {
            let id = conn
                .prepare_cached("SELECT id FROM valueset WHERE hash = ?")?
                .query_row([hash], |row| row.get::<_, i64>(0))
                .optional()?;
            if let Some(id) = id {
                found = Some((origin, id));
                break;
            }
        }
        let Some((origin, id)) = found else {
            return Err(unknown_hash(hash));
        };
        lists.push(Listed {
            origin,
            id,
            set: shape::value_set_ref(&origins[origin], id)?,
            items: None,
        });
    }
    for (origin, conn) in origins.iter().enumerate() {
        // The items by the origin's own text ids, then keyed once its texts are read.
        let mut read = conn
            .prepare("SELECT code_text, label_text, sentinel FROM vs_item WHERE valueset_id = ?")?;
        let mut items: Vec<(usize, Vec<Item>)> = Vec::new();
        for (at, list) in lists.iter().enumerate() {
            if list.origin == origin && !list.set.hierarchical {
                let rows = read
                    .query_map([list.id], |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)))?
                    .collect::<rusqlite::Result<_>>()?;
                items.push((at, rows));
            }
        }
        let mut wanted: Vec<i64> = items
            .iter()
            .flat_map(|(_, rows)| rows.iter())
            .flat_map(|&(code, label, _)| std::iter::once(code).chain(label))
            .collect();
        wanted.sort_unstable();
        wanted.dedup();
        let ids = texts.read(conn, &wanted)?;
        for (at, rows) in items {
            let mut keyed: Vec<(u64, bool)> = rows
                .into_iter()
                .map(|(code, label, sentinel)| {
                    let label = label.map_or(NO_TEXT, |label| ids[&label]);
                    ((u64::from(ids[&code]) << 32) | u64::from(label), sentinel)
                })
                .collect();
            keyed.sort_unstable();
            lists[at].items = Some(keyed);
        }
    }
    Ok(lists)
}

/// The merged table of the lists `members`, in order, with its number of distinct codes
/// and of the codes some list does not hold as the others do.
fn table(lists: &[Listed], members: &[usize], texts: &Texts) -> (Vec<FamilyRow>, usize, usize) {
    let mut rows: Vec<(u64, bool, Vec<usize>)> = Vec::new();
    let mut at: HashMap<u64, usize> = HashMap::new();
    for (member, &list) in members.iter().enumerate() {
        for &(key, sentinel) in lists[list].items.iter().flatten() {
            let row = *at.entry(key).or_insert_with(|| {
                rows.push((key, false, Vec::new()));
                rows.len() - 1
            });
            rows[row].1 |= sentinel;
            rows[row].2.push(member);
        }
    }
    let code = |key: u64| u32::try_from(key >> 32).expect("a text id");
    let codes: HashSet<u32> = rows.iter().map(|row| code(row.0)).collect();
    let differing: HashSet<u32> = rows
        .iter()
        .filter(|row| row.2.len() < members.len())
        .map(|row| code(row.0))
        .collect();
    let body = |id: u32| texts.bodies[id as usize].clone();
    let mut rows: Vec<FamilyRow> = rows
        .into_iter()
        .map(|(key, sentinel, value_sets)| {
            let label = u32::try_from(key & u64::from(u32::MAX)).expect("a text id");
            FamilyRow {
                code: body(code(key)),
                label: (label != NO_TEXT).then(|| body(label)),
                sentinel,
                value_sets,
                run: None,
            }
        })
        .collect();
    rows.sort_by(families::in_order);
    (rows, codes.len(), differing.len())
}

/// The value sets some segment references that hold the pair (`code`, `label`), by hash.
fn pair(server: &Server, conn: &Connection, params: &Params, code: &str) -> Result<Value, Error> {
    let limit = limit(params)?;
    let after = position(server, params)?.unwrap_or_default();
    let label = params.get("label").copied();
    // `text` has no index on `body`, so the pair's text ids come from the FTS index the
    // builder wrote for code rows: the code in `name`, or the label in `label` when the
    // code is blank. The bodies are then compared exactly.
    // simplify: a pair whose text has no token (punctuation only, or a blank code with
    // no label) is not reachable this way and answers an empty page; index `text(body)`
    // or key pairs by id if such pairs need a drill-down.
    let phrase = if code.chars().any(char::is_alphanumeric) {
        Some(format!("name : {}", quoted(code)))
    } else {
        label
            .filter(|l| l.chars().any(char::is_alphanumeric))
            .map(|l| format!("label : {}", quoted(l)))
    };
    let mut found: BTreeMap<String, i64> = BTreeMap::new();
    if let Some(phrase) = phrase {
        let pairs = rows(
            conn,
            "SELECT si.id
                 FROM search s
                   JOIN search_item si ON si.id = s.rowid AND si.kind = 'code'
                   JOIN text c ON c.id = si.code_text
                   LEFT JOIN text l ON l.id = si.label_text
                 WHERE search MATCH ? AND c.body = ? AND l.body IS ?",
            rusqlite::params![phrase, code, label],
            |row| row.get::<_, i64>(0),
        )?;
        let mut sets = conn.prepare(
            "SELECT v.id, v.hash FROM search_code_valueset c JOIN valueset v ON v.id = c.valueset_id
             WHERE c.item_id = ? AND v.hash > ?
             ORDER BY v.hash LIMIT ?",
        )?;
        for item in pairs {
            let rows = sets.query_map(
                rusqlite::params![
                    item,
                    after,
                    i64::try_from(limit + 1).expect("a limit fits i64")
                ],
                |row| Ok((row.get::<_, String>(1)?, row.get::<_, i64>(0)?)),
            )?;
            for row in rows {
                let (hash, id) = row?;
                found.insert(hash, id);
            }
        }
    }
    let mut page: Vec<(String, i64)> = found.into_iter().take(limit + 1).collect();
    let next_cursor = cursor::next(&mut page, limit, |(hash, _)| {
        Some(cursor::token(server, params, "", limit, hash))
    });
    let items = page
        .into_iter()
        .map(|(_, id)| shape::value_set_ref(conn, id))
        .collect::<Result<_, _>>()?;
    Ok(serde_json::to_value(ValueSetsPage { items, next_cursor }).expect("a page serializes"))
}

/// `text` as an FTS5 phrase.
fn quoted(text: &str) -> String {
    format!("\"{}\"", text.replace('"', "\"\""))
}
