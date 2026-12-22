//! A steward pair serves only what the steward holds (maintainer 2026-11-04). The
//! filter lives in the reader once per operation (search's `search_filter`, segments'
//! held rows, `show`'s lists, `rows`), and the build cannot guarantee it, so an operation that
//! forgets it leaks. The synthetic pair needs an overlay to reach the (variable,
//! table) pair filter; the real pair reaches it from the browse root.

use std::collections::{BTreeSet, HashSet};
use std::sync::Mutex;
use std::sync::atomic::{AtomicUsize, Ordering};

use rusqlite::Connection;
use serde_json::Value;

use crate::common::run_all;
use crate::{artifact, get, rows, target};

/// What the holdings file places, read from it alone: every placed table and variable,
/// every table a blocked file routes to (shown with its reason, crates/DESIGN.md,
/// "Held tables that cannot be ordered"), the registers and providers above the tables
/// (their pid prefixes), and the (variable, table) pairs.
/// `show`'s bound on the rows a provider's page is sent with (`operations.toml`).
const ROWS_WITH_PROVIDER: u64 = 200;

struct Held {
    ids: HashSet<String>,
    pairs: HashSet<(String, String)>,
}

impl Held {
    fn read(holdings: &Connection) -> Self {
        let pairs: HashSet<(String, String)> = rows(
            holdings,
            "SELECT DISTINCT variable_pid, table_pid FROM holding_mapping",
            [],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .into_iter()
        .collect();
        let blocked: Vec<String> = rows(
            holdings,
            "SELECT DISTINCT r.table_pid FROM holding_blocked b
               JOIN holding_route r ON r.holding_id = b.holding_id",
            [],
            |r| r.get(0),
        );
        let mut ids = HashSet::new();
        let placed = pairs.iter().map(|(v, t)| (Some(v), t));
        for (variable, table) in placed.chain(blocked.iter().map(|t| (None, t))) {
            ids.extend(variable.cloned());
            let mut parts = table.splitn(3, '/');
            let (provider, register) = (parts.next().unwrap_or(""), parts.next().unwrap_or(""));
            ids.insert(format!("{provider}/{register}"));
            ids.insert(provider.to_owned());
            ids.insert(table.clone());
        }
        Self { ids, pairs }
    }

    /// Every page of `variable`'s segments names only held ids and placed pairs; the
    /// classification families its rows carry go into `families`.
    fn segments(
        &self,
        port: u16,
        variable: &str,
        families: &Mutex<BTreeSet<String>>,
    ) -> Result<(), String> {
        pages(port, &format!("/api/segments/{variable}"), |page| {
            self.check("segments", page)?;
            for row in page["data"]["items"].as_array().into_iter().flatten() {
                let pair = (
                    row["variable"].as_str().unwrap_or(variable).to_owned(),
                    row["table"].as_str().unwrap_or_default().to_owned(),
                );
                if !self.pairs.contains(&pair) {
                    return Err(format!("segments row in unplaced table {}", pair.1));
                }
                if let Some((family, _)) = row["classification"]
                    .as_str()
                    .and_then(|c| c.rsplit_once('/'))
                {
                    families
                        .lock()
                        .expect("the families")
                        .insert(family.to_owned());
                }
            }
            Ok(())
        })
    }

    /// Every `fqid` in `document` that names a provider, register, table or variable
    /// and is not held.
    fn unheld(&self, document: &Value, out: &mut Vec<String>) {
        match document {
            Value::Object(map) => {
                if let Some(Value::String(fqid)) = map.get("fqid")
                    && !["class/", "set/", "tag/"]
                        .iter()
                        .any(|p| fqid.starts_with(p))
                    && !self.ids.contains(fqid)
                {
                    out.push(fqid.clone());
                }
                for value in map.values() {
                    self.unheld(value, out);
                }
            }
            Value::Array(items) => {
                for value in items {
                    self.unheld(value, out);
                }
            }
            _ => {}
        }
    }

    fn check(&self, what: &str, document: &Value) -> Result<(), String> {
        let mut leaked = Vec::new();
        self.unheld(document, &mut leaked);
        leaked.sort();
        leaked.dedup();
        match leaked.as_slice() {
            [] => Ok(()),
            [first, ..] => Err(format!(
                "{what}: {} unheld ids, first {first}",
                leaked.len()
            )),
        }
    }

    /// A register's list, in a `rows` answer or a provider's page, names its variables
    /// by slug: the list must be there and each must be held.
    fn rows(&self, register: &str, list: &Value) -> Result<(), String> {
        let rows = list
            .as_array()
            .ok_or_else(|| format!("no rows list for {register}"))?;
        for row in rows {
            let entries = row["members"]
                .as_array()
                .map_or_else(|| vec![row], |members| members.iter().collect());
            for entry in entries {
                let variable = format!("{register}/{}", entry["slug"].as_str().unwrap_or_default());
                if !self.ids.contains(&variable) {
                    return Err(format!("rows list unheld {variable}"));
                }
            }
        }
        Ok(())
    }

    /// A provider's page and its `rows`: only held ids, a list for every register the
    /// page names, and the page's own lists when the rows are few enough to send.
    fn provider(&self, port: u16, provider: &str) -> Result<(), String> {
        let page = get(port, &format!("/api/catalog/{provider}"))?;
        self.check("show", &page)?;
        let lists = get(port, &format!("/api/rows/{provider}"))?;
        self.check("rows", &lists)?;
        let registers = page["data"]["registers"]
            .as_array()
            .ok_or("the page lists no registers")?;
        let few = registers
            .iter()
            .map(|r| r["row_count"].as_u64().unwrap_or_default())
            .sum::<u64>()
            <= ROWS_WITH_PROVIDER;
        for register in registers {
            let fqid = register["fqid"].as_str().unwrap_or_default();
            let list = lists["data"]["registers"]
                .as_array()
                .into_iter()
                .flatten()
                .find(|l| l["fqid"] == fqid)
                .ok_or_else(|| format!("rows leaves out {fqid}"))?;
            self.rows(fqid, &list["rows"])?;
            if few || !register["rows"].is_null() {
                self.rows(fqid, &register["rows"])?;
            }
        }
        Ok(())
    }
}

/// Every page of `path`, 200 at a time, handed to `check`.
fn pages(
    port: u16,
    path: &str,
    mut check: impl FnMut(&Value) -> Result<(), String>,
) -> Result<(), String> {
    let mut cursor: Option<String> = None;
    loop {
        let mut query = vec![("limit", "200")];
        if let Some(cursor) = &cursor {
            query.push(("cursor", cursor));
        }
        let page = get(port, &target(path, &query))?;
        check(&page)?;
        match page["data"]["next_cursor"].as_str() {
            Some(next) => cursor = Some(next.to_owned()),
            None => return Ok(()),
        }
    }
}

#[test]
fn steward_serves_only_held() {
    // Fails when the browse root, a provider, register, table or classification page, a
    // provider's or register's `rows`, a search hit (either group) or a segments row names
    // a provider, register, table or variable the steward places nothing in, when a
    // provider's `rows` or a page with few rows leaves a list out, or when a segments row
    // or a table page's variable pairs a variable with a table it is not placed in.
    let artifact = artifact();
    let Some(holdings) = artifact.holdings() else {
        eprintln!("steward_serves_only_held: skipped, no steward catalog is served");
        return;
    };
    let held = Held::read(&holdings);
    let port = artifact.port();

    let root = get(port, "/api/catalog").expect("the browse root");
    held.check("root", &root).unwrap_or_else(|e| panic!("{e}"));
    let registers: Vec<String> = root["data"]["providers"]
        .as_array()
        .into_iter()
        .flatten()
        .flat_map(|p| p["registers"].as_array().cloned().unwrap_or_default())
        .filter_map(|r| r["fqid"].as_str().map(str::to_owned))
        .collect();
    assert!(!registers.is_empty(), "the browse root lists no register");

    let providers: Vec<String> = root["data"]["providers"]
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(|p| p["fqid"].as_str().map(str::to_owned))
        .collect();
    run_all("held providers", &providers, Clone::clone, |provider| {
        held.provider(port, provider)
    });

    let tables = Mutex::new(Vec::new());
    let variables = Mutex::new(Vec::new());
    run_all("held registers", &registers, Clone::clone, |register| {
        let page = get(port, &format!("/api/catalog/{register}"))?;
        held.check("show", &page)?;
        let lists = get(port, &format!("/api/rows/{register}"))?;
        held.rows(register, &lists["data"]["registers"][0]["rows"])?;
        for (list, into) in [("tables", &tables), ("variables", &variables)] {
            into.lock().expect("the list").extend(
                page["data"][list]
                    .as_array()
                    .into_iter()
                    .flatten()
                    .filter_map(|e| e["fqid"].as_str().map(str::to_owned)),
            );
        }
        Ok(())
    });
    let tables = tables.into_inner().expect("the tables");
    let variables = variables.into_inner().expect("the variables");
    run_all("held tables", &tables, Clone::clone, |table| {
        let page = get(port, &format!("/api/catalog/{table}"))?;
        held.check("show", &page)?;
        for variable in page["data"]["variables"].as_array().into_iter().flatten() {
            let variable = variable["fqid"].as_str().unwrap_or_default().to_owned();
            if !held.pairs.contains(&(variable.clone(), table.clone())) {
                return Err(format!("table page lists unplaced {variable}"));
            }
        }
        Ok(())
    });

    // Typed: an untyped page of a one-letter query can be all codes and documents, which
    // are shared and carry no held id.
    let searches: Vec<(String, &str)> = ('a'..='z')
        .flat_map(|q| ["register", "table", "variable"].map(|kind| (q.to_string(), kind)))
        .collect();
    let hits = AtomicUsize::new(0);
    run_all(
        "held search",
        &searches,
        |(q, kind)| format!("{q} {kind}"),
        |(q, kind)| {
            let query = [("q", q.as_str()), ("type", kind), ("limit", "200")];
            let page = get(port, &target("/api/search", &query))?;
            let data = &page["data"];
            let count = |group: &Value| group["items"].as_array().map_or(0, Vec::len);
            hits.fetch_add(count(data) + count(&data["steward"]), Ordering::Relaxed);
            held.check("search", &page)
        },
    );

    let families = Mutex::new(BTreeSet::new());
    run_all("held segments", &variables, Clone::clone, |variable| {
        held.segments(port, variable, &families)
    });
    // A classification is shared, but the variables that use it are the steward's.
    let families: Vec<String> = families
        .into_inner()
        .expect("the families")
        .into_iter()
        .collect();
    run_all("held classifications", &families, Clone::clone, |family| {
        pages(port, &format!("/api/catalog/{family}"), |page| {
            held.check("show", page)
        })
    });
    assert!(
        hits.load(Ordering::Relaxed) > 0,
        "no search returned a register, table or variable hit to check"
    );
    eprintln!(
        "held sweep: {} registers, {} tables, {} variables, {} classifications, {} search hits",
        registers.len(),
        tables.len(),
        variables.len(),
        families.len(),
        hits.load(Ordering::Relaxed)
    );
}
