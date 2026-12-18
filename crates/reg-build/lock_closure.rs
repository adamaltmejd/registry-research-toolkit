//! The `Cargo.lock` dependency traversal shared by `reg-build`'s build script (its
//! compiler digest) and `cargo xtask release-base-reuse` (its lockfile diff), included by
//! `#[path]` in both so the two read one closure. Pure: each caller keeps its own error
//! policy.

use std::collections::BTreeSet;

/// The indices of the lockfile entries `roots` reach through the lockfile's dependency
/// lists, in lockfile order. A dependency is `name`, `name version` or
/// `name version (source)`; every entry that matches the given parts counts. None when
/// an entry or a root is missing or malformed.
pub fn lock_closure(packages: &[toml::Value], roots: &[&str]) -> Option<BTreeSet<usize>> {
    fn field<'a>(entry: &'a toml::Table, key: &str) -> Option<&'a str> {
        entry.get(key).and_then(toml::Value::as_str)
    }
    let entries: Vec<&toml::Table> = packages
        .iter()
        .map(toml::Value::as_table)
        .collect::<Option<_>>()?;
    let mut seen = BTreeSet::new();
    let mut todo: Vec<String> = roots.iter().map(|r| (*r).to_owned()).collect();
    while let Some(dep) = todo.pop() {
        let mut parts = dep.split_whitespace();
        let name = parts.next()?;
        let version = parts.next();
        let source = parts
            .next()
            .map(|s| s.trim_start_matches('(').trim_end_matches(')'));
        let matches: Vec<usize> = (0..entries.len())
            .filter(|&i| {
                field(entries[i], "name") == Some(name)
                    && version.is_none_or(|v| field(entries[i], "version") == Some(v))
                    && source.is_none_or(|s| field(entries[i], "source") == Some(s))
            })
            .collect();
        if matches.is_empty() {
            return None;
        }
        for i in matches {
            if seen.insert(i) {
                for d in entries[i]
                    .get("dependencies")
                    .and_then(toml::Value::as_array)
                    .into_iter()
                    .flatten()
                {
                    todo.push(d.as_str()?.to_owned());
                }
            }
        }
    }
    Some(seen)
}
