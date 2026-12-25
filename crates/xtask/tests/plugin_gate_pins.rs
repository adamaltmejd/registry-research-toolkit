//! The regkit plugin ships the export gate's files for projects to copy
//! (`plugins/regkit/skills/project-setup/pinned/`) and pins them by SHA-256 in three
//! places a project or agent reads: `PINS` in the template's `run.R` (MONA), `[gate]`
//! in the template's `runner.toml` (the schema and the policy) and the table in the
//! research skill's `references/export-gate.md`; `[gate]` also by the file's own `name`
//! and `version`. Regression caught: a file in `pinned/` replaced (a gate change, a
//! `cell_key.R` change) while one of those pins still names the old bytes or version,
//! so every new project stops on its first run.
//!
//! The plugin ships with the release (crates/DESIGN.md, "Distribution"), so the R gate
//! and the stock files in `pinned/` are copies of `reg_export_gate/`'s. Regression
//! caught: a gate change that leaves the copy, so the release's plugin pins the old gate.
//! A gate change copies them, updates the three pins, and in `export-gate.md` the pinned
//! version line and its "What changed" list (no test reads that prose, nor the version in
//! `template/AGENTS.md`).

use std::collections::BTreeMap;
use std::fs;
use std::path::Path;

use reg_core::{is_sha256_hex, sha256_hex};

/// `name` → 64-hex pin, from every line holding a backquoted or quoted file name and a
/// 64-hex digest.
fn pins_in(text: &str, quote: char) -> BTreeMap<String, String> {
    let mut pins = BTreeMap::new();
    for line in text.lines() {
        let parts: Vec<&str> = line.split(quote).collect();
        let name = parts.iter().find(|p| {
            Path::new(p)
                .extension()
                .is_some_and(|e| e == "R" || e == "json")
        });
        let digest = parts.iter().find(|p| is_sha256_hex(p));
        if let (Some(name), Some(digest)) = (name, digest) {
            pins.insert((*name).to_owned(), (*digest).to_owned());
        }
    }
    pins
}

#[test]
fn plugin_gate_pins_name_the_shipped_bytes() {
    let skills = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../plugins/regkit/skills");
    let pinned = skills.join("project-setup/pinned");
    let read = |p: &Path| fs::read_to_string(p).unwrap_or_else(|e| panic!("{}: {e}", p.display()));

    let mut shipped = BTreeMap::new();
    for entry in fs::read_dir(&pinned).expect("the plugin's pinned folder") {
        let path = entry.unwrap().path();
        let name = path.file_name().unwrap().to_str().unwrap().to_owned();
        shipped.insert(name, sha256_hex(fs::read(&path).unwrap()));
    }

    let gate = skills.join("../../../reg_export_gate");
    for source in [
        "export_gate.R",
        "schemas/aggregates.schema.json",
        "schemas/aggregates-min10.policy.json",
    ] {
        let name = Path::new(source).file_name().unwrap().to_str().unwrap();
        let bytes = fs::read(gate.join(source)).unwrap_or_else(|e| panic!("{source}: {e}"));
        assert_eq!(
            shipped.get(name),
            Some(&sha256_hex(bytes)),
            "pinned/{name} is not reg_export_gate/{source}: copy it and update its pins"
        );
    }

    let run_r = pins_in(&read(&skills.join("project-setup/template/run.R")), '"');
    let table = pins_in(
        &read(&skills.join("research/references/export-gate.md")),
        '`',
    );
    let runner: toml::Table =
        toml::from_str(&read(&skills.join("project-setup/template/runner.toml"))).unwrap();
    let mut runner_pins = BTreeMap::new();
    let mut wrong = Vec::new();
    for kind in ["schema", "policy"] {
        let pin = &runner["gate"][kind];
        let file = format!("{}.{kind}.json", pin["name"].as_str().unwrap());
        runner_pins.insert(file.clone(), pin["sha256"].as_str().unwrap().to_owned());
        // The runner also checks the file's own name and version against the pin.
        if let Ok(text) = fs::read_to_string(pinned.join(&file)) {
            let own: serde_json::Value = serde_json::from_str(&text).unwrap();
            for field in ["name", "version"] {
                let pinned_as = pin[field].to_string().trim_matches('"').to_owned();
                let is = own[field].to_string().trim_matches('"').to_owned();
                if pinned_as != is {
                    wrong.push(format!(
                        "template/runner.toml [gate] {kind}.{field} is {pinned_as}, {file} says {is}"
                    ));
                }
            }
        }
    }

    for (place, pins, every) in [
        ("template/run.R PINS", &run_r, true),
        ("export-gate.md table", &table, true),
        ("template/runner.toml [gate]", &runner_pins, false),
    ] {
        if every {
            for name in shipped.keys().filter(|n| !pins.contains_key(*n)) {
                wrong.push(format!("{place}: no pin for {name}"));
            }
        }
        for (name, digest) in pins {
            match shipped.get(name) {
                Some(actual) if actual == digest => {}
                Some(actual) => wrong.push(format!("{place}: {name} pinned {digest}, is {actual}")),
                None => wrong.push(format!("{place}: {name} is not in pinned/")),
            }
        }
    }
    assert!(wrong.is_empty(), "plugin gate pins: {wrong:#?}");
    assert_eq!(
        shipped.len(),
        4,
        "export_gate.R, the schema, the policy, cell_key.R"
    );
}
