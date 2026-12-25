//! Holdings compilation, publication verification and pinned source admission
//! (`cases/holdings`): `reg-build holdings` and `reg-build verify --steward-repo` on
//! the synthetic steward.

use std::fs;
use std::path::Path;
use std::process::Command;

use reg_conformance::{
    Scratch, cached_reader_artifact, cases, fixture, holdings_case, pinned_holdings,
};
use serde_json::Value;

use crate::common::cli::{Ran, column, exec, execute, reg_build, verify_holdings};
use crate::common::steward::{self, append, edit, locked_copy, read, splice_slot_family, write};
use crate::common::{read_json, run_all};

/// The `verify-refusals.json` cases of `variant`: each damages a copy of the published
/// `db` with its SQL, and verify must refuse it with its located code.
pub fn verify_refusals(db: &Path, base: &Path, root: &Path, variant: &str) {
    let cases = read_json(&holdings_case().join("verify-refusals.json")).unwrap();
    let cases: Vec<_> = cases
        .as_array()
        .unwrap()
        .iter()
        .filter(|case| case["variant"].as_str().unwrap_or("base") == variant)
        .collect();
    assert!(!cases.is_empty(), "no {variant} verify refusals");
    let dir = Scratch::new("verify-refusals").unwrap();
    for (n, case) in cases.iter().enumerate() {
        let damaged = dir.path().join(format!("{n}.db"));
        fs::copy(db, &damaged).unwrap();
        execute(&damaged, case["sql"].as_str().unwrap());
        verify_holdings(&damaged, base, root).refused(&[
            case["code"].as_str().unwrap(),
            case["location"].as_str().unwrap(),
        ]);
    }
}

/// `reg-build holdings` of the steward pinned in `dir` into `out`.
fn compile(dir: &Path, out: &Path) -> Ran {
    let holdings = pinned_holdings(dir).unwrap();
    exec(holdings.command().arg("--out").arg(out))
}

#[test]
fn compiled_pair_is_deterministic_and_verified() {
    // Fails if the compiler emits nondeterministic bytes, if verify refuses the pair
    // or accepts it against another base, or if verify trusts compiler counters
    // instead of the pinned source files (`verify-refusals.json`: exact-name/type
    // corruption and additions/removals keep those counters consistent, a duplicate
    // placement beside its disjoint allowed twin, a withheld required key, stored
    // delivery bounds replacing authored ones, a child data cell carried as a key, a
    // projection losing its parent key, swapped Code/Year associations, Late shortened
    // by a day, Code's coding caveat removed, a text body naming a steward working file,
    // a stored space renamed away from the config).
    let pair = steward::pair().unwrap();
    let holdings = &pair.holdings;
    let published = pair.dir.join("reg_meta_fixture.db");
    let dir = Scratch::new("holdings-twice").unwrap();
    let again = dir.path().join("again.db");
    exec(holdings.command().arg("--out").arg(&again)).ok();
    assert!(
        fs::read(&published).unwrap() == fs::read(&again).unwrap(),
        "two compiles of one pinned steward differ"
    );
    verify_holdings(&published, &holdings.base, &holdings.root).ok();
    let wrong_base = cached_reader_artifact(&fixture("base")).unwrap();
    verify_holdings(&published, &wrong_base, &holdings.root)
        .refused(&["holdings_catalog_mismatch"]);
    verify_refusals(&published, &holdings.base, &holdings.root, "base");
}

#[test]
fn rebase_reuses_only_unchanged_holdings() {
    // A release whose catalog is a restamp reuses the steward's holdings through
    // `--rebase`. Fails if the rebase changes more than the catalog pin (a rebase there
    // and back must give back the compiled bytes), if it refuses a later steward commit
    // that changes no input, or if it accepts a base of another generation or a changed
    // steward input, which a build would compile differently.
    let dir = Scratch::new("rebase").unwrap();
    let holdings = steward::holdings(dir.path()).unwrap();
    let built = dir.path().join("built.db");
    exec(holdings.command().arg("--out").arg(&built)).ok();
    let restamped = dir.path().join("restamped.db");
    reg_build([
        "restamp".as_ref(),
        holdings.base.as_os_str(),
        "--catalog-version".as_ref(),
        "9.9.9".as_ref(),
        "--out".as_ref(),
        restamped.as_os_str(),
    ])
    .ok();
    let rebase = |from: &Path, base: &Path, out: &Path| {
        let mut command = Command::new(reg_conformance::reg_build());
        command
            .args(["holdings", "--rebase"])
            .arg(from)
            .arg("--base")
            .arg(base)
            .args(["--steward", "fixture", "--steward-repo"])
            .arg(&holdings.root)
            .args(["--config", "steward.toml", "--out"])
            .arg(out);
        exec(&mut command)
    };
    // A bump commit: the toolkit pin moves, no steward input does.
    write(&holdings.root.join("toolkit.toml"), "tag = \"v9.9.9\"\n").unwrap();
    pinned_holdings(dir.path()).unwrap();
    let rebased = dir.path().join("rebased.db");
    rebase(&built, &restamped, &rebased).ok();
    let back = dir.path().join("back.db");
    rebase(&rebased, &holdings.base, &back).ok();
    assert!(
        fs::read(&built).unwrap() == fs::read(&back).unwrap(),
        "a rebase there and back changed the holdings"
    );
    let other = cached_reader_artifact(&fixture("base")).unwrap();
    rebase(&built, &other, &dir.path().join("other.db"))
        .refused(&["holdings_rebase_refused: catalog generation"]);
    // Same generation, one text changed: fails if the rebase trusts the generation,
    // which hashes the build's inputs, not the rows.
    let edited = dir.path().join("edited.db");
    fs::copy(&restamped, &edited).unwrap();
    let mut mode = fs::metadata(&edited).unwrap().permissions();
    std::os::unix::fs::PermissionsExt::set_mode(&mut mode, 0o644);
    fs::set_permissions(&edited, mode).unwrap();
    execute(
        &edited,
        "UPDATE text SET body = body || ' edited' WHERE id = (SELECT max(id) FROM text)",
    );
    rebase(&built, &edited, &dir.path().join("edited-holdings.db"))
        .refused(&["holdings_rebase_refused: catalog content"]);
    // A mode change keeps every pin and the manifest: fails if the rebase compares
    // pins only, not the commits' trees.
    let storage = holdings.root.join("storage.csv");
    let mut mode = fs::metadata(&storage).unwrap().permissions();
    std::os::unix::fs::PermissionsExt::set_mode(&mut mode, 0o755);
    fs::set_permissions(&storage, mode).unwrap();
    pinned_holdings(dir.path()).unwrap();
    rebase(&built, &restamped, &dir.path().join("mode.db"))
        .refused(&["holdings_rebase_refused: steward inputs changed"]);
    append(&holdings.root.join("storage.csv"), "\n").unwrap();
    pinned_holdings(dir.path()).unwrap();
    rebase(&built, &restamped, &dir.path().join("changed.db"))
        .refused(&["holdings_rebase_refused: steward input manifest"]);
}

/// Replace the steward's declared entity-time key with the case file `name`.
fn replace_key(root: &Path, name: &str) {
    edit(
        &root.join("holdings.toml"),
        "[[table.key]]\nentity = [\"demo/held/id\"]\ntime = []\nperiod_key = \"column\"\n\
         locator = \"fixture:declared-entity-time-key\"\n",
        &read(&holdings_case().join(name)).unwrap(),
        false,
    )
    .unwrap();
}

#[test]
fn verify_refuses_a_mapping_beside_its_held_row_key() {
    // Fails if a stored mapping is admitted beside its pinned held row-key claim: an
    // explicit missing-time-key hold must hold every column of the received table.
    // Also fails if the build report counts those columns as their own holds (the
    // compiler stamps the key's hold on each, and `Held` has its own) instead of
    // listing the table as blocked by its key: all 9 columns of Pool
    // (`steward/storage.csv`) under `row_key_held`, with the hold from
    // `row-key-hold.toml`.
    let dir = Scratch::new("held-key").unwrap();
    let root = locked_copy(dir.path()).unwrap();
    replace_key(&root, "row-key-hold.toml");
    let out = dir.path().join("held.db");
    let report = dir.path().join("report.json");
    let holdings = pinned_holdings(dir.path()).unwrap();
    exec(
        holdings
            .command()
            .arg("--out")
            .arg(&out)
            .arg("--report")
            .arg(&report),
    )
    .ok();
    let tables = read_json(&report).unwrap()["orderability"]["tables"].clone();
    let pool = tables
        .as_array()
        .unwrap()
        .iter()
        .find(|t| t["table"] == "Pool")
        .expect("Pool is reported");
    assert_eq!(pool["reasons"], serde_json::json!({"row_key_held": 9}));
    assert_eq!(pool["blocked"]["reason"], "row_key_held");
    assert_eq!(
        pool["blocked"]["holds"][0]["hold"],
        "required_time_key_absent: EventDate"
    );
    let base = cached_reader_artifact(&holdings_case().join("base")).unwrap();
    verify_holdings(&out, &base, &root).ok();
    verify_refusals(&out, &base, &root, "held-key");
}

/// `text` with the `[[table.column]]` block named `name` replaced by `with`.
fn replace_column(text: &str, name: &str, with: &str) -> String {
    let start = text
        .find(&format!("[[table.column]]\nname = \"{name}\""))
        .unwrap_or_else(|| panic!("no column {name}"));
    let end = start + 1 + text[start + 1..].find("[[table.column]]").unwrap();
    format!("{}{with}{}", &text[..start], &text[end..])
}

#[test]
fn held_binding_needs_its_follow_up() {
    // Fails if a held binding on an unrouted table is admitted without its follow-up:
    // a hold is a trust boundary, not permission to omit its reason. The table keeps a
    // valid earlier coding beside the held later meaning, as authored.
    let expected = read_json(&holdings_case().join("unrouted-pool.json")).unwrap();
    let dir = Scratch::new("unrouted").unwrap();
    let root = locked_copy(dir.path()).unwrap();
    let path = root.join("holdings.toml");
    let text = read(&path).unwrap();
    let start = text.find("[[table]]\nphysical_name = \"Pool\"").unwrap();
    let end = start
        + text[start..]
            .find("[[table]]\nphysical_name = \"Part A\"")
            .unwrap();
    let text = format!(
        "{}{}{}",
        &text[..start],
        read(&holdings_case().join("unrouted-pool.toml")).unwrap(),
        &text[end..]
    );
    let text = replace_column(
        &text,
        "Code",
        &read(&holdings_case().join("mixed-code.toml")).unwrap(),
    );
    let text = replace_column(
        &text,
        "Old",
        &read(&holdings_case().join("held-old-binding.toml")).unwrap(),
    );
    let text = text.replacen("table_pids = []", "table_pids = [\"demo/held\"]", 1);
    write(&path, &text).unwrap();
    edit(
        &path,
        "follow_up = \"https://example.invalid/issues/held-meaning\"",
        "follow_up = \" \"",
        true,
    )
    .unwrap();
    compile(dir.path(), &dir.path().join("held.db")).refused(&[&format!(
        "{}: {}:",
        expected["invalid_hold_column"].as_str().unwrap(),
        expected["invalid_hold_code"].as_str().unwrap(),
    )]);
}

#[test]
fn storage_export_replacement_refuses_vanished_columns() {
    // Fails if a new input pin silently drops a stale reviewed route, if the old pair
    // stops demanding its recorded source commit, or if a refused compile replaces the
    // published pair. Expectations come from the second export.
    let expected = read_json(&holdings_case().join("storage-update.json")).unwrap();
    let text = |key: &str| expected[key].as_str().unwrap();
    let dir = Scratch::new("storage-update").unwrap();
    let root = locked_copy(dir.path()).unwrap();
    let out = dir.path().join("published.db");
    compile(dir.path(), &out).ok();
    let original = fs::read(&out).unwrap();
    fs::copy(
        holdings_case().join("storage-next.csv"),
        root.join("storage.csv"),
    )
    .unwrap();
    let holdings = pinned_holdings(dir.path()).unwrap();
    verify_holdings(&out, &holdings.base, &root).refused(&[text("previous_pin_refusal")]);
    exec(holdings.command().arg("--out").arg(&out)).refused(&[
        text("refusal"),
        text("route_locator"),
        text("decision_locator"),
    ]);
    assert!(
        fs::read(&out).unwrap() == original,
        "a refusal replaced the pair"
    );
}

/// The `renames.json` placements of `case`.
fn rename_expected(case: &str) -> Vec<String> {
    let cases = read_json(&holdings_case().join("renames.json")).unwrap();
    serde_json::from_value(cases[case].clone()).unwrap()
}

/// Pool's placements of its physical column `name`, as `table variable start end`.
fn pool_placements(db: &Path, name: &str) -> Vec<String> {
    column(
        db,
        &format!(
            "SELECT m.table_pid||' '||m.variable_pid||' '||m.start||' '||m.end
             FROM holding_mapping m JOIN holding_column c ON c.id=m.column_id
             JOIN holding_table t ON t.id=c.holding_id
             WHERE t.physical_name='Pool' AND c.name='{name}' ORDER BY 1"
        ),
    )
}

#[test]
fn renamed_physical_column_matches_its_catalog_name() {
    // Fails if `[[rename]]` is ignored (the column lands unmatched), if it is looked up
    // after `[[rewrite]]` (the `Received_` strip leaves `Olde`, which no rename names),
    // or if the catalog name replaces the emitted physical name. The expected
    // placements (`renames.json`, `catalog`) come from the base frame and Pool's
    // authored delivery.
    let expected = rename_expected("catalog");
    let dir = Scratch::new("physical-rename").unwrap();
    let root = locked_copy(dir.path()).unwrap();
    edit(&root.join("storage.csv"), ",Old,", ",Received_Olde,", false).unwrap();
    append(
        &root.join("curation/readers/holdings.toml"),
        "\n[[rename]]\nphysical = \"Received_Olde\"\ncatalog = \"Old\"\nevidence = \"Synthetic export renames Old.\"\n",
    )
    .unwrap();
    let out = dir.path().join("renamed.db");
    compile(dir.path(), &out).ok();
    assert_eq!(pool_placements(&out, "Received_Olde"), expected);
}

#[test]
fn variable_rename_places_every_documented_spelling() {
    // Fails if a `variable` rename resolves its FQID to one spelling and folds by it:
    // `demo/held/value` is spelled `Old` to 2018 and `New` from 2019, so a single
    // spelling places only one of the Pool's two intervals. The expected placements
    // (`renames.json`, `variable`) come from the base frame and Pool's authored delivery.
    let expected = rename_expected("variable");
    let dir = Scratch::new("variable-rename").unwrap();
    let root = locked_copy(dir.path()).unwrap();
    let storage = root.join("storage.csv");
    edit(
        &storage,
        "Pool,BASE TABLE,Old,",
        "Pool,BASE TABLE,Value,",
        false,
    )
    .unwrap();
    edit(&storage, "dbo,Pool,BASE TABLE,New,int,,10,0,3\n", "", false).unwrap();
    append(
        &root.join("curation/readers/holdings.toml"),
        "\n[[rename]]\nphysical = \"Value\"\nvariable = \"demo/held/value\"\nevidence = \"Synthetic export drops the spelling change.\"\n",
    )
    .unwrap();
    let out = dir.path().join("variable.db");
    compile(dir.path(), &out).ok();
    assert_eq!(pool_placements(&out, "Value"), expected);
}

#[test]
fn table_less_mapping_places_on_every_documenting_table() {
    // Fails if a mapping that names no table places in only one of the tables that
    // document its variable (RelativeId in demo/held and demo/held/linked), ignores the
    // steward table's timelessness (Id would also place in the timeless
    // demo/owners/spare), if verify re-derives or key-checks those placements
    // differently from the compiler, or if a table-less mapping to a variable no table
    // documents is admitted. Expected rows (`derived.json`) come from the base frame
    // and Derived's authored delivery.
    let expected = read_json(&holdings_case().join("derived.json")).unwrap();
    let dir = Scratch::new("derived").unwrap();
    let root = locked_copy(dir.path()).unwrap();
    append(
        &root.join("storage.csv"),
        "dbo,Derived,BASE TABLE,Id,int,,10,0,1\ndbo,Derived,BASE TABLE,RelativeId,int,,10,0,2\n",
    )
    .unwrap();
    let topology = root.join("holdings.toml");
    append(
        &topology,
        &read(&holdings_case().join("derived.toml")).unwrap(),
    )
    .unwrap();
    let out = dir.path().join("derived.db");
    compile(dir.path(), &out).ok();
    assert_eq!(
        column(
            &out,
            "SELECT m.table_pid||' '||m.variable_pid||' '||m.start||' '||m.end||' '||m.carried
             FROM holding_mapping m JOIN holding_column c ON c.id=m.column_id
             JOIN holding_table t ON t.id=c.holding_id
             WHERE t.physical_name='Derived' ORDER BY 1"
        ),
        serde_json::from_value::<Vec<String>>(expected["placements"].clone()).unwrap()
    );
    let base = cached_reader_artifact(&holdings_case().join("base")).unwrap();
    verify_holdings(&out, &base, &root).ok();
    edit(
        &topology,
        "variable_pid = \"demo/held/relative-id\"",
        "variable_pid = \"demo/held/absent\"",
        false,
    )
    .unwrap();
    compile(dir.path(), &dir.path().join("absent.db"))
        .refused(&[expected["absent_variable"].as_str().unwrap()]);
}

#[test]
fn cumulative_table_keeps_the_newest_extract() {
    // Fails if compile keeps an older extract of a cumulative table dated, dates the
    // newest to its own year instead of from the table's start, or drops the
    // supersession; if verify re-derives the effective topology differently; or if
    // verify admits a kept extract shrunk back to its own year (`verify-refusals.json`,
    // variant `cumulative`). Expected rows (`cumulative.json`) come from the base frame
    // and the authored deliveries.
    let expected = read_json(&holdings_case().join("cumulative.json")).unwrap();
    let dir = Scratch::new("cumulative").unwrap();
    let root = locked_copy(dir.path()).unwrap();
    for year in [2019, 2021, 2022] {
        append(
            &root.join("storage.csv"),
            &format!("dbo,People {year},BASE TABLE,Id,int,,10,0,1\n"),
        )
        .unwrap();
    }
    append(
        &root.join("holdings.toml"),
        &read(&holdings_case().join("cumulative.toml")).unwrap(),
    )
    .unwrap();
    let out = dir.path().join("cumulative.db");
    compile(dir.path(), &out).ok();
    assert_eq!(
        column(
            &out,
            "SELECT h.physical_name||' '||h.disposition||' '||coalesce(h.delivery,'-')||' '||
                coalesce(s.physical_name,'-')||' '||
                coalesce((SELECT group_concat(p.start||'-'||p.end) FROM holding_period p WHERE p.holding_id=h.id),'-')||' '||
                (SELECT count(*) FROM holding_mapping m JOIN holding_column c ON c.id=m.column_id WHERE c.holding_id=h.id)
             FROM holding_table h LEFT JOIN holding_table s ON s.id=h.superseded_by
             WHERE h.physical_name LIKE 'People %' ORDER BY 1"
        ),
        serde_json::from_value::<Vec<String>>(expected["tables"].clone()).unwrap()
    );
    let base = cached_reader_artifact(&holdings_case().join("base")).unwrap();
    verify_holdings(&out, &base, &root).ok();
    verify_refusals(&out, &base, &root, "cumulative");
}

#[test]
fn schema_keyed_export_holds_one_name_in_two_schemas() {
    // Fails if a schema-keyed reader still keys tables by name (the aux twin of
    // Excluded refuses as a duplicate, or the unique physical name refuses it at
    // insert), if file names ignore the schema (both twins slug to `excluded`), or if
    // a repeated (schema, table) is admitted.
    let dir = Scratch::new("export-schema").unwrap();
    let root = locked_copy(dir.path()).unwrap();
    let storage = root.join("storage.csv");
    append(&storage, "aux,Excluded,BASE TABLE,Secret,int,,10,0,1\n").unwrap();
    edit(
        &root.join("curation/readers/holdings.toml"),
        "schema_keyed = false\n",
        "schema_keyed = true\n",
        false,
    )
    .unwrap();
    let topology = root.join("holdings.toml");
    edit(
        &topology,
        "[[table]]\n",
        "[[table]]\nschema_name = \"dbo\"\n",
        true,
    )
    .unwrap();
    append(
        &topology,
        "\n[[table]]\nschema_name = \"aux\"\nphysical_name = \"Excluded\"\n\
         disposition = \"excluded\"\ntable_pids = []\nreason = \"Outside the authored observation scope\"\n\
         locator = \"fixture:excluded-aux\"\n\n[[table.column]]\nname = \"Secret\"\n\
         unmap = \"Not observation data\"\nlocator = \"fixture:excluded-aux-secret\"\n",
    )
    .unwrap();
    let out = dir.path().join("schemas.db");
    compile(dir.path(), &out).ok();
    assert_eq!(
        column(
            &out,
            "SELECT schema_name||' '||file_name FROM holding_table
             WHERE physical_name='Excluded' ORDER BY 1"
        ),
        ["aux aux_excluded", "dbo dbo_excluded"]
    );
    let base = cached_reader_artifact(&holdings_case().join("base")).unwrap();
    verify_holdings(&out, &base, &root).ok();
    append(&storage, "dbo,Excluded,BASE TABLE,Secret,int,,10,0,1\n").unwrap();
    compile(dir.path(), &dir.path().join("repeated.db"))
        .refused(&["storage_export", "row=29: duplicate physical column"]);
}

#[test]
fn one_placement_in_two_spaces_is_two_databases_copies() {
    // Fails if the duplicate-placement check ignores the space (the aux copy of Part A
    // refuses beside the dbo original even in its own space), if it stops refusing
    // within one space (the single-space compile publishes), if a table is stored
    // in another space than its schema's, or if the orderable count lets the key `main`
    // places take away the only column of a table that carries it in `aux`: an order of
    // `aux` draws that column, so its table is not blocked.
    let dir = Scratch::new("export-spaces").unwrap();
    let root = locked_copy(dir.path()).unwrap();
    steward::split_schemas(&root).unwrap();
    append(
        &root.join("storage.csv"),
        "aux,Owner keys,BASE TABLE,Id,int,,10,0,1\n",
    )
    .unwrap();
    let carried = read(&cases().join("materialize/fixture/carried-key.toml")).unwrap();
    append(
        &root.join("holdings.toml"),
        &format!(
            "\n{}",
            carried.replace("[[table]]\n", "[[table]]\nschema_name = \"aux\"\n")
        ),
    )
    .unwrap();
    let out = dir.path().join("spaces.db");
    compile(dir.path(), &out)
        .refused(&["inventory_cell_conflict: undeclared duplicate physical placement"]);
    let holdings = pinned_holdings(dir.path()).unwrap();
    steward::declare_spaces(&root).unwrap();
    exec(holdings.command().arg("--out").arg(&out)).ok();
    assert_eq!(
        column(
            &out,
            "SELECT h.schema_name||' '||h.space||' '||s.ord FROM holding_table h
             JOIN holding_space s ON s.id=h.space WHERE h.physical_name='Part A' ORDER BY 1"
        ),
        ["aux aux 2", "dbo main 1"]
    );
    assert_eq!(
        column(
            &out,
            "SELECT b.reason FROM holding_blocked b JOIN holding_table h ON h.id=b.holding_id
             WHERE h.physical_name='Owner keys'"
        ),
        Vec::<String>::new()
    );
}

/// Apply the `refusals.toml` edits `edits` to the steward checkout at `root`.
fn apply(root: &Path, edits: &Value) -> Result<(), String> {
    for change in edits.as_array().into_iter().flatten() {
        let text = |key: &str| change.get(key).and_then(Value::as_str);
        let path = root.join(text("file").ok_or("an edit names no file")?);
        if let Some(from) = text("from") {
            let all = change.get("all").and_then(Value::as_bool) == Some(true);
            edit(&path, from, text("to").ok_or("`from` without `to`")?, all)?;
        } else if let Some(drop) = text("drop") {
            let kept = read(&path)?;
            if !kept.contains(drop) {
                return Err(format!("{}: no {drop:?} to drop", path.display()));
            }
            let kept: String = kept
                .split_inclusive('\n')
                .filter(|l| !l.contains(drop))
                .collect();
            write(&path, &kept)?;
        } else if let Some(tail) = text("append") {
            append(&path, tail)?;
        } else if let Some(case) = text("append_case") {
            append(&path, &read(&holdings_case().join(case))?)?;
        } else {
            return Err(format!("an edit of {} changes nothing", path.display()));
        }
    }
    Ok(())
}

#[test]
fn holdings_refuse_invalid_authored_inputs() {
    // Each case in `refusals.toml` names the regression its edit catches. Also fails
    // if a refusal replaces the previous publication or leaves a staging file.
    let corpus = crate::common::read_toml(&holdings_case().join("refusals.toml")).unwrap();
    let cases: Vec<Value> = serde_json::to_value(&corpus["refusal"])
        .unwrap()
        .as_array()
        .unwrap()
        .clone();
    run_all(
        "holdings refusals",
        &cases,
        |case| case["name"].as_str().unwrap_or("?").to_owned(),
        |case| {
            let dir = Scratch::new("holdings-refusal")?;
            let root = locked_copy(dir.path())?;
            if case["slot_family"] == true {
                splice_slot_family(&root)?;
            }
            if case["census"] == true {
                steward::install_census(&root)?;
            }
            apply(&root, &case["edit"])?;
            let holdings = pinned_holdings(dir.path())?;
            if let Some(file) = case["assume_unchanged"].as_str() {
                exec(Command::new("git").arg("-C").arg(&root).args([
                    "update-index",
                    "--assume-unchanged",
                    file,
                ]))
                .ok();
            }
            apply(&root, &case["after_pin"])?;
            let out = dir.path().join("refused.db");
            fs::write(&out, b"previous publication").unwrap();
            let located: Vec<&str> = case["located"]
                .as_array()
                .ok_or("no located")?
                .iter()
                .filter_map(Value::as_str)
                .collect();
            exec(holdings.command().arg("--out").arg(&out)).refused(&located);
            assert_eq!(fs::read(&out).unwrap(), b"previous publication");
            let staged: Vec<_> = fs::read_dir(dir.path())
                .unwrap()
                .flatten()
                .map(|e| e.file_name().to_string_lossy().into_owned())
                .filter(|name| name.starts_with('.') && name.contains(".holdings-"))
                .collect();
            assert!(staged.is_empty(), "staging left behind: {staged:?}");
            Ok(())
        },
    );
}

#[test]
fn verify_refuses_invented_family_evidence() {
    // Changing every stored slot family keeps distinct indices and agreement inside
    // the artifact. Fails if verify trusts that compiler output instead of refusing
    // it against the pinned steward source. The family's served placements are the
    // materialize `slot-family` case.
    let refusal =
        &read_json(&holdings_case().join("slot-family/expected.json")).unwrap()["verify_refusal"];
    let dir = Scratch::new("slot-family").unwrap();
    let root = locked_copy(dir.path()).unwrap();
    splice_slot_family(&root).unwrap();
    let out = dir.path().join("family.db");
    compile(dir.path(), &out).ok();
    let base = cached_reader_artifact(&holdings_case().join("base")).unwrap();
    verify_holdings(&out, &base, &root).ok();
    execute(&out, refusal["sql"].as_str().unwrap());
    verify_holdings(&out, &base, &root).refused(&[
        refusal["code"].as_str().unwrap(),
        refusal["location"].as_str().unwrap(),
    ]);
}

#[test]
fn lineage_lock_keys_on_the_base_generation() {
    // A steward locked against a base compiles against a restamp of it without a
    // re-lock, and refuses a base of another generation with `premise-changed`. Fails
    // if a premise on a base id records the file digest again (`catalog_sha256`): every
    // release's restamp would then move every steward lock and no holdings rebase
    // would apply.
    let dir = Scratch::new("lineage-generation").unwrap();
    let holdings = steward::holdings(dir.path()).unwrap();
    let compile = |base: &Path, out: &str| {
        exec(
            Command::new(reg_conformance::reg_build())
                .arg("holdings")
                .arg("--base")
                .arg(base)
                .args(["--steward", "fixture", "--steward-repo"])
                .arg(&holdings.root)
                .args(["--config", "steward.toml", "--out"])
                .arg(dir.path().join(out)),
        )
    };
    let restamped = dir.path().join("restamped.db");
    reg_build([
        "restamp".as_ref(),
        holdings.base.as_os_str(),
        "--catalog-version".as_ref(),
        "9.9.9".as_ref(),
        "--out".as_ref(),
        restamped.as_os_str(),
    ])
    .ok();
    compile(&restamped, "restamped-holdings.db").ok();
    let other = dir.path().join("other-generation.db");
    fs::copy(&holdings.base, &other).unwrap();
    let mut mode = fs::metadata(&other).unwrap().permissions();
    std::os::unix::fs::PermissionsExt::set_mode(&mut mode, 0o644);
    fs::set_permissions(&other, mode).unwrap();
    execute(
        &other,
        &format!(
            "UPDATE meta SET value='{}' WHERE key='generation_id'",
            "0".repeat(64)
        ),
    );
    compile(&other, "not-published.db").refused(&["premise-changed"]);
    assert!(!dir.path().join("not-published.db").exists());
}

#[test]
fn pin_refresh_readmits_a_relocked_steward() {
    // Fails if `reg-build pin` computes a digest the compiler does not (a directory pin
    // over another file walk), leaves a changed pin stale, adds or drops a pin, or
    // rewrites the config's own formatting (a trailing comment on the changed pin): the
    // steward bump re-locks, refreshes the pins and must then compile.
    let dir = Scratch::new("pin-refresh").unwrap();
    let holdings = steward::holdings(dir.path()).unwrap();
    let config = holdings.root.join("steward.toml");
    let text = read(&config).unwrap();
    let start = text.find("\"curation\" = \"").unwrap();
    let end = start + text[start..].find('\n').unwrap();
    let comment = " # the curation tree";
    write(
        &config,
        &format!("{}{comment}{}", &text[..end], &text[end..]),
    )
    .unwrap();
    let pins = |text: &str| {
        let value: toml::Value = toml::from_str(text).unwrap();
        value["pins"].as_table().unwrap().clone()
    };
    let before = pins(&read(&config).unwrap());
    append(
        &holdings.root.join("curation/readers/holdings.toml"),
        "\n# re-locked\n",
    )
    .unwrap();
    let git = |args: &[&str]| {
        let status = Command::new("git")
            .args(args)
            .current_dir(&holdings.root)
            .status()
            .unwrap();
        assert!(status.success());
    };
    git(&["commit", "--quiet", "-am", "re-lock"]);
    let out = dir.path().join("pinned.db");
    exec(holdings.command().arg("--out").arg(&out)).refused(&["holdings_input_digest_mismatch"]);
    exec(
        Command::new(reg_conformance::reg_build())
            .args(["pin", "--steward-repo"])
            .arg(&holdings.root)
            .args(["--config", "steward.toml"]),
    )
    .ok();
    let text = read(&config).unwrap();
    let after = pins(&text);
    assert!(before.keys().eq(after.keys()), "pin added or dropped a pin");
    assert_ne!(
        before["curation"], after["curation"],
        "the changed pin is stale"
    );
    assert!(text.contains(comment), "the config's comment was rewritten");
    git(&["commit", "--quiet", "-am", "refresh pins"]);
    exec(holdings.command().arg("--out").arg(&out)).ok();
}

#[test]
fn pin_names_the_repository_not_the_transport() {
    // Fails if the pin records the origin URL as given, so a pair built from an HTTPS
    // clone (steward CI) is refused by verify on an SSH clone (a local checkout), or if
    // an origin that names no repository (a local path) is admitted as the pin.
    let dir = Scratch::new("origin-transport").unwrap();
    let holdings = steward::holdings(dir.path()).unwrap();
    let out = dir.path().join("https.db");
    exec(holdings.command().arg("--out").arg(&out)).ok();
    let origin = |url: &str| {
        let status = Command::new("git")
            .args(["remote", "set-url", "origin", url])
            .current_dir(&holdings.root)
            .status()
            .unwrap();
        assert!(status.success());
    };
    origin("git@Example.invalid:fixture/Steward.git");
    verify_holdings(&out, &holdings.base, &holdings.root).ok();
    origin("/srv/git/steward.git");
    verify_holdings(&out, &holdings.base, &holdings.root).refused(&["holdings_pin_invalid"]);
}
