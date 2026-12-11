//! The regmeta plugin ships the export gate's files for projects to copy
//! (`plugins/regmeta/skills/project-setup/pinned/`), so they must be the gate's own
//! bytes: `export_gate.R` as `reg_export_gate/export_gate.R`, and each schema and policy
//! as the file of the same name in `reg_export_gate/schemas/`. Regression caught: a gate
//! change in `reg_export_gate/` without the plugin's copy (and its pins) following, or
//! an edit to the plugin's copy alone. The plugin's own `cell_key.R` has no twin.

use std::fs;
use std::path::Path;

#[test]
fn plugin_gate_files_are_the_gates_bytes() {
    let root = Path::new(env!("CARGO_MANIFEST_DIR")).join("../..");
    let pinned = root.join("plugins/regmeta/skills/project-setup/pinned");
    let mut checked = 0;
    let mut differ = Vec::new();
    for entry in fs::read_dir(&pinned).expect("the plugin's pinned folder") {
        let name = entry.unwrap().file_name().into_string().unwrap();
        let source = if name == "export_gate.R" {
            root.join("reg_export_gate/export_gate.R")
        } else if name.ends_with(".json") {
            root.join("reg_export_gate/schemas").join(&name)
        } else {
            continue;
        };
        let ours = fs::read(pinned.join(&name)).unwrap();
        match fs::read(&source) {
            Ok(theirs) if theirs == ours => checked += 1,
            Ok(_) => differ.push(format!("{name}: differs from {}", source.display())),
            Err(e) => differ.push(format!("{name}: {}: {e}", source.display())),
        }
    }
    assert!(differ.is_empty(), "plugin gate files: {differ:#?}");
    assert_eq!(checked, 3, "export_gate.R, the schema and the policy");
}
