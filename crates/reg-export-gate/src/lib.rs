//! The export gate (`reg_export_gate/DESIGN.md`; Rust specifics in this
//! crate's DESIGN.md). Findings name schema files, columns, positions and rules,
//! never a value or an author's name.

mod backstop;
mod cells;
mod disclosure;
mod export;
mod inventory;
mod model;
mod review;
mod rules;
mod schema;
mod source;
mod structure;

use std::path::Path;

use serde::Serialize;

pub use review::{Baseline, PAGE_ROWS, View, render};
pub use schema::stale_pin_note;
pub use schema::{
    Bound, CellKey, Column, ColumnType, File, Policy, PtableRow, Role, STOCK, Schema, SchemaRef,
};
pub use source::{Source, source_hash};
pub use structure::{Caps, MAX_DECODED_BYTES, MAX_RECORD_BYTES};

/// The receipt's reserved name: never a data file, never in staging.
pub const RECEIPT: &str = "receipt.json";
/// The gate version every receipt and report records.
pub const VERSION: &str = env!("CARGO_PKG_VERSION");

/// The gate, as receipts, reviews and renders name it.
#[derive(Serialize)]
struct Gate {
    implementation: &'static str,
    version: &'static str,
}

const GATE: Gate = Gate {
    implementation: "rust",
    version: VERSION,
};

/// The refusal category: the one thing a failed check tells the agent.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Code {
    Setup,
    Inventory,
    Structure,
    Disclosure,
    Backstop,
    Delivery,
}

impl Code {
    #[must_use]
    pub fn as_str(self) -> &'static str {
        match self {
            Code::Setup => "setup",
            Code::Inventory => "inventory",
            Code::Structure => "structure",
            Code::Disclosure => "disclosure",
            Code::Backstop => "backstop",
            Code::Delivery => "delivery",
        }
    }

    /// The binary's exit status for a refusal of this category.
    #[must_use]
    pub fn exit_code(self) -> u8 {
        match self {
            Code::Setup => 10,
            Code::Inventory => 11,
            Code::Structure => 12,
            Code::Disclosure => 13,
            Code::Backstop => 14,
            Code::Delivery => 15,
        }
    }
}

/// One located finding. `file` and `column` are names the schema declares (or
/// the receipt's); an undeclared file or column is located by its 1-based
/// `position`, since its name is the author's and can be a value.
#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize)]
pub struct Finding {
    pub file: Option<String>,
    pub column: Option<String>,
    pub position: Option<usize>,
    pub rule: &'static str,
}

impl Finding {
    pub(crate) fn rule(rule: &'static str) -> Self {
        Finding {
            file: None,
            column: None,
            position: None,
            rule,
        }
    }

    pub(crate) fn file(rule: &'static str, file: &str) -> Self {
        Finding {
            file: Some(file.to_owned()),
            ..Finding::rule(rule)
        }
    }

    pub(crate) fn column(rule: &'static str, file: &str, column: &str) -> Self {
        Finding {
            column: Some(column.to_owned()),
            ..Finding::file(rule, file)
        }
    }

    pub(crate) fn position(rule: &'static str, file: Option<&str>, position: usize) -> Self {
        Finding {
            file: file.map(str::to_owned),
            position: Some(position),
            ..Finding::rule(rule)
        }
    }
}

/// A refused check: its category and every finding of the step that refused.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Refusal {
    pub code: Code,
    pub findings: Vec<Finding>,
}

impl Refusal {
    pub(crate) fn setup(finding: Finding) -> Self {
        Refusal {
            code: Code::Setup,
            findings: vec![finding],
        }
    }
}

/// A pass: its file count and its review.
struct Exported {
    files: usize,
    review: Vec<u8>,
}

fn run(
    staging: &Path,
    output: &Path,
    schema: Option<&Path>,
    policy: Option<&Path>,
    source: &Source,
    baseline: Option<&Baseline>,
    sizes: &mut export::Sizes,
) -> Result<Exported, Refusal> {
    export::check_paths(staging, output)?;
    export::clear_output(output)?;
    let schema = schema::load_schema(schema)?;
    let policy = schema::load_policy(policy, &schema)?;
    sizes.caps = Some(policy.caps());
    if !source.valid() {
        return Err(Refusal::setup(Finding::rule("source_invalid")));
    }
    inventory::check(staging, &schema)?;
    let candidates = structure::check(staging, &schema, &policy, sizes)?;
    disclosure::check(&candidates)?;
    let published = disclosure::apply(&candidates, &policy);
    backstop::check(&published)?;
    let files = export::rewritten(&schema, &policy, source, &published, sizes)?;
    // The review is part of a pass: the runner seals it beside the export and
    // `review` reads it back, so one over the record cap refuses before
    // anything is written. A pass always has one: every rewrite read back.
    let flags: Vec<_> = published.into_iter().map(|p| p.flags).collect();
    let review = review::review(&schema, &policy, &files, &flags, baseline)
        .map(|r| export::json_bytes(&r))
        .ok_or_else(|| Refusal::setup(Finding::rule("internal_error")))?;
    if review.len() as u64 > MAX_RECORD_BYTES {
        return Err(Refusal {
            code: Code::Structure,
            findings: vec![Finding::file("too_large", export::REVIEW)],
        });
    }
    export::place(output, &files)?;
    Ok(Exported {
        files: files.len() - 1,
        review,
    })
}

/// The schema and policy loaded exactly as [`export_gate`] loads them, and
/// nothing more: whether this gate can check under them. A refusal is `setup`,
/// its findings those a check would give; a panic is `internal_error`. The
/// `Ok` is a warning for the caller to show, set when the policy has the name
/// and version of the one the toolkit ships but other bytes.
///
/// # Errors
///
/// The refusal.
pub fn check_config(schema: &Path, policy: &Path) -> Result<Option<String>, Refusal> {
    caught(|| {
        let schema = schema::load_schema(Some(schema))?;
        schema::load_policy(Some(policy), &schema).map(|p| schema::edited_shipped_policy(&p))
    })
}

/// A panic is `internal_error`, with no message kept.
fn caught<T>(f: impl FnOnce() -> Result<T, Refusal>) -> Result<T, Refusal> {
    std::panic::catch_unwind(std::panic::AssertUnwindSafe(f))
        .unwrap_or_else(|_| Err(Refusal::setup(Finding::rule("internal_error"))))
}

/// The whole gate over the complete candidate output in `staging`: the paths,
/// clearing a prior export in `output`, the schema and policy, then inventory,
/// structure, disclosure (its refusals, then the control: counts written from
/// their truths and cell keys, small cells suppressed, statistics rounded) and
/// the identifier backstop over what is published. Setup stops at its first
/// finding; each later step collects every finding over all files, and the
/// gate stops at the first step with one. Only when every file passes does it
/// write each published table, with `receipt.json`, as `output`. A refusal
/// after the paths check leaves no `output` folder (unless it held something
/// not the gate's to clear); a refusal of the paths themselves leaves `output`
/// as it was. The report goes to `.diagnostics/` beside `output` wherever that
/// touches neither it nor staging, and only if staging resolves; on a pass,
/// the review beside it compares the export with `baseline`, if given, and
/// carries the review flags (`reg_export_gate/DESIGN.md`, "Review"). The
/// baseline changes the result only where it makes the review too large to
/// read back (`too_large` on the review). Staging is left as it was. A panic is
/// `internal_error`.
///
/// # Errors
///
/// The refusal, with its code and findings.
pub fn export_gate(
    staging: &Path,
    output: &Path,
    schema: Option<&Path>,
    policy: Option<&Path>,
    source: &Source,
    baseline: Option<&Baseline>,
) -> Result<usize, Refusal> {
    // `out/` names the same folder as `out`, but a trailing separator makes
    // the OS follow a link there; every step sees the plain spelling.
    let output = &output
        .file_name()
        .map_or_else(|| output.to_path_buf(), |n| export::parent(output).join(n));
    let mut sizes = export::Sizes::default();
    let result = caught(|| {
        run(
            staging, output, schema, policy, source, baseline, &mut sizes,
        )
    });
    let _ = caught(|| {
        export::write_report(
            staging,
            output,
            result.as_ref().err(),
            &sizes,
            result.as_ref().ok().map(|e| e.review.as_slice()),
        );
        Ok(())
    });
    result.map(|e| e.files)
}
