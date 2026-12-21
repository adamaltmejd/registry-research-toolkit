//! `reg-export-gate`: the export gate's binary (this crate's DESIGN.md).
//!
//! - `check --staging DIR --output DIR --source COMMIT [--schema FILE]
//!   [--policy FILE] [--baseline DIR --baseline-receipt SHA256]`: the gate as
//!   the R gate's `export_gate()` runs it; the source is the commit the caller
//!   ran, and the baseline the approved export its review compares with.
//! - `check-config --schema FILE --policy FILE`: loads the schema and policy as
//!   `check` does and checks nothing else, so a caller learns before a job
//!   runs whether this gate can check under them.
//! - `source-hash DIR PATH...`: the tree hash of PATH (files or folders
//!   under DIR), as MONA's `run.R` records it, so a researcher can match a
//!   receipt's `tree` to a commit.
//! - `review --export DIR --receipt SHA256 --schema FILE --flags FILE
//!   [--baseline DIR --baseline-receipt SHA256] [--flagged]
//!   [--table FILE:TABLE [--start N]]`: one view of the rendered review of a
//!   sealed export, as JSON on stdout.
//! - `stock --out DIR`: writes the stock schema and policy this gate ships,
//!   byte for byte, into DIR (made if absent) as `<name>.schema.json` and
//!   `<name>.policy.json`, and prints each file name (exit 2 for an empty DIR
//!   or when it cannot write one), so a runner server can install the files its
//!   gate reads.
//! - `--version`: the gate's version, as its receipts name it.
//! - `help`, `-h`, `--help` (alone, or `-h`/`--help` as a mode's first argument):
//!   the usage on stdout, exit 0.
//!
//! `check` prints one line on stdout, `pass` or `refused: <code>`, and nothing
//! else (findings go only to the report, since the pipeline reads its output).
//! `review` prints the render on a pass and `check-config` prints `pass`; on a
//! refusal, each prints `refused: <code>` on stdout and its findings on stderr
//! (`check-config` refuses only `setup`). Exit status: 0 pass, 2 usage, then the
//! refusal's category (10 setup, 11 inventory, 12 structure, 13 disclosure,
//! 14 backstop, 15 delivery). `source-hash` prints the hash, or exits 1 when
//! it cannot read an entry or the entry is a link or another type.

use std::ffi::OsString;
use std::io::Write as _;
use std::path::PathBuf;
use std::process::ExitCode;

use reg_export_gate::{
    Baseline, Code, Refusal, STOCK, Source, View, check_config, export_gate, render, source_hash,
    stale_pin_note,
};

/// Fixed text: an argument is never echoed, since the pipeline chose it.
const USAGE: &str = "usage:
  reg-export-gate check --staging DIR --output DIR --source COMMIT
                        [--schema FILE] [--policy FILE]
                        [--baseline DIR --baseline-receipt SHA256]
  reg-export-gate review --export DIR --receipt SHA256 --schema FILE --flags FILE
                         [--baseline DIR --baseline-receipt SHA256] [--flagged]
                         [--table FILE:TABLE [--start N]]
  reg-export-gate check-config --schema FILE --policy FILE
  reg-export-gate source-hash DIR PATH...
  reg-export-gate stock --out DIR
  reg-export-gate --version
";

enum Command {
    Check {
        staging: PathBuf,
        output: PathBuf,
        schema: Option<PathBuf>,
        policy: Option<PathBuf>,
        source: Source,
        baseline: Option<Baseline>,
    },
    Review {
        export: PathBuf,
        receipt: String,
        schema: PathBuf,
        flags: PathBuf,
        baseline: Option<Baseline>,
        view: View,
    },
    Config {
        schema: PathBuf,
        policy: PathBuf,
    },
}

/// The command, or `None` for anything else: an unknown mode or flag, a flag
/// given twice, without a value or not of its mode, a required flag missing,
/// a baseline without its receipt (or the reverse), or a view flag outside
/// `review`, a start without a table, or a place that is not a number.
fn parse(mut args: impl Iterator<Item = OsString>) -> Option<Command> {
    let mode = args.next()?;
    let mode = mode.to_str()?;
    if !["check", "review", "check-config"].contains(&mode) {
        return None;
    }
    let mut flags: [(&str, Option<OsString>); 12] = [
        ("--staging", None),
        ("--output", None),
        ("--schema", None),
        ("--policy", None),
        ("--export", None),
        ("--receipt", None),
        ("--flags", None),
        ("--baseline", None),
        ("--baseline-receipt", None),
        ("--source", None),
        ("--table", None),
        ("--start", None),
    ];
    let mut flagged = false;
    while let Some(flag) = args.next() {
        let flag = flag.to_str()?;
        // The one flag without a value.
        if flag == "--flagged" && !flagged {
            flagged = true;
            continue;
        }
        let slot = flags.iter_mut().find(|(name, _)| *name == flag)?;
        if slot.1.replace(args.next()?).is_some() {
            return None;
        }
    }
    let [
        staging,
        output,
        schema,
        policy,
        export,
        receipt,
        flags_file,
        baseline,
        baseline_receipt,
        source,
        table,
        start,
    ] = flags.map(|(_, value)| value);
    let baseline = match (baseline, baseline_receipt) {
        (None, None) => None,
        (Some(folder), Some(receipt)) => Some(Baseline {
            folder: folder.into(),
            // Any text: a hash that is not one only fails to verify, so the
            // review input never decides whether the check runs.
            receipt: receipt.into_string().ok()?,
        }),
        _ => return None,
    };
    let view = view(flagged, table, start)?;
    if mode != "review" && (view.flagged || view.table.is_some()) {
        return None;
    }
    if mode == "check-config" {
        let others = [staging, output, export, receipt, flags_file, source];
        if baseline.is_some() || others.iter().any(Option::is_some) {
            return None;
        }
        return Some(Command::Config {
            schema: schema?.into(),
            policy: policy?.into(),
        });
    }
    if mode == "review" {
        if staging.is_some() || output.is_some() || policy.is_some() || source.is_some() {
            return None;
        }
        let receipt = receipt?
            .into_string()
            .ok()
            .filter(|r| reg_core::is_sha256_hex(r))?;
        return Some(Command::Review {
            export: export?.into(),
            receipt,
            schema: schema?.into(),
            flags: flags_file?.into(),
            baseline,
            view,
        });
    }
    if export.is_some() || receipt.is_some() || flags_file.is_some() {
        return None;
    }
    Some(Command::Check {
        staging: staging?.into(),
        output: output?.into(),
        schema: schema.map(PathBuf::from),
        policy: policy.map(PathBuf::from),
        // Any text: one that is not a commit id refuses `source_invalid`.
        source: Source::Commit(source?.into_string().ok()?),
        baseline,
    })
}

/// The review's view: `--table FILE:TABLE` as two places, `--start N` only with
/// a table.
fn view(flagged: bool, table: Option<OsString>, start: Option<OsString>) -> Option<View> {
    let table: Option<(usize, usize)> = match table {
        None => None,
        Some(v) => {
            let v = v.into_string().ok()?;
            let (file, table) = v.split_once(':')?;
            Some((file.parse().ok()?, table.parse().ok()?))
        }
    };
    let start = match start {
        None => 0,
        Some(_) if table.is_none() => return None,
        Some(v) => v.into_string().ok()?.parse().ok()?,
    };
    Some(View {
        flagged,
        table,
        start,
    })
}

/// One line per finding on stderr, for the reviewer: the rule, then where.
/// A finding never holds a value (`Finding`).
fn print_findings(refusal: &Refusal) {
    let mut err = std::io::stderr().lock();
    for f in &refusal.findings {
        let _ = write!(err, "{}", f.rule);
        if let Some(file) = &f.file {
            let _ = write!(err, " file={file}");
        }
        if let Some(column) = &f.column {
            let _ = write!(err, " column={column}");
        }
        if let Some(position) = f.position {
            let _ = write!(err, " position={position}");
        }
        let _ = writeln!(err);
    }
}

/// The command's output on a pass (the render, for `review`), or its refusal.
fn run(command: &Command) -> Result<Option<Vec<u8>>, Refusal> {
    match command {
        Command::Check {
            staging,
            output,
            schema,
            policy,
            source,
            baseline,
        } => export_gate(
            staging,
            output,
            schema.as_deref(),
            policy.as_deref(),
            source,
            baseline.as_ref(),
        )
        .map(|_| None),
        Command::Review {
            export,
            receipt,
            schema,
            flags,
            baseline,
            view,
        } => render(export, receipt, schema, flags, baseline.as_ref(), *view).map(|render| {
            let mut bytes = serde_json::to_vec_pretty(&render).expect("serializable");
            bytes.push(b'\n');
            Some(bytes)
        }),
        Command::Config { schema, policy } => check_config(schema, policy).map(|warning| {
            if let Some(warning) = warning {
                let _ = writeln!(std::io::stderr(), "{warning}");
            }
            None
        }),
    }
}

/// `help`, `-h` or `--help` alone, or as a mode's first argument. Nothing else is
/// scanned for them.
fn help() -> bool {
    let args: Vec<OsString> = std::env::args_os().skip(1).take(2).collect();
    let is_flag = |a: &OsString| a == "-h" || a == "--help";
    match &args[..] {
        [only] => is_flag(only) || only == "help",
        [mode, flag] => {
            ["check", "review", "check-config", "source-hash", "stock"]
                .iter()
                .any(|m| mode == m)
                && is_flag(flag)
        }
        _ => false,
    }
}

/// The usage text on stderr, exit 2.
fn usage() -> ExitCode {
    let _ = std::io::stderr().write_all(USAGE.as_bytes());
    ExitCode::from(2)
}

/// `source-hash DIR PATH...`: the hash on stdout, exit 0; 2 for usage, 1 when
/// an entry cannot be hashed (no path is echoed).
fn hash(mut args: impl Iterator<Item = OsString>) -> ExitCode {
    let Some(root) = args.next() else {
        return usage();
    };
    let Some(paths) = args
        .map(OsString::into_string)
        .collect::<Result<Vec<_>, _>>()
        .ok()
    else {
        return usage();
    };
    if paths.is_empty() {
        return usage();
    }
    let paths: Vec<&str> = paths.iter().map(String::as_str).collect();
    let Ok(hash) = source_hash(std::path::Path::new(&root), &paths) else {
        let _ = writeln!(
            std::io::stderr(),
            "source-hash: an entry could not be hashed"
        );
        return ExitCode::from(1);
    };
    println!("{hash}");
    ExitCode::SUCCESS
}

/// `stock --out DIR`: the stock files in DIR and their names on stdout, exit 0;
/// 2 for usage (an empty DIR too) or when a file cannot be written (no path is
/// echoed).
fn stock(args: impl Iterator<Item = OsString>) -> ExitCode {
    let args: Vec<OsString> = args.collect();
    let [flag, dir] = &args[..] else {
        return usage();
    };
    if flag != "--out" || dir.is_empty() {
        return usage();
    }
    let dir = std::path::Path::new(dir);
    let written = std::fs::create_dir_all(dir).and_then(|()| {
        STOCK
            .iter()
            .try_for_each(|(name, bytes)| std::fs::write(dir.join(name), bytes))
    });
    if written.is_err() {
        let _ = writeln!(std::io::stderr(), "stock: a file could not be written");
        return ExitCode::from(2);
    }
    for (name, _) in STOCK {
        println!("{name}");
    }
    ExitCode::SUCCESS
}

fn main() -> ExitCode {
    // Silent for every panic, before the library installs its decoder hook
    // (which defers to this one): the default hook prints the message, and a
    // message can quote a value.
    std::panic::set_hook(Box::new(|_| {}));
    if help() {
        let _ = std::io::stdout().write_all(USAGE.as_bytes());
        return ExitCode::SUCCESS;
    }
    // The version a receipt names, which a server config pins.
    if std::env::args_os().skip(1).eq(["--version"]) {
        println!("reg-export-gate {}", env!("CARGO_PKG_VERSION"));
        return ExitCode::SUCCESS;
    }
    if std::env::args_os()
        .nth(1)
        .is_some_and(|m| m == "source-hash")
    {
        return hash(std::env::args_os().skip(2));
    }
    if std::env::args_os().nth(1).is_some_and(|m| m == "stock") {
        return stock(std::env::args_os().skip(2));
    }
    let Some(command) = parse(std::env::args_os().skip(1)) else {
        return usage();
    };
    // The library catches the check's panics; this catches the rest.
    let outcome = std::panic::catch_unwind(|| run(&command)).unwrap_or_else(|_| {
        Err(Refusal {
            code: Code::Setup,
            findings: Vec::new(),
        })
    });
    let mut out = std::io::stdout().lock();
    match outcome {
        Ok(Some(render)) => {
            let _ = out.write_all(&render);
            ExitCode::SUCCESS
        }
        Ok(None) => {
            let _ = writeln!(out, "pass");
            ExitCode::SUCCESS
        }
        Err(refusal) => {
            if !matches!(command, Command::Check { .. }) {
                print_findings(&refusal);
            }
            if matches!(refusal.code, Code::Setup) {
                let pins = match &command {
                    Command::Check { schema, policy, .. } => {
                        Some((schema.as_deref(), policy.as_deref()))
                    }
                    Command::Config { schema, policy } => Some((Some(&**schema), Some(&**policy))),
                    Command::Review { .. } => None,
                };
                if let Some(note) = pins.and_then(|(s, p)| stale_pin_note(s, p)) {
                    let _ = writeln!(std::io::stderr(), "{note}");
                }
            }
            let _ = writeln!(out, "refused: {}", refusal.code.as_str());
            ExitCode::from(refusal.code.exit_code())
        }
    }
}
