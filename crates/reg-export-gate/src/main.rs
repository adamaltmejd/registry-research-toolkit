//! `reg-export-gate`: the export gate's binary (this crate's DESIGN.md).
//!
//! - `check --staging DIR --output DIR [--schema FILE] [--policy FILE]
//!   [--baseline DIR --baseline-receipt SHA256]`: the gate as the R gate's
//!   `export_gate()` runs it; the baseline is the approved export its review
//!   compares with.
//! - `review --export DIR --receipt SHA256 --schema FILE --flags FILE
//!   [--baseline DIR --baseline-receipt SHA256]`: the rendered review of a
//!   sealed export, as JSON on stdout.
//! - `--version`: the gate's version, as its receipts name it.
//!
//! `check` prints one line on stdout, `pass` or `refused: <code>`, and nothing
//! else (findings go only to the report, since the pipeline reads its output).
//! `review` prints the render on a pass; on a refusal, `refused: <code>` on
//! stdout and its findings on stderr. Exit status: 0 pass, 2 usage, then the
//! refusal's category (10 setup, 11 inventory, 12 structure, 13 disclosure,
//! 14 backstop, 15 delivery).

use std::ffi::OsString;
use std::io::Write as _;
use std::path::PathBuf;
use std::process::ExitCode;

use reg_export_gate::{Baseline, Code, Refusal, export_gate, render};

/// Fixed text: an argument is never echoed, since the pipeline chose it.
const USAGE: &str = "usage:
  reg-export-gate check --staging DIR --output DIR [--schema FILE] [--policy FILE]
                        [--baseline DIR --baseline-receipt SHA256]
  reg-export-gate review --export DIR --receipt SHA256 --schema FILE --flags FILE
                         [--baseline DIR --baseline-receipt SHA256]
  reg-export-gate --version
";

enum Command {
    Check {
        staging: PathBuf,
        output: PathBuf,
        schema: Option<PathBuf>,
        policy: Option<PathBuf>,
        baseline: Option<Baseline>,
    },
    Review {
        export: PathBuf,
        receipt: String,
        schema: PathBuf,
        flags: PathBuf,
        baseline: Option<Baseline>,
    },
}

/// The command, or `None` for anything else: an unknown mode or flag, a flag
/// given twice, without a value or not of its mode, a required flag missing,
/// or a baseline without its receipt (or the reverse).
fn parse(mut args: impl Iterator<Item = OsString>) -> Option<Command> {
    let mode = args.next()?;
    let review = match mode.to_str()? {
        "check" => false,
        "review" => true,
        _ => return None,
    };
    let mut flags: [(&str, Option<OsString>); 9] = [
        ("--staging", None),
        ("--output", None),
        ("--schema", None),
        ("--policy", None),
        ("--export", None),
        ("--receipt", None),
        ("--flags", None),
        ("--baseline", None),
        ("--baseline-receipt", None),
    ];
    while let Some(flag) = args.next() {
        let flag = flag.to_str()?;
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
    if review {
        if staging.is_some() || output.is_some() || policy.is_some() {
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
        baseline,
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
            baseline,
        } => export_gate(
            staging,
            output,
            schema.as_deref(),
            policy.as_deref(),
            baseline.as_ref(),
        )
        .map(|_| None),
        Command::Review {
            export,
            receipt,
            schema,
            flags,
            baseline,
        } => render(export, receipt, schema, flags, baseline.as_ref()).map(|render| {
            let mut bytes = serde_json::to_vec_pretty(&render).expect("serializable");
            bytes.push(b'\n');
            Some(bytes)
        }),
    }
}

fn main() -> ExitCode {
    // Silent for every panic, before the library installs its decoder hook
    // (which defers to this one): the default hook prints the message, and a
    // message can quote a value.
    std::panic::set_hook(Box::new(|_| {}));
    // The version a receipt names, which a server config pins.
    if std::env::args_os().skip(1).eq(["--version"]) {
        println!("reg-export-gate {}", env!("CARGO_PKG_VERSION"));
        return ExitCode::SUCCESS;
    }
    let Some(command) = parse(std::env::args_os().skip(1)) else {
        let _ = std::io::stderr().write_all(USAGE.as_bytes());
        return ExitCode::from(2);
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
            if matches!(command, Command::Review { .. }) {
                print_findings(&refusal);
            }
            let _ = writeln!(out, "refused: {}", refusal.code.as_str());
            ExitCode::from(refusal.code.exit_code())
        }
    }
}
