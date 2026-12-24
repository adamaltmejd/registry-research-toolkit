//! `reg-mock`: local mock data (`DESIGN.md`). `order` and `fetch` call the catalog;
//! `compile`, `generate` and `calibrate` run offline on what `fetch` saved.
//!
//! ```text
//! reg-mock order --catalog URL --project FILE --operation validate|order|materialize_order
//! reg-mock fetch --catalog URL --project FILE --mode order|materialize --out DIR [--order-file FILE]
//! reg-mock compile --project FILE --rules FILE --answers DIR --out FILE
//! reg-mock generate --spec FILE --out DIR [--seed N] [--persons N] [--allow-large]
//! reg-mock describe --project FILE --answers DIR --out FILE [--structure-only | --figures SOURCE[=YEAR,...] ...]
//! reg-mock calibrate --project FILE --rules FILE --answers DIR --package DIR --out FILE [--persons national|N]
//! ```
//!
//! `order` is the catalog's `order` tool on the project file, so a caller passes the file
//! and not its text: it prints the answer (`{data, meta}`) on stdout and saves nothing.
//! `validate` exits 0 with a project's findings too (`data.ok` says whether it has an
//! error); a project `order` or `materialize_order` blocks is a refusal. `validate` also
//! warns on stderr (`compile_will_refuse`) of each source `compile` would refuse for want
//! of a `unit`. `order` and `fetch` take the steward credential alike.
//!
//! `fetch --mode materialize --order-file FILE` also writes the order file itself to
//! `FILE`: the file a steward's extract runner reads, which the saved `manifest.json`
//! (the catalog's answer, the order file wrapped with its `meta`) is not.
//!
//! `generate` writes one file per spec file into `DIR` in the spec's format, and
//! `mock_manifest.json`. `--seed` defaults to 1 and `--persons` to 10 000; more than
//! 1 000 000 persons needs `--allow-large`. It prints the estimated rows and bytes first
//! (an estimate, not the writers' exact sizes) and refuses an estimated total above 2 GiB
//! without `--allow-large`. `compile` warns on stdout of a source with more than 50 rows
//! per person across its years, of doubtful key markings, and of columns it fills with
//! made-up values for want of codes or a date encoding.
//!
//! `order` and `fetch` send a steward credential from the environment only to the host named by
//! `STEWARD_HOST`: `CF_ACCESS_CLIENT_ID` and `CF_ACCESS_CLIENT_SECRET` as
//! `CF-Access-Client-Id` and `CF-Access-Client-Secret` (a steward behind Cloudflare
//! Access), or `STEWARD_PASSWORD` as `Authorization: Bearer` (a steward behind a password). With none set, it reads the table for the catalog's host in `~/.config/regkit/credentials` (mode 600; DESIGN.md, "Fetch"). `--version` prints the toolkit release the binary ships in.
//!
//! `describe` writes a script that reads every delivered file for figures.
//! `--structure-only` reads none; `--figures`, once per source, only that source's files,
//! or those of the years listed. The other files get their structure alone.
//!
//! `calibrate` writes to `--out`, beside `--rules` and never over it, a draft of the rules
//! with the figures of `--package`, an approved and gated `describe_data.R` export, and
//! prints on stdout what it did not carry over. `--persons` states what the delivery
//! covers, every resident or that many persons; without it no row mean is changed.
//!
//! A refusal prints `{"refusals": [...]}` (every located refusal at once) on stderr and
//! exits 2; a usage error exits 64.

use std::collections::BTreeSet;
use std::io::Write;
use std::path::{Path, PathBuf};

use reg_mock::Refusal;
use reg_mock::calibrate::{Covers, calibrate};
use reg_mock::compile::{compile, key_warnings, load_answers, unit_refusals};
use reg_mock::describe::{Figures, describe};
use reg_mock::fetch::{Catalog, Mode, fetch};
use reg_mock::rules::{Rules, check_version};
use reg_mock::spec::{SPEC_VERSION, Spec};
use reg_mock::{generate, write};
use serde_json::{Value, json};

const USAGE: &str = "reg-mock order --catalog URL --project FILE --operation validate|order|materialize_order\n       \
                     reg-mock fetch --catalog URL --project FILE --mode order|materialize --out DIR [--order-file FILE]\n       \
                     reg-mock compile --project FILE --rules FILE --answers DIR --out FILE\n       \
                     reg-mock generate --spec FILE --out DIR [--seed N] [--persons N] [--allow-large]\n       \
                     reg-mock describe --project FILE --answers DIR --out FILE [--structure-only | --figures SOURCE[=YEAR,...] ...]\n       \
                     reg-mock calibrate --project FILE --rules FILE --answers DIR --package DIR --out FILE [--persons national|N]";

/// `help`, `-h` or `--help` alone, or as a subcommand's first argument, prints the usage
/// on stdout. Later arguments are values and are not scanned.
fn help() {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let args: Vec<&str> = args.iter().map(String::as_str).collect();
    let text = match args[..] {
        ["help" | "-h" | "--help"] => Some(USAGE),
        [command, "-h" | "--help", ..] => USAGE
            .lines()
            .map(str::trim_start)
            .find(|line| line.starts_with(&format!("reg-mock {command} "))),
        _ => None,
    };
    if let Some(text) = text {
        println!("usage: {text}");
        std::process::exit(0);
    }
}

fn main() {
    help();
    let mut args = std::env::args().skip(1);
    match args.next().as_deref() {
        Some("order") => run_order(args),
        Some("fetch") => run_fetch(args),
        Some("compile") => run_compile(args),
        Some("generate") => run_generate(args),
        Some("describe") => run_describe(args),
        Some("calibrate") => run_calibrate(args),
        Some("--version") => {
            println!("reg-mock {}", env!("REG_SHOWN_VERSION"));
        }
        _ => usage("expected a subcommand"),
    }
}

fn usage(message: &str) -> ! {
    eprintln!("{message}\nusage: {USAGE}");
    std::process::exit(64);
}

fn refuse(refusals: &[Refusal]) -> ! {
    eprintln!("{}", json!({ "refusals": refusals }));
    std::process::exit(2);
}

fn run_order(mut args: impl Iterator<Item = String>) -> ! {
    let (mut catalog, mut project, mut operation) = (None, None, None);
    while let Some(flag) = args.next() {
        let slot = match flag.as_str() {
            "--catalog" => &mut catalog,
            "--project" => &mut project,
            "--operation" => &mut operation,
            _ => usage(&format!("order: unknown flag {flag}")),
        };
        *slot = Some(
            args.next()
                .unwrap_or_else(|| usage(&format!("{flag} needs a value"))),
        );
    }
    let (Some(catalog), Some(project), Some(operation)) = (catalog, project, operation) else {
        usage("order: --catalog, --project and --operation are required");
    };
    if !["validate", "order", "materialize_order"].contains(&operation.as_str()) {
        usage("--operation is validate, order or materialize_order");
    }
    let project = read_json(Path::new(&project));
    let catalog = Catalog::from_env(&catalog).unwrap_or_else(|r| refuse(&[r]));
    let answer = catalog
        .call(
            "order",
            &json!({ "operation": operation, "project": project }),
        )
        .unwrap_or_else(|r| refuse(&r));
    // Not `println!`, which panics when the reader closes the pipe.
    let mut stdout = std::io::stdout();
    writeln!(stdout, "{answer:#}")
        .unwrap_or_else(|e| refuse(&[Refusal::io(Path::new("stdout"), &e)]));
    if operation == "validate" {
        let refusals = unit_refusals(&project);
        if !refusals.is_empty() {
            eprintln!("{}", json!({ "compile_will_refuse": refusals }));
        }
    }
    std::process::exit(0);
}

fn run_fetch(mut args: impl Iterator<Item = String>) -> ! {
    let (mut catalog, mut project, mut mode, mut out, mut order_file) =
        (None, None, None, None, None);
    while let Some(flag) = args.next() {
        let slot = match flag.as_str() {
            "--catalog" => &mut catalog,
            "--project" => &mut project,
            "--mode" => &mut mode,
            "--out" => &mut out,
            "--order-file" => &mut order_file,
            _ => usage(&format!("fetch: unknown flag {flag}")),
        };
        *slot = Some(
            args.next()
                .unwrap_or_else(|| usage(&format!("{flag} needs a value"))),
        );
    }
    let (Some(catalog), Some(project), Some(mode), Some(out)) = (catalog, project, mode, out)
    else {
        usage("fetch: --catalog, --project, --mode and --out are required");
    };
    let mode = match (mode.as_str(), &order_file) {
        ("order", None) => Mode::Order,
        ("order", Some(_)) => usage("--order-file needs --mode materialize"),
        ("materialize", _) => Mode::Materialize,
        _ => usage("--mode is order or materialize"),
    };
    let project = read_json(Path::new(&project));
    let out = PathBuf::from(out);
    let order_file = order_file.map(PathBuf::from);
    let catalog = Catalog::from_env(&catalog).unwrap_or_else(|r| refuse(&[r]));
    let started = std::time::Instant::now();
    let saved =
        fetch(&catalog, &project, mode, &out, order_file.as_deref()).unwrap_or_else(|r| refuse(&r));
    if let Some(path) = order_file {
        eprintln!("wrote the order file to {}", path.display());
    }
    eprintln!(
        "saved {} answers into {} ({} kept from the last fetch): {} calls, {} s waiting on \
         the rate limit, {:.1} s in total",
        saved.answers,
        out.display(),
        saved.kept,
        catalog.calls(),
        catalog.rate_limit_wait().as_secs(),
        started.elapsed().as_secs_f64()
    );
    std::process::exit(0);
}

fn run_compile(mut args: impl Iterator<Item = String>) -> ! {
    let (mut project, mut rules, mut answers, mut out) = (None, None, None, None);
    while let Some(flag) = args.next() {
        let slot = match flag.as_str() {
            "--project" => &mut project,
            "--rules" => &mut rules,
            "--answers" => &mut answers,
            "--out" => &mut out,
            _ => usage(&format!("compile: unknown flag {flag}")),
        };
        *slot = Some(PathBuf::from(
            args.next()
                .unwrap_or_else(|| usage(&format!("{flag} needs a value"))),
        ));
    }
    let (Some(project), Some(rules), Some(answers), Some(out)) = (project, rules, answers, out)
    else {
        usage("compile: --project, --rules, --answers and --out are required");
    };
    let project = read_json(&project);
    let rules_dir = folder(&rules);
    let rules = read_rules(&rules);
    let answers = load_answers(&answers).unwrap_or_else(|r| refuse(&[r]));
    let (spec, mut warnings) =
        compile(&project, &rules, rules_dir, &answers).unwrap_or_else(|r| refuse(&r));
    warnings.extend(key_warnings(&spec));
    warnings.extend(reg_mock::size::row_warnings(&spec));
    if !warnings.is_empty() {
        println!("{}", json!({ "warnings": warnings }));
    }
    write_json(&out, &spec);
    std::process::exit(0);
}

fn run_calibrate(mut args: impl Iterator<Item = String>) -> ! {
    let (mut project, mut rules, mut answers, mut package, mut out) =
        (None, None, None, None, None);
    let mut covers = None;
    while let Some(flag) = args.next() {
        let slot = match flag.as_str() {
            "--persons" => {
                covers = Some(match args.next().as_deref() {
                    Some("national") => Covers::EveryResident,
                    n => match n.and_then(|n| n.parse().ok()).filter(|&n| n > 0) {
                        Some(n) => Covers::Persons(n),
                        None => usage("--persons needs `national` or a number of persons"),
                    },
                });
                continue;
            }
            "--project" => &mut project,
            "--rules" => &mut rules,
            "--answers" => &mut answers,
            "--package" => &mut package,
            "--out" => &mut out,
            _ => usage(&format!("calibrate: unknown flag {flag}")),
        };
        *slot = Some(PathBuf::from(
            args.next()
                .unwrap_or_else(|| usage(&format!("{flag} needs a value"))),
        ));
    }
    let (Some(project), Some(rules), Some(answers), Some(package), Some(out)) =
        (project, rules, answers, package, out)
    else {
        usage("calibrate: --project, --rules, --answers, --package and --out are required");
    };
    let project = read_json(&project);
    let rules_path = rules;
    let rules = read_rules(&rules_path);
    let same = |a: &Path, b: &Path| matches!((a.canonicalize(), b.canonicalize()), (Ok(a), Ok(b)) if a == b);
    let rules_dir = folder(&rules_path);
    if !same(folder(&out), rules_dir) || same(&out, &rules_path) {
        refuse(&[Refusal::new(
            "calibrate_out",
            out.display().to_string(),
            "name the draft beside --rules and not as it: lookup files are found from that \
             folder, and the two are compared",
        )]);
    }
    let answers = load_answers(&answers).unwrap_or_else(|r| refuse(&[r]));
    let calibrated = calibrate(&project, &rules, rules_dir, &answers, &package, covers)
        .unwrap_or_else(|r| refuse(&r));
    write_json(&out, &calibrated.rules);
    if !calibrated.notes.is_empty() {
        println!("{}", json!({ "warnings": calibrated.notes }));
    }
    std::process::exit(0);
}

/// The folder `file` is in, which `codes_from` paths resolve against.
fn folder(file: &Path) -> &Path {
    file.parent()
        .filter(|p| !p.as_os_str().is_empty())
        .unwrap_or_else(|| Path::new("."))
}

fn read_rules(path: &Path) -> Rules {
    let raw = read_json(path);
    if let Some(version) = raw["version"].as_u64() {
        check_version(version).unwrap_or_else(|r| refuse(&[r]));
    }
    reg_mock::from_json(&raw)
        .unwrap_or_else(|e| refuse(&[Refusal::new("rules_invalid", path.display().to_string(), e)]))
}

fn write_json(path: &Path, document: &impl serde::Serialize) {
    let mut text = serde_json::to_string_pretty(document).expect("a contract document serializes");
    text.push('\n');
    std::fs::write(path, text).unwrap_or_else(|e| refuse(&[Refusal::io(path, &e)]));
}

fn read_json(path: &Path) -> Value {
    let at = path.display().to_string();
    let bytes = std::fs::read(path).unwrap_or_else(|e| refuse(&[Refusal::io(path, &e)]));
    serde_json::from_slice(&bytes)
        .unwrap_or_else(|e| refuse(&[Refusal::new("json_invalid", at, e.to_string())]))
}

fn run_generate(mut args: impl Iterator<Item = String>) -> ! {
    let (mut spec, mut out, mut seed, mut persons, mut allow_large) =
        (None, None, None, None, false);
    while let Some(flag) = args.next() {
        if flag == "--allow-large" {
            allow_large = true;
            continue;
        }
        let slot = match flag.as_str() {
            "--spec" => &mut spec,
            "--out" => &mut out,
            "--seed" => &mut seed,
            "--persons" => &mut persons,
            _ => usage(&format!("generate: unknown flag {flag}")),
        };
        *slot = Some(
            args.next()
                .unwrap_or_else(|| usage(&format!("{flag} needs a value"))),
        );
    }
    let (Some(spec), Some(out)) = (spec, out) else {
        usage("generate: --spec and --out are required");
    };
    let number = |value: Option<String>, flag: &str, default: u64| {
        value.map_or(default, |v| {
            v.parse()
                .unwrap_or_else(|_| usage(&format!("{flag} takes a whole number")))
        })
    };
    let seed = number(seed, "--seed", 1);
    let persons = number(persons, "--persons", generate::DEFAULT_PERSONS);
    let spec_path = PathBuf::from(spec);
    let spec: Spec = reg_mock::from_json(&read_json(&spec_path)).unwrap_or_else(|e| {
        refuse(&[Refusal::new(
            "spec_invalid",
            spec_path.display().to_string(),
            e,
        )])
    });
    if spec.version != SPEC_VERSION {
        refuse(&[Refusal::new(
            "spec_version",
            spec_path.display().to_string(),
            format!("spec version must be {SPEC_VERSION}: compile it again"),
        )]);
    }
    let refusals = reg_mock::compile::check_spec(&spec);
    if !refusals.is_empty() {
        refuse(&refusals);
    }
    let plan = generate::plan(&spec, seed, persons, allow_large).unwrap_or_else(|r| refuse(&[r]));
    // Advisory output goes to stdout: stderr holds one refusal object when a command fails.
    println!("{}", plan.estimate.summary());
    let tables = plan.generate().unwrap_or_else(|r| refuse(&[r]));
    write::write_all(&spec, &tables, Path::new(&out), seed, persons)
        .unwrap_or_else(|r| refuse(&[r]));
    std::process::exit(0);
}

/// `--figures`' value: a source's name, and the years after its last `=`. A name may hold
/// one itself, so a tail that is no list of years belongs to the name.
fn source_and_years(value: &str) -> (String, BTreeSet<i32>) {
    if let Some((name, tail)) = value.rsplit_once('=')
        && let Ok(years) = tail.split(',').map(str::parse).collect()
    {
        return (name.to_owned(), years);
    }
    (value.to_owned(), BTreeSet::new())
}

fn run_describe(mut args: impl Iterator<Item = String>) -> ! {
    let (mut project, mut answers, mut out) = (None, None, None);
    let (mut structure_only, mut chosen) = (false, Vec::new());
    while let Some(flag) = args.next() {
        let slot = match flag.as_str() {
            "--structure-only" => {
                structure_only = true;
                continue;
            }
            "--figures" => {
                let value = args
                    .next()
                    .unwrap_or_else(|| usage("--figures needs a value"));
                chosen.push(source_and_years(&value));
                continue;
            }
            "--project" => &mut project,
            "--answers" => &mut answers,
            "--out" => &mut out,
            _ => usage(&format!("describe: unknown flag {flag}")),
        };
        *slot = Some(PathBuf::from(
            args.next()
                .unwrap_or_else(|| usage(&format!("{flag} needs a value"))),
        ));
    }
    let (Some(project), Some(answers), Some(out)) = (project, answers, out) else {
        usage("describe: --project, --answers and --out are required");
    };
    let figures = match (structure_only, chosen.is_empty()) {
        (true, false) => usage("describe: give --structure-only or --figures, not both"),
        (false, true) => Figures::All,
        _ => Figures::Chosen(chosen),
    };
    let project = read_json(&project);
    let answers = load_answers(&answers).unwrap_or_else(|r| refuse(&[r]));
    let output = describe(&project, &answers, &figures).unwrap_or_else(|r| refuse(&r));
    if !output.warnings.is_empty() {
        println!("{}", json!({ "warnings": output.warnings }));
    }
    std::fs::write(&out, output.script).unwrap_or_else(|e| refuse(&[Refusal::io(&out, &e)]));
    std::process::exit(0);
}
