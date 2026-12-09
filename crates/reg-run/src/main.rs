//! The `reg-run` binary (DESIGN.md, "Commands").
//!
//! - `local <job>`: a mock run of the project around the working directory; prints
//!   the status the server would give.
//!
//! Exit status: 0 when the run would await review, 10 for any other status (printed),
//! 2 for a usage error or a run that cannot start (the reason on stderr).

use std::process::ExitCode;

use reg_run::status::Status;

const USAGE: &str = "usage:
  reg-run local <job>
";

fn main() -> ExitCode {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let ["local", job] = args.iter().map(String::as_str).collect::<Vec<_>>()[..] else {
        eprint!("{USAGE}");
        return ExitCode::from(2);
    };
    let result = reg_run::local::run(job);
    match result {
        Ok(status) => {
            println!("{status}");
            ExitCode::from(if status == Status::AwaitingReview {
                0
            } else {
                10
            })
        }
        Err(e) => {
            eprintln!("reg-run: {e}");
            ExitCode::from(2)
        }
    }
}
