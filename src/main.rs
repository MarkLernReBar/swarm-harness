use anyhow::{Context, Result, bail, ensure};
use serde_json::Value;
use std::collections::BTreeMap;
use std::ffi::OsString;
use std::fs::File;
use std::io::{self, BufReader, Write};
use std::path::{Path, PathBuf};
use swarm_harness::{config::Job, engine, ledger::Ledger, report};

const HELP: &str = "Run and inspect a ledger-backed swarm.

Usage: swarm-harness COMMAND [ARGS] --id RUN_ID [--db PATH]

Commands:
  run JOB.json         Start a new run from a JSON job
  resume               Continue a run after review or interruption
  report               Show the merged output and run statistics
  replay               Rebuild the report from recorded events, offline
  events               Print the ordered event stream for the run
  queue                Show open reviews with output and decision history
  calibration          Show reliability tables for explicitly labeled decisions
  compare              Compare this run to --baseline RUN_ID in the same ledger
  label ID LABEL       Label a recorded decision for calibration. Requires --reason TEXT
  review ID OUTCOME    Resolve an open review. OUTCOME is accept, reject, or override

Review options:
  --reason TEXT        Record the reviewer's rationale (required)
  --override-id ID     Identify the committed decision to override
  --label ID=LABEL     Supply ground truth for a decision record (repeatable)

The database defaults to ./swarm.sqlite. Commands write one JSON value to stdout.
After resolving reviews, run resume to continue pending work.

Example:
  swarm-harness run examples/source-inventory.json --db ./swarm.sqlite --id inventory-1";

#[derive(Default)]
struct Options {
    db: Option<OsString>,
    run_id: Option<String>,
    baseline: Option<String>,
    reason: Option<String>,
    override_id: Option<String>,
    labels: BTreeMap<String, String>,
    args: Vec<OsString>,
    help: bool,
}

fn as_text(value: OsString, field: &str) -> Result<String> {
    let text = value
        .into_string()
        .map_err(|_| anyhow::anyhow!("{field} must be UTF-8"))?;
    ensure!(!text.trim().is_empty(), "{field} cannot be blank");
    Ok(text)
}

fn set_once<T>(slot: &mut Option<T>, name: &str, value: T) -> Result<()> {
    ensure!(slot.is_none(), "{name} was supplied more than once");
    *slot = Some(value);
    Ok(())
}

fn parse(mut args: impl Iterator<Item = OsString>) -> Result<Options> {
    let mut result = Options::default();
    while let Some(arg) = args.next() {
        let Some(flag) = arg.to_str().filter(|x| x.starts_with('-')) else {
            result.args.push(arg);
            continue;
        };
        if flag == "--" {
            result.args.extend(args);
            break;
        }
        let mut value = || {
            args.next()
                .with_context(|| format!("{flag} requires a value"))
        };
        match flag {
            "-h" | "--help" => result.help = true,
            "--db" => set_once(&mut result.db, flag, value()?)?,
            "--id" => set_once(&mut result.run_id, flag, as_text(value()?, flag)?)?,
            "--baseline" => set_once(&mut result.baseline, flag, as_text(value()?, flag)?)?,
            "--reason" => set_once(&mut result.reason, flag, as_text(value()?, flag)?)?,
            "--override-id" => set_once(&mut result.override_id, flag, as_text(value()?, flag)?)?,
            "--label" => {
                let value = as_text(value()?, flag)?;
                let (id, label) = value
                    .split_once('=')
                    .context("expected --label DECISION_RECORD_ID=LABEL")?;
                ensure!(
                    !id.trim().is_empty() && !label.trim().is_empty(),
                    "empty decision record ID or label"
                );
                ensure!(
                    result
                        .labels
                        .insert(id.to_owned(), label.to_owned())
                        .is_none(),
                    "duplicate label for {id}"
                );
            }
            _ => bail!("unknown option {flag}"),
        }
    }
    Ok(result)
}

fn job(path: &Path) -> Result<Job> {
    let file = File::open(path).with_context(|| format!("open job {}", path.display()))?;
    serde_json::from_reader(BufReader::new(file))
        .with_context(|| format!("decode job {}", path.display()))
}

fn run(options: Options) -> Result<Value> {
    let run_id = options.run_id.context("--id RUN_ID is required")?;
    let database = PathBuf::from(options.db.unwrap_or_else(|| "swarm.sqlite".into()));
    let args = &options.args;
    let command = args
        .first()
        .and_then(|s| s.to_str())
        .context("expected a command (see --help)")?;
    ensure!(
        (command == "compare") == options.baseline.is_some(),
        "the compare command requires --baseline RUN_ID, which only applies to that command"
    );
    if command != "review" {
        ensure!(
            (command == "label" || options.reason.is_none())
                && options.override_id.is_none()
                && options.labels.is_empty(),
            "--reason applies to review and label. --override-id and --label apply to review."
        );
    }
    if command == "run" {
        ensure!(
            args.len() == 2,
            "usage: run JOB.json --id RUN_ID [--db PATH]"
        );
        let job = job(Path::new(&args[1]))?;
        return engine::start(&Ledger::open(database)?, &run_id, job);
    }
    ensure!(
        matches!(
            command,
            "resume"
                | "report"
                | "replay"
                | "events"
                | "queue"
                | "calibration"
                | "compare"
                | "label"
                | "review"
        ),
        "unknown command {command} (see --help)"
    );
    if command == "review" {
        ensure!(
            args.len() == 3,
            "usage: review REVIEW_ID OUTCOME --reason TEXT --id RUN_ID [--db PATH]"
        );
    } else if command == "label" {
        ensure!(
            args.len() == 3,
            "usage: label DECISION_RECORD_ID LABEL --reason TEXT --id RUN_ID [--db PATH]"
        );
    } else {
        ensure!(args.len() == 1, "{command} takes no positional arguments");
    }
    ensure!(
        database.is_file(),
        "ledger does not exist at {}",
        database.display()
    );
    let db = Ledger::open(database)?;
    match command {
        "resume" => engine::resume(&db, &run_id),
        "label" => {
            let id = args[1]
                .to_str()
                .context("decision record ID must be UTF-8")?;
            let label = args[2].to_str().context("label must be UTF-8")?;
            let reason = options.reason.context("label requires --reason TEXT")?;
            swarm_harness::review::label(&db, &run_id, id, label, &reason)
        }
        "review" => {
            let id = args[1].to_str().context("review ID must be UTF-8")?;
            let outcome = args[2].to_str().context("outcome must be UTF-8")?;
            ensure!(
                matches!(outcome, "accept" | "reject" | "override"),
                "expected accept, reject, or override"
            );
            ensure!(
                (outcome == "override") == options.override_id.is_some(),
                "the override outcome requires --override-id, which only applies to that outcome"
            );
            let reason = options.reason.context("review requires --reason TEXT")?;
            engine::review(
                &db,
                &run_id,
                id,
                outcome,
                &reason,
                options.override_id.as_deref(),
                &options.labels,
            )
        }
        _ => {
            let events = db.events(&run_id)?;
            Ok(match command {
                "report" | "replay" => report::report(&run_id, &events),
                "queue" => report::queue(&run_id, &events),
                "calibration" => report::calibration(&events),
                "compare" => {
                    let baseline_id = options.baseline.context("missing baseline run")?;
                    let baseline = db.events(&baseline_id)?;
                    let mut comparison = swarm_harness::compare::compare(&baseline, &events);
                    comparison["baseline_run_id"] = Value::from(baseline_id);
                    comparison["current_run_id"] = Value::from(run_id);
                    comparison
                }
                "events" => serde_json::to_value(events)?,
                _ => bail!("unknown command {command}"),
            })
        }
    }
}

fn main() -> Result<()> {
    let args = std::env::args_os().skip(1);
    let empty = args.len() == 0;
    let options = parse(args)?;
    if empty || options.help {
        println!("{HELP}");
        return Ok(());
    }
    let output = run(options)?;
    let mut stdout = io::stdout().lock();
    serde_json::to_writer_pretty(&mut stdout, &output)?;
    writeln!(stdout)?;
    Ok(())
}
