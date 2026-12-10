//! Boundary tests using real run entry points, a SQLite ledger, and loopback inference.
use anyhow::{Context, Result, ensure};
use serde_json::{Value, json};
use std::{
    collections::BTreeMap,
    fs,
    io::{BufRead, BufReader, Read, Write},
    net::{TcpListener, TcpStream},
    process::{Command, Stdio},
    thread,
    time::{Duration, Instant},
};
use swarm_harness::{config::Job, engine, ledger::Ledger, model::Protocol, report};
use tempfile::tempdir;

const RUN: &str = "limits";

fn workload(sources: &[&str]) -> Result<Job> {
    let tasks: Vec<_> = sources
        .iter()
        .enumerate()
        .map(|(i, source)| {
            json!({
                "task_id":format!("t{i}"),"description":format!("Copy source {i} verbatim"),
                "acceptance_criteria":["Preserve source text"],"source":source
            })
        })
        .collect();
    Ok(serde_json::from_value(json!({
        "goal":"Preserve the supplied text", "tasks":tasks,
        "workers":{"copy":{"id":"copy","family":"fixture-worker"}},
        "config":{"audit_rate":0,"concurrency":1,"modes":{"separability":"off"},
            "models":{"decision":{"protocol":"fixture","id":"fixture-decision","family":"fixture-judge"}}}
    }))?)
}

#[test]
fn full_audit_queue_pauses_new_claims_until_review() -> Result<()> {
    let dir = tempdir()?;
    let db = Ledger::open(dir.path().join("test.sqlite"))?;
    let mut job = workload(&["first", "second"])?;
    job.config.queue_depth = 1;
    job.config.audit_rate = 1.0;

    let paused = engine::start(&db, RUN, job)?;
    assert_eq!(paused["status"], "waiting_review");
    assert_eq!(paused["tasks"]["passed"], 1);
    let initial = db.events(RUN)?;
    assert!(
        !initial
            .iter()
            .any(|e| e.kind == "claim_acquired" && e.data["task_id"] == "t1")
    );
    let queue = report::queue(RUN, &initial);
    assert_eq!(queue[0]["kind"], "audit");
    assert_eq!(queue[0]["task_id"], "t0");
    engine::review(
        &db,
        RUN,
        queue[0]["review_id"].as_str().unwrap(),
        "accept",
        "Matches the first source",
        None,
        &BTreeMap::new(),
    )?;
    let resumed = engine::resume(&db, RUN)?;
    assert_eq!(resumed["tasks"]["passed"], 2);
    let final_events = db.events(RUN)?;
    let resolution = final_events
        .iter()
        .find(|e| e.kind == "review_resolved")
        .unwrap();
    let next_claim = final_events
        .iter()
        .find(|e| e.kind == "claim_acquired" && e.data["task_id"] == "t1")
        .unwrap();
    assert!(next_claim.seq > resolution.seq);
    let queue = report::queue(RUN, &final_events);
    assert_eq!(queue.as_array().unwrap().len(), 1);
    assert_eq!(queue[0]["task_id"], "t1");
    let complete = engine::review(
        &db,
        RUN,
        queue[0]["review_id"].as_str().unwrap(),
        "accept",
        "Matches the second source",
        None,
        &BTreeMap::new(),
    )?;
    assert_eq!(complete["status"], "completed");
    Ok(())
}

// A bounded accept also keeps failures in the scheduler from hanging the test server.
fn request(listener: &TcpListener) -> Result<(TcpStream, Value)> {
    listener.set_nonblocking(true)?;
    let until = Instant::now() + Duration::from_secs(5);
    let stream = loop {
        match listener.accept() {
            Ok((stream, _)) => break stream,
            Err(e) if e.kind() == std::io::ErrorKind::WouldBlock && Instant::now() < until => {
                thread::sleep(Duration::from_millis(2));
            }
            Err(e) => return Err(e).context("wait for an inference request"),
        }
    };
    stream.set_nonblocking(false)?;
    stream.set_read_timeout(Some(Duration::from_secs(3)))?;
    let mut reader = BufReader::new(&stream);
    let mut length = None;
    let mut line = String::new();
    loop {
        line.clear();
        ensure!(reader.read_line(&mut line)? > 0, "incomplete HTTP headers");
        if line == "\r\n" {
            break;
        }
        if let Some((name, value)) = line.split_once(':')
            && name.eq_ignore_ascii_case("content-length")
        {
            length = Some(value.trim().parse::<usize>()?);
        }
    }
    let mut body = vec![0; length.context("missing content length")?];
    reader.read_exact(&mut body)?;
    Ok((stream, serde_json::from_slice(&body)?))
}

fn respond(mut stream: TcpStream, body: Value) -> Result<()> {
    let body = serde_json::to_vec(&body)?;
    write!(
        stream,
        "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
        body.len()
    )?;
    stream.write_all(&body)?;
    Ok(())
}

#[test]
fn wall_ceiling_returns_previously_passed_output_while_an_endpoint_is_stalled() -> Result<()> {
    let dir = tempdir()?;
    let db = Ledger::open(dir.path().join("test.sqlite"))?;
    let listener = TcpListener::bind("127.0.0.1:0")?;
    let mut job = workload(&["approved", "waiting", "undispatched"])?;
    job.config.wall_ms = 650;
    let judge = job.config.models.get_mut("judge").unwrap();
    judge.protocol = Protocol::Harness;
    judge.endpoint = Some(format!("http://{}", listener.local_addr()?));
    judge.timeout_ms = 8_000;
    let first = listener.try_clone()?;
    let server = thread::spawn(move || -> Result<()> {
        let (stream, req) = request(&first)?;
        assert_eq!(req["stage"], "judge");
        respond(stream, json!({"labels":{"acceptable":1.0,"flawed":0.0}}))
    });

    // The listening socket accepts the second connection but never sends a reply.
    let report = engine::start(&db, RUN, job)?;
    server.join().unwrap()?;
    assert_eq!(report["status"], "partial");
    assert!(
        report["reason"].as_str().unwrap().contains("wall-clock"),
        "{report}"
    );
    assert_eq!(report["merged_output"].as_array().unwrap().len(), 1);
    assert_eq!(report["merged_output"][0]["output"], "approved");
    let (_, second) = request(&listener)?;
    assert_eq!(second["input"]["task"]["task_id"], "t1");
    assert!(
        !db.events(RUN)?
            .iter()
            .any(|e| e.kind == "claim_acquired" && e.data["task_id"] == "t2")
    );
    Ok(())
}

#[test]
fn resume_after_process_death_assesses_the_durable_output_without_rerunning_the_worker()
-> Result<()> {
    let dir = tempdir()?;
    let db_path = dir.path().join("test.sqlite");
    let job_path = dir.path().join("job.json");
    let listener = TcpListener::bind("127.0.0.1:0")?;
    let mut job = workload(&["already written"])?;
    let extractor = job.config.models.get_mut("extractor").unwrap();
    extractor.protocol = Protocol::Harness;
    extractor.endpoint = Some(format!("http://{}", listener.local_addr()?));
    extractor.timeout_ms = 8_000;
    fs::write(&job_path, serde_json::to_vec(&job)?)?;
    let mut child = Command::new(env!("CARGO_BIN_EXE_swarm-harness"))
        .arg("run")
        .arg(job_path)
        .arg("--db")
        .arg(&db_path)
        .args(["--id", RUN])
        .stdout(Stdio::null())
        .spawn()?;

    // The assessor's first HTTP request proves the worker output transaction was committed.
    let blocked = request(&listener);
    let _ = child.kill();
    let status = child.wait()?;
    let (stalled, first_request) = blocked?;
    assert!(!status.success());
    assert_eq!(first_request["stage"], "extractor");
    assert_eq!(first_request["input"]["output"], "already written");
    drop(stalled);
    let db = Ledger::open(db_path)?;
    let before = db.events(RUN)?;
    assert_eq!(before.iter().filter(|e| e.kind == "output").count(), 1);
    assert!(!before.iter().any(|e| e.kind == "task_result"));
    let cursor = before.last().unwrap().seq;
    let server = thread::spawn(move || -> Result<()> {
        let (stream, req) = request(&listener)?;
        assert_eq!(req["stage"], "extractor");
        assert_eq!(req["input"]["output"], "already written");
        respond(
            stream,
            json!({"summary":"already written","decisions":[],"ruled_out":[],
            "open_questions":[],"needs_from_others":[],"artifact_refs":[]}),
        )
    });
    let recovered = engine::resume(&db, RUN)?;
    server.join().unwrap()?;
    assert_eq!(recovered["status"], "completed");
    assert_eq!(recovered["merged_output"][0]["output"], "already written");
    let after = db.events_after(RUN, cursor)?;
    assert!(!after.iter().any(|e| e.kind == "attempt_started"
        || e.kind == "claim_acquired"
        || (e.kind == "call_reserved" && e.data["stage"] == "worker")));
    Ok(())
}

#[test]
fn restarting_after_the_run_deadline_never_spends_or_dispatches() -> Result<()> {
    let dir = tempdir()?;
    let db = Ledger::open(dir.path().join("test.sqlite"))?;
    let mut job = workload(&["waiting"])?;
    job.config.wall_ms = 10;
    // A process can exit immediately after persisting the job, before any
    // execution session has accumulated active time.
    db.start(RUN, &serde_json::to_value(job)?)?;
    thread::sleep(Duration::from_millis(20));
    let result = engine::resume(&db, RUN)?;
    assert_eq!(result["status"], "partial");
    assert_eq!(result["reason"], "wall-clock ceiling reached");
    assert!(!db.events(RUN)?.iter().any(|e| e.kind == "call_reserved"));
    Ok(())
}

#[test]
fn bounce_limit_halts_fanout_and_keeps_the_earlier_pass() -> Result<()> {
    let dir = tempdir()?;
    let db = Ledger::open(dir.path().join("test.sqlite"))?;
    let mut job = workload(&["first", "", "third"])?;
    job.config.bounce_limit = 0.4;
    let result = engine::start(&db, RUN, job)?;
    assert_eq!(result["status"], "partial");
    assert_eq!(result["bounce_rate"], 0.5);
    assert_eq!(
        result["merged_output"],
        json!([{"task_id":"t0","attempt":1,"output":"first"}])
    );
    assert!(
        !db.events(RUN)?
            .iter()
            .any(|e| e.kind == "claim_acquired" && e.data["task_id"] == "t2")
    );
    Ok(())
}
