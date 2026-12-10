//! Exercise the worker wire format, durable handoff, and reviewer authority.
use anyhow::{Context, Result, ensure};
use serde_json::{Value, json};
use std::{
    collections::BTreeMap,
    io::{BufRead, BufReader, Read, Write},
    net::TcpListener,
    thread,
};
use swarm_harness::{config::Job, engine, ledger::Ledger, report};
use tempfile::tempdir;

const BEFORE: &str = "Decision: date format = Unix";
const AFTER: &str = "Decision: date format = ISO";
const TARGET: &str = "d-first-1-0";

fn job() -> Result<Job> {
    Ok(serde_json::from_value(json!({
        "goal":"Retain the chosen date format",
        "workers":{"copy":{"id":"copy","family":"fixture-worker"}},
        "config":{"audit_rate":0.0,"concurrency":1,"modes":{"separability":"off"},
            "models":{"decision":{"protocol":"fixture","id":"fixture-decision","family":"fixture-judge"}}},
        "tasks":[{"task_id":"first","description":"Original format","source":BEFORE,"acceptance_criteria":["Preserve the source"]},
        {"task_id":"change","description":"New format","source":AFTER,"acceptance_criteria":["Preserve the source"],"depends_on":["first"]}]
    }))?)
}

#[test]
fn an_explicit_override_request_goes_straight_to_review_with_its_evidence() -> Result<()> {
    let dir = tempdir()?;
    let path = dir.path().join("run.sqlite");
    let db = Ledger::open(&path)?;
    let mut job = job()?;
    let listener = TcpListener::bind("127.0.0.1:0")?;
    job.workers.get_mut("copy").unwrap().endpoint =
        Some(format!("http://{}", listener.local_addr()?));
    let override_request = json!({"decision_id":TARGET,"reason":"The receiver requires ISO dates"});
    let reply = json!({"output":AFTER, "override_request":override_request});
    let server = thread::spawn(move || -> Result<()> {
        for body in [json!(BEFORE), reply] {
            let (mut socket, _) = listener.accept()?;
            let mut reader = BufReader::new(&mut socket);
            let mut size = None;
            for header in reader.by_ref().lines() {
                let header = header?;
                if header.is_empty() {
                    break;
                }
                if let Some((key, s)) = header.split_once(':')
                    && key.eq_ignore_ascii_case("content-length")
                {
                    size = Some(s.trim().parse::<usize>()?);
                }
            }
            let mut request = vec![0; size.context("missing content length")?];
            reader.read_exact(&mut request)?;
            let request: Value = serde_json::from_slice(&request)?;
            if body.is_object() {
                ensure!(
                    request["input"]["committed"][0]["decision_id"] == TARGET,
                    "worker needs the binding decision ID"
                );
            }
            let bytes = serde_json::to_vec(&body)?;
            write!(
                socket,
                "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                bytes.len()
            )?;
            socket.write_all(&bytes)?;
        }
        Ok(())
    });
    let result = engine::start(&db, "r", job)?;
    assert_eq!(result["tasks"]["passed"], 1);
    assert_eq!(result["retry_count"], 0);
    assert_eq!(result["queue_depth"], 1);
    let events = db.events("r")?;
    let item = &report::queue("r", &events)[0];
    assert_eq!(item["override_request"], override_request);
    assert_eq!(item["attempt"], 1);
    assert_eq!(item["record"]["summary"], AFTER);
    assert_eq!(events.iter().filter(|e| e.kind == "committed").count(), 1);
    let gate = events
        .iter()
        .find(|e| {
            e.kind == "decision" && e.data["stage"] == "gate" && e.data["task_id"] == "change"
        })
        .unwrap();
    assert_eq!(gate.data["action"], "escalate");
    assert_eq!(gate.data["checks_action"], "retry");
    let evidence: Vec<_> = events
        .iter()
        .filter(|e| {
            e.kind == "decision"
                && e.data["task_id"] == "change"
                && matches!(
                    e.data["stage"].as_str(),
                    Some("consistency" | "judge" | "goal" | "extractor")
                )
        })
        .map(|e| e.data["decision_record_id"].clone())
        .collect();
    assert_eq!(gate.data["input_decision_ids"], json!(evidence));
    server.join().unwrap()?;
    drop(db);
    let db = Ledger::open(path)?;
    engine::resume(&db, "r")?;
    let replay = report::queue("r", &db.events("r")?);
    assert_eq!(replay[0]["override_request"], override_request);
    engine::review(
        &db,
        "r",
        item["review_id"].as_str().unwrap(),
        "override",
        "Approved the receiving system change",
        Some(TARGET),
        &BTreeMap::new(),
    )?;
    assert!(
        db.events("r")?
            .iter()
            .any(|e| e.kind == "overridden" && e.data["decision_id"] == TARGET)
    );
    Ok(())
}

#[test]
fn resumed_pending_output_with_an_unknown_target_cannot_auto_pass() -> Result<()> {
    let dir = tempdir()?;
    let db = Ledger::open(dir.path().join("recovery.sqlite"))?;
    let mut job = job()?;
    job.tasks.truncate(1);
    db.start("r", &serde_json::to_value(&job)?)?;
    db.append("r", "plan_ready", &json!({"tasks":job.tasks}))?;
    let request = json!({"decision_id":"revoked","reason":"Request from an earlier ledger view"});
    db.append("r","output",&json!({"task_id":"first","attempt":1,"owner":"copy","raw":BEFORE,"override_request":request}))?;
    let resumed = engine::resume(&db, "r")?;
    assert_eq!(resumed["tasks"]["passed"], 0);
    let events = db.events("r")?;
    let item = &report::queue("r", &events)[0];
    assert_eq!(item["override_request"], request);
    assert_eq!(item["record"]["summary"], BEFORE);
    assert!(item["reason"].as_str().unwrap().contains("does not exist"));
    assert!(events.iter().all(|e| e.kind != "committed"));
    Ok(())
}

#[test]
fn resumed_plan_must_resolve_its_contracts_before_reserving_a_worker() -> Result<()> {
    let dir = tempdir()?;
    let db = Ledger::open(dir.path().join("contracts.sqlite"))?;
    let mut job = job()?;
    job.tasks.truncate(1);
    db.start("r", &serde_json::to_value(&job)?)?;
    job.tasks[0].interface_contracts.push("missing".into());
    db.append("r", "plan_ready", &json!({"tasks":job.tasks}))?;
    let error = engine::resume(&db, "r").unwrap_err();
    assert!(
        error
            .to_string()
            .contains("missing interface contract missing")
    );
    assert!(
        !db.events("r")?
            .iter()
            .any(|e| e.kind == "call_reserved" && e.data["stage"] == "worker")
    );
    Ok(())
}
