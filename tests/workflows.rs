//! Exercise the public engine against its SQLite log and JSON inference boundary.
use anyhow::{Context, Result};
use serde_json::{Value, json};
use std::{
    collections::{BTreeMap, BTreeSet},
    io::{BufRead, BufReader, Read, Write},
    net::{TcpListener, TcpStream},
    path::PathBuf,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    thread,
    time::{Duration, Instant},
};
use swarm_harness::{
    config::{Job, Mode},
    engine,
    ledger::{Event, Ledger},
    model::Protocol,
    report,
};
use tempfile::{TempDir, tempdir};

const RUN: &str = "workflow-test";

struct Store {
    _dir: TempDir,
    path: PathBuf,
    db: Ledger,
}

impl Store {
    fn new() -> Result<Self> {
        let dir = tempdir()?;
        let path = dir.path().join("run.sqlite");
        let db = Ledger::open(&path)?;
        Ok(Self {
            _dir: dir,
            path,
            db,
        })
    }

    fn events(&self) -> Result<Vec<Event>> {
        self.db.events(RUN)
    }
}

fn job(sources: &[&str]) -> Job {
    let tasks: Vec<_> = sources
        .iter()
        .enumerate()
        .map(|(i, source)| {
            json!({
                "task_id":format!("t-{i}"), "description": format!("Copy entry {i}"),
                "acceptance_criteria":["Copy the entry verbatim."], "source": source
            })
        })
        .collect();
    serde_json::from_value(json!({
        "goal":"Preserve the supplied entries",
        "workers": {"copier":{"id":"copy","family":"fixture-worker"}},
        "config":{"audit_rate":0.0,"modes":{"separability":"off"},
            "models":{"decision":{"protocol":"fixture","id":"fixture-decision","family":"fixture-judge"}}},
        "tasks":tasks
    }))
    .unwrap()
}

fn rows<'a>(events: &'a [Event], kind: &str) -> Vec<&'a Value> {
    events
        .iter()
        .filter(|e| e.kind == kind)
        .map(|e| &e.data)
        .collect()
}

#[test]
fn concurrent_conflict_retries_the_owner_and_requires_an_explicit_override() -> Result<()> {
    let store = Store::new()?;
    let mut input = job(&["Decision: color = blue", "Decision: color = green"]);
    input
        .workers
        .insert("backup".into(), input.workers["copier"].clone());
    let result = engine::start(&store.db, RUN, input)?;
    assert_eq!(result["tasks"]["passed"], 1);
    assert_eq!(result["retry_count"], 1);
    assert_eq!(result["tasks"]["currently_escalated"], 1);

    let events = store.events()?;
    let queue = report::queue(RUN, &events);
    let review = &queue[0];
    assert_eq!(review["kind"], "escalation");
    let attempts: Vec<_> = rows(&events, "attempt_started")
        .into_iter()
        .filter(|a| a["task_id"] == review["task_id"])
        .collect();
    assert_eq!(attempts.len(), 2);
    assert!(attempts[0]["owner"].is_string());
    assert_eq!(attempts[0]["owner"], attempts[1]["owner"]);
    let router_calls = rows(&events, "model_call")
        .into_iter()
        .filter(|e| e["stage"] == "router")
        .count();
    assert_eq!(router_calls, 2, "retry must bypass model routing");
    let first = rows(&events, "committed");
    assert_eq!(first.len(), 1);
    let id = first[0]["decision_id"].as_str().unwrap();
    let review_id = review["review_id"].as_str().unwrap();
    let empty = BTreeMap::new();
    assert!(
        engine::review(
            &store.db,
            RUN,
            review_id,
            "accept",
            "Keep both",
            None,
            &empty
        )
        .is_err()
    );
    assert_eq!(
        store.events()?.len(),
        events.len(),
        "invalid resolution must be atomic"
    );
    let override_result = engine::review(
        &store.db,
        RUN,
        review_id,
        "override",
        "Change the chosen color",
        Some(id),
        &empty,
    )?;
    let outputs = override_result["merged_output"].as_array().unwrap();
    assert_eq!(outputs.len(), 1, "superseded output must be removed");
    assert_eq!(outputs[0]["task_id"], review["task_id"]);
    let resolved = store.events()?;
    assert!(
        rows(&resolved, "overridden")
            .iter()
            .any(|r| r["decision_id"] == id)
    );
    let current = rows(&resolved, "committed");
    assert_ne!(first[0]["statement"], current.last().unwrap()["statement"]);
    Ok(())
}

#[test]
fn audit_resolution_labels_only_the_requested_decision_and_replays_offline() -> Result<()> {
    let store = Store::new()?;
    let mut input = job(&["An entry checked against its source"]);
    input.config.audit_rate = 1.0;
    engine::start(&store.db, RUN, input)?;
    let events = store.events()?;
    let queue = report::queue(RUN, &events);
    assert_eq!(queue[0]["kind"], "audit");
    assert_eq!(queue[0]["record"]["summary"], queue[0]["output"]);
    let judge = rows(&events, "decision")
        .into_iter()
        .find(|e| e["stage"] == "judge")
        .unwrap();
    let labels = BTreeMap::from([(
        judge["decision_record_id"].as_str().unwrap().to_owned(),
        "acceptable".to_owned(),
    )]);
    let review_id = queue[0]["review_id"].as_str().unwrap();
    engine::review(
        &store.db,
        RUN,
        review_id,
        "accept",
        "Checked against source",
        None,
        &labels,
    )?;
    let before = engine::resume(&store.db, RUN)?;
    assert_eq!(before["tasks"]["passed"], 1);

    // Read via a newly opened connection. Replay cannot rely on live engine state.
    let reopened = Ledger::open(&store.path)?;
    let replay = reopened.events(RUN)?;
    assert_eq!(before, report::report(RUN, &replay));
    assert_eq!(report::queue(RUN, &replay), json!([]));
    let calibration = report::calibration(&replay);
    assert_eq!(calibration["judge"]["labeled"], 1);
    assert_eq!(calibration["judge"]["accuracy"], 1.0);
    assert_eq!(calibration["goal"]["labeled"], 0);
    assert_eq!(
        rows(&events, "model_call").len(),
        rows(&replay, "model_call").len()
    );
    Ok(())
}

#[test]
fn rejecting_a_sampled_pass_invalidates_outputs_that_depended_on_it() -> Result<()> {
    let store = Store::new()?;
    let mut input = job(&["Parent entry", "Child entry", "Independent entry"]);
    input.tasks[1].depends_on = vec!["t-0".into()];
    input.config.audit_rate = 1.0;
    engine::start(&store.db, RUN, input)?;
    let before = store.events()?;
    let queue = report::queue(RUN, &before);
    let parent = queue
        .as_array()
        .unwrap()
        .iter()
        .find(|r| r["task_id"] == "t-0")
        .unwrap();
    let outcome = engine::review(
        &store.db,
        RUN,
        parent["review_id"].as_str().unwrap(),
        "reject",
        "Incorrect source selected",
        None,
        &BTreeMap::new(),
    )?;
    let outputs = outcome["merged_output"].as_array().unwrap();
    assert_eq!(outputs.len(), 1);
    assert_eq!(outputs[0]["task_id"], "t-2");
    let events = store.events()?;
    let requests = rows(&events, "replan_requested");
    assert_eq!(requests.len(), 1);
    let affected: BTreeSet<_> = requests[0]["affected"]
        .as_array()
        .unwrap()
        .iter()
        .map(|v| v.as_str().unwrap())
        .collect();
    assert_eq!(affected, BTreeSet::from(["t-0", "t-1"]));
    Ok(())
}

#[test]
fn cost_ceiling_applies_before_dispatch_and_survives_resume() -> Result<()> {
    let store = Store::new()?;
    let mut input = job(&["one", "two"]);
    input.config.cost_ceiling = 1;
    let result = engine::start(&store.db, RUN, input)?;
    assert_eq!(result["partial"], true);
    assert_eq!(result["merged_output"], json!([]));
    let before = store.events()?;
    let reserved: u64 = rows(&before, "call_reserved")
        .iter()
        .map(|e| e["cost_units"].as_u64().unwrap())
        .sum();
    assert_eq!(reserved, 1);
    let resumed = engine::resume(&store.db, RUN)?;
    assert_eq!(resumed["partial"], true);
    assert_eq!(
        rows(&store.events()?, "call_reserved").len(),
        rows(&before, "call_reserved").len()
    );
    Ok(())
}

// A loopback inference provider can hold a full batch of HTTP requests open.
// Recording the maximum outstanding requests verifies actual worker concurrency.
struct Endpoint {
    url: String,
    stop: Arc<AtomicBool>,
    thread: Option<thread::JoinHandle<Result<usize>>>,
}

fn request(socket: &mut TcpStream) -> Result<Value> {
    // BSD can inherit O_NONBLOCK from the listening socket. Read each accepted
    // request in blocking mode as its headers and body can arrive separately.
    socket.set_nonblocking(false)?;
    socket.set_read_timeout(Some(Duration::from_secs(5)))?;
    let mut reader = BufReader::new(socket);
    let mut length = None;
    let mut line = String::new();
    loop {
        line.clear();
        anyhow::ensure!(
            reader.read_line(&mut line)? > 0,
            "incomplete request headers"
        );
        if line == "\r\n" {
            break;
        }
        if let Some((key, value)) = line.split_once(':')
            && key.eq_ignore_ascii_case("content-length")
        {
            length = Some(value.trim().parse::<usize>()?);
        }
    }
    let mut body = vec![0; length.context("missing request body length")?];
    reader.read_exact(&mut body)?;
    Ok(serde_json::from_slice(&body)?)
}

impl Endpoint {
    fn new(
        batch_size: usize,
        reply: impl FnMut(&Value) -> (u16, Value) + Send + 'static,
    ) -> Result<Self> {
        let listener = TcpListener::bind(("127.0.0.1", 0))?;
        listener.set_nonblocking(true)?;
        let url = format!("http://{}", listener.local_addr()?);
        let stop = Arc::new(AtomicBool::new(false));
        let stopping = stop.clone();
        let thread = thread::spawn(move || -> Result<usize> {
            let mut reply = reply;
            let mut pending = Vec::new();
            let mut peak = 0;
            let mut first = None;
            while !stopping.load(Ordering::Relaxed) {
                match listener.accept() {
                    Ok((mut socket, _)) => {
                        let input =
                            request(&mut socket).context("receive loopback inference request")?;
                        pending.push((socket, reply(&input)));
                        peak = peak.max(pending.len());
                        first.get_or_insert_with(Instant::now);
                    }
                    Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => {
                        thread::sleep(Duration::from_millis(1))
                    }
                    Err(e) => return Err(e.into()),
                }
                if pending.len() == batch_size
                    || first.is_some_and(|t| t.elapsed() > Duration::from_secs(5))
                {
                    for (mut socket, (status, body)) in pending.drain(..) {
                        let data = serde_json::to_vec(&body)?;
                        write!(
                            socket,
                            "HTTP/1.1 {status} Test\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                            data.len()
                        )?;
                        socket.write_all(&data)?;
                    }
                }
            }
            Ok(peak)
        });
        Ok(Self {
            url,
            stop,
            thread: Some(thread),
        })
    }

    fn finish(mut self) -> Result<usize> {
        self.stop.store(true, Ordering::Relaxed);
        self.thread
            .take()
            .unwrap()
            .join()
            .expect("test provider panicked")
    }
}

impl Drop for Endpoint {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::Relaxed);
        if let Some(thread) = self.thread.take() {
            let _ = thread.join();
        }
    }
}

#[test]
fn unavailable_judge_escalates_in_enforce_and_only_observes_in_shadow() -> Result<()> {
    let judge = Endpoint::new(1, |_| (503, Value::Null))?;
    for mode in [Mode::Enforce, Mode::Shadow] {
        let store = Store::new()?;
        let mut input = job(&["source"]);
        input.config.modes.insert("judge".into(), mode);
        let judge_model = input.config.models.get_mut("judge").unwrap();
        judge_model.protocol = Protocol::Harness;
        judge_model.endpoint = Some(judge.url.clone());
        let result = engine::start(&store.db, RUN, input)?;
        let events = store.events()?;
        assert!(
            rows(&events, "model_call")
                .iter()
                .any(|e| e["stage"] == "judge" && e["ok"] == false)
        );
        assert!(
            rows(&events, "decision")
                .iter()
                .any(|e| e["stage"] == "judge")
        );
        if mode == Mode::Enforce {
            assert_eq!(result["queue_depth"], 1);
            assert_eq!(result["merged_output"], json!([]));
        } else {
            assert_eq!(result["queue_depth"], 0);
            assert_eq!(result["merged_output"][0]["output"], "source");
        }
    }
    assert_eq!(judge.finish()?, 1);
    Ok(())
}

#[test]
fn fifty_overlapping_workers_produce_fifty_fenced_results() -> Result<()> {
    const COUNT: usize = 50;
    let workers = Endpoint::new(COUNT, |body| (200, body["input"]["task"]["source"].clone()))?;
    let store = Store::new()?;
    let mut input = job(&["source"; COUNT]);
    input.config.concurrency = COUNT;
    input.workers.get_mut("copier").unwrap().endpoint = Some(workers.url.clone());
    let result = engine::start(&store.db, RUN, input)?;
    assert_eq!(workers.finish()?, COUNT);
    assert_eq!(result["status"], "completed");
    assert_eq!(result["tasks"]["passed"], COUNT);
    let events = store.events()?;
    let claims: BTreeSet<_> = rows(&events, "claim_acquired")
        .into_iter()
        .map(|e| e["task_id"].as_str().unwrap())
        .collect();
    assert_eq!(claims.len(), COUNT);
    assert_eq!(rows(&events, "attempt_started").len(), COUNT);
    assert_eq!(rows(&events, "claim_released").len(), COUNT);
    Ok(())
}

#[test]
fn retry_feedback_discloses_the_goal_without_disclosing_the_private_rubric() -> Result<()> {
    const RUBRIC: &str = "Private evaluation dimension W42";
    let scorer = Endpoint::new(1, |_| {
        (
            200,
            json!({
                "labels": {"advances_goal":0.6,"neutral":0.4,"works_against_goal":0.0},
                "failed_criterion": RUBRIC
            }),
        )
    })?;
    let store = Store::new()?;
    let mut input = job(&["source"]);
    let goal = input.goal.clone();
    input.config.rubrics.insert("goal".into(), RUBRIC.into());
    let goal_model = input.config.models.get_mut("goal").unwrap();
    goal_model.protocol = Protocol::Harness;
    goal_model.endpoint = Some(scorer.url.clone());
    let result = engine::start(&store.db, RUN, input)?;
    assert_eq!(result["retry_count"], 1);
    assert_eq!(result["queue_depth"], 1);
    let events = store.events()?;
    let workers: Vec<_> = rows(&events, "model_call")
        .into_iter()
        .filter(|e| e["stage"] == "worker")
        .collect();
    assert_eq!(workers.len(), 2);
    for worker in &workers {
        assert!(!worker["inputs"].to_string().contains(RUBRIC));
    }
    let results = rows(&events, "task_result");
    let feedback = results.iter().find(|e| e["action"] == "retry").unwrap()["feedback"]
        .as_str()
        .unwrap();
    assert!(feedback.contains(&goal));
    assert!(workers[1]["inputs"].to_string().contains(feedback));
    assert_eq!(scorer.finish()?, 1);
    Ok(())
}

#[test]
fn a_late_worker_response_cannot_publish_under_an_expired_claim() -> Result<()> {
    let mut first = true;
    let worker = Endpoint::new(1, move |_| {
        if std::mem::take(&mut first) {
            thread::sleep(Duration::from_millis(700));
            return (200, json!("stale first response"));
        }
        (200, json!("current response"))
    })?;
    let store = Store::new()?;
    let mut input = job(&["current response"]);
    input.config.lease_ms = 500;
    input.config.wall_ms = 5_000;
    input.workers.get_mut("copier").unwrap().endpoint = Some(worker.url.clone());
    let result = engine::start(&store.db, RUN, input)?;
    assert_eq!(
        result["merged_output"][0]["output"], "current response",
        "{result}"
    );
    let events = store.events()?;
    assert!(!rows(&events, "claim_expired").is_empty());
    let handed_off = rows(&events, "output");
    assert_eq!(handed_off.len(), 1);
    assert_eq!(handed_off[0]["raw"], "current response");
    worker.finish()?;
    Ok(())
}

#[test]
fn model_agnostic_decisions_mix_protocols_and_record_the_serving_revision() -> Result<()> {
    let native = Endpoint::new(1, |body| {
        assert_eq!(body["model"], "local/choice-encoder@2");
        if let Some(question) = body["questions"].get("router") {
            assert_eq!(question["type"], "choice");
            assert!(question["criteria"]["freight/reader"].is_string());
            return (
                200,
                json!({
                    "model":"choice-encoder/build-12",
                    "answers":{"router":{"type":"choice","choice":"freight/reader",
                        "probabilities":{"freight/reader":0.98,"already_claimed":0.01,"no_suitable_worker":0.01}}}
                }),
            );
        }
        assert_eq!(body["questions"]["judge"]["type"], "choice");
        // A provider that omits a class cannot contribute a valid distribution.
        (
            200,
            json!({"answers":{"judge":{"type":"choice","choice":"acceptable","probabilities":{"acceptable":1.0}}}}),
        )
    })?;
    let bridge = Endpoint::new(1, |body| {
        assert_eq!(body["model"], "warehouse/classifiers:production");
        let (chosen, revision) = match body["stage"].as_str().unwrap() {
            "judge" => ("acceptable", "quality-encoder/build-7"),
            "goal" => ("advances_goal", "goal-encoder/build-5"),
            stage => panic!("unexpected bridge request for {stage}"),
        };
        let request_labels: Vec<String> =
            serde_json::from_value(body["input"]["labels"].clone()).unwrap();
        assert!(request_labels.iter().any(|label| label == chosen));
        let logits: BTreeMap<_, _> = request_labels
            .into_iter()
            .map(|label| {
                let logit = if label == chosen { 4.0 } else { -2.0 };
                (label, logit)
            })
            .collect();
        (200, json!({"model":revision,"logits":logits}))
    })?;
    let store = Store::new()?;
    let adapter = json!({"id":"warehouse/classifiers:production","family":"independent-encoder",
        "protocol":"harness","endpoint":bridge.url});
    let job: Job = serde_json::from_value(json!({
        "goal":"Preserve the supplied freight notice.",
        "workers":{"freight/reader":{"id":"copy","protocol":"fixture","family":"worker"}},
        "tasks":[{"task_id":"freight","description":"Copy the notice","source":"Confirm the delivery date."}],
        "config":{
            "audit_rate":0,
            "models":{
                "decision":{"id":"local/choice-encoder@2","family":"trained-choice",
                    "protocol":"system_one","endpoint":native.url},
                "goal":adapter
            },
            "fallbacks":{"judge":adapter}
        }
    }))?;
    let run = engine::start(&store.db, RUN, job)?;
    assert_eq!(run["status"], "completed");
    let events = store.events()?;
    let calls = rows(&events, "model_call");
    let judgments: Vec<_> = calls
        .iter()
        .filter(|call| call["stage"] == "judge")
        .collect();
    assert_eq!(judgments.len(), 2);
    assert_eq!(judgments[0]["ok"], false);
    assert_eq!(judgments[0]["protocol"], "system_one");
    assert_eq!(judgments[1]["protocol"], "harness");
    assert_eq!(judgments[1]["served_model"], "quality-encoder/build-7");
    assert_eq!(judgments[1]["output"]["logits"]["acceptable"], 4.0);
    assert!(
        (judgments[1]["output"]["labels"]["acceptable"]
            .as_f64()
            .unwrap()
            - 0.9975273768)
            .abs()
            < 1e-9
    );
    assert_eq!(
        run["stages"]["goal"]["models"][0]["served_model"],
        "goal-encoder/build-5"
    );
    assert_eq!(
        run["stages"]["router"]["models"][0]["served_model"],
        "choice-encoder/build-12"
    );
    assert!(
        rows(&events, "decision")
            .into_iter()
            .any(|d| d["stage"] == "judge" && d["model"] == "quality-encoder/build-7")
    );
    assert_eq!(native.finish()?, 1);
    assert_eq!(bridge.finish()?, 1);
    assert_eq!(report::report(RUN, &store.events()?), run);
    Ok(())
}

#[test]
fn custom_classifier_logits_route_to_a_registered_worker() -> Result<()> {
    let scorer = Endpoint::new(1, |body| {
        assert_eq!(body["model"], "department-classifier/2026-12");
        assert_eq!(body["stage"], "router");
        let labels = body["input"]["labels"].as_array().unwrap();
        assert!(labels.contains(&json!("translator")) && labels.contains(&json!("copier")));
        (
            200,
            json!({"logits":{"translator":1000.0,"copier":995.0,"already_claimed":-1000.0,"no_suitable_worker":-1000.0}}),
        )
    })?;
    let store = Store::new()?;
    let mut job = job(&["Translate the attached notice"]);
    job.workers
        .insert("translator".into(), job.workers["copier"].clone());
    job.config.models.insert("router".into(),serde_json::from_value(json!({
        "protocol":"harness","id":"department-classifier/2026-12","family":"fitted-classifier","endpoint":scorer.url
    }))?);
    let run = engine::start(&store.db, RUN, job)?;
    assert_eq!(run["status"], "completed");
    assert_eq!(run["task_states"][0]["owner"], "translator");
    let events = store.events()?;
    let decisions = rows(&events, "decision");
    let route = decisions.iter().find(|d| d["stage"] == "router").unwrap();
    assert!(route["labels"]["translator"].as_f64().unwrap() > 0.99);
    scorer.finish()?;
    Ok(())
}
