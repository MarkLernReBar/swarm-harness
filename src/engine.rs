//! The coordinator owns admission, claims and all ledger mutations. Workers can
//! run concurrently, but each consistency check and commitment has a serial order.
use crate::admission;
use crate::checks;
use crate::config::{Job, Stop, Task};
use crate::inference::{CallInfo, Calls, Completed};
use crate::ledger::Ledger;
use crate::report;
use crate::state::{OverrideRequest, Snapshot, WorkerOutput};
use anyhow::{Context, Result};
use serde::Deserialize;
use serde_json::{Value, json};
use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::sync::mpsc::{self, Receiver, RecvTimeoutError, Sender};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

pub use crate::review::review;

pub fn start(db: &Ledger, run: &str, job: Job) -> Result<Value> {
    job.validate()?;
    let _lock = db.writer(run)?;
    db.start(run, &serde_json::to_value(&job)?)?;
    drive(db, run, &job)
}

pub fn resume(db: &Ledger, run: &str) -> Result<Value> {
    let _lock = db.writer(run)?;
    let history = db.events(run)?;
    let job = Job::from_snapshot(history.first().context("missing job")?.data.clone())?;
    job.validate()?;
    drive(db, run, &job)
}

fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as u64
}

fn drive(db: &Ledger, run: &str, job: &Job) -> Result<Value> {
    let history = db.events(run)?;
    let state = Snapshot::load(&history)?;
    if state.status == "completed" && state.replan.is_none() {
        return Ok(report::report(run, &history));
    }
    let cursor = history.last().context("missing run start")?.seq;
    // A resumed process has a fresh monotonic clock. Anchor its remaining
    // allowance to the original run, including time awaiting human review.
    let elapsed = state
        .elapsed_ms
        .max(now_ms().saturating_sub(state.run_started_ms));
    let calls = Calls::new(
        db,
        run,
        job,
        state.spent,
        job.config.wall_ms.saturating_sub(elapsed),
    );
    let mut runner = Runner {
        db,
        run,
        job,
        calls,
        cursor,
        state,
        contracts: BTreeMap::new(),
    };
    runner.index_contracts(&history);
    let start = Instant::now();
    db.append(
        run,
        "run_state",
        &json!({"status":"running","elapsed_ms":elapsed}),
    )?;
    let result = runner.execute();
    let (status, reason) = match result {
        Ok(result) => result,
        Err(error) if error.is::<Stop>() => ("partial", error.to_string()),
        Err(error) => {
            db.append(run,"run_state",&json!({"status":"partial","reason":error.to_string(),"elapsed_ms":elapsed.saturating_add(start.elapsed().as_millis() as u64)}))?;
            return Err(error);
        }
    };
    db.append(run,"run_state",&json!({"status":status,"reason":reason,"elapsed_ms":elapsed.saturating_add(start.elapsed().as_millis() as u64)}))?;
    Ok(report::report(run, &db.events(run)?))
}

struct Runner<'a> {
    db: &'a Ledger,
    run: &'a str,
    job: &'a Job,
    calls: Calls<'a>,
    cursor: i64,
    state: Snapshot,
    contracts: BTreeMap<String, Value>,
}

struct Reply {
    task: String,
    attempt: u32,
    owner: String,
    token: i64,
    finished_ms: u64,
    done: Completed,
}

/// Workers may propose a change to a binding decision. Only a review can apply it.
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct OverrideEnvelope {
    output: String,
    override_request: OverrideRequest,
}

fn worker_output(value: Value) -> Result<WorkerOutput> {
    if let Value::String(raw) = value {
        return Ok(WorkerOutput {
            raw,
            override_request: None,
        });
    }
    let envelope: OverrideEnvelope = serde_json::from_value(value)
        .context("expected worker text or an output with an override request")?;
    Ok(WorkerOutput {
        raw: envelope.output,
        override_request: Some(envelope.override_request),
    })
}

fn sampled(run: &str, task: &str, attempt: u32, rate: f64) -> bool {
    // Stable across process restarts and independent of task completion order.
    let mut hash = 0xcbf29ce484222325u64;
    for byte in run
        .bytes()
        .chain([0])
        .chain(task.bytes())
        .chain([0])
        .chain(attempt.to_le_bytes())
    {
        hash = (hash ^ u64::from(byte)).wrapping_mul(0x100000001b3);
    }
    (hash >> 11) as f64 / ((1u64 << 53) as f64) < rate
}

impl Runner<'_> {
    fn index_contracts(&mut self, events: &[crate::ledger::Event]) {
        for e in events.iter().filter(|e| e.kind == "interface_contract") {
            if let Some(id) = e.data["contract_id"].as_str() {
                self.contracts.insert(id.to_owned(), e.data["body"].clone());
            }
        }
    }

    fn refresh(&mut self) -> Result<()> {
        let events = self.db.events_after(self.run, self.cursor)?;
        self.index_contracts(&events);
        for event in &events {
            self.state.apply(event)?;
            self.cursor = event.seq;
        }
        Ok(())
    }

    fn execute(&mut self) -> Result<(&'static str, String)> {
        if self.calls.remaining_ms() == 0 {
            return Err(Stop("wall-clock ceiling reached".into()).into());
        }
        while self.state.tasks.is_empty() || self.state.replan.is_some() {
            match admission::prepare(self.db, self.run, self.job, &self.calls, &self.state) {
                Ok(()) => self.refresh()?,
                Err(error) if error.is::<Stop>() => return Err(error),
                Err(error) => {
                    return Ok((
                        "partial",
                        format!("Orchestrator intervention required: {error:#}"),
                    ));
                }
            }
        }
        let (send, recv) = mpsc::channel();
        loop {
            self.refresh()?;
            if self.calls.remaining_ms() == 0 {
                return Err(Stop("wall-clock ceiling reached".into()).into());
            }
            if self.state.gated > 0
                && self.state.bounced as f64 / self.state.gated as f64
                    > self.job.config.bounce_limit
            {
                return Ok((
                    "partial",
                    "Bounce limit exceeded; return plan to orchestrator".into(),
                ));
            }
            // Persist available completions first. The recorded completion time
            // decides lease validity, even if another item was being assessed.
            if let Ok(reply) = recv.try_recv() {
                self.receive(reply)?;
                continue;
            }
            let mut candidate = None;
            let mut pending_output = None;
            let mut waiting = None::<u64>;
            let mut inflight = 0;
            let mut unfinished = false;
            let now = now_ms();
            for task in &self.state.tasks {
                let id = &task.task_id;
                let last = self.state.results.get(id).unwrap_or(&Value::Null);
                match last["action"].as_str() {
                    Some("pass") => continue,
                    Some("failed" | "escalate") => {
                        unfinished = true;
                        continue;
                    }
                    _ => unfinished = true,
                }
                let attempt = self.state.attempts.get(id).copied().unwrap_or(0);
                if let Some(output) = self.state.outputs.get(&(id.clone(), attempt))
                    && last["attempt"].as_u64().unwrap_or(0) < u64::from(attempt)
                {
                    pending_output = Some((task.clone(), attempt, output.clone()));
                    break;
                }
                if let Some((_, expiry)) = self.state.leases.get(id)
                    && *expiry > now
                {
                    inflight += 1;
                    waiting = Some(waiting.map_or(*expiry, |v| v.min(*expiry)));
                    continue;
                }
                if candidate.is_none()
                    && task.depends_on.iter().all(|dep| {
                        self.state
                            .results
                            .get(dep)
                            .is_some_and(|r| r["action"] == "pass")
                    })
                {
                    candidate = Some((task.clone(), attempt));
                }
            }
            if let Some((task, attempt, output)) = pending_output {
                self.assess(&task, attempt, &output)?;
                continue;
            }
            if !unfinished {
                if self.state.open_reviews > 0 {
                    return Ok((
                        "waiting_review",
                        "Passed outputs awaiting sampled audit".into(),
                    ));
                }
                return Ok(("completed", "All assignments passed".into()));
            }
            if inflight < self.job.config.concurrency
                && self.state.open_reviews < self.job.config.queue_depth
                && let Some((task, last_attempt)) = candidate
            {
                self.dispatch(&send, &task, last_attempt)?;
                continue;
            }
            if let Some(expiry) = waiting {
                self.await_reply(&recv, expiry)?;
                continue;
            }
            if self.state.open_reviews > 0 {
                return Ok(("waiting_review", "Reviewer input needed to continue".into()));
            }
            return Ok((
                "partial",
                "Unresolved task dependencies require re-planning".into(),
            ));
        }
    }

    fn await_reply(&self, recv: &Receiver<Reply>, expiry: u64) -> Result<()> {
        let timeout = self
            .calls
            .remaining_ms()
            .min(expiry.saturating_sub(now_ms()))
            .max(1);
        match recv.recv_timeout(Duration::from_millis(timeout)) {
            Ok(reply) => self.receive(reply),
            Err(RecvTimeoutError::Timeout) => Ok(()),
            Err(RecvTimeoutError::Disconnected) => {
                anyhow::bail!("worker completion channel closed")
            }
        }
    }

    fn dispatch(&self, send: &Sender<Reply>, task: &Task, last_attempt: u32) -> Result<()> {
        let id = &task.task_id;
        let previous = self.state.results.get(id).unwrap_or(&Value::Null);
        let expired = self.state.leases.contains_key(id);
        if expired && last_attempt > self.job.config.retry_budget {
            return self.escalate(
                id,
                last_attempt,
                "lease",
                "Worker lease expired and retry budget is spent",
                None,
            );
        }
        let attempt = last_attempt
            .checked_add(1)
            .context("attempt counter overflow")?;
        let owner = match admission::route(
            self.db,
            self.run,
            self.job,
            &self.calls,
            task,
            attempt,
            &self.state,
        ) {
            Ok(owner) => owner,
            Err(error) if error.is::<Stop>() => return Err(error),
            Err(error) => return self.escalate(id, attempt, "router", &error.to_string(), None),
        };
        let inputs: Vec<_> = task
            .depends_on
            .iter()
            .filter_map(|dep| self.state.records.get(dep))
            .collect();
        let contracts: Vec<_> = task
            .interface_contracts
            .iter()
            .map(|id| {
                let body = self
                    .contracts
                    .get(id)
                    .and_then(Value::as_str)
                    .filter(|text| !text.trim().is_empty())
                    .with_context(|| {
                        format!(
                            "task {} references missing interface contract {id}",
                            task.task_id
                        )
                    })?;
                Ok(json!({"id":id,"body":body}))
            })
            .collect::<Result<_>>()?;
        let feedback = previous["feedback"].as_str().unwrap_or("");
        let input = json!({"goal":self.job.goal,"task":task,"attempt":attempt,"feedback":feedback,
                           "dependency_records":inputs,"committed":self.state.committed,"interface_contracts":contracts});
        // The run writer lock excludes other coordinators. The store also
        // fences expired claims so delayed worker results cannot overwrite work.
        let Some(token) =
            self.db
                .claim(self.run, id, &owner, now_ms(), self.job.config.lease_ms)?
        else {
            return Ok(());
        };
        let pending = match self.calls.start_worker(&owner, input, id, attempt) {
            Ok(pending) => pending,
            Err(err) => {
                self.db.release(self.run, id, token)?;
                return Err(err);
            }
        };
        self.db.append(self.run,"attempt_started",&json!({"task_id":id,"attempt":attempt,"owner":owner,"token":token,
            "reason":if expired {"lease_expired"} else if previous["action"]=="retry" {"gate_retry"} else if last_attempt>0 {"replan_or_recovery"} else {"initial"}}))?;
        let (task_id, send) = (id.clone(), send.clone());
        std::thread::Builder::new()
            .spawn(move || {
                let done = pending.execute();
                let _ = send.send(Reply {
                    task: task_id,
                    attempt,
                    owner,
                    token,
                    finished_ms: now_ms(),
                    done,
                });
            })
            .context("start worker thread")?;
        Ok(())
    }

    fn receive(&self, reply: Reply) -> Result<()> {
        let id = reply.task.as_str();
        let response = self.calls.finish_worker(reply.done);
        let events = match response.and_then(worker_output) {
            Ok(output) => {
                let mut evidence = json!({"task_id":id,"attempt":reply.attempt,"owner":reply.owner,"raw":output.raw});
                if let Some(request) = output.override_request {
                    evidence["override_request"] = json!(request);
                }
                vec![("output", evidence)]
            }
            Err(error) if error.is::<Stop>() => {
                self.db.release(self.run, id, reply.token)?;
                return Err(error);
            }
            Err(error) => self.escalation_events(
                id,
                reply.attempt,
                "worker",
                &error.to_string(),
                Some(&reply.owner),
            )?,
        };
        if !self
            .db
            .batch_if_current(self.run, id, reply.token, reply.finished_ms, &events)?
        {
            self.db.append(
                self.run,
                "stale_output",
                &json!({"task_id":id,"attempt":reply.attempt,"token":reply.token}),
            )?;
        }
        Ok(())
    }

    fn escalate(
        &self,
        id: &str,
        attempt: u32,
        stage: &str,
        reason: &str,
        owner: Option<&str>,
    ) -> Result<()> {
        let events = self.escalation_events(id, attempt, stage, reason, owner)?;
        self.db.batch_releasing(self.run, &events, &[id])
    }

    fn escalation_events(
        &self,
        id: &str,
        attempt: u32,
        stage: &str,
        reason: &str,
        owner: Option<&str>,
    ) -> Result<Vec<(&'static str, Value)>> {
        let seq = self.db.last_seq(self.run)?;
        let decision = json!({"decision_record_id":format!("x-{seq}-escalate"),"run_id":self.run,
            "stage":stage,"task_id":id,"subject_ref":id,"attempt":attempt,"model":"harness","labels":{},
            "threshold_config_version":self.job.config.version,"action":"escalate","reason":reason.chars().take(280).collect::<String>(),
            "latency_ms":0,"cost_units":0,"ground_truth":null});
        Ok(vec![
            ("decision", decision),
            (
                "task_result",
                json!({"task_id":id,"attempt":attempt,"action":"escalate","reason":reason,"owner":owner,"failed_checks":[stage]}),
            ),
            (
                "review_opened",
                self.review_item(id, attempt, "escalation", reason),
            ),
        ])
    }

    fn review_item(&self, id: &str, attempt: u32, kind: &str, reason: &str) -> Value {
        json!({"review_id":format!("review-{id}-{attempt}"),"task_id":id,"attempt":attempt,"kind":kind,"reason":reason})
    }

    fn assess(&self, task: &Task, attempt: u32, output: &WorkerOutput) -> Result<()> {
        let id = &task.task_id;
        let previous = self.state.results.get(id).unwrap_or(&Value::Null);
        let mut failures: BTreeSet<String> =
            serde_json::from_value(previous["failed_checks"].clone()).unwrap_or_default();
        let mut infos: BTreeMap<String, VecDeque<CallInfo>> = BTreeMap::new();
        let mut assessment = checks::assess(
            &self.job.config,
            task,
            &self.job.goal,
            &output.raw,
            attempt,
            &failures,
            &self.state.committed,
            &mut |stage, input| {
                let result = self.calls.call(stage, input, id, attempt);
                if let Some(info) = self.calls.last_call(stage) {
                    infos.entry(stage.to_owned()).or_default().push_back(info);
                }
                result
            },
        )?;
        if let Some(request) = &output.override_request {
            let cause = if request.reason.trim().is_empty() || request.decision_id.trim().is_empty()
            {
                "Invalid override request: a decision ID and reason are required"
            } else if !self
                .state
                .committed
                .iter()
                .any(|d| d["decision_id"] == request.decision_id)
            {
                "Override request names a decision that is no longer bound or does not exist"
            } else if assessment.proposals.is_empty() {
                "Override request lacks a grounded replacement decision"
            } else {
                "Worker requested review of a binding decision"
            };
            let reason = if assessment.action == "pass" {
                cause.to_string()
            } else {
                format!("{cause}. {}", assessment.reason)
            };
            let gate = assessment
                .decisions
                .iter_mut()
                .find(|d| d["stage"] == "gate")
                .context("assessment omitted confidence gate")?;
            gate["checks_action"] = gate["action"].clone();
            gate["action"] = json!("escalate");
            gate["applied_action"] = json!("escalate");
            gate["reason"] = json!(reason.chars().take(280).collect::<String>());
            gate["override_request"] = json!(request);
            assessment.action = "escalate".into();
            assessment.reason = reason;
            assessment.feedback.clear();
        }
        let seq = self.db.last_seq(self.run)?;
        let mut effects = Vec::new();
        if let Some(mut record) = assessment.record {
            if let Some(call) = self.calls.last_call("extractor") {
                record["extractor_model"] = json!(call.model);
            }
            effects.push(("record", record));
        }
        let mut gate_inputs = Vec::new();
        let gate_shadow = self.job.config.mode("gate") == crate::config::Mode::Shadow;
        for (i, mut decision) in assessment.decisions.into_iter().enumerate() {
            let stage = decision["stage"]
                .as_str()
                .context("assessment omitted stage")?
                .to_owned();
            let info = infos.get_mut(&stage).and_then(VecDeque::pop_front);
            let decision_id = format!("x-{seq}-{i}");
            if stage == "gate" {
                decision["input_decision_ids"] = json!(gate_inputs);
            } else if stage != "same_family_judge" && (gate_shadow || decision["mode"] == "enforce")
            {
                gate_inputs.push(decision_id.clone());
            }
            decision["decision_record_id"] = json!(decision_id);
            decision["run_id"] = json!(self.run);
            decision["threshold_config_version"] = json!(self.job.config.version);
            decision["model"] = json!(info.as_ref().map_or("harness", |info| info.model.as_str()));
            decision["call_id"] = json!(info.as_ref().map(|info| &info.call_id));
            decision["cost_units"] = json!(info.as_ref().map_or(0, |info| info.cost_units));
            decision["latency_ms"] = json!(info.as_ref().map_or(0, |info| info.latency_ms));
            if decision["labels"].is_null() {
                decision["labels"] = json!({})
            }
            effects.push(("decision", decision));
        }
        let action = assessment.action.as_str();
        if action == "pass" {
            for mut proposal in assessment.proposals {
                if self.state.committed.iter().any(|d| {
                    d["topic"] == proposal["topic"] && d["statement"] == proposal["statement"]
                }) {
                    continue;
                }
                proposal["status"] = json!("committed");
                proposal["task_id"] = json!(id);
                proposal["attempt"] = json!(attempt);
                effects.push(("committed", proposal));
            }
        }
        failures.extend(assessment.failed_checks);
        let owner = self.state.owner(id, attempt);
        effects.push((
            "task_result",
            json!({"task_id":id,"owner":owner,"attempt":attempt,"action":action,
            "reason":assessment.reason,"feedback":assessment.feedback,"failed_checks":failures}),
        ));
        if action == "escalate" {
            let mut item = self.review_item(id, attempt, "escalation", &assessment.reason);
            if let Some(request) = &output.override_request {
                item["override_request"] = json!(request);
            }
            effects.push(("review_opened", item));
        } else if action == "pass" && sampled(self.run, id, attempt, self.job.config.audit_rate) {
            effects.push((
                "review_opened",
                self.review_item(id, attempt, "audit", "Sampled passed output"),
            ));
        }
        self.db.batch(self.run, &effects)
    }
}
