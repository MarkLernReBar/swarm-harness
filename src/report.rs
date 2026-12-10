//! Read-only projections over one run's ledger, in sequence order.

use crate::ledger::Event;
use serde_json::{Value, json};
use std::collections::{BTreeMap, BTreeSet};

fn field<'a>(value: &'a Value, key: &str) -> &'a str {
    value[key].as_str().unwrap_or("")
}

fn ratio(count: u64, total: u64) -> Option<f64> {
    (total != 0).then(|| count as f64 / total as f64)
}

fn attempt(value: &Value) -> u64 {
    value["attempt"].as_u64().unwrap_or(1)
}

/// Task state at the last recorded event. Lease timestamps use Unix epoch milliseconds.
struct TaskProgress<'a> {
    status: &'static str,
    attempt: u64,
    owner: Option<&'a str>,
    expires_at: Option<u64>,
}

impl Default for TaskProgress<'_> {
    fn default() -> Self {
        Self {
            status: "planned",
            attempt: 0,
            owner: None,
            expires_at: None,
        }
    }
}

impl<'a> TaskProgress<'a> {
    fn apply(&mut self, event: &'a Event) {
        let data = &event.data;
        let owner = data["owner"].as_str();
        match event.kind.as_str() {
            "claim_acquired" => {
                self.status = "claimed";
                self.owner = owner;
                self.expires_at = data["expires_at_ms"].as_u64();
            }
            "claim_released" | "claim_expired" => {
                self.expires_at = None;
                if self.status == "claimed" {
                    self.status = "planned";
                    self.owner = None;
                }
            }
            "attempt_started" => {
                self.status = "claimed";
                self.attempt = attempt(data);
                self.owner = owner.or(self.owner);
            }
            "output" => {
                self.status = "in_review";
                self.attempt = attempt(data);
                self.owner = owner.or(self.owner);
            }
            "task_result" => {
                self.status = match field(data, "action") {
                    "planned" | "retry" => "planned",
                    "pass" => "passed",
                    "escalate" => "escalated",
                    "failed" => "failed",
                    _ => return,
                };
                self.attempt = attempt(data);
                self.expires_at = None;
                self.owner = if field(data, "action") == "planned" {
                    None
                } else {
                    owner.or(self.owner)
                };
            }
            _ => {}
        }
    }
}

// Use the first applied disposition of each attempt for gate statistics. A human
// can later accept that same attempt, changing task state but not the original gate.
#[derive(Default)]
struct View<'a> {
    job: &'a Value,
    state: &'a Value,
    active_tasks: Option<BTreeSet<&'a str>>,
    tasks: BTreeMap<&'a str, &'a Value>,
    latest: BTreeMap<&'a str, &'a Value>,
    progress: BTreeMap<&'a str, TaskProgress<'a>>,
    dispositions: BTreeMap<(&'a str, u64), &'a Value>,
    outputs: BTreeMap<(&'a str, u64), &'a Value>,
    records: BTreeMap<(&'a str, u64), &'a Value>,
    record_tasks: BTreeMap<&'a str, &'a str>,
    decisions: Vec<&'a Value>,
    truth: BTreeMap<&'a str, &'a str>,
    opened: BTreeMap<&'a str, &'a Event>,
    resolved: BTreeMap<&'a str, &'a Value>,
}

impl<'a> View<'a> {
    fn read(events: &'a [Event]) -> Self {
        let mut v = Self::default();
        for event in events {
            let d = &event.data;
            let id = field(d, "task_id");
            let key = (id, attempt(d));
            if !id.is_empty() {
                v.progress.entry(id).or_default().apply(event);
            }
            match event.kind.as_str() {
                "run_started" => v.job = d,
                "run_state" => v.state = d,
                "task_planned" => {
                    v.tasks.insert(id, d);
                }
                "plan_ready" => {
                    if let Some(tasks) = d["tasks"].as_array() {
                        let mut active = BTreeSet::new();
                        for task in tasks {
                            let id = field(task, "task_id");
                            active.insert(id);
                            v.tasks.insert(id, task);
                        }
                        v.active_tasks = Some(active);
                    }
                }
                "attempt_started" => {
                    // An interrupted new attempt cannot inherit a previous pass.
                    v.latest.remove(id);
                }
                "task_result" => {
                    v.latest.insert(id, d);
                    if matches!(field(d, "action"), "pass" | "retry" | "escalate") {
                        v.dispositions.entry(key).or_insert(d);
                    }
                }
                "output" => {
                    v.outputs.insert(key, &d["raw"]);
                }
                "record" => {
                    v.records.insert(key, d);
                    v.record_tasks.insert(field(d, "record_id"), id);
                }
                "decision" => v.decisions.push(d),
                "ground_truth" => {
                    if let Some(label) = d["label"].as_str() {
                        v.truth.insert(field(d, "decision_record_id"), label);
                    }
                }
                "review_opened" => {
                    v.opened.insert(field(d, "review_id"), event);
                }
                "review_resolved" => {
                    v.resolved.insert(field(d, "review_id"), d);
                }
                _ => {}
            }
        }
        v
    }

    fn active(&self, task: &str) -> bool {
        self.active_tasks
            .as_ref()
            .is_none_or(|tasks| tasks.contains(task))
    }

    fn task_states(&self, run: &str, as_of_ms: u64) -> Vec<Value> {
        let planned = TaskProgress::default();
        let goal_ref = format!("{run}#/goal");
        self.tasks.iter().filter(|(id,_)| self.active(id)).map(|(id, task)| {
            let progress = self.progress.get(id).unwrap_or(&planned);
            // Replay reads the lease at this ledger position, regardless of today's clock.
            let expired = progress.expires_at.is_some_and(|expiry| expiry <= as_of_ms);
            let abandoned = expired && progress.status == "claimed";
            json!({
                "schema_version":"1",
                "run_id":run,"goal_ref":goal_ref,"task_id":id,"description":task["description"],
                "acceptance_criteria":task["acceptance_criteria"],"depends_on":task["depends_on"],
                "interface_contracts":task["interface_contracts"],
                "owner":if abandoned { None } else { progress.owner },
                "claim_expires_at":progress.expires_at.filter(|_| !expired),
                "status":if abandoned { "planned" } else { progress.status },
                "attempt":progress.attempt.max(1)
            })
        }).collect()
    }

    fn judge_comparison(&self) -> Value {
        let mut primary = BTreeMap::new();
        let mut comparator = BTreeMap::new();
        for &d in &self.decisions {
            let Some((label, _)) = prediction(d) else {
                continue;
            };
            let key = (field(d, "task_id"), attempt(d));
            match field(d, "stage") {
                "judge" => primary.insert(key, (label, self.label(d))),
                "same_family_judge" => comparator.insert(key, (label, self.label(d))),
                _ => None,
            };
        }
        let mut pairs = 0;
        let mut disagreements = 0;
        let mut labeled = 0;
        let mut wins = 0;
        for (key, (independent, truth)) in primary {
            if let Some(&(same_family, other_truth)) = comparator.get(&key) {
                pairs += 1;
                if independent != same_family {
                    disagreements += 1;
                    if let Some(label) = truth.or(other_truth)
                        && matches!(label, "acceptable" | "flawed")
                        && !matches!((truth, other_truth), (Some(a),Some(b)) if a != b)
                    {
                        labeled += 1;
                        wins += u64::from(independent == label);
                    }
                }
            }
        }
        json!({"pairs":pairs,"disagreements":disagreements,"disagreement_rate":ratio(disagreements,pairs),
               "labeled_disagreements":labeled,"independent_correct_rate":ratio(wins,labeled)})
    }

    fn pending(&self) -> Vec<&Event> {
        let mut pending: Vec<_> = self
            .opened
            .iter()
            .filter(|(id, _)| !self.resolved.contains_key(**id))
            .map(|(_, event)| *event)
            .collect();
        pending.sort_by_key(|event| event.seq);
        pending
    }

    fn label(&self, decision: &Value) -> Option<&str> {
        self.truth
            .get(field(decision, "decision_record_id"))
            .copied()
    }

    fn review_context(&self, run: &str, event: &Event) -> Value {
        let d = &event.data;
        let id = field(d, "task_id");
        let key = (id, attempt(d));
        let decisions: Vec<_> = self
            .decisions
            .iter()
            .filter(|decision| {
                let subject = field(decision, "subject_ref");
                (field(decision, "task_id") == id
                    || subject == id
                    || self
                        .record_tasks
                        .get(subject)
                        .is_some_and(|task| *task == id))
                    && attempt(decision) <= key.1
            })
            .map(|decision| {
                let mut result = (*decision).clone();
                if let Some(label) = self.label(decision) {
                    result["ground_truth"] = json!(label);
                }
                result
            })
            .collect();
        let mut item = d.clone();
        item["run_id"] = json!(run);
        item["opened_at_ms"] = json!(event.at_ms);
        item["goal"] = self.job["goal"].clone();
        item["task"] = json!(self.tasks.get(id));
        item["output"] = json!(self.outputs.get(&key));
        item["record"] = json!(self.records.get(&key));
        item["decisions"] = json!(decisions);
        item
    }

    fn audit(&self) -> Value {
        let mut sampled = 0;
        let mut correct = 0;
        let mut wrong = 0;
        let mut other = 0;
        for (id, event) in &self.opened {
            if field(&event.data, "kind") != "audit" {
                continue;
            }
            sampled += 1;
            if let Some(review) = self.resolved.get(id) {
                match field(review, "outcome") {
                    "accept" => correct += 1,
                    "reject" | "replan" => wrong += 1,
                    _ => other += 1,
                }
            }
        }
        json!({
            "sampled":sampled, "resolved":correct+wrong+other, "pending":sampled-correct-wrong-other,
            "accepted":correct, "rejected":wrong, "other_outcomes":other,
            "false_pass_rate":ratio(wrong, correct+wrong)
        })
    }
}

/// The open review queue, oldest first, including all earlier decisions for each task.
pub fn queue(run: &str, events: &[Event]) -> Value {
    let view = View::read(events);
    json!(
        view.pending()
            .into_iter()
            .map(|event| view.review_context(run, event))
            .collect::<Vec<_>>()
    )
}

#[derive(PartialEq, Eq, PartialOrd, Ord)]
struct ModelIdentity<'a> {
    model: Option<&'a str>,
    served_model: Option<&'a str>,
    protocol: Option<&'a str>,
}

#[derive(Default)]
struct ModelUsage {
    calls: u64,
    errors: u64,
}

#[derive(Default)]
struct Stage<'a> {
    models: BTreeMap<ModelIdentity<'a>, ModelUsage>,
    calls: u64,
    errors: u64,
    cost: u64,
    latencies: Vec<u64>,
    actions: BTreeMap<String, u64>,
    labels: BTreeMap<String, u64>,
    confidence: [u64; 10],
}

fn prediction(decision: &Value) -> Option<(&str, f64)> {
    let labels = decision["labels"].as_object()?;
    let mut winner = None;
    let mut total = 0.0;
    for (label, value) in labels {
        let score = value.as_f64()?;
        if !(0.0..=1.0).contains(&score) {
            return None;
        }
        total += score;
        if winner.is_none_or(|(_, best)| score > best) {
            winner = Some((label.as_str(), score));
        }
    }
    if (total - 1.0).abs() > 1e-5 {
        return None;
    }
    let (label, best) = winner?;
    let recorded = decision["predicted_label"]
        .as_str()
        .filter(|key| labels.get(*key).and_then(Value::as_f64) == Some(best));
    Some((recorded.unwrap_or(label), best))
}

fn bucket(p: f64) -> usize {
    ((p * 10.0) as usize).min(9)
}

fn p95(values: &mut [u64]) -> Option<u64> {
    values.sort_unstable();
    let rank = values.len().checked_mul(95)?.div_ceil(100);
    values.get(rank.checked_sub(1)?).copied()
}

impl Stage<'_> {
    fn finish(mut self) -> Value {
        let p95 = p95(&mut self.latencies);
        let models: Vec<_> = self.models.into_iter().map(|(identity, usage)| json!({
            "model":identity.model, "served_model":identity.served_model, "protocol":identity.protocol,
            "calls":usage.calls, "errors":usage.errors
        })).collect();
        json!({
            "calls":self.calls, "errors":self.errors, "error_rate":ratio(self.errors,self.calls),
            "cost_units":self.cost, "latency_ms":self.latencies.iter().sum::<u64>(),
            "p95_latency_ms":p95, "actions":self.actions, "models":models,
            "predicted_labels":self.labels, "confidence_deciles":self.confidence
        })
    }
}

fn elapsed_ms(events: &[Event]) -> Option<u64> {
    let first = events.first()?;
    let last_state = events.iter().rev().find(|e| e.kind == "run_state");
    let checkpoint = events
        .iter()
        .rev()
        .find(|e| e.kind == "run_state" && e.data["elapsed_ms"].is_u64());
    if let Some(checkpoint) = checkpoint {
        let elapsed = checkpoint.data["elapsed_ms"].as_u64()?;
        // Reviewer updates can change status between execution sessions. Only
        // a scheduler checkpoint starts the clock for the next session.
        if last_state.map(|e| e.seq) != Some(checkpoint.seq)
            || checkpoint.data["status"] != "running"
        {
            return Some(elapsed);
        }
        let last = events
            .iter()
            .skip_while(|e| e.seq <= checkpoint.seq)
            .take_while(|e| {
                !matches!(
                    e.kind.as_str(),
                    "review_resolved" | "ground_truth" | "replan_requested"
                )
            })
            .last()
            .unwrap_or(checkpoint);
        return Some(elapsed.saturating_add(last.at_ms.saturating_sub(checkpoint.at_ms)));
    }
    let end = last_state
        .filter(|e| e.data["status"] != "running")
        .or_else(|| {
            events
                .iter()
                .rev()
                .find(|e| !matches!(e.kind.as_str(), "ground_truth" | "review_resolved"))
        })?;
    Some(end.at_ms.saturating_sub(first.at_ms))
}

/// Reconstruct merged output and measurements without calling any provider.
pub fn report(run: &str, events: &[Event]) -> Value {
    let view = View::read(events);
    let mut stages: BTreeMap<&str, Stage> = BTreeMap::new();
    let mut decisions = Vec::new();
    let mut merged = 0;
    let mut logical_tasks: BTreeSet<&str> = view.tasks.keys().copied().collect();
    let mut reservations = BTreeSet::new();
    let mut finished = BTreeSet::new();
    let mut gated_attempts = BTreeSet::new();
    let mut expired = 0;
    let mut cost = 0_u64;
    let mut coordination_cost = 0_u64;
    let mut model_ms = 0_u64;
    let mut coordination_ms = 0_u64;
    let mut handoff_ms = BTreeMap::new();
    let mut queue_history = Vec::new();
    let mut open_reviews = BTreeSet::new();
    for event in events {
        let d = &event.data;
        match event.kind.as_str() {
            "call_reserved" | "model_call" => {
                let name = field(d, "stage");
                let stage = stages.entry(name).or_default();
                let call_id = field(d, "call_id");
                let reservation = event.kind == "call_reserved";
                let coordination =
                    !matches!(name, "orchestrator" | "interface" | "worker" | "reviewer");
                if reservation {
                    reservations.insert(call_id);
                } else {
                    finished.insert(call_id);
                    let errors = u64::from(d["ok"] == false);
                    stage.calls += 1;
                    stage.errors += errors;
                    let identity = ModelIdentity {
                        model: d["model"].as_str(),
                        served_model: d["served_model"].as_str(),
                        protocol: d["protocol"].as_str(),
                    };
                    let usage = stage.models.entry(identity).or_default();
                    usage.calls += 1;
                    usage.errors += errors;
                    if let Some(latency) = d["latency_ms"].as_u64() {
                        stage.latencies.push(latency);
                        model_ms += latency;
                        if coordination {
                            coordination_ms += latency;
                        }
                        if matches!(
                            name,
                            "extractor" | "consistency" | "judge" | "goal" | "same_family_judge"
                        ) {
                            *handoff_ms
                                .entry((field(d, "task_id"), attempt(d)))
                                .or_insert(0) += latency;
                        }
                    }
                }
                if reservation || !reservations.contains(call_id) {
                    let units = d["cost_units"].as_u64().unwrap_or(0);
                    stage.cost += units;
                    cost += units;
                    if coordination {
                        coordination_cost += units;
                    }
                }
            }
            "decision" => {
                decisions.push(&d["decision_record_id"]);
                if field(d, "stage") == "gate" {
                    gated_attempts.insert((field(d, "task_id"), attempt(d)));
                }
                let stage = stages.entry(field(d, "stage")).or_default();
                *stage.actions.entry(field(d, "action").into()).or_default() += 1;
                if let Some((label, p)) = prediction(d) {
                    *stage.labels.entry(label.into()).or_default() += 1;
                    stage.confidence[bucket(p)] += 1;
                }
            }
            "plan_merged" => {
                if let Some(members) = d["members"].as_array() {
                    merged += members.len().saturating_sub(1);
                    logical_tasks.extend(members.iter().filter_map(Value::as_str));
                }
            }
            "claim_expired" => expired += 1,
            "review_opened" | "review_resolved" => {
                let review = field(d, "review_id");
                let changed = if event.kind == "review_opened" {
                    open_reviews.insert(review)
                } else {
                    open_reviews.remove(review)
                };
                if changed {
                    queue_history.push(
                        json!({"seq":event.seq,"at_ms":event.at_ms,"depth":open_reviews.len()}),
                    );
                }
            }
            _ => {}
        }
    }

    let mut outputs = Vec::new();
    let mut status_counts: BTreeMap<&str, usize> = BTreeMap::new();
    for (&id, &d) in &view.latest {
        if !view.active(id) {
            continue;
        }
        *status_counts.entry(field(d, "action")).or_default() += 1;
        if field(d, "action") == "pass" {
            let n = attempt(d);
            outputs.push(json!({"task_id":id,"attempt":n,"output":view.outputs.get(&(id,n))}));
        }
    }
    let mut retried = BTreeSet::new();
    let mut escalated = BTreeSet::new();
    let mut retries = 0;
    let mut escalations = 0;
    let mut gated_bounces = 0;
    let mut gated_escalations = 0;
    let mut bounces = Vec::new();
    for (&(id, n), &d) in &view.dispositions {
        if gated_attempts.contains(&(id, n)) {
            gated_escalations += u64::from(field(d, "action") == "escalate");
            gated_bounces += u64::from(matches!(field(d, "action"), "retry" | "escalate"));
        }
        match field(d, "action") {
            "retry" => {
                retried.insert(id);
                retries += 1;
            }
            "escalate" => {
                escalated.insert(id);
                escalations += 1;
            }
            _ => continue,
        }
        bounces.push(json!({"task_id":id,"attempt":n,"action":d["action"],
                           "reason":d["reason"],"failed_checks":d["failed_checks"]}));
    }
    let gated = gated_attempts.len() as u64;
    let mut handoffs: Vec<_> = gated_attempts
        .iter()
        .filter_map(|key| handoff_ms.get(key).copied())
        .collect();
    let status = view.state["status"].as_str().unwrap_or("running");
    let elapsed = elapsed_ms(events);
    let stage_rows: BTreeMap<_, _> = stages
        .into_iter()
        .map(|(name, s)| (name, s.finish()))
        .collect();
    json!({
        "run_id":run,"goal":view.job["goal"],"status":status,"partial":status != "completed",
        "reason":view.state["reason"],"elapsed_ms":elapsed,
        "tasks":{"planned":logical_tasks.len(),"active_assignments":view.active_tasks.as_ref().map_or(view.tasks.len(),BTreeSet::len),"merged":merged,"passed":outputs.len(),
                 "retried":retried.len(),"escalated":escalated.len(),
                 "currently_escalated":status_counts.get("escalate").copied().unwrap_or_default(),
                 "failed":status_counts.get("failed").copied().unwrap_or_default()},
        "task_states":view.task_states(run,events.last().map_or(0, |e| e.at_ms)),
        "merged_output":outputs,"items_gated":gated,"retry_count":retries,"escalation_count":escalations,
        "bounce_rate":ratio(gated_bounces,gated),"escalation_rate":ratio(gated_escalations,gated),
        "bounces":bounces,"queue_depth":open_reviews.len(),"queue_history":queue_history,
        "claims_expired":expired,"cost_units":cost,"cost_ceiling":view.job["config"]["cost_ceiling"],
        "calls_without_result":reservations.difference(&finished).count(),"coordination_cost_share":ratio(coordination_cost,cost),
        "coordination_model_latency_share":ratio(coordination_ms, model_ms),
        "handoff_model_latency_ms_p95":p95(&mut handoffs),"measured_handoffs":handoffs.len(),
        "stages":stage_rows,"decisions":decisions,"audit":view.audit(),"judge_comparison":view.judge_comparison()
    })
}

#[derive(Default)]
struct Bin {
    count: u64,
    correct: u64,
    confidence: f64,
}

#[derive(Default)]
struct Calibration {
    predictions: u64,
    labeled: u64,
    correct: u64,
    bins: [Bin; 10],
    by_label: BTreeMap<String, (u64, u64)>,
}

impl Calibration {
    fn finish(self) -> Value {
        let mut gap_sum = 0.0;
        let rows: Vec<_> = self
            .bins
            .iter()
            .enumerate()
            .map(|(i, b)| {
                gap_sum += (b.correct as f64 - b.confidence).abs();
                json!({
                    "lower":(i as f64)/10.0,"upper":(i+1) as f64/10.0,"count":b.count,
                    "mean_confidence":(b.count>0).then(|| b.confidence/b.count as f64),
                    "accuracy":ratio(b.correct,b.count)
                })
            })
            .collect();
        let per_label: BTreeMap<_, _> = self
            .by_label
            .into_iter()
            .map(|(label, (support, correct))| {
                (
                    label,
                    json!({"support":support,"recall":ratio(correct,support)}),
                )
            })
            .collect();
        json!({
            "predictions":self.predictions,"labeled":self.labeled,"accuracy":ratio(self.correct,self.labeled),
            "expected_calibration_error":(self.labeled>0).then(|| gap_sum/self.labeled as f64),
            "reliability":rows,"per_label":per_label
        })
    }
}

/// Use explicit classifier labels. Accepting an item does not label every upstream prediction.
pub fn calibration(events: &[Event]) -> Value {
    let view = View::read(events);
    let mut stages: BTreeMap<&str, Calibration> = BTreeMap::new();
    for d in &view.decisions {
        let Some((winner, p)) = prediction(d) else {
            continue;
        };
        let cal = stages.entry(field(d, "stage")).or_default();
        cal.predictions += 1;
        let Some(label) = view.label(d).or_else(|| d["ground_truth"].as_str()) else {
            continue;
        };
        if d["labels"].get(label).is_none() {
            continue;
        }
        let correct = u64::from(winner == label);
        let by_label = cal.by_label.entry(label.to_owned()).or_default();
        by_label.0 += 1;
        by_label.1 += correct;
        cal.labeled += 1;
        cal.correct += correct;
        let bin = &mut cal.bins[bucket(p)];
        bin.count += 1;
        bin.correct += correct;
        bin.confidence += p;
    }
    json!(
        stages
            .into_iter()
            .map(|(name, s)| (name, s.finish()))
            .collect::<BTreeMap<_, _>>()
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    fn events(entries: Vec<(&str, Value)>) -> Vec<Event> {
        entries
            .into_iter()
            .enumerate()
            .map(|(i, (kind, data))| Event {
                seq: i as i64 + 1,
                at_ms: 100 + i as u64,
                kind: kind.into(),
                data,
            })
            .collect()
    }

    #[test]
    fn post_run_labels_do_not_inflate_elapsed_time() {
        let mut log = events(vec![
            ("run_state", json!({"status":"running","elapsed_ms":0})),
            ("model_call", json!({"stage":"worker"})),
            (
                "run_state",
                json!({"status":"waiting_review","elapsed_ms":20}),
            ),
            (
                "ground_truth",
                json!({"decision_record_id":"j1","label":"acceptable"}),
            ),
            ("run_state", json!({"status":"completed"})),
        ]);
        log[3].at_ms += 86_400_000;
        log[4].at_ms = log[3].at_ms;
        assert_eq!(elapsed_ms(&log[..2]), Some(1));
        assert_eq!(elapsed_ms(&log), Some(20));
    }

    #[test]
    fn projects_claim_review_and_terminal_states_at_the_recorded_time() {
        let task = json!({"task_id":"a","description":"Read note","acceptance_criteria":["Extract quote"],
            "depends_on":[],"interface_contracts":["format"]});
        let log = events(vec![
            ("plan_ready", json!({"tasks":[task]})),
            (
                "claim_acquired",
                json!({"task_id":"a","owner":"reader","expires_at_ms":104}),
            ),
            (
                "attempt_started",
                json!({"task_id":"a","owner":"reader","attempt":1}),
            ),
            (
                "output",
                json!({"task_id":"a","owner":"reader","raw":"quote","attempt":1}),
            ),
            ("claim_released", json!({"task_id":"a","token":1})),
            (
                "task_result",
                json!({"task_id":"a","action":"escalate","attempt":1}),
            ),
            (
                "task_result",
                json!({"task_id":"a","action":"pass","attempt":1}),
            ),
        ]);
        let states = |n| report("r", &log[..n])["task_states"][0].clone();
        assert_eq!(states(1)["status"], "planned");
        assert_eq!(states(3)["status"], "claimed");
        assert_eq!(states(3)["claim_expires_at"], 104);
        assert_eq!(states(5)["status"], "in_review");
        assert!(states(5)["claim_expires_at"].is_null());
        assert_eq!(states(6)["status"], "escalated");
        assert_eq!(
            states(7),
            json!({"schema_version":"1","task_id":"a","run_id":"r","goal_ref":"r#/goal",
            "description":"Read note","acceptance_criteria":["Extract quote"],"depends_on":[],
            "interface_contracts":["format"],"owner":"reader","claim_expires_at":null,"status":"passed","attempt":1})
        );
        let mut lagged = events(vec![
            ("task_planned", task),
            (
                "claim_acquired",
                json!({"task_id":"a","owner":"reader","expires_at_ms":103}),
            ),
            ("run_state", json!({"status":"running"})),
        ]);
        lagged[2].at_ms = 103;
        let expired = &report("r", &lagged)["task_states"][0];
        assert_eq!(expired["status"], "planned");
        assert!(expired["owner"].is_null());
    }

    #[test]
    fn replay_withholds_rejected_and_superseded_results() {
        let log = events(vec![
            (
                "plan_ready",
                json!({"tasks":[{"task_id":"a"},{"task_id":"b"}]}),
            ),
            ("output", json!({"task_id":"a","attempt":1,"raw":"old"})),
            (
                "task_result",
                json!({"task_id":"a","attempt":1,"action":"pass"}),
            ),
            ("output", json!({"task_id":"b","attempt":1,"raw":"dropped"})),
            (
                "task_result",
                json!({"task_id":"b","attempt":1,"action":"pass"}),
            ),
            (
                "task_result",
                json!({"task_id":"a","attempt":1,"action":"planned"}),
            ),
            ("plan_ready", json!({"tasks":[{"task_id":"a"}]})),
            ("output", json!({"task_id":"a","attempt":2,"raw":"revised"})),
            (
                "task_result",
                json!({"task_id":"a","attempt":2,"action":"pass"}),
            ),
        ]);
        assert_eq!(report("r", &log[..7])["merged_output"], json!([]));
        let r = report("r", &log);
        assert_eq!(r["tasks"]["passed"], 1);
        assert_eq!(
            r["merged_output"],
            json!([{"task_id":"a","attempt":2,"output":"revised"}])
        );
    }

    #[test]
    fn review_joins_attempt_context_and_preserves_original_gate_decision() {
        let log = events(vec![
            ("run_started", json!({"goal":"Compare sources"})),
            (
                "task_planned",
                json!({"task_id":"a","description":"Read source"}),
            ),
            (
                "decision",
                json!({"decision_record_id":"r1","stage":"router","task_id":"a","attempt":1}),
            ),
            (
                "record",
                json!({"task_id":"a","attempt":2,"record_id":"l2","summary":"problem"}),
            ),
            ("output", json!({"task_id":"a","attempt":2,"raw":"raw2"})),
            (
                "decision",
                json!({"decision_record_id":"j2","stage":"judge","subject_ref":"l2","attempt":2}),
            ),
            (
                "decision",
                json!({"decision_record_id":"g2","stage":"gate","task_id":"a","attempt":2}),
            ),
            (
                "task_result",
                json!({"task_id":"a","attempt":2,"action":"escalate","reason":"quality"}),
            ),
            (
                "review_opened",
                json!({"review_id":"v2","task_id":"a","attempt":2,"kind":"escalation"}),
            ),
            (
                "review_resolved",
                json!({"review_id":"v2","outcome":"accept"}),
            ),
            (
                "task_result",
                json!({"task_id":"a","attempt":2,"action":"pass"}),
            ),
            (
                "task_result",
                json!({"task_id":"unrouted","attempt":1,"action":"escalate"}),
            ),
        ]);
        let q = queue("r", &log[..9]);
        assert_eq!(q[0]["task"]["description"], "Read source");
        assert_eq!(q[0]["record"]["summary"], "problem");
        assert_eq!(q[0]["output"], "raw2");
        assert_eq!(q[0]["decisions"].as_array().unwrap().len(), 3);
        assert_eq!(queue("r", &log), json!([]));
        let r = report("r", &log);
        assert_eq!(r["bounce_rate"], 1.0);
        assert_eq!(r["items_gated"], 1);
        assert_eq!(r["tasks"]["passed"], 1);
        assert_eq!(r["escalation_count"], 2);
    }

    #[test]
    fn no_false_pass_rate_until_audited_and_no_calibration_from_acceptance_alone() {
        let log = events(vec![
            (
                "decision",
                json!({"decision_record_id":"j1","stage":"judge","task_id":"a","attempt":1,
                                "labels":{"acceptable":0.85,"flawed":0.15}}),
            ),
            (
                "decision",
                json!({"decision_record_id":"s1","stage":"same_family_judge","task_id":"a","attempt":1,
                                "labels":{"acceptable":0.2,"flawed":0.8}}),
            ),
            (
                "review_opened",
                json!({"review_id":"audit1","kind":"audit","task_id":"a","attempt":1}),
            ),
            (
                "review_resolved",
                json!({"review_id":"audit1","outcome":"reject"}),
            ),
            (
                "ground_truth",
                json!({"decision_record_id":"j1","label":"flawed"}),
            ),
        ]);
        assert!(report("r", &log[..3])["audit"]["false_pass_rate"].is_null());
        assert_eq!(report("r", &log)["audit"]["false_pass_rate"], 1.0);
        assert_eq!(calibration(&log[..4])["judge"]["labeled"], 0);
        let cal = calibration(&log);
        assert_eq!(cal["judge"]["expected_calibration_error"], 0.85);
        assert_eq!(cal["judge"]["reliability"][8]["count"], 1);
        assert_eq!(cal["judge"]["per_label"]["flawed"]["recall"], 0.0);
        let comparison = &report("r", &log)["judge_comparison"];
        assert_eq!(comparison["disagreement_rate"], 1.0);
        assert_eq!(comparison["independent_correct_rate"], 0.0);
    }

    #[test]
    fn reports_only_observed_model_calls_with_the_returned_identity() {
        let log = events(vec![
            (
                "call_reserved",
                json!({"call_id":"lost","stage":"router","model":"reserved-only"}),
            ),
            (
                "decision",
                json!({"stage":"gate","model":"rule","action":"pass"}),
            ),
            (
                "model_call",
                json!({"call_id":"a","stage":"judge","model":"primary","protocol":"system_one","ok":false}),
            ),
            (
                "model_call",
                json!({"call_id":"b","stage":"judge","model":"fallback","served_model":"version-2","protocol":"system_one","ok":true}),
            ),
            (
                "model_call",
                json!({"call_id":"c","stage":"judge","model":"fallback","served_model":"version-2","protocol":"system_one","ok":true}),
            ),
            (
                "model_call",
                json!({"call_id":"d","stage":"goal","model":"legacy","ok":true}),
            ),
        ]);
        let rows = &report("r", &log)["stages"];
        assert_eq!(rows["router"]["models"], json!([]));
        assert_eq!(rows["gate"]["models"], json!([]));
        assert_eq!(
            rows["judge"]["models"],
            json!([
                {"model":"fallback","served_model":"version-2","protocol":"system_one","calls":2,"errors":0},
                {"model":"primary","served_model":null,"protocol":"system_one","calls":1,"errors":1}
            ])
        );
        assert_eq!(
            rows["goal"]["models"],
            json!([
                {"model":"legacy","served_model":null,"protocol":null,"calls":1,"errors":0}
            ])
        );
    }

    #[test]
    fn includes_abandoned_reservation_without_double_counting_completed_calls() {
        let log = events(vec![
            (
                "call_reserved",
                json!({"call_id":"a","stage":"worker","cost_units":8}),
            ),
            (
                "model_call",
                json!({"call_id":"a","stage":"worker","cost_units":8,"ok":true,"latency_ms":23}),
            ),
            (
                "call_reserved",
                json!({"call_id":"b","stage":"judge","cost_units":2}),
            ),
        ]);
        let r = report("r", &log);
        assert_eq!(r["calls_without_result"], 1);
        assert_eq!(r["cost_units"], 10);
        assert_eq!(r["coordination_cost_share"], 0.2);
        assert_eq!(r["stages"]["worker"]["p95_latency_ms"], 23);
        assert!(r["stages"]["judge"]["p95_latency_ms"].is_null());
    }
}
