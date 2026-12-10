//! Replay the scheduler's working state in append order.
use crate::{config::Task, ledger::Event};
use anyhow::{Context, Result};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::{BTreeMap, BTreeSet};

type Attempt = (String, u32);

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct OverrideRequest {
    pub decision_id: String,
    pub reason: String,
}

#[derive(Clone)]
pub(crate) struct WorkerOutput {
    pub raw: String,
    pub override_request: Option<OverrideRequest>,
}

#[derive(Default)]
pub struct Snapshot {
    pub tasks: Vec<Task>,
    pub results: BTreeMap<String, Value>,
    pub attempts: BTreeMap<String, u32>,
    pub outputs: BTreeMap<Attempt, WorkerOutput>,
    pub committed: Vec<Value>,
    pub records: BTreeMap<String, Value>,
    pub open_reviews: usize,
    pub spent: u64,
    pub run_started_ms: u64,
    pub elapsed_ms: u64,
    pub status: String,
    pub reason: String,
    pub replan: Option<Value>,
    pub leases: BTreeMap<String, (i64, u64)>,
    pub lease_owners: BTreeMap<String, String>,
    pub gated: u64,
    pub bounced: u64,
    pub last_seq: i64,
    attempt_owners: BTreeMap<String, BTreeMap<u32, String>>,
    extracted: BTreeMap<Attempt, Value>,
    pending_gates: BTreeSet<Attempt>,
    reviews: BTreeSet<String>,
    requests: BTreeMap<i64, Value>,
    // (wall-clock timestamp of session start, previously consumed duration).
    active_since: Option<(u64, u64)>,
}

fn string<'a>(data: &'a Value, name: &str) -> Result<&'a str> {
    data[name]
        .as_str()
        .with_context(|| format!("missing text field '{name}'"))
}

fn unsigned(data: &Value, name: &str) -> Result<u64> {
    data[name]
        .as_u64()
        .with_context(|| format!("missing unsigned integer '{name}'"))
}

fn signed(data: &Value, name: &str) -> Result<i64> {
    data[name]
        .as_i64()
        .with_context(|| format!("missing integer '{name}'"))
}

fn attempt(data: &Value) -> Result<Attempt> {
    Ok((
        string(data, "task_id")?.to_owned(),
        unsigned(data, "attempt")?.try_into()?,
    ))
}

impl Snapshot {
    pub fn load(events: &[Event]) -> Result<Self> {
        let mut state = Self::default();
        for event in events {
            state.apply(event)?;
        }
        Ok(state)
    }

    /// Apply newly appended events, as returned by the ledger in sequence order.
    pub fn apply(&mut self, event: &Event) -> Result<()> {
        if event.seq <= self.last_seq {
            return Ok(());
        }
        self.apply_event(event)
            .with_context(|| format!("invalid {} event #{}", event.kind, event.seq))?;
        self.last_seq = event.seq;
        Ok(())
    }

    pub fn owner(&self, task: &str, attempt: u32) -> Option<&str> {
        self.attempt_owners
            .get(task)?
            .get(&attempt)
            .map(String::as_str)
    }

    fn remember_attempt(&mut self, key: &Attempt, data: &Value) {
        let highest = self.attempts.entry(key.0.clone()).or_default();
        *highest = (*highest).max(key.1);
        if let Some(owner) = data["owner"].as_str() {
            self.attempt_owners
                .entry(key.0.clone())
                .or_default()
                .entry(key.1)
                .or_insert_with(|| owner.to_owned());
        }
    }

    fn apply_event(&mut self, event: &Event) -> Result<()> {
        let data = &event.data;
        let kind = event.kind.as_str();
        // Only an execution session writes an elapsed_ms checkpoint. A review
        // can make a task runnable long before anyone resumes the scheduler.
        if kind == "run_state" {
            self.status = string(data, "status")?.to_owned();
            self.reason = data["reason"].as_str().unwrap_or_default().to_owned();
            if let Some(elapsed) = data["elapsed_ms"].as_u64() {
                self.elapsed_ms = self.elapsed_ms.max(elapsed);
                self.active_since =
                    (self.status == "running").then_some((event.at_ms, self.elapsed_ms));
            } else {
                self.active_since = None;
            }
            return Ok(());
        }
        if matches!(
            kind,
            "review_resolved" | "ground_truth" | "replan_requested"
        ) {
            self.active_since = None;
        }
        if let Some((start, consumed)) = self.active_since {
            self.elapsed_ms = self
                .elapsed_ms
                .max(consumed.saturating_add(event.at_ms.saturating_sub(start)));
        }

        match kind {
            "run_started" => {
                self.run_started_ms = event.at_ms;
                self.status = "running".into();
            }
            "plan_ready" => {
                self.tasks = serde_json::from_value(data["tasks"].clone())?;
            }
            "attempt_started" => {
                self.remember_attempt(&attempt(data)?, data);
            }
            "output" => {
                let key = attempt(data)?;
                let raw = string(data, "raw")?;
                self.remember_attempt(&key, data);
                let override_request = data
                    .get("override_request")
                    .map(|request| serde_json::from_value(request.clone()))
                    .transpose()?;
                self.outputs.insert(
                    key,
                    WorkerOutput {
                        raw: raw.to_owned(),
                        override_request,
                    },
                );
            }
            "record" => {
                let key = attempt(data)?;
                if data["mode"] != "shadow" && data["shadow"] != true {
                    if self.results.get(&key.0).is_some_and(|result| {
                        result["action"] == "pass" && result["attempt"] == key.1
                    }) {
                        self.records.insert(key.0.clone(), data.clone());
                    }
                    self.extracted.insert(key, data.clone());
                }
            }
            "decision" if data["stage"] == "gate" => {
                self.pending_gates.insert(attempt(data)?);
            }
            "task_result" => {
                let key = attempt(data)?;
                let action = string(data, "action")?;
                self.remember_attempt(&key, data);
                if matches!(action, "pass" | "retry" | "escalate")
                    && self.pending_gates.remove(&key)
                {
                    self.gated += 1;
                    self.bounced += u64::from(action != "pass");
                }
                self.records.remove(&key.0);
                if action == "pass"
                    && let Some(record) = self.extracted.get(&key)
                {
                    self.records.insert(key.0.clone(), record.clone());
                }
                self.results.insert(key.0, data.clone());
            }
            "committed" | "overridden" => {
                let id = string(data, "decision_id")?;
                self.committed
                    .retain(|decision| decision["decision_id"] != id);
                if kind == "committed" {
                    self.committed.push(data.clone());
                }
            }
            "review_opened" | "review_resolved" => {
                let id = string(data, "review_id")?;
                if kind == "review_opened" {
                    self.reviews.insert(id.to_owned());
                } else {
                    self.reviews.remove(id);
                }
                self.open_reviews = self.reviews.len();
            }
            "call_reserved" => {
                self.spent = self
                    .spent
                    .checked_add(unsigned(data, "cost_units")?)
                    .context("total reserved cost overflow")?;
            }
            "replan_requested" | "replan_applied" => {
                if kind == "replan_requested" {
                    let mut request = data.clone();
                    request["request_seq"] = event.seq.into();
                    self.requests.insert(event.seq, request);
                } else {
                    self.requests.remove(&signed(data, "request_seq")?);
                }
                self.replan = self
                    .requests
                    .last_key_value()
                    .map(|(_, request)| request.clone());
            }
            "claim_acquired" => {
                let task = string(data, "task_id")?;
                let owner = string(data, "owner")?;
                self.leases.insert(
                    task.to_owned(),
                    (signed(data, "token")?, unsigned(data, "expires_at_ms")?),
                );
                self.lease_owners.insert(task.to_owned(), owner.to_owned());
            }
            "claim_expired" | "claim_released" => {
                let task = string(data, "task_id")?;
                let token = signed(data, "token")?;
                if self
                    .leases
                    .get(task)
                    .is_some_and(|&(current, _)| current == token)
                {
                    self.leases.remove(task);
                    self.lease_owners.remove(task);
                }
            }
            _ => {}
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn push(state: &mut Snapshot, time: u64, kind: &str, data: Value) {
        state
            .apply(&Event {
                seq: state.last_seq + 1,
                at_ms: time,
                kind: kind.into(),
                data,
            })
            .unwrap();
    }

    #[test]
    fn retry_recovery_uses_the_accepted_attempt_only() {
        let mut s = Snapshot::default();
        for (n, action) in [(1, "retry"), (2, "pass")] {
            push(
                &mut s,
                0,
                "attempt_started",
                json!({"task_id":"t","attempt":n}),
            );
            push(
                &mut s,
                0,
                "output",
                json!({"task_id":"t","attempt":n,"raw":format!("o{n}")}),
            );
            push(
                &mut s,
                0,
                "record",
                json!({"task_id":"t","attempt":n,"summary":format!("r{n}")}),
            );
            push(
                &mut s,
                0,
                "decision",
                json!({"stage":"gate","task_id":"t","attempt":n}),
            );
            push(
                &mut s,
                0,
                "task_result",
                json!({"task_id":"t","attempt":n,"action":action,"failed_checks":["x"],"owner":"a"}),
            );
            assert_eq!(s.records.contains_key("t"), n == 2);
        }
        assert_eq!(s.records["t"]["summary"], "r2");
        assert_eq!(s.outputs[&("t".into(), 1)].raw, "o1");
        assert_eq!(s.attempts["t"], 2);
        assert_eq!(s.results["t"]["failed_checks"], json!(["x"]));
        assert_eq!((s.gated, s.bounced), (2, 1));
        push(
            &mut s,
            0,
            "task_result",
            json!({"task_id":"t","attempt":2,"action":"failed"}),
        );
        push(
            &mut s,
            0,
            "task_result",
            json!({"task_id":"unrouted","attempt":1,"action":"escalate"}),
        );
        assert!(s.records.is_empty());
        assert_eq!((s.gated, s.bounced), (2, 1));
    }

    #[test]
    fn recover_active_time_and_reserved_calls_across_pauses() {
        let mut s = Snapshot::default();
        push(&mut s, 100, "run_started", json!({}));
        push(
            &mut s,
            120,
            "run_state",
            json!({"status":"running","elapsed_ms":0}),
        );
        push(&mut s, 155, "call_reserved", json!({"cost_units":8}));
        push(&mut s, 170, "model_call", json!({"cost_units":8}));
        assert_eq!((s.elapsed_ms, s.spent), (50, 8));
        push(
            &mut s,
            220,
            "run_state",
            json!({"status":"waiting_review","elapsed_ms":100}),
        );
        push(&mut s, 9000, "review_resolved", json!({"review_id":"r1"}));
        push(&mut s, 9001, "run_state", json!({"status":"running"}));
        push(
            &mut s,
            10200,
            "run_state",
            json!({"status":"running","elapsed_ms":100}),
        );
        push(&mut s, 10210, "call_reserved", json!({"cost_units":9}));
        assert_eq!((s.elapsed_ms, s.spent), (110, 17));
    }

    #[test]
    fn replan_leases_and_decisions_remain_fenced() {
        let mut s = Snapshot::default();
        push(
            &mut s,
            0,
            "plan_ready",
            json!({"tasks":[{"task_id":"a","description":"one"}]}),
        );
        push(
            &mut s,
            0,
            "claim_acquired",
            json!({"task_id":"a","token":2,"expires_at_ms":20,"owner":"source-worker"}),
        );
        push(
            &mut s,
            0,
            "claim_released",
            json!({"task_id":"a","token":1}),
        );
        assert_eq!(s.leases["a"], (2, 20));
        push(
            &mut s,
            0,
            "committed",
            json!({"decision_id":"d1","statement":"old"}),
        );
        push(&mut s, 0, "replan_requested", json!({"task_id":"a"}));
        let seq = s.last_seq;
        push(&mut s, 0, "replan_requested", json!({"task_id":"b"}));
        let next = s.last_seq;
        push(&mut s, 0, "replan_applied", json!({"request_seq":next}));
        assert_eq!(s.replan.as_ref().unwrap()["request_seq"], seq);
        push(&mut s, 0, "replan_applied", json!({"request_seq":seq}));
        push(
            &mut s,
            0,
            "plan_ready",
            json!({"tasks":[{"task_id":"b","description":"two"}]}),
        );
        assert!(s.replan.is_none());
        assert_eq!(s.tasks[0].task_id, "b");
        assert_eq!(s.committed.len(), 1);
        push(&mut s, 0, "overridden", json!({"decision_id":"d1"}));
        push(
            &mut s,
            0,
            "committed",
            json!({"decision_id":"d2","statement":"new"}),
        );
        assert_eq!(s.committed.len(), 1);
        assert_eq!(s.committed[0]["statement"], "new");
    }
}
