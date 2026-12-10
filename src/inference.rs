//! Dispatch and account for inference calls. The coordinator holds the run writer
//! lock. Worker threads receive a reserved call and never touch the ledger.
use crate::config::{Job, Stop};
use crate::ledger::Ledger;
use crate::model::{Model, invoke};
use anyhow::{Context, Result};
use serde_json::{Value, json};
use std::cell::{Cell, RefCell};
use std::collections::BTreeMap;
use std::time::Instant;

#[derive(Clone, Copy)]
struct Clock {
    started: Instant,
    budget_ms: u64,
}

impl Clock {
    fn remaining_ms(self) -> u64 {
        self.budget_ms.saturating_sub(elapsed_ms(self.started))
    }

    fn time_left(self) -> Result<u64> {
        match self.remaining_ms() {
            0 => Err(Stop("wall-clock ceiling reached".into()).into()),
            left => Ok(left),
        }
    }
}

fn elapsed_ms(started: Instant) -> u64 {
    started.elapsed().as_millis().try_into().unwrap_or(u64::MAX)
}

#[derive(Clone, Debug)]
pub struct CallInfo {
    pub call_id: String,
    pub model: String,
    pub cost_units: u64,
    pub latency_ms: u64,
}

pub struct Calls<'a> {
    db: &'a Ledger,
    run: &'a str,
    job: &'a Job,
    spent: Cell<u64>,
    clock: Clock,
    last: RefCell<BTreeMap<String, CallInfo>>,
}

/// A call whose full configured cost has already been recorded. Dropping it or
/// losing the response on process exit never silently restores the budget.
pub struct Pending {
    clock: Clock,
    id: String,
    model: Model,
    stage: String,
    input: Value,
    task: String,
    attempt: u32,
}

pub struct Completed {
    call: Pending,
    latency_ms: u64,
    result: Result<Value>,
}

impl Pending {
    pub fn execute(self) -> Completed {
        let started = Instant::now();
        let result = self.clock.time_left().and_then(|left| {
            let result = invoke(&self.model, &self.stage, &self.input, left);
            self.clock.time_left()?;
            result
        });
        Completed {
            call: self,
            latency_ms: elapsed_ms(started),
            result,
        }
    }
}

impl<'a> Calls<'a> {
    pub fn new(
        db: &'a Ledger,
        run: &'a str,
        job: &'a Job,
        prior_cost: u64,
        remaining_ms: u64,
    ) -> Self {
        Self {
            db,
            run,
            job,
            spent: Cell::new(prior_cost),
            clock: Clock {
                started: Instant::now(),
                budget_ms: remaining_ms,
            },
            last: RefCell::default(),
        }
    }

    pub fn spent(&self) -> u64 {
        self.spent.get()
    }

    pub fn remaining_ms(&self) -> u64 {
        self.clock.remaining_ms()
    }

    pub fn last_call(&self, stage: &str) -> Option<CallInfo> {
        self.last.borrow().get(stage).cloned()
    }

    fn reserve(
        &self,
        model: &Model,
        stage: &str,
        input: Value,
        task: &str,
        attempt: u32,
    ) -> Result<Pending> {
        self.clock.time_left()?;
        let ceiling = self.job.config.cost_ceiling;
        let spent = self.spent();
        let next = spent.checked_add(model.cost_units);
        let Some(next) = next.filter(|next| spent < ceiling && *next <= ceiling) else {
            return Err(Stop(format!(
                "cost ceiling reached ({spent} reserved, {} required, {ceiling} available in total)",
                model.cost_units
            ))
            .into());
        };
        // Ledger sequence numbers survive restarts. The run lock excludes a
        // second coordinator between reading this position and reserving.
        let position = self.db.last_seq(self.run)?;
        let id = format!("call-after-{position}");
        self.db.append(
            self.run,
            "call_reserved",
            &json!({
                "call_id": id, "stage": stage, "task_id": task, "attempt": attempt,
                "model": model.id, "family": model.family, "protocol": model.protocol_for(stage), "inputs": input,
                "cost_units": model.cost_units
            }),
        )?;
        self.spent.set(next);
        Ok(Pending {
            id,
            clock: self.clock,
            model: model.clone(),
            stage: stage.to_owned(),
            input,
            task: task.to_owned(),
            attempt,
        })
    }

    /// A ledger failure (outer Result) must never trigger a provider fallback.
    fn record(&self, done: Completed) -> Result<Result<Value>> {
        let Completed {
            call,
            latency_ms,
            result,
        } = done;
        let protocol = call.model.protocol_for(&call.stage);
        let served_model = if crate::model::is_decision_stage(&call.stage) {
            result
                .as_ref()
                .ok()
                .and_then(|output| output["model"].as_str())
                .filter(|id| !id.trim().is_empty())
        } else {
            None
        };
        self.db.append(
            self.run,
            "model_call",
            &json!({
                "call_id": call.id, "stage": call.stage, "task_id": call.task,
                "attempt": call.attempt, "model": call.model.id, "family": call.model.family,
                "protocol": protocol, "served_model": served_model,
                "inputs": call.input, "latency_ms": latency_ms, "cost_units": call.model.cost_units,
                "ok": result.is_ok(), "output": result.as_ref().ok(),
                "error": result.as_ref().err().map(|e| e.to_string())
            }),
        )?;
        self.last.borrow_mut().insert(
            call.stage,
            CallInfo {
                call_id: call.id,
                model: served_model.unwrap_or(&call.model.id).to_owned(),
                latency_ms,
                cost_units: call.model.cost_units,
            },
        );
        Ok(result)
    }

    pub fn call(&self, stage: &str, input: Value, task: &str, attempt: u32) -> Result<Value> {
        let config = &self.job.config;
        let primary = config
            .models
            .get(stage)
            .with_context(|| format!("no model configured for '{stage}'"))?;
        let fallback = config.fallbacks.get(stage);
        // Keep a second copy of the request only when a fallback is configured.
        let fallback_input = fallback.map(|model| (model, input.clone()));
        let pending = self.reserve(primary, stage, input, task, attempt)?;
        match (self.record(pending.execute())?, fallback_input) {
            (Err(error), Some((model, input))) if !error.is::<Stop>() => {
                let pending = self.reserve(model, stage, input, task, attempt)?;
                self.record(pending.execute())?
            }
            (result, _) => result,
        }
    }

    pub fn start_worker(
        &self,
        owner: &str,
        input: Value,
        task: &str,
        attempt: u32,
    ) -> Result<Pending> {
        let model = self
            .job
            .workers
            .get(owner)
            .with_context(|| format!("unknown worker type '{owner}'"))?;
        self.reserve(model, "worker", input, task, attempt)
    }

    pub fn finish_worker(&self, done: Completed) -> Result<Value> {
        self.record(done)?
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::{Read, Write};
    use std::net::TcpListener;
    use std::thread;
    use tempfile::tempdir;

    fn job() -> Job {
        serde_json::from_value(json!({
            "goal":"Inventory the source",
            "workers":{"reader":{"id":"reader","family":"worker","cost_units":2}}
        }))
        .unwrap()
    }

    #[test]
    fn restart_counts_a_dispatched_worker_even_when_completion_was_lost() {
        let dir = tempdir().unwrap();
        let db = Ledger::open(dir.path().join("ledger")).unwrap();
        let mut job = job();
        job.config.cost_ceiling = 3;
        let _writer = db.writer("r").unwrap();
        db.start("r", &json!(&job)).unwrap();
        let calls = Calls::new(&db, "r", &job, 0, 10_000);
        let request = json!({"task":{"source":"evidence"}});
        let pending = calls
            .start_worker("reader", request.clone(), "a", 1)
            .unwrap();
        let done = thread::spawn(move || pending.execute()).join().unwrap();
        drop(done);
        let history = db.events("r").unwrap();
        assert_eq!(history.last().unwrap().kind, "call_reserved");
        let cost = history
            .iter()
            .filter(|e| e.kind == "call_reserved")
            .map(|e| e.data["cost_units"].as_u64().unwrap())
            .sum();
        let calls = Calls::new(&db, "r", &job, cost, 10_000);
        let stop = calls.start_worker("reader", request, "b", 1).err().unwrap();
        assert!(stop.is::<Stop>());
        calls
            .call(
                "orchestrator",
                json!({"goal":"Copy this source:\ninventory"}),
                "plan",
                1,
            )
            .unwrap();
        assert_eq!(calls.spent(), 3);
        let last = calls.last_call("orchestrator").unwrap();
        assert_ne!(last.call_id, history.last().unwrap().data["call_id"]);
        assert_eq!(db.events("r").unwrap().len(), history.len() + 2);
        assert!(
            Calls::new(&db, "r", &job, 0, 0)
                .call(
                    "orchestrator",
                    json!({"goal":"Copy this source:\ninventory"}),
                    "plan",
                    1
                )
                .unwrap_err()
                .is::<Stop>()
        );
    }

    #[test]
    fn fallback_has_its_own_auditable_charge_and_actual_model_identity() {
        let dir = tempdir().unwrap();
        let db = Ledger::open(dir.path().join("ledger")).unwrap();
        let mut job = job();
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let address = listener.local_addr().unwrap();
        let server = thread::spawn(move || {
            let (mut stream, _) = listener.accept().unwrap();
            let mut request = [0u8; 4096];
            assert!(stream.read(&mut request).unwrap() > 0);
            stream.write_all(b"HTTP/1.1 503 Service Unavailable\r\nContent-Length: 0\r\nConnection: close\r\n\r\n").unwrap();
        });
        let fallback = job.config.models["orchestrator"].clone();
        let primary = job.config.models.get_mut("orchestrator").unwrap();
        primary.id = "unavailable".into();
        primary.protocol = crate::model::Protocol::Harness;
        primary.endpoint = Some(format!("http://{address}/infer"));
        job.config
            .fallbacks
            .insert("orchestrator".into(), fallback.clone());
        db.start("r", &json!(&job)).unwrap();
        let _writer = db.writer("r").unwrap();
        let calls = Calls::new(&db, "r", &job, 0, 10_000);
        let output = calls
            .call(
                "orchestrator",
                json!({"goal":"Copy this source:\ninventory"}),
                "plan",
                1,
            )
            .unwrap();
        server.join().unwrap();
        assert!(output.is_array());
        assert_eq!(calls.spent(), 2);
        let recorded: Vec<_> = db
            .events("r")
            .unwrap()
            .into_iter()
            .filter(|e| e.kind == "model_call")
            .map(|e| e.data)
            .collect();
        assert_eq!(recorded.len(), 2);
        assert_eq!(recorded[0]["ok"], false);
        assert_eq!(recorded[1]["ok"], true);
        assert_ne!(recorded[0]["call_id"], recorded[1]["call_id"]);
        assert_eq!(calls.last_call("orchestrator").unwrap().model, fallback.id);
    }
}
