//! Admit an executable plan and select the owner of each assignment.
use crate::config::{Job, Mode, Stop, Task, validate_contract};
use crate::inference::{CallInfo, Calls};
use crate::ledger::Ledger;
use crate::model::validate_distribution;
use crate::plan;
use crate::state::Snapshot;
use anyhow::{Context, Result, anyhow, ensure};
use serde_json::{Value, json};
use std::collections::{BTreeMap, BTreeSet};
use std::time::{SystemTime, UNIX_EPOCH};

struct Admission<'a, 'c> {
    db: &'a Ledger,
    run: &'a str,
    job: &'a Job,
    calls: &'a Calls<'c>,
}

impl Admission<'_, '_> {
    fn decision(&self, mut row: Value, call: Option<CallInfo>) -> Result<()> {
        let seq = self.db.last_seq(self.run)?;
        row["decision_record_id"] = json!(format!("x-admission-{}-{seq}", self.run));
        row["run_id"] = json!(self.run);
        row["threshold_config_version"] = json!(self.job.config.version);
        row["model"] = json!(call.as_ref().map_or("rule", |c| c.model.as_str()));
        row["call_id"] = json!(call.as_ref().map(|c| &c.call_id));
        row["cost_units"] = json!(call.as_ref().map_or(0, |c| c.cost_units));
        row["latency_ms"] = json!(call.as_ref().map_or(0, |c| c.latency_ms));
        row["ground_truth"] = Value::Null;
        if let Some(reason) = row["reason"].as_str() {
            row["reason"] = json!(reason.chars().take(280).collect::<String>());
        }
        self.db.append(self.run, "decision", &row)
    }

    fn plan_call(&self, stage: &str, input: Value) -> Result<Value> {
        let result = self.calls.call(stage, input.clone(), "plan", 0);
        if stage != "separability" || result.as_ref().is_err_and(|e| e.is::<Stop>()) {
            return result;
        }
        let labels = ["independent", "shared_interface", "coupled"].map(String::from);
        let scores = result
            .as_ref()
            .ok()
            .and_then(|v| validate_distribution(v, &labels).ok());
        let winner = scores
            .as_ref()
            .and_then(|s| top_label(s, self.job.config.pair_confidence).ok());
        let reason = match (&result, &winner) {
            (Err(e), _) => e.to_string(),
            (_, Some(w)) => format!("Pair classified as {w}"),
            _ => "Invalid distribution or insufficient separability confidence".into(),
        };
        self.decision(
            json!({
                "stage":"separability", "mode":self.job.config.mode(stage),
                "subject_ref":input["left"]["task_id"],"task_id":input["left"]["task_id"],"attempt":0,
                "inputs":{"left":input["left"]["task_id"],"right":input["right"]["task_id"]},
                "labels":scores.unwrap_or_default(),"threshold":self.job.config.pair_confidence,
                "selected_label":winner,"action":"score","reason":reason
            }),
            self.calls.last_call(stage),
        )?;
        result
    }
}

/// Resolve one highest-probability label. Ordering on label names must not break score ties.
fn top_label(scores: &BTreeMap<String, f64>, threshold: f64) -> Result<String> {
    let (label, score) = scores
        .iter()
        .max_by(|a, b| a.1.total_cmp(b.1))
        .context("empty distribution")?;
    ensure!(
        *score >= threshold,
        "highest score {score:.4} is below threshold {threshold}"
    );
    ensure!(
        scores.values().filter(|v| **v == *score).count() == 1,
        "tied highest label probabilities"
    );
    Ok(label.clone())
}

fn parse_tasks(value: Value) -> Result<Vec<Task>> {
    let tasks: Vec<Task> =
        serde_json::from_value(value).context("orchestrator must return a task array")?;
    ensure!(!tasks.is_empty(), "orchestrator returned no tasks");
    Ok(tasks)
}

/// Return true for a new definition. An ID is bound to one body for the run.
fn register_contract(
    contracts: &mut BTreeMap<String, String>,
    id: &str,
    body: &str,
) -> Result<bool> {
    validate_contract(id, body)?;
    if let Some(existing) = contracts.get(id) {
        ensure!(
            existing == body,
            "interface contract '{id}' already has a different body"
        );
        return Ok(false);
    }
    contracts.insert(id.to_owned(), body.to_owned());
    Ok(true)
}

pub fn prepare(
    db: &Ledger,
    run: &str,
    job: &Job,
    calls: &Calls<'_>,
    state: &Snapshot,
) -> Result<()> {
    if !state.tasks.is_empty() && state.replan.is_none() {
        return Ok(());
    }
    let admission = Admission {
        db,
        run,
        job,
        calls,
    };
    let mut contracts = BTreeMap::new();
    for event in db
        .events(run)?
        .iter()
        .filter(|e| e.kind == "interface_contract")
    {
        let id = event.data["contract_id"]
            .as_str()
            .context("invalid persisted interface contract ID")?;
        let body = event.data["body"]
            .as_str()
            .context("missing persisted interface contract body")?;
        register_contract(&mut contracts, id, body)?;
    }
    let mut declarations = Vec::new();
    for (id, body) in &job.interface_contracts {
        if register_contract(&mut contracts, id, body)? {
            declarations.push((
                "interface_contract".into(),
                json!({"contract_id":id,"body":body,"source":"job"}),
            ));
        }
    }
    let plan_call = |stage: &str, mut input: Value| {
        if stage == "orchestrator" && !contracts.is_empty() {
            input["interface_contracts"] = json!(contracts);
        }
        admission.plan_call(stage, input)
    };
    let mut affected = BTreeSet::<String>::new();
    let mut retained = Vec::<Task>::new();
    let mut tasks = match &state.replan {
        Some(request) => {
            affected = serde_json::from_value(request["affected"].clone())
                .context("invalid replan affected tasks")?;
            ensure!(!affected.is_empty(), "replan requires affected task IDs");
            let (removed, keep): (Vec<_>, Vec<_>) = state
                .tasks
                .iter()
                .cloned()
                .partition(|t| affected.contains(&t.task_id));
            ensure!(
                removed.len() == affected.len(),
                "replan refers to tasks outside the active plan"
            );
            retained = keep;
            parse_tasks(plan_call(
                "orchestrator",
                json!({
                    "goal":job.goal,"tasks":removed,"retained_tasks":retained,"replan":request,
                    "committed":state.committed,
                    "instruction":"Return only replacement assignments. Preserve identifiers used by retained assignments and their external dependencies."
                }),
            )?)?
        }
        None if !job.tasks.is_empty() => job.tasks.clone(),
        None => parse_tasks(plan_call(
            "orchestrator",
            json!({
                "goal":job.goal,"workers":job.workers.keys().collect::<Vec<_>>()
            }),
        )?)?,
    };

    let combined = |new: &[Task]| {
        retained
            .iter()
            .chain(new.iter())
            .cloned()
            .collect::<Vec<_>>()
    };
    plan::validate(&combined(&tasks))?;
    let retained_ids: BTreeSet<_> = retained.iter().map(|t| &t.task_id).collect();
    // Pair scoring operates on the replaced subgraph. Carry prerequisites in
    // the retained plan across any merges that the scorer performs.
    let mut boundaries = BTreeMap::<String, BTreeSet<String>>::new();
    for task in &mut tasks {
        let boundary = boundaries.entry(task.task_id.clone()).or_default();
        task.depends_on.retain(|d| {
            if retained_ids.contains(d) {
                boundary.insert(d.clone());
                false
            } else {
                true
            }
        });
    }
    let mut effects: Vec<(String, Value)> = Vec::new();
    let mut planned = plan::prepare(
        &job.goal,
        tasks,
        job.config.mode("separability"),
        job.config.cluster_size,
        job.config.pair_confidence,
        &mut |stage, input| {
            let output = plan_call(stage, input)?;
            if stage == "orchestrator" && boundaries.values().any(|v| !v.is_empty()) {
                let candidate = parse_tasks(output.clone())?;
                let candidate_ids: BTreeSet<_> = candidate.iter().map(|t| &t.task_id).collect();
                ensure!(
                    boundaries
                        .iter()
                        .filter(|(_, deps)| !deps.is_empty())
                        .all(|(id, _)| candidate_ids.contains(id)),
                    "coupling replan removed an assignment with an external prerequisite"
                );
            }
            Ok(output)
        },
        &mut |kind, data| {
            effects.push((kind.into(), data));
            Ok(())
        },
    )?;
    let namespace = db.last_seq(run)?;
    for (kind, data) in &mut effects {
        if kind == "plan_merged" {
            let group = data["task_id"]
                .as_str()
                .context("missing merged assignment")?;
            let members: Vec<String> = serde_json::from_value(data["members"].clone())?;
            let deps = members
                .iter()
                .filter_map(|id| boundaries.get(id))
                .flatten()
                .cloned()
                .collect();
            boundaries.insert(group.into(), deps);
        } else if kind == "interface_contract" {
            let id = data["contract_id"]
                .as_str()
                .context("missing contract ID")?
                .to_owned();
            let mut qualified = format!("plan-{namespace}-{id}");
            while contracts.contains_key(&qualified) {
                qualified.push('-');
            }
            let body = data["body"]
                .as_str()
                .context("generated interface contract requires a body")?;
            register_contract(&mut contracts, &qualified, body)?;
            for task in &mut planned {
                for reference in &mut task.interface_contracts {
                    if *reference == id {
                        *reference = qualified.clone();
                    }
                }
            }
            data["contract_id"] = json!(qualified);
        }
    }
    // A classifier's pair score and the planner's action are distinct.
    // The latter can depend on several pairs or on a transitive dependency.
    let mut decisions = Vec::new();
    for (index, (kind, data)) in effects.iter().enumerate() {
        let (action, subject) = match kind.as_str() {
            "plan_merged" => ("merge", &data["task_id"]),
            "plan_sequence" => ("sequence", &data["after"]),
            "interface_contract" => ("require_contract", &data["contract_id"]),
            "plan_replanned" => ("replan", &Value::Null),
            _ => continue,
        };
        decisions.push((
            "decision".into(),
            json!({
                "decision_record_id":format!("x-plan-{run}-{namespace}-{index}"),"run_id":run,
                "stage":"separability","mode":job.config.mode("separability"),
                "subject_ref":subject.as_str().unwrap_or("plan"),"inputs":data,"model":"rule",
                "labels":{},"threshold_config_version":job.config.version,"action":action,
                "reason":data["reason"].as_str().unwrap_or(action),"latency_ms":0,
                "cost_units":0,"ground_truth":null
            }),
        ));
    }
    effects.extend(decisions);
    for task in &mut planned {
        if let Some(deps) = boundaries.get(&task.task_id) {
            task.depends_on.extend(deps.iter().cloned());
        }
    }
    let final_plan = combined(&planned);
    plan::validate(&final_plan)
        .context("revised assignments must preserve retained plan dependencies")?;
    for task in &final_plan {
        for id in &task.interface_contracts {
            ensure!(
                contracts.contains_key(id),
                "task '{}' references undefined interface contract '{id}'; supply its body in job.interface_contracts",
                task.task_id
            );
        }
    }
    effects.extend(declarations);
    for task in &planned {
        effects.push(("task_planned".into(), serde_json::to_value(task)?));
        if state.replan.is_some() {
            effects.push(("task_result".into(),json!({
                "task_id":task.task_id, "attempt":state.attempts.get(&task.task_id).copied().unwrap_or(0),
                "action":"planned","reason":"Revised plan accepted","failed_checks":[], "feedback":""
            })));
        }
    }
    if let Some(request) = &state.replan {
        let seq = request["request_seq"]
            .as_i64()
            .context("missing replan request sequence")?;
        effects.push((
            "replan_applied".into(),
            json!({"request_seq":seq,"affected":affected}),
        ));
    }
    effects.push(("plan_ready".into(), json!({"tasks":final_plan})));
    let refs: Vec<_> = effects
        .iter()
        .map(|(kind, data)| (kind.as_str(), data.clone()))
        .collect();
    let fenced: Vec<_> = affected.iter().map(String::as_str).collect();
    db.batch_releasing(run, &refs, &fenced)
}

pub fn route(
    db: &Ledger,
    run: &str,
    job: &Job,
    calls: &Calls<'_>,
    task: &Task,
    attempt: u32,
    state: &Snapshot,
) -> Result<String> {
    let admission = Admission {
        db,
        run,
        job,
        calls,
    };
    let mode = job.config.mode("router");
    let threshold = job.config.thresholds("router").pass;
    let previous = state.results.get(&task.task_id);
    let default_owner = job.workers.keys().next().context("empty worker roster")?;
    let mut row = json!({"stage":"router","mode":mode,"task_id":task.task_id,"attempt":attempt,
                         "subject_ref":task.task_id,"threshold":threshold,"labels":{}});
    // Only the immediate gate retry is bound to the previous worker. If
    // that retry's lease expires, the router may select a healthy owner.
    let retry = previous.filter(|result| {
        result["action"] == "retry"
            && result["attempt"].as_u64() == Some(u64::from(attempt.saturating_sub(1)))
    });
    if retry.is_some() || mode == Mode::Off {
        let (owner, reason) = if let Some(prev) = retry {
            let owner = prev["owner"]
                .as_str()
                .context("retry is missing its original owner")?;
            ensure!(
                job.workers.contains_key(owner),
                "retry refers to an unregistered worker"
            );
            (owner, "Retry returned to the original owner")
        } else {
            (
                default_owner.as_str(),
                "Router disabled; selected first registered worker type",
            )
        };
        row["action"] = json!("route");
        row["owner"] = json!(owner);
        row["reason"] = json!(reason);
        admission.decision(row, None)?;
        return Ok(owner.into());
    }

    let now = SystemTime::now().duration_since(UNIX_EPOCH)?.as_millis();
    let claims: Vec<_> = state.leases.iter().filter(|(_,(_,until))| u128::from(*until)>now)
        .map(|(id,(tok,until))| json!({"task_id":id,"owner":state.lease_owners.get(id),"token":tok,"expires_at_ms":until})).collect();
    let mut labels: Vec<_> = job.workers.keys().cloned().collect();
    labels.extend([
        "already_claimed".to_owned(),
        "no_suitable_worker".to_owned(),
    ]);
    let input = json!({"task":task,"workers":job.workers.keys().collect::<Vec<_>>(),"claims":claims,"labels":labels});
    let result = match calls.call("router", input, &task.task_id, attempt) {
        Err(e) if e.is::<Stop>() => return Err(e),
        other => other,
    };
    let choice = result.and_then(|v| {
        let scores = validate_distribution(&v, &labels)?;
        row["labels"] = json!(scores);
        let winner = top_label(&scores, threshold)?;
        row["selected_label"] = json!(winner);
        if winner == "already_claimed" {
            return Err(anyhow!(
                "router reported already_claimed for a task pending assignment"
            ));
        }
        ensure!(
            job.workers.contains_key(&winner),
            "router found no suitable worker"
        );
        Ok(winner)
    });
    row["recommended_action"] = json!(if choice.is_ok() { "route" } else { "escalate" });
    row["action"] = json!(if mode == Mode::Shadow || choice.is_ok() {
        "route"
    } else {
        "escalate"
    });
    row["reason"] = json!(match &choice {
        Ok(worker) => format!("Router selected {worker}"),
        Err(error) => error.to_string(),
    });
    let applied = if mode == Mode::Shadow {
        Ok(default_owner.clone())
    } else {
        choice
    };
    row["owner"] = json!(applied.as_ref().ok());
    admission.decision(row, calls.last_call("router"))?;
    applied
}

#[cfg(test)]
mod tests {
    use super::*;
    use tempfile::tempdir;

    #[test]
    fn replacement_keeps_prerequisites_and_preserves_accepted_outputs() -> Result<()> {
        let temp = tempdir()?;
        let db = Ledger::open(temp.path().join("test.sqlite"))?;
        let job: Job = serde_json::from_value(json!({
            "goal":"Copy evidence",
            "workers":{"copy":{"id":"source","family":"fixture-worker"}},
            "tasks":[
                {"task_id":"context","description":"Copy context","source":"one"},
                {"task_id":"extract","description":"Read source","depends_on":["context"],"source":"two"},
                {"task_id":"finish","description":"Copy end","depends_on":["extract"],"source":"three"}
            ],
            "config":{"modes":{"separability":"off"}}
        }))?;
        db.start("r", &serde_json::to_value(&job)?)?;
        let calls = Calls::new(&db, "r", &job, 0, 10000);
        let mut state = Snapshot::load(&db.events("r")?)?;
        prepare(&db, "r", &job, &calls, &state)?;
        db.batch(
            "r",
            &[
                (
                    "task_result",
                    json!({"task_id":"context","attempt":1,"action":"pass"}),
                ),
                (
                    "task_result",
                    json!({"task_id":"extract","attempt":2,"action":"failed"}),
                ),
                (
                    "replan_requested",
                    json!({"task_id":"extract","affected":["extract"],"reason":"retry extraction"}),
                ),
            ],
        )?;
        state = Snapshot::load(&db.events("r")?)?;
        prepare(&db, "r", &job, &calls, &state)?;
        let state = Snapshot::load(&db.events("r")?)?;
        assert!(state.replan.is_none());
        assert_eq!(state.results["context"]["action"], "pass");
        assert_eq!(state.results["extract"]["action"], "planned");
        assert_eq!(state.results["extract"]["attempt"], 2);
        let deps = |id| {
            &state
                .tasks
                .iter()
                .find(|t| t.task_id == id)
                .unwrap()
                .depends_on
        };
        assert_eq!(deps("extract"), &["context"]);
        assert_eq!(deps("finish"), &["extract"]);
        Ok(())
    }

    #[test]
    fn declared_contract_reaches_worker_and_undefined_reference_blocks_all_dispatch() -> Result<()>
    {
        let directory = tempdir()?;
        let db = Ledger::open(directory.path().join("contracts.sqlite"))?;
        let mut job: Job = serde_json::from_value(json!({
            "goal":"Copy source", "workers":{"copy":{"id":"source","family":"fixture-worker"}},
            "interface_contracts":{"format":"Keep the source unchanged."},
            "tasks":[{"task_id":"t","description":"Copy the source","source":"one","interface_contracts":["format"]}],
            "config":{"audit_rate":0,"models":{"decision":{"protocol":"fixture","id":"fixture-decision","family":"fixture-judge"}}}
        }))?;
        crate::engine::start(&db, "defined", job.clone())?;
        let history = db.events("defined")?;
        let definition = history
            .iter()
            .find(|e| e.kind == "interface_contract")
            .unwrap();
        let worker = history
            .iter()
            .find(|e| e.kind == "call_reserved" && e.data["stage"] == "worker")
            .unwrap();
        assert!(definition.seq < worker.seq);
        assert_eq!(
            worker.data["inputs"]["interface_contracts"],
            json!([{"id":"format","body":"Keep the source unchanged."}])
        );

        job.interface_contracts.clear();
        let report = crate::engine::start(&db, "missing", job.clone())?;
        assert_eq!(report["status"], "partial");
        assert!(
            report["reason"]
                .as_str()
                .unwrap()
                .contains("undefined interface contract 'format'")
        );
        assert!(
            !db.events("missing")?
                .iter()
                .any(|e| matches!(e.kind.as_str(), "plan_ready" | "claim_acquired"))
        );

        job.interface_contracts.insert("format".into(), " ".into());
        assert!(
            job.validate()
                .unwrap_err()
                .to_string()
                .contains("nonblank body")
        );
        Ok(())
    }

    #[test]
    fn existing_contract_can_be_reused_but_cannot_be_rebound() -> Result<()> {
        let temp = tempdir()?;
        let db = Ledger::open(temp.path().join("replan.sqlite"))?;
        let mut job: Job = serde_json::from_value(json!({
            "goal":"Copy evidence","workers":{"copy":{"id":"source","family":"fixture-worker"}},
            "tasks":[{"task_id":"t","description":"Copy source","source":"one","interface_contracts":["format"]}]
        }))?;
        db.start("r", &serde_json::to_value(&job)?)?;
        db.append(
            "r",
            "interface_contract",
            &json!({"contract_id":"format","body":"original"}),
        )?;
        let state = Snapshot::load(&db.events("r")?)?;
        prepare(
            &db,
            "r",
            &job,
            &Calls::new(&db, "r", &job, 0, 10_000),
            &state,
        )?;
        db.append(
            "r",
            "replan_requested",
            &json!({"task_id":"t","affected":["t"],"reason":"revise"}),
        )?;
        let state = Snapshot::load(&db.events("r")?)?;
        job.interface_contracts
            .insert("format".into(), "replacement".into());
        let err = prepare(
            &db,
            "r",
            &job,
            &Calls::new(&db, "r", &job, 0, 10_000),
            &state,
        )
        .unwrap_err();
        assert!(err.to_string().contains("already has a different body"));
        assert_eq!(
            db.events("r")?
                .iter()
                .filter(|e| e.kind == "interface_contract")
                .count(),
            1
        );
        assert!(Snapshot::load(&db.events("r")?)?.replan.is_some());
        Ok(())
    }

    #[test]
    fn tied_or_uncertain_labels_cannot_select_an_owner() {
        let mut scores = BTreeMap::from([("a".into(), 0.5), ("b".into(), 0.5)]);
        assert!(top_label(&scores, 0.4).is_err());
        scores.insert("a".into(), 0.6);
        scores.insert("b".into(), 0.4);
        assert!(top_label(&scores, 0.7).is_err());
        assert_eq!(top_label(&scores, 0.6).unwrap(), "a");
    }
}
