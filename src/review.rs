//! Human review is a single ledger transaction, including any dependent tasks
//! invalidated by a rejection. A review labels only the decisions the reviewer graded.
use crate::{
    config::{Job, Mode},
    ledger::{Event, Ledger},
    report,
};
use anyhow::{Context, Result, ensure};
use serde_json::{Value, json};
use std::collections::{BTreeMap, BTreeSet};

type Change = (&'static str, Value);

fn field<'a>(data: &'a Value, key: &str) -> Result<&'a str> {
    data[key]
        .as_str()
        .with_context(|| format!("ledger entry is missing {key}"))
}

fn latest<'a>(events: &'a [Event], kind: &str, key: &str, id: &str) -> Option<&'a Value> {
    events
        .iter()
        .rev()
        .find(|e| e.kind == kind && e.data[key] == id)
        .map(|e| &e.data)
}

fn on_attempt<'a>(
    events: &'a [Event],
    kind: &'a str,
    task: &'a str,
    attempt: u64,
) -> impl DoubleEndedIterator<Item = &'a Value> {
    events
        .iter()
        .filter(move |e| {
            e.kind == kind && e.data["task_id"] == task && e.data["attempt"] == attempt
        })
        .map(|e| &e.data)
}

fn pending_reviews(events: &[Event]) -> BTreeMap<&str, &Value> {
    let mut open = BTreeMap::new();
    for e in events {
        if let Some(id) = e.data["review_id"].as_str() {
            match e.kind.as_str() {
                "review_opened" => {
                    open.insert(id, &e.data);
                }
                "review_resolved" => {
                    open.remove(id);
                }
                _ => {}
            }
        }
    }
    open
}

fn task_graph(events: &[Event]) -> BTreeMap<String, Vec<String>> {
    let ready = events.iter().rev().find(|e| e.kind == "plan_ready");
    let tasks: Vec<_> = match ready.and_then(|e| e.data["tasks"].as_array()) {
        Some(tasks) => tasks.iter().collect(),
        None => events
            .iter()
            .filter(|e| e.kind == "task_planned")
            .map(|e| &e.data)
            .collect(),
    };
    tasks
        .into_iter()
        .filter_map(|task| {
            let deps = task["depends_on"]
                .as_array()
                .into_iter()
                .flatten()
                .filter_map(Value::as_str)
                .map(str::to_owned)
                .collect();
            Some((task["task_id"].as_str()?.to_owned(), deps))
        })
        .collect()
}

fn descendants(
    graph: &BTreeMap<String, Vec<String>>,
    mut affected: BTreeSet<String>,
) -> BTreeSet<String> {
    loop {
        let count = affected.len();
        for (id, deps) in graph {
            if deps.iter().any(|dep| affected.contains(dep)) {
                affected.insert(id.clone());
            }
        }
        if affected.len() == count {
            return affected;
        }
    }
}

fn binding(events: &[Event]) -> Result<BTreeMap<String, Value>> {
    let mut active = BTreeMap::new();
    for e in events {
        match e.kind.as_str() {
            "committed" => {
                active.insert(field(&e.data, "decision_id")?.to_owned(), e.data.clone());
            }
            "overridden" => {
                active.remove(field(&e.data, "decision_id")?);
            }
            _ => {}
        }
    }
    Ok(active)
}

fn same_topic(left: &Value, right: &Value) -> bool {
    left["topic"]
        .as_str()
        .map(str::trim)
        .zip(right["topic"].as_str().map(str::trim))
        .is_some_and(|(a, b)| a.eq_ignore_ascii_case(b))
}

fn commit_reviewed(
    events: &[Event],
    task: &str,
    attempt: u64,
    review_id: &str,
    override_id: Option<&str>,
) -> Result<Vec<Change>> {
    ensure!(
        on_attempt(events, "output", task, attempt).any(|o| o["raw"].is_string()),
        "there is no worker output on this attempt to accept"
    );
    let job = Job::from_snapshot(
        events
            .iter()
            .find(|e| e.kind == "run_started")
            .context("missing run configuration")?
            .data
            .clone(),
    )?;
    let mut changes = Vec::new();
    let mut active = binding(events)?;
    let comparisons: Vec<_> = on_attempt(events, "decision", task, attempt)
        .filter(|d| d["stage"] == "consistency" && d["mode"] == "enforce")
        .collect();
    let mut proposals = Vec::new();
    if job.config.mode("extractor") == Mode::Enforce {
        let record = on_attempt(events, "record", task, attempt)
            .next_back()
            .context("acceptance requires a validated extraction; reject to re-plan this item")?;
        proposals.extend(
            record["decisions"]
                .as_array()
                .into_iter()
                .flatten()
                .filter(|p| p["topic"].is_string() && p["statement"].is_string())
                .cloned(),
        );
    }
    if let Some(id) = override_id {
        let prior = active
            .remove(id)
            .with_context(|| format!("no active commitment named {id}"))?;
        ensure!(
            proposals
                .iter()
                .any(|p| same_topic(p, &prior) && p["statement"] != prior["statement"]),
            "override requires a different proposed statement on the same topic"
        );
        changes.push(("overridden", json!({"decision_id":id,"review_id":review_id,"task_id":task,"attempt":attempt,"status":"overridden"})));
    }
    for mut proposal in proposals {
        let id = field(&proposal, "decision_id")?.to_owned();
        field(&proposal, "topic")?;
        field(&proposal, "statement")?;
        let mut identical = false;
        for prior in active.values() {
            let pair = comparisons.iter().find(|d| {
                d["prior"]["decision_id"] == prior["decision_id"]
                    && d["proposed"]["decision_id"] == proposal["decision_id"]
            });
            ensure!(
                !pair.is_some_and(|d| d["action"] != "pass"),
                "unresolved consistency finding against {}; reject or explicitly override that commitment",
                prior["decision_id"]
            );
            if same_topic(&proposal, prior) {
                ensure!(
                    prior["statement"] == proposal["statement"]
                        || pair.is_some_and(|d| d["action"] == "pass"),
                    "proposal conflicts with active commitment {}; specify its ID for an override",
                    prior["decision_id"]
                );
                identical |= prior["statement"] == proposal["statement"];
            }
        }
        if !identical {
            ensure!(
                !active.contains_key(&id),
                "decision ID already bound to another proposal: {id}"
            );
            proposal["status"] = json!("committed");
            proposal["task_id"] = json!(task);
            proposal["attempt"] = json!(attempt);
            proposal["review_id"] = json!(review_id);
            active.insert(id, proposal.clone());
            changes.push(("committed", proposal));
        }
    }
    Ok(changes)
}

fn ground_truth(
    events: &[Event],
    decision: &Value,
    label: &str,
    reason: &str,
    review_id: Option<&str>,
) -> Result<Value> {
    let id = field(decision, "decision_record_id")?;
    ensure!(
        decision["labels"]
            .get(label)
            .and_then(Value::as_f64)
            .is_some(),
        "{label} is outside the label set for decision {id}"
    );
    ensure!(
        decision["ground_truth"].is_null()
            && latest(events, "ground_truth", "decision_record_id", id).is_none(),
        "decision {id} already has a ground-truth label"
    );
    Ok(
        json!({"decision_record_id":id,"stage":decision["stage"],"task_id":decision["task_id"],
        "attempt":decision["attempt"],"subject_ref":decision["subject_ref"],"review_id":review_id,
        "reason":reason,"label":label}),
    )
}

/// Attach an observed class to a classifier prediction and return refreshed calibration.
/// This can grade a plan or routing decision even when there is no open item review.
pub fn label(
    db: &Ledger,
    run: &str,
    decision_id: &str,
    label: &str,
    reason: &str,
) -> Result<Value> {
    ensure!(!reason.trim().is_empty(), "an audit reason is required");
    let _writer = db.writer(run)?;
    let events = db.events(run)?;
    let decision = latest(&events, "decision", "decision_record_id", decision_id)
        .with_context(|| format!("unknown decision {decision_id} in run {run}"))?;
    db.append(
        run,
        "ground_truth",
        &ground_truth(&events, decision, label, reason, None)?,
    )?;
    Ok(report::calibration(&db.events(run)?))
}

/// Resolve an open review and return the run report after the resolution.
pub fn review(
    db: &Ledger,
    run: &str,
    review_id: &str,
    outcome: &str,
    reason: &str,
    override_id: Option<&str>,
    labels: &BTreeMap<String, String>,
) -> Result<Value> {
    ensure!(
        matches!(outcome, "accept" | "reject" | "override"),
        "unknown review outcome {outcome}"
    );
    ensure!(!reason.trim().is_empty(), "a review reason is required");
    ensure!(
        (outcome == "override") == override_id.is_some(),
        "specify a commitment ID only for an override"
    );
    let _writer = db.writer(run)?;
    let events = db.events(run)?;
    let mut pending = pending_reviews(&events);
    let opened = pending
        .remove(review_id)
        .with_context(|| format!("review {review_id} is closed or unknown"))?;
    let task = field(opened, "task_id")?;
    let attempt = opened["attempt"]
        .as_u64()
        .context("missing review attempt")?;
    let graph = task_graph(&events);
    let decisions: Vec<_> = on_attempt(&events, "decision", task, attempt).collect();
    let gate = decisions
        .iter()
        .rev()
        .find(|d| d["stage"] == "gate")
        .map(|d| &d["decision_record_id"]);
    let mut changes = vec![(
        "review_resolved",
        json!({
            "review_id":review_id,"kind":opened["kind"],"task_id":task,"attempt":attempt,
            "outcome":outcome,"reason":reason,"gate_decision_record_id":gate,
        }),
    )];
    for (id, label) in labels {
        let d = decisions
            .iter()
            .find(|d| d["decision_record_id"] == *id)
            .with_context(|| format!("decision {id} does not belong to this reviewed attempt"))?;
        changes.push((
            "ground_truth",
            ground_truth(&events, d, label, reason, Some(review_id))?,
        ));
    }

    let result = latest(&events, "task_result", "task_id", task)
        .context("missing task outcome for review")?;
    ensure!(
        result["attempt"] == attempt
            && matches!(result["action"].as_str(), Some("pass" | "escalate")),
        "review has been superseded by a later task state"
    );

    let mut roots = BTreeSet::new();
    if outcome == "reject" {
        roots.insert(task.to_owned());
    } else {
        changes.extend(commit_reviewed(
            &events,
            task,
            attempt,
            review_id,
            override_id,
        )?);
        changes.push((
            "task_result",
            json!({"task_id":task,"attempt":attempt,"action":"pass","reason":reason,
            "feedback":"","failed_checks":[],"owner":result["owner"],"review_id":review_id}),
        ));
        if let Some(id) = override_id {
            let prior =
                latest(&events, "committed", "decision_id", id).context("missing commitment")?;
            // Other passed outputs can have adopted the same decision without opening another commitment.
            for owner in graph.keys().filter(|id| id.as_str() != task) {
                let Some(prev) = latest(&events, "task_result", "task_id", owner)
                    .filter(|v| v["action"] == "pass")
                else {
                    continue;
                };
                let Some(n) = prev["attempt"].as_u64() else {
                    continue;
                };
                let adopted = on_attempt(&events, "record", owner, n).any(|r| {
                    r["decisions"].as_array().into_iter().flatten().any(|p| {
                        p["decision_id"] == id
                            || (same_topic(p, prior) && p["statement"] == prior["statement"])
                    })
                });
                if adopted || prior["task_id"] == *owner {
                    roots.insert(owner.clone());
                }
            }
        }
    }
    let anchor = roots.iter().next().cloned();
    let mut affected = descendants(&graph, roots.clone());
    if outcome != "reject" {
        affected.remove(task);
    }

    let (status, status_reason) = if let Some(anchor) = anchor {
        for id in &affected {
            let previous_attempt = events
                .iter()
                .rev()
                .find(|e| {
                    matches!(e.kind.as_str(), "attempt_started" | "task_result")
                        && e.data["task_id"] == *id
                })
                .and_then(|e| e.data["attempt"].as_u64())
                .unwrap_or(0);
            changes.push(("task_result", json!({"task_id":id,"attempt":previous_attempt,
                "action":if roots.contains(id) {"failed"} else {"planned"}, "reason":reason,"review_id":review_id,
                "failed_checks":[],"feedback":reason})));
        }
        for (id, other) in &pending {
            if other["task_id"]
                .as_str()
                .is_some_and(|t| affected.contains(t))
            {
                changes.push(("review_resolved", json!({"review_id":id,"kind":other["kind"],"task_id":other["task_id"],
                    "attempt":other["attempt"],"outcome":"superseded","reason":"input superseded by review","superseded_by":review_id})));
            }
        }
        changes.push((
            "replan_requested",
            json!({"task_id":anchor,"affected":affected,"reason":reason,"review_id":review_id,
            "preserved_task_id":override_id.map(|_| task)}),
        ));
        ("partial", "replan_requested")
    } else if !pending.is_empty() {
        ("waiting_review", "review resolved")
    } else if graph.keys().all(|id| {
        id == task
            || latest(&events, "task_result", "task_id", id).is_some_and(|v| v["action"] == "pass")
    }) {
        ("completed", "review resolved")
    } else {
        ("running", "review resolved")
    };
    // A review may arrive while a different branch is stopped at a budget or a pending re-plan.
    let prior_state = events
        .iter()
        .rev()
        .find(|e| e.kind == "run_state")
        .map(|e| &e.data);
    if !affected.is_empty() || !prior_state.is_some_and(|s| s["status"] == "partial") {
        changes.push(("run_state", json!({"status":status,"reason":status_reason})));
    }
    if affected.is_empty() {
        db.batch(run, &changes)?;
    } else {
        let tasks: Vec<_> = affected.iter().map(String::as_str).collect();
        db.batch_releasing(run, &changes, &tasks)?;
    }
    Ok(report::report(run, &db.events(run)?))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn override_retracts_passed_sources_and_fences_their_descendants() -> Result<()> {
        let tmp = tempfile::tempdir()?;
        let db = Ledger::open(tmp.path().join("ledger.db"))?;
        let run = "override";
        db.start(run, &json!({"goal":"pick a format","workers":{}}))?;
        let prior =
            json!({"decision_id":"old","topic":"format","statement":"CSV","status":"committed"});
        let new =
            json!({"decision_id":"new","topic":"format","statement":"TSV","status":"proposed"});
        let tasks = json!([
            {"task_id":"original","description":"old format"},
            {"task_id":"copy","description":"copy the old format","depends_on":["original"]},
            {"task_id":"replacement","description":"new format","depends_on":["original"]}
        ]);
        db.batch(run, &[
            ("plan_ready",json!({"tasks":tasks})),
            ("output",json!({"task_id":"original","attempt":1,"raw":"CSV"})),
            ("record",json!({"task_id":"original","attempt":1,"decisions":[prior]})),
            ("committed",prior.clone()),
            ("task_result",json!({"task_id":"original","attempt":1,"action":"pass"})),
            ("task_result",json!({"task_id":"copy","attempt":1,"action":"pass"})),
            ("review_opened",json!({"review_id":"A","task_id":"copy","attempt":1,"kind":"audit"})),
            ("output",json!({"task_id":"replacement","attempt":1,"raw":"TSV"})),
            ("record",json!({"task_id":"replacement","attempt":1,"decisions":[new]})),
            ("task_result",json!({"task_id":"replacement","attempt":1,"action":"escalate"})),
            ("review_opened",json!({"review_id":"R","task_id":"replacement","attempt":1,"kind":"escalation"})),
        ])?;
        let token = db.claim(run, "copy", "worker", 100, 300)?.unwrap();
        let before = db.events(run)?.len();
        assert!(
            review(
                &db,
                run,
                "R",
                "accept",
                "TSV is required",
                None,
                &BTreeMap::new()
            )
            .is_err()
        );
        assert_eq!(db.events(run)?.len(), before);
        review(
            &db,
            run,
            "R",
            "override",
            "TSV is required",
            Some("old"),
            &BTreeMap::new(),
        )?;
        let events = db.events(run)?;
        let active = binding(&events)?;
        assert_eq!(active.keys().collect::<Vec<_>>(), vec!["new"]);
        for (id, action) in [
            ("original", "failed"),
            ("copy", "planned"),
            ("replacement", "pass"),
        ] {
            assert_eq!(
                latest(&events, "task_result", "task_id", id).unwrap()["action"],
                action
            );
        }
        assert_eq!(
            latest(&events, "replan_requested", "task_id", "original").unwrap()["affected"],
            json!(["copy", "original"])
        );
        assert!(pending_reviews(&events).is_empty());
        assert!(!db.current(run, "copy", token, 101)?);
        Ok(())
    }

    #[test]
    fn plan_pair_audits_are_calibrated_once() -> Result<()> {
        let tmp = tempfile::tempdir()?;
        let db = Ledger::open(tmp.path().join("ledger.db"))?;
        db.start("run", &json!({"goal":"plan","workers":{}}))?;
        db.append("run","decision",&json!({"decision_record_id":"pair-7","stage":"separability",
            "subject_ref":"a,b","labels":{"independent":0.75,"shared_interface":0.2,"coupled":0.05}}))?;
        let before = db.events("run")?.len();
        for (id, class, reason) in [
            ("unknown", "coupled", "review"),
            ("pair-7", "bad_label", "review"),
            ("pair-7", "coupled", " "),
        ] {
            assert!(label(&db, "run", id, class, reason).is_err());
        }
        assert_eq!(db.events("run")?.len(), before);
        let cal = label(
            &db,
            "run",
            "pair-7",
            "shared_interface",
            "Both writers require one event schema",
        )?;
        assert_eq!(cal["separability"]["labeled"], 1);
        assert_eq!(cal["separability"]["accuracy"], 0.0);
        for class in ["shared_interface", "independent"] {
            assert!(label(&db, "run", "pair-7", class, "second grade").is_err());
        }
        assert_eq!(db.events("run")?.len(), before + 1);
        Ok(())
    }

    #[test]
    fn routing_failure_requires_replan_and_labels_must_match_the_call() -> Result<()> {
        let tmp = tempfile::tempdir()?;
        let db = Ledger::open(tmp.path().join("ledger.db"))?;
        let run = "route";
        db.start(run, &json!({"goal":"route","workers":{}}))?;
        db.batch(run, &[
            ("decision",json!({"decision_record_id":"r1","task_id":"a","attempt":1,"stage":"router","labels":{"no_suitable_worker":1.0}})),
            ("task_result",json!({"task_id":"a","attempt":1,"action":"escalate"})),
            ("review_opened",json!({"review_id":"R","task_id":"a","attempt":1,"kind":"escalation"})),
        ])?;
        let before = db.events(run)?.len();
        assert!(review(&db, run, "R", "accept", "ok", None, &BTreeMap::new()).is_err());
        let mut labels = BTreeMap::from([("r1".into(), "flawed".into())]);
        assert!(
            review(
                &db,
                run,
                "R",
                "reject",
                "plan lacks a worker",
                None,
                &labels
            )
            .is_err()
        );
        assert_eq!(db.events(run)?.len(), before);
        labels.insert("r1".into(), "no_suitable_worker".into());
        review(
            &db,
            run,
            "R",
            "reject",
            "plan lacks a worker",
            None,
            &labels,
        )?;
        let events = db.events(run)?;
        assert_eq!(
            latest(&events, "ground_truth", "decision_record_id", "r1").unwrap()["label"],
            "no_suitable_worker"
        );
        assert!(label(&db, run, "r1", "no_suitable_worker", "already reviewed").is_err());
        assert!(review(&db, run, "R", "reject", "duplicate", None, &labels).is_err());
        Ok(())
    }
}
