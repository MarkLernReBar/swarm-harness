//! Handoff decisions for a single fenced worker attempt. The caller commits the
//! accepted proposals and gate result together after validating the claim.
use std::collections::{BTreeMap, BTreeSet};

use anyhow::{Context, Result, ensure};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

use crate::config::{Config, Mode, Stop, Task, Thresholds};
use crate::model::validate_distribution;

#[derive(Debug)]
pub struct Assessment {
    pub action: String,
    pub reason: String,
    pub feedback: String,
    pub failed_checks: BTreeSet<String>,
    pub record: Option<Value>,
    pub decisions: Vec<Value>,
    pub proposals: Vec<Value>,
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct Draft {
    summary: Option<String>,
    decisions: Option<Vec<Proposal>>,
    ruled_out: Option<Vec<RuledOut>>,
    open_questions: Option<Vec<String>>,
    needs_from_others: Option<Vec<String>>,
    artifact_refs: Option<Vec<String>>,
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct Proposal {
    topic: Option<String>,
    statement: Option<String>,
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct RuledOut {
    option: Option<String>,
    reason: Option<String>,
}

fn extracted_record(
    draft: Value,
    task: &Task,
    attempt: u32,
    raw: &str,
    model: &str,
) -> Result<(Value, Vec<Value>)> {
    ensure!(
        draft.as_object().is_some_and(|o| !o.is_empty()),
        "expected an extraction with named fields"
    );
    let draft: Draft = serde_json::from_value(draft).context("invalid extraction schema")?;
    if let Some(summary) = &draft.summary {
        ensure!(
            summary.chars().count() <= 500,
            "summary exceeds 500 characters"
        );
    }
    // Exact spans make the grounding check reproducible for local and remote models.
    let check = |value: &str| -> Result<()> {
        ensure!(
            !value.trim().is_empty() && raw.contains(value),
            "fields must quote nonempty spans of worker output"
        );
        Ok(())
    };
    let mut record = serde_json::to_value(&draft)?;
    for value in draft
        .summary
        .iter()
        .chain(draft.open_questions.iter().flatten())
        .chain(draft.needs_from_others.iter().flatten())
    {
        check(value)?;
    }
    for ruled_out in draft.ruled_out.iter().flatten() {
        for value in ruled_out.option.iter().chain(&ruled_out.reason) {
            check(value)?;
        }
    }
    for uri in draft.artifact_refs.iter().flatten() {
        check(uri)?;
        ensure!(
            !uri.chars().any(char::is_whitespace) && url::Url::parse(uri).is_ok(),
            "artifact_refs must contain absolute URIs"
        );
    }
    let record_id = format!("l-{}-{attempt}", task.task_id);
    let mut proposals = Vec::new();
    if let Some(decisions) = draft.decisions {
        let mut entries = Vec::new();
        for (i, decision) in decisions.into_iter().enumerate() {
            for value in decision.topic.iter().chain(&decision.statement) {
                check(value)?;
            }
            let complete = decision.topic.is_some() && decision.statement.is_some();
            let entry = json!({"topic":decision.topic, "statement":decision.statement,
                "decision_id":format!("d-{}-{attempt}-{i}",task.task_id), "status":"proposed"});
            if complete {
                proposals.push(entry.clone());
            }
            entries.push(entry);
        }
        record["decisions"] = json!(entries);
    }
    record["record_id"] = json!(record_id);
    record["task_id"] = json!(task.task_id);
    record["attempt"] = json!(attempt);
    record["schema_version"] = json!("1");
    record["extractor_model"] = json!(model);
    Ok((record, proposals))
}

#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
enum Action {
    Pass,
    Retry,
    Escalate,
}

impl Action {
    fn name(self) -> &'static str {
        match self {
            Self::Pass => "pass",
            Self::Retry => "retry",
            Self::Escalate => "escalate",
        }
    }
}

fn band(score: f64, thresholds: &Thresholds) -> Action {
    if score < thresholds.escalate {
        Action::Escalate
    } else if score < thresholds.pass {
        Action::Retry
    } else {
        Action::Pass
    }
}

struct Issue {
    key: String,
    stage: String,
    mode: Mode,
    action: Action,
    mandatory: bool,
    reason: String,
    feedback: String,
}

#[derive(Default)]
struct Checks {
    decisions: Vec<Value>,
    issues: Vec<Issue>,
}

impl Checks {
    fn record(&mut self, stage: &str, mode: Mode, action: Action, reason: &str, details: Value) {
        let mut row = details;
        row["stage"] = json!(stage);
        row["mode"] = json!(mode);
        row["action"] = json!(action.name());
        row["reason"] = json!(reason.chars().take(280).collect::<String>());
        row["ground_truth"] = Value::Null;
        self.decisions.push(row);
    }

    fn error(
        &mut self,
        stage: &str,
        mode: Mode,
        error: anyhow::Error,
        details: Value,
    ) -> Result<()> {
        if error.is::<Stop>() {
            return Err(error);
        }
        let reason = format!("{stage} failed: {error:#}");
        self.record(stage, mode, Action::Escalate, &reason, details);
        self.issues.push(Issue {
            key: stage.into(),
            stage: stage.into(),
            mode,
            action: Action::Escalate,
            mandatory: true,
            reason,
            feedback: String::new(),
        });
        Ok(())
    }

    fn extract(
        &mut self,
        cfg: &Config,
        task: &Task,
        raw: &str,
        attempt: u32,
        call: &mut impl FnMut(&str, Value) -> Result<Value>,
    ) -> Result<Option<(Value, Vec<Value>)>> {
        let mode = cfg.mode("extractor");
        if mode == Mode::Off {
            return Ok(None);
        }
        let mut input = json!({"task":task, "output":raw,
            "instructions":"Return only summary, decisions (topic, statement), ruled_out (option, reason), open_questions, needs_from_others and artifact_refs. Quote exact spans from output. Use null for missing information. Limit summary to 500 characters."});
        for extraction_attempt in 1..=2 {
            let details = json!({"extraction_attempt":extraction_attempt,"labels":{}});
            let result = match call("extractor", input.clone()) {
                Ok(draft) => draft,
                Err(err) => {
                    self.error("extractor", mode, err, details)?;
                    return Ok(None);
                }
            };
            let model = cfg
                .models
                .get("extractor")
                .map_or("extractor", |m| m.id.as_str());
            match extracted_record(result, task, attempt, raw, model) {
                Ok((record, proposals)) => {
                    let mut details = details;
                    details["record_id"] = record["record_id"].clone();
                    if mode == Mode::Shadow {
                        details["shadow_record"] = record.clone();
                    }
                    self.record(
                        "extractor",
                        mode,
                        Action::Pass,
                        "Validated grounded extraction",
                        details,
                    );
                    return Ok(Some((record, proposals)));
                }
                Err(err) if extraction_attempt == 1 => {
                    self.record(
                        "extractor",
                        mode,
                        Action::Retry,
                        &format!("{err:#}"),
                        details,
                    );
                    input["validation_error"] = json!(format!("{err:#}"));
                }
                Err(err) => self.error("extractor", mode, err, details)?,
            }
        }
        Ok(None)
    }

    fn consistency(
        &mut self,
        cfg: &Config,
        proposals: &[Value],
        committed: &[Value],
        call: &mut impl FnMut(&str, Value) -> Result<Value>,
    ) -> Result<()> {
        let mode = cfg.mode("consistency");
        if mode == Mode::Off {
            return Ok(());
        }
        let classes = strings(&["consistent", "contradicts", "unrelated"]);
        let thresholds = cfg.thresholds("consistency");
        let mut pairs = 0;
        for (index, proposed) in proposals.iter().enumerate() {
            // Also compare proposals within the same record before committing the batch.
            for prior in committed.iter().chain(&proposals[..index]) {
                pairs += 1;
                let input = json!({"proposed":proposed, "prior":prior, "labels":classes,
                    "rubric":cfg.rubrics.get("consistency")});
                let details = json!({"proposed":proposed,"prior":prior,
                    "thresholds":{"pass":thresholds.pass,"escalate":thresholds.escalate}});
                let response = call("consistency", input)
                    .and_then(|out| validate_distribution(&out, &classes));
                let labels = match response {
                    Ok(labels) => labels,
                    Err(err) => {
                        self.error("consistency", mode, err, details)?;
                        return Ok(());
                    }
                };
                let score = 1.0 - labels["contradicts"];
                // An identified conflict has a specific repair, even at high confidence.
                let conflict = labels["contradicts"] >= thresholds.pass;
                let action = if conflict {
                    Action::Retry
                } else {
                    band(score, thresholds)
                };
                let reason = if action == Action::Pass {
                    "No material conflict"
                } else {
                    "Decision may conflict with an earlier decision"
                };
                let mut details = details;
                details["labels"] = json!(labels);
                details["score"] = json!(score);
                self.record("consistency", mode, action, reason, details);
                if action != Action::Pass {
                    let id = prior["decision_id"].as_str().unwrap_or("unknown");
                    let statement = prior["statement"].as_str().unwrap_or_default();
                    let topic = prior["topic"].as_str().unwrap_or_default();
                    self.issues.push(Issue {
                        key: if prior["status"] == "proposed" {
                            format!("consistency:within-record:{topic}")
                        } else {
                            format!("consistency:{id}")
                        },
                        stage: "consistency".into(),
                        mode,
                        action,
                        mandatory: conflict,
                        reason: format!("Possible conflict with decision {id}"),
                        feedback: format!("Resolve the conflict with {id} ({topic}): {statement}"),
                    });
                }
            }
        }
        if pairs == 0 {
            self.record(
                "consistency",
                mode,
                Action::Pass,
                "No prior decision pairs",
                json!({"pairs":0,"labels":{}}),
            );
        }
        Ok(())
    }

    fn grade(
        &mut self,
        cfg: &Config,
        stage: &str,
        task: &Task,
        goal: &str,
        raw: &str,
        call: &mut impl FnMut(&str, Value) -> Result<Value>,
    ) -> Result<Option<(String, usize)>> {
        let mode = cfg.mode(stage);
        if mode == Mode::Off {
            return Ok(None);
        }
        let is_goal = stage == "goal";
        let classes = if is_goal {
            strings(&["advances_goal", "neutral", "works_against_goal"])
        } else {
            strings(&["acceptable", "flawed"])
        };
        let policy = if is_goal { "goal" } else { "judge" };
        let rubric = cfg.rubrics.get(policy);
        let mut input = json!({"task":task,"output":raw,"labels":classes,"rubric":rubric});
        if is_goal {
            input["goal"] = json!(goal);
        }
        let thresholds = cfg.thresholds(policy);
        let mut details =
            json!({"thresholds":{"pass":thresholds.pass,"escalate":thresholds.escalate}});
        let response =
            call(stage, input).and_then(|out| Ok((validate_distribution(&out, &classes)?, out)));
        let (labels, out) = match response {
            Ok(value) => value,
            Err(err) => {
                self.error(stage, mode, err, details)?;
                return Ok(None);
            }
        };
        let score = labels[&classes[0]];
        let action = band(score, thresholds);
        let best = highest_label(&labels);
        details["labels"] = json!(labels);
        details["score"] = json!(score);
        details["predicted_label"] = json!(best);
        let reason = format!("{stage} assigned {:.4} to {}", score, classes[0]);
        if action != Action::Pass {
            // Only echo recognized public criteria. A provider's rationale may contain a private rubric.
            let criterion = out["failed_criterion"]
                .as_str()
                .filter(|c| task.acceptance_criteria.iter().any(|v| v == c));
            let (key, feedback) = if is_goal {
                (
                    "goal".to_string(),
                    format!("The output did not serve the goal. Goal: {goal}"),
                )
            } else if let Some(c) = criterion {
                details["failed_criterion"] = json!(c);
                (
                    format!("{stage}:{c}"),
                    format!("Address the acceptance criterion: {c}"),
                )
            } else {
                (
                    stage.into(),
                    format!(
                        "Recheck the task's acceptance criteria: {}",
                        task.acceptance_criteria.join(" / ")
                    ),
                )
            };
            self.issues.push(Issue {
                key,
                stage: stage.into(),
                mode,
                action,
                mandatory: false,
                reason: reason.clone(),
                feedback,
            });
        }
        self.record(stage, mode, action, &reason, details);
        Ok(Some((best, self.decisions.len() - 1)))
    }
}

fn strings(values: &[&str]) -> Vec<String> {
    values.iter().map(|v| (*v).into()).collect()
}

fn highest_label(labels: &BTreeMap<String, f64>) -> String {
    labels
        .iter()
        .max_by(|a, b| a.1.total_cmp(b.1))
        .map(|(k, _)| k.clone())
        .unwrap_or_default()
}

struct Outcome {
    action: Action,
    reason: String,
    feedback: String,
    keys: BTreeSet<String>,
}

fn outcome<'a>(
    issues: impl Iterator<Item = &'a Issue>,
    attempt: u32,
    retry_budget: u32,
    previous: &BTreeSet<String>,
) -> Outcome {
    let mut result = Outcome {
        action: Action::Pass,
        reason: String::new(),
        feedback: String::new(),
        keys: BTreeSet::new(),
    };
    let mut reasons = Vec::new();
    let mut feedback = Vec::new();
    for issue in issues {
        result.action = result.action.max(issue.action);
        result.keys.insert(issue.key.clone());
        if !reasons.contains(&issue.reason) {
            reasons.push(issue.reason.clone());
        }
        if !issue.feedback.is_empty() && !feedback.contains(&issue.feedback) {
            feedback.push(issue.feedback.clone());
        }
    }
    if result.action == Action::Retry {
        if let Some(repeat) = result.keys.intersection(previous).next() {
            result.action = Action::Escalate;
            reasons.push(format!("Repeated check failure ({repeat})"));
        } else if attempt.saturating_sub(1) >= retry_budget {
            result.action = Action::Escalate;
            reasons.push("Retry budget exhausted".into());
        }
    }
    if result.action == Action::Pass {
        reasons.push("All enforced checks passed".into());
    }
    result.reason = reasons.join(". ");
    result.feedback = feedback.join("\n");
    result
}

#[allow(clippy::too_many_arguments)]
pub fn assess(
    config: &Config,
    task: &Task,
    goal: &str,
    raw: &str,
    attempt: u32,
    previous_failures: &BTreeSet<String>,
    committed: &[Value],
    call: &mut impl FnMut(&str, Value) -> Result<Value>,
) -> Result<Assessment> {
    ensure!(attempt > 0, "attempts start at one");
    let mut checks = Checks::default();
    let extraction = checks.extract(config, task, raw, attempt, call)?;
    let extractor = config.mode("extractor");
    let consistency = config.mode("consistency");
    if consistency != Mode::Off {
        match &extraction {
            Some((_, proposals)) if extractor == Mode::Enforce || consistency == Mode::Shadow => {
                checks.consistency(config, proposals, committed, call)?;
            }
            _ => checks.record(
                "consistency",
                consistency,
                Action::Pass,
                "No binding proposals available for comparison",
                json!({"abstained":true,"labels":{}}),
            ),
        }
    }
    let primary = checks.grade(config, "judge", task, goal, raw, call)?;
    if config.mode("same_family_judge") != Mode::Off {
        let comparator = checks.grade(config, "same_family_judge", task, goal, raw, call)?;
        if let (Some((independent, _)), Some((same, row))) = (primary, comparator) {
            let result = &mut checks.decisions[row];
            result["independent_label"] = json!(independent);
            result["disagrees"] = json!(independent != same);
        }
    }
    checks.grade(config, "goal", task, goal, raw, call)?;
    let gate = config.mode("gate");
    let applied = outcome(
        checks
            .issues
            .iter()
            .filter(|i| i.mode == Mode::Enforce && (i.mandatory || gate == Mode::Enforce)),
        attempt,
        config.retry_budget,
        previous_failures,
    );
    let gate_prediction = if gate == Mode::Shadow {
        Some(outcome(
            checks
                .issues
                .iter()
                .filter(|i| i.stage != "same_family_judge"),
            attempt,
            config.retry_budget,
            previous_failures,
        ))
    } else {
        None
    };
    let gate_outcome = gate_prediction.as_ref().unwrap_or(&applied);
    checks.record(
        "gate",
        gate,
        gate_outcome.action,
        &gate_outcome.reason,
        json!({
            "labels":{}, "failed_checks":gate_outcome.keys,"applied_action":applied.action.name()
        }),
    );
    let (record, proposals) = match extraction {
        Some((rec, props)) if extractor == Mode::Enforce => (Some(rec), props),
        _ => (None, Vec::new()),
    };
    let subject_ref = record
        .as_ref()
        .and_then(|r| r["record_id"].as_str())
        .unwrap_or(&task.task_id);
    for row in &mut checks.decisions {
        row["subject_ref"] = json!(subject_ref);
        row["task_id"] = json!(task.task_id);
        row["attempt"] = json!(attempt);
    }
    Ok(Assessment {
        action: applied.action.name().into(),
        reason: applied.reason,
        feedback: applied.feedback,
        failed_checks: applied.keys,
        record,
        proposals,
        decisions: checks.decisions,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn task() -> Task {
        Task {
            task_id: "t1".into(),
            acceptance_criteria: vec!["Use the source".into()],
            ..Task::default()
        }
    }

    fn enabled(stages: &[&str]) -> Config {
        let mut config = Config::default();
        for stage in ["extractor", "consistency", "judge", "goal", "gate"] {
            let mode = if stages.contains(&stage) {
                Mode::Enforce
            } else {
                Mode::Off
            };
            config.modes.insert(stage.into(), mode);
        }
        config
    }

    #[test]
    fn extraction_retries_schema_once_and_rejects_unsupported_facts() {
        let cfg = enabled(&["extractor", "gate"]);
        let mut attempts = 0;
        let assessment = assess(&cfg,&task(),"Deliver","Original",1,&BTreeSet::new(),&[],&mut |stage,input| {
            assert_eq!(stage,"extractor");
            attempts += 1;
            if attempts == 1 {
                Ok(json!({"summary":"Invented"}))
            } else {
                assert!(input["validation_error"].as_str().unwrap().contains("worker output"));
                Ok(json!({"summary":"Original","decisions":[{"topic":"Original","statement":null}]}))
            }
        }).unwrap();
        assert_eq!(attempts, 2);
        assert_eq!(assessment.action, "pass");
        assert!(assessment.proposals.is_empty());
        let record = assessment.record.unwrap();
        assert_eq!(record["summary"], "Original");
        assert!(record["decisions"][0]["statement"].is_null());
        assert!(record["ruled_out"].is_null());
        assert_eq!(assessment.decisions[0]["action"], "retry");
        let failed = assess(
            &cfg,
            &task(),
            "Deliver",
            "Original",
            1,
            &BTreeSet::new(),
            &[],
            &mut |_, _| Ok(json!({"summary":"Original","unknown":2})),
        )
        .unwrap();
        assert_eq!(failed.action, "escalate");
        assert_eq!(
            failed
                .decisions
                .iter()
                .filter(|d| d["stage"] == "extractor")
                .count(),
            2
        );
        assert!(failed.record.is_none());
    }

    #[test]
    fn invalid_uris_and_oversized_multibyte_summaries_fail_validation() {
        let raw = "ß".repeat(501);
        assert!(extracted_record(json!({"summary":raw}), &task(), 1, &raw, "m").is_err());
        assert!(
            extracted_record(json!({"summary":"ß".repeat(500)}), &task(), 1, &raw, "m").is_ok()
        );
        assert!(
            extracted_record(
                json!({"artifact_refs":["not a uri"]}),
                &task(),
                1,
                "read not a uri",
                "m"
            )
            .is_err()
        );
    }

    #[test]
    fn malformed_and_failed_models_escalate_across_gate_modes() {
        for gate in [Mode::Off, Mode::Shadow, Mode::Enforce] {
            let mut cfg = enabled(&["judge"]);
            cfg.modes.insert("gate".into(), gate);
            let result = assess(
                &cfg,
                &task(),
                "goal",
                "output",
                1,
                &BTreeSet::new(),
                &[],
                &mut |_, _| Ok(json!({"labels":{"acceptable":1.0}})),
            )
            .unwrap();
            assert_eq!(result.action, "escalate");
            let result = assess(
                &cfg,
                &task(),
                "goal",
                "output",
                1,
                &BTreeSet::new(),
                &[],
                &mut |_, _| anyhow::bail!("provider failed"),
            )
            .unwrap();
            assert_eq!(result.action, "escalate");
            let error = assess(
                &cfg,
                &task(),
                "goal",
                "output",
                1,
                &BTreeSet::new(),
                &[],
                &mut |_, _| Err(Stop("time ceiling".into()).into()),
            )
            .unwrap_err();
            assert!(error.is::<Stop>());
            cfg.modes.insert("judge".into(), Mode::Shadow);
            let result = assess(
                &cfg,
                &task(),
                "goal",
                "output",
                1,
                &BTreeSet::new(),
                &[],
                &mut |_, _| anyhow::bail!("shadow scorer failed"),
            )
            .unwrap();
            assert_eq!(result.action, "pass");
        }
    }

    #[test]
    fn retries_quote_public_goal_and_criteria_and_escalate_on_repeat() {
        let mut cfg = enabled(&["goal", "judge", "gate"]);
        cfg.rubrics.insert("goal".into(), "SECRET".into());
        let mut grade = |stage: &str, input: Value| -> Result<Value> {
            if stage == "goal" {
                assert_eq!(input["rubric"], "SECRET");
                Ok(
                    json!({"labels":{"advances_goal":0.7,"neutral":0.2,"works_against_goal":0.1},"explanation":"SECRET"}),
                )
            } else {
                Ok(
                    json!({"labels":{"acceptable":0.7,"flawed":0.3},"failed_criterion":"Use the source","reason":"SECRET"}),
                )
            }
        };
        let first = assess(
            &cfg,
            &task(),
            "Ship receipts",
            "output",
            1,
            &BTreeSet::new(),
            &[],
            &mut grade,
        )
        .unwrap();
        assert_eq!(first.action, "retry");
        assert_eq!(
            first.failed_checks,
            strings(&["goal", "judge:Use the source"])
                .into_iter()
                .collect()
        );
        assert!(first.feedback.contains("Ship receipts"));
        assert!(first.feedback.contains("Use the source"));
        assert!(!first.feedback.contains("SECRET"));
        let second = assess(
            &cfg,
            &task(),
            "Ship receipts",
            "output",
            2,
            &first.failed_checks,
            &[],
            &mut grade,
        )
        .unwrap();
        assert_eq!(second.action, "escalate");
        let spent = assess(
            &cfg,
            &task(),
            "Ship receipts",
            "output",
            3,
            &BTreeSet::new(),
            &[],
            &mut grade,
        )
        .unwrap();
        assert_eq!(spent.action, "escalate");
        assert!(spent.reason.contains("exhausted"));
    }

    #[test]
    fn shadow_gate_records_what_it_would_do_without_blocking() {
        let mut cfg = enabled(&["judge"]);
        cfg.modes.insert("gate".into(), Mode::Shadow);
        cfg.modes.insert("judge".into(), Mode::Shadow);
        let assessment = assess(
            &cfg,
            &task(),
            "goal",
            "output",
            1,
            &BTreeSet::new(),
            &[],
            &mut |_, _| Ok(json!({"labels":{"acceptable":0.05,"flawed":0.95}})),
        )
        .unwrap();
        assert_eq!(assessment.action, "pass");
        assert!(assessment.failed_checks.is_empty());
        assert_eq!(assessment.decisions.last().unwrap()["action"], "escalate");
        assert_eq!(
            assessment.decisions.last().unwrap()["applied_action"],
            "pass"
        );
    }

    #[test]
    fn shadow_extraction_cannot_commit_or_change_enforced_consistency() {
        let mut cfg = enabled(&["consistency", "gate"]);
        cfg.modes.insert("extractor".into(), Mode::Shadow);
        let result = assess(
            &cfg,
            &task(),
            "goal",
            "ISO",
            1,
            &BTreeSet::new(),
            &[],
            &mut |stage, _| {
                assert_eq!(stage, "extractor");
                Ok(json!({"decisions":[{"topic":"ISO","statement":"ISO"}]}))
            },
        )
        .unwrap();
        assert_eq!(result.action, "pass");
        assert!(result.record.is_none() && result.proposals.is_empty());
        assert_eq!(
            result
                .decisions
                .iter()
                .find(|d| d["stage"] == "consistency")
                .unwrap()["abstained"],
            true
        );
    }

    #[test]
    fn disagreement_logged_and_shadow_judge_does_not_gate() {
        let mut cfg = enabled(&["judge", "gate"]);
        cfg.modes.insert("same_family_judge".into(), Mode::Shadow);
        cfg.rubrics
            .insert("judge".into(), "Follow the acceptance criteria".into());
        cfg.thresholds.insert(
            "judge".into(),
            Thresholds {
                pass: 0.92,
                escalate: 0.17,
            },
        );
        let assessment = assess(
            &cfg,
            &task(),
            "goal",
            "output",
            1,
            &BTreeSet::new(),
            &[],
            &mut |stage, input| {
                assert_eq!(input["rubric"], "Follow the acceptance criteria");
                if stage == "judge" {
                    Ok(json!({"labels":{"acceptable":0.95,"flawed":0.05}}))
                } else {
                    Ok(json!({"labels":{"acceptable":0.05,"flawed":0.95}}))
                }
            },
        )
        .unwrap();
        assert_eq!(assessment.action, "pass");
        let comparator = assessment
            .decisions
            .iter()
            .find(|v| v["stage"] == "same_family_judge")
            .unwrap();
        assert_eq!(comparator["disagrees"], true);
        assert_eq!(
            comparator["thresholds"],
            json!({"pass":0.92, "escalate":0.17})
        );
    }

    #[test]
    fn conflicts_attach_binding_evidence_only_when_enforced() {
        let mut cfg = enabled(&["extractor", "consistency", "gate"]);
        let prior = json!({"decision_id":"d-earlier","topic":"date format","statement":"ISO","status":"committed"});
        let mut models = |stage: &str, input: Value| {
            if stage == "extractor" {
                Ok(json!({"decisions":[{"topic":"date format","statement":"Unix"}]}))
            } else {
                assert_eq!(input["prior"]["decision_id"], "d-earlier");
                Ok(json!({"labels":{"consistent":0.0,"contradicts":0.99,"unrelated":0.01}}))
            }
        };
        let first = assess(
            &cfg,
            &task(),
            "goal",
            "date format = Unix",
            1,
            &BTreeSet::new(),
            std::slice::from_ref(&prior),
            &mut models,
        )
        .unwrap();
        assert_eq!(first.action, "retry");
        assert!(first.feedback.contains("d-earlier") && first.feedback.contains("ISO"));
        assert_eq!(
            first
                .decisions
                .iter()
                .find(|v| v["stage"] == "consistency")
                .unwrap()["prior"],
            prior
        );
        let second = assess(
            &cfg,
            &task(),
            "goal",
            "date format = Unix",
            2,
            &first.failed_checks,
            std::slice::from_ref(&prior),
            &mut models,
        )
        .unwrap();
        assert_eq!(second.action, "escalate");
        cfg.modes.insert("consistency".into(), Mode::Shadow);
        let shadow = assess(
            &cfg,
            &task(),
            "goal",
            "date format = Unix",
            1,
            &BTreeSet::new(),
            &[prior],
            &mut models,
        )
        .unwrap();
        assert_eq!(shadow.action, "pass");
        assert!(shadow.feedback.is_empty());
    }
}
