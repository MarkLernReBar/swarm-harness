use crate::model::{Model, Protocol, is_decision_stage};
use anyhow::{Context, Result, ensure};
use serde::{Deserialize, Deserializer, Serialize};
use serde_json::Value;
use std::{collections::BTreeMap, fmt};

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Task {
    pub task_id: String,
    pub description: String,
    #[serde(default)]
    pub acceptance_criteria: Vec<String>,
    #[serde(default)]
    pub depends_on: Vec<String>,
    #[serde(default)]
    pub interface_contracts: Vec<String>,
    #[serde(default)]
    pub source: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Job {
    pub goal: String,
    #[serde(default)]
    pub tasks: Vec<Task>,
    pub workers: BTreeMap<String, Model>,
    #[serde(default)]
    pub interface_contracts: BTreeMap<String, String>,
    #[serde(default)]
    pub config: Config,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Mode {
    Off,
    Shadow,
    #[default]
    Enforce,
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Thresholds {
    pub pass: f64,
    pub escalate: f64,
}

const DEFAULT_THRESHOLDS: Thresholds = Thresholds {
    pass: 0.80,
    escalate: 0.40,
};

const MODE_STAGES: &[&str] = &[
    "separability",
    "router",
    "extractor",
    "consistency",
    "judge",
    "goal",
    "gate",
    "same_family_judge",
];
const MODEL_STAGES: &[&str] = &[
    "orchestrator",
    "interface",
    "separability",
    "router",
    "extractor",
    "consistency",
    "judge",
    "goal",
    "same_family_judge",
];
const THRESHOLD_STAGES: &[&str] = &["router", "consistency", "judge", "goal"];
const RUBRIC_STAGES: &[&str] = &["judge", "goal"];

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct Config {
    pub version: String,
    #[serde(deserialize_with = "read_modes")]
    pub modes: BTreeMap<String, Mode>,
    #[serde(deserialize_with = "read_models")]
    pub models: BTreeMap<String, Model>,
    pub fallbacks: BTreeMap<String, Model>,
    #[serde(deserialize_with = "read_rubrics")]
    pub rubrics: BTreeMap<String, String>,
    #[serde(deserialize_with = "read_thresholds")]
    pub thresholds: BTreeMap<String, Thresholds>,
    pub retry_budget: u32,
    pub concurrency: usize,
    pub lease_ms: u64,
    pub cost_ceiling: u64,
    pub wall_ms: u64,
    pub bounce_limit: f64,
    pub queue_depth: usize,
    pub audit_rate: f64,
    pub cluster_size: usize,
    pub pair_confidence: f64,
}

impl Default for Config {
    fn default() -> Self {
        Self {
            version: "decision-v1".into(),
            modes: default_modes(),
            models: default_models(),
            fallbacks: BTreeMap::new(),
            rubrics: default_rubrics(),
            thresholds: default_thresholds(),
            retry_budget: 2,
            concurrency: 4,
            lease_ms: 60_000,
            cost_ceiling: 10_000,
            wall_ms: 300_000,
            bounce_limit: 1.0,
            queue_depth: 16,
            audit_rate: 0.05,
            cluster_size: 16,
            pair_confidence: 0.8,
        }
    }
}

fn default_models() -> BTreeMap<String, Model> {
    MODEL_STAGES
        .iter()
        .map(|&stage| {
            let model = if is_decision_stage(stage) {
                Model {
                    id: "LiquidAI/d1-2B".into(),
                    family: "Liquid-d1".into(),
                    protocol: Protocol::SystemOne,
                    endpoint: Some("http://127.0.0.1:18081/v1/systemone".into()),
                    ..Model::default()
                }
            } else {
                Model {
                    id: format!("fixture-{stage}"),
                    family: "fixture-coordinator".into(),
                    ..Model::default()
                }
            };
            (stage.to_owned(), model)
        })
        .collect()
}

fn default_rubrics() -> BTreeMap<String, String> {
    [
        (
            "judge",
            "Check every acceptance criterion against the worker output.",
        ),
        (
            "goal",
            "Assess whether the output contributes to the stated top-level goal.",
        ),
    ]
    .into_iter()
    .map(|(stage, rubric)| (stage.into(), rubric.into()))
    .collect()
}

fn default_mode(stage: &str) -> Mode {
    if stage == "same_family_judge" {
        Mode::Off
    } else {
        Mode::Enforce
    }
}

fn default_modes() -> BTreeMap<String, Mode> {
    MODE_STAGES
        .iter()
        .map(|&stage| (stage.to_owned(), default_mode(stage)))
        .collect()
}

fn default_thresholds() -> BTreeMap<String, Thresholds> {
    THRESHOLD_STAGES
        .iter()
        .map(|&stage| (stage.to_owned(), DEFAULT_THRESHOLDS))
        .collect()
}

// The stored job includes effective settings so replay can recover the configuration
// even when a later release changes a default.
fn read_overrides<'de, D, T>(
    de: D,
    mut defaults: BTreeMap<String, T>,
) -> Result<BTreeMap<String, T>, D::Error>
where
    D: Deserializer<'de>,
    T: Deserialize<'de>,
{
    defaults.extend(BTreeMap::<String, T>::deserialize(de)?);
    Ok(defaults)
}

fn read_models<'de, D: Deserializer<'de>>(de: D) -> Result<BTreeMap<String, Model>, D::Error> {
    let mut specified = BTreeMap::<String, Model>::deserialize(de)?;
    let mut models = default_models();
    if let Some(shared) = specified.remove("decision") {
        for (stage, model) in &mut models {
            if is_decision_stage(stage) && stage != "same_family_judge" {
                *model = shared.clone();
            }
        }
    }
    models.extend(specified);
    Ok(models)
}

fn read_rubrics<'de, D: Deserializer<'de>>(de: D) -> Result<BTreeMap<String, String>, D::Error> {
    read_overrides(de, default_rubrics())
}

fn read_modes<'de, D: Deserializer<'de>>(de: D) -> Result<BTreeMap<String, Mode>, D::Error> {
    read_overrides(de, default_modes())
}

fn read_thresholds<'de, D: Deserializer<'de>>(
    de: D,
) -> Result<BTreeMap<String, Thresholds>, D::Error> {
    read_overrides(de, default_thresholds())
}

impl Config {
    pub fn mode(&self, stage: &str) -> Mode {
        self.modes
            .get(stage)
            .copied()
            .unwrap_or_else(|| default_mode(stage))
    }

    pub fn thresholds(&self, stage: &str) -> &Thresholds {
        self.thresholds.get(stage).unwrap_or(&DEFAULT_THRESHOLDS)
    }

    fn validate(&self) -> Result<()> {
        ensure!(
            !self.version.trim().is_empty(),
            "config.version is required"
        );
        ensure!(self.concurrency > 0, "concurrency must be positive");
        ensure!(self.queue_depth > 0, "queue_depth must be positive");
        ensure!(self.lease_ms > 0, "lease_ms must be positive");
        ensure!(self.cluster_size >= 2, "cluster_size must be at least 2");
        for (field, value) in [
            ("bounce_limit", self.bounce_limit),
            ("audit_rate", self.audit_rate),
            ("pair_confidence", self.pair_confidence),
        ] {
            ensure!(
                (0.0..=1.0).contains(&value),
                "{field} must be between 0 and 1"
            );
        }
        for stage in self.modes.keys() {
            ensure!(
                MODE_STAGES.contains(&stage.as_str()),
                "unsupported mode stage '{stage}'"
            );
        }
        ensure!(
            self.mode("same_family_judge") != Mode::Enforce,
            "same_family_judge is a comparison; use shadow or off"
        );
        for (stage, t) in &self.thresholds {
            ensure!(
                THRESHOLD_STAGES.contains(&stage.as_str()),
                "unsupported threshold stage '{stage}'"
            );
            ensure!(
                (0.0..=1.0).contains(&t.pass) && (0.0..=t.pass).contains(&t.escalate),
                "thresholds.{stage} must satisfy 0 <= escalate <= pass <= 1"
            );
        }
        for (stage, rubric) in &self.rubrics {
            ensure!(
                RUBRIC_STAGES.contains(&stage.as_str()),
                "unsupported rubric stage '{stage}'"
            );
            ensure!(!rubric.trim().is_empty(), "rubrics.{stage} is empty");
        }
        for (stage, model) in self.models.iter().chain(&self.fallbacks) {
            ensure!(
                MODEL_STAGES.contains(&stage.as_str()),
                "unsupported model stage '{stage}'"
            );
            model
                .validate_for(stage)
                .with_context(|| format!("invalid model for '{stage}'"))?;
        }
        for stage in MODEL_STAGES {
            if self.mode(stage) != Mode::Off {
                ensure!(
                    self.models.contains_key(*stage),
                    "missing primary model for '{stage}'"
                );
            }
        }
        Ok(())
    }
}

pub(crate) fn validate_contract(id: &str, body: &str) -> Result<()> {
    ensure!(
        !id.is_empty() && id.trim() == id && !id.chars().any(char::is_control),
        "interface contract ID must contain text without surrounding whitespace or control characters"
    );
    ensure!(
        !body.trim().is_empty(),
        "interface contract '{id}' requires a nonblank body"
    );
    Ok(())
}

impl Job {
    /// Older, fully expanded ledger entries predate the protocol field.
    /// Their endpoint presence selected the custom HTTP adapter or the fixture.
    pub(crate) fn from_snapshot(mut snapshot: Value) -> Result<Self> {
        for path in ["/config/models", "/config/fallbacks", "/workers"] {
            if let Some(models) = snapshot.pointer_mut(path).and_then(Value::as_object_mut) {
                for model in models.values_mut().filter_map(Value::as_object_mut) {
                    if !model.contains_key("protocol") {
                        let protocol = if model.get("endpoint").is_some_and(Value::is_string) {
                            Protocol::Harness
                        } else {
                            Protocol::Fixture
                        };
                        model.insert("protocol".into(), serde_json::to_value(protocol)?);
                    }
                }
            }
        }
        Ok(serde_json::from_value(snapshot)?)
    }

    pub fn validate(&self) -> Result<()> {
        ensure!(!self.goal.trim().is_empty(), "goal is required");
        ensure!(
            !self.workers.is_empty(),
            "register at least one worker type"
        );
        self.config.validate()?;
        for (id, body) in &self.interface_contracts {
            validate_contract(id, body)?;
        }
        for (name, worker) in &self.workers {
            ensure!(
                !name.is_empty() && name.trim() == name && !name.chars().any(char::is_control),
                "worker type must be a nonempty label without surrounding whitespace or control characters"
            );
            ensure!(
                !["already_claimed", "no_suitable_worker"].contains(&name.as_str()),
                "worker type '{name}' is reserved by the router"
            );
            worker
                .validate_for("worker")
                .with_context(|| format!("invalid worker '{name}'"))?;
            for stage in ["judge", "same_family_judge"] {
                if self.config.mode(stage) == Mode::Off {
                    continue;
                }
                for model in self
                    .config
                    .models
                    .get(stage)
                    .into_iter()
                    .chain(self.config.fallbacks.get(stage))
                {
                    let same_family = model
                        .family
                        .trim()
                        .eq_ignore_ascii_case(worker.family.trim());
                    if stage == "judge" {
                        ensure!(
                            !same_family,
                            "judge '{}' and worker '{name}' share model family '{}'",
                            model.id,
                            model.family
                        );
                    } else {
                        ensure!(
                            same_family,
                            "same_family_judge '{}' must match worker '{name}' family '{}'",
                            model.id,
                            worker.family
                        );
                    }
                }
            }
        }
        if !self.tasks.is_empty() {
            crate::plan::validate(&self.tasks)?;
        }
        Ok(())
    }
}

/// A hard run limit. Stage-level fallback and error handling propagate it to the scheduler.
#[derive(Debug)]
pub struct Stop(pub String);

impl fmt::Display for Stop {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl std::error::Error for Stop {}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::{Value, json};

    fn fixture(config: Value) -> Job {
        serde_json::from_value(json!({
            "goal": "Collect source excerpts.",
            "workers": {"reader": {"id": "reader", "family": "fixture-worker"}},
            "config": config
        }))
        .unwrap()
    }

    #[test]
    fn partial_configuration_survives_a_ledger_round_trip() {
        let job = fixture(json!({
            "version": "experiment-3",
            "modes": {"consistency": "shadow"},
            "thresholds": {"judge": {"pass": 0.93, "escalate": 0.60}},
            "models": {"judge": {"id": "classifier-2", "family": "encoder", "endpoint":"http://localhost/decide"}},
            "rubrics": {"goal": "Does this advance the goal?"}
        }));
        job.validate().unwrap();
        let replay: Job = serde_json::from_value(serde_json::to_value(job).unwrap()).unwrap();
        replay.validate().unwrap();
        assert_eq!(replay.config.models["judge"].id, "classifier-2");
        assert!(replay.config.models.contains_key("extractor"));
        assert!(replay.config.rubrics.contains_key("judge"));
        assert_eq!(replay.config.mode("gate"), Mode::Enforce);
        assert_eq!(replay.config.mode("consistency"), Mode::Shadow);
        assert_eq!(replay.config.mode("same_family_judge"), Mode::Off);
        assert_eq!(replay.config.thresholds("judge").pass, 0.93);
        assert_eq!(
            replay.config.thresholds("goal").escalate,
            DEFAULT_THRESHOLDS.escalate
        );
    }

    #[test]
    fn new_jobs_use_decision_models_by_default_and_allow_per_stage_overrides() {
        let default = fixture(json!({}));
        for stage in [
            "separability",
            "router",
            "consistency",
            "judge",
            "goal",
            "same_family_judge",
        ] {
            let model = &default.config.models[stage];
            assert_eq!(model.protocol, Protocol::SystemOne);
            assert_eq!(model.id, "LiquidAI/d1-2B");
            assert_eq!(
                model.endpoint.as_deref(),
                Some("http://127.0.0.1:18081/v1/systemone")
            );
        }
        let job = fixture(json!({"models":{
            "decision":{"id":"shared","family":"categorical","endpoint":"http://localhost/a"},
            "judge":{"id":"other","family":"independent","endpoint":"http://localhost/b"}
        }}));
        job.validate().unwrap();
        assert_eq!(job.config.models["judge"].id, "other");
        for stage in ["router", "goal", "consistency", "separability"] {
            assert_eq!(job.config.models[stage].id, "shared");
        }
        assert_eq!(job.config.models["same_family_judge"].id, "LiquidAI/d1-2B");
        assert_eq!(job.config.models["extractor"].id, "fixture-extractor");
        assert!(
            !serde_json::to_value(&job).unwrap()["config"]["models"]
                .as_object()
                .unwrap()
                .contains_key("decision")
        );
    }

    #[test]
    fn fixture_classification_is_opt_in_for_new_jobs() {
        let implicit = fixture(json!({"models":{"decision":{"id":"test","family":"test"}}}));
        assert!(implicit.validate().is_err());
        let explicit = fixture(
            json!({"models":{"decision":{"id":"test","family":"test","protocol":"fixture"}}}),
        );
        explicit.validate().unwrap();
    }

    #[test]
    fn new_automatic_http_protocol_survives_a_snapshot() {
        let job = fixture(
            json!({"models":{"decision":{"id":"zero-shot","family":"encoder","endpoint":"http://localhost/systemone"}}}),
        );
        let recovered = Job::from_snapshot(serde_json::to_value(&job).unwrap()).unwrap();
        recovered.validate().unwrap();
        assert_eq!(recovered.config.models["judge"].protocol, Protocol::Auto);
    }

    #[test]
    fn non_decision_roles_reject_system_one_including_fallbacks() {
        let decision = json!({"id":"d1","family":"Liquid-d1","endpoint":"http://localhost/systemone","protocol":"system_one"});
        for stage in ["extractor", "interface", "orchestrator"] {
            let job = fixture(json!({"fallbacks":{stage:decision}}));
            assert!(job.validate().is_err(), "{stage}");
        }
        let mut job = fixture(json!({}));
        job.workers
            .insert("copy".into(), serde_json::from_value(decision).unwrap());
        assert!(job.validate().is_err());
    }

    #[test]
    fn snapshot_preserves_legacy_fixtures_and_custom_endpoints() {
        let mut snapshot = serde_json::to_value(fixture(json!({}))).unwrap();
        snapshot["config"]["models"]["goal"] =
            json!({"id":"old-scoring","family":"legacy","endpoint":null});
        snapshot["config"]["models"]["judge"] =
            json!({"id":"old-judge","family":"legacy","endpoint":"http://localhost/judge"});
        snapshot["config"]["fallbacks"]["judge"] = json!({"id":"old-local","family":"legacy"});
        snapshot["workers"]["reader"] = json!({"id":"old-worker","family":"fixture-worker"});
        let job = Job::from_snapshot(snapshot).unwrap();
        job.validate().unwrap();
        assert_eq!(job.config.models["goal"].protocol, Protocol::Fixture);
        assert_eq!(job.config.models["judge"].protocol, Protocol::Harness);
        assert_eq!(job.config.fallbacks["judge"].protocol, Protocol::Fixture);
        assert_eq!(job.workers["reader"].protocol, Protocol::Fixture);
        assert_eq!(
            job.config.models["separability"].protocol,
            Protocol::SystemOne
        );
    }

    #[test]
    fn invalid_limits_and_unrecognized_stage_names_fail_validation() {
        for config in [
            json!({"version":" "}),
            json!({"concurrency":0}),
            json!({"lease_ms":0}),
            json!({"queue_depth":0}),
            json!({"cluster_size":1}),
            json!({"audit_rate":1.1}),
            json!({"bounce_limit":-0.1}),
            json!({"pair_confidence":1.5}),
            json!({"thresholds":{"judge":{"pass":0.2,"escalate":0.7}}}),
            json!({"modes":{"gaet":"off"}}),
            json!({"models":{"gate":{"id":"rule","family":"rule"}}}),
            json!({"rubrics":{"worker":"private grading rules"}}),
        ] {
            assert!(fixture(config.clone()).validate().is_err(), "{config}");
        }
    }

    #[test]
    fn independent_judge_including_fallback_must_differ_from_workers() {
        let fallback = json!({"judge":{"id":"backup","family":"FIXTURE-WORKER","endpoint":"http://localhost/decide"}});
        for mode in ["enforce", "shadow"] {
            let job = fixture(json!({"fallbacks":fallback,"modes":{"judge":mode}}));
            assert!(
                job.validate()
                    .unwrap_err()
                    .to_string()
                    .contains("share model family")
            );
        }
        fixture(json!({"fallbacks":fallback,"modes":{"judge":"off"}}))
            .validate()
            .unwrap();
    }

    #[test]
    fn comparison_judge_checks_family_without_influencing_the_gate() {
        let comparison = json!({"modes":{"same_family_judge":"shadow"},
            "models":{"same_family_judge":{"id":"baseline","family":"fixture-worker","protocol":"fixture"}}});
        fixture(comparison.clone()).validate().unwrap();
        assert!(
            fixture(json!({"modes":{"same_family_judge":"enforce"}}))
                .validate()
                .is_err()
        );
        let mut mixed = fixture(comparison);
        mixed.workers.insert(
            "other".into(),
            Model {
                family: "alternative".into(),
                ..Model::default()
            },
        );
        assert!(mixed.validate().is_err());
    }

    #[test]
    fn router_reserved_labels_cannot_become_worker_names() {
        let mut job = fixture(json!({}));
        for reserved in ["no_suitable_worker", "already_claimed"] {
            job.workers.insert(reserved.into(), Model::default());
            assert!(job.validate().unwrap_err().to_string().contains("reserved"));
            job.workers.remove(reserved);
        }
    }
}
