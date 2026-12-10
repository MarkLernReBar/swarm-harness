//! Stage-specific inference over System One choices and the harness JSON protocol.
use anyhow::{Context, Result, anyhow, bail, ensure};
use reqwest::{Url, blocking::Client, redirect, retry};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::{
    collections::{BTreeMap, BTreeSet},
    io::Read,
    sync::LazyLock,
    time::Duration,
};

/// Ceiling for either side of a single HTTP exchange.
const MAX_BYTES: usize = 4 * 1024 * 1024;

static CLIENT: LazyLock<Result<Client, reqwest::Error>> = LazyLock::new(|| {
    Client::builder()
        .no_proxy()
        .redirect(redirect::Policy::none())
        .retry(retry::never())
        .build()
});

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Protocol {
    #[default]
    Auto,
    SystemOne,
    Harness,
    Fixture,
}

pub fn is_decision_stage(stage: &str) -> bool {
    matches!(
        stage,
        "separability" | "router" | "consistency" | "judge" | "same_family_judge" | "goal"
    )
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Model {
    pub id: String,
    pub family: String,
    #[serde(default)]
    pub protocol: Protocol,
    #[serde(default)]
    pub endpoint: Option<String>,
    /// The ledger may store this name. Resolve its value only while sending a request.
    #[serde(default)]
    pub api_key_env: Option<String>,
    #[serde(default = "default_timeout")]
    pub timeout_ms: u64,
    #[serde(default = "default_cost")]
    pub cost_units: u64,
}

fn default_timeout() -> u64 {
    30_000
}

fn default_cost() -> u64 {
    1
}

impl Default for Model {
    fn default() -> Self {
        Self {
            id: "fixture".into(),
            family: "fixture".into(),
            protocol: Protocol::Auto,
            endpoint: None,
            api_key_env: None,
            timeout_ms: default_timeout(),
            cost_units: default_cost(),
        }
    }
}

impl Model {
    pub fn protocol_for(&self, stage: &str) -> Protocol {
        match self.protocol {
            Protocol::Auto if is_decision_stage(stage) => Protocol::SystemOne,
            Protocol::Auto if self.endpoint.is_some() => Protocol::Harness,
            Protocol::Auto => Protocol::Fixture,
            declared => declared,
        }
    }

    pub fn validate_for(&self, stage: &str) -> Result<()> {
        self.validate()?;
        let protocol = self.protocol_for(stage);
        ensure!(
            protocol != Protocol::SystemOne || is_decision_stage(stage),
            "System One requires a decision stage, got '{stage}'"
        );
        match protocol {
            Protocol::Fixture => ensure!(
                self.endpoint.is_none(),
                "fixture models cannot have an endpoint"
            ),
            _ => ensure!(
                self.endpoint.is_some(),
                "model '{}' for stage '{stage}' requires a decision or inference endpoint",
                self.id
            ),
        }
        Ok(())
    }

    pub fn validate(&self) -> Result<()> {
        ensure!(
            !self.id.trim().is_empty() && !self.family.trim().is_empty(),
            "empty model id or family"
        );
        ensure!(self.timeout_ms > 0, "model timeout must be positive");
        if let Some(endpoint) = &self.endpoint {
            let url = Url::parse(endpoint).context("invalid inference endpoint")?;
            ensure!(
                matches!(url.scheme(), "http" | "https") && url.has_host(),
                "inference endpoint must be an HTTP(S) URL"
            );
            ensure!(
                url.username().is_empty()
                    && url.password().is_none()
                    && url.query().is_none()
                    && url.fragment().is_none(),
                "use a plain endpoint URL and api_key_env for credentials"
            );
        }
        if let Some(name) = &self.api_key_env {
            ensure!(
                self.endpoint.is_some()
                    && !name.is_empty()
                    && name.bytes().all(|c| c.is_ascii_alphanumeric() || c == b'_'),
                "invalid api_key_env"
            );
        }
        Ok(())
    }
}

/// Send one request, charging/retrying at the caller. Response bodies and auth values
/// are deliberately excluded from errors since errors are persisted by the engine.
pub fn invoke(model: &Model, stage: &str, input: &Value, timeout_ms: u64) -> Result<Value> {
    model.validate_for(stage)?;
    let timeout = timeout_ms.min(model.timeout_ms);
    ensure!(timeout > 0, "inference deadline reached");
    let protocol = model.protocol_for(stage);
    if protocol == Protocol::Fixture {
        return fixture(stage, input);
    }
    let endpoint = model
        .endpoint
        .as_deref()
        .context("missing model endpoint")?;
    let client = CLIENT
        .as_ref()
        .map_err(|_| anyhow!("inference HTTP client unavailable"))?;
    let request_body = if protocol == Protocol::SystemOne {
        crate::decision::request(&model.id, stage, input)?
    } else {
        json!({"model": model.id, "stage": stage, "input": input})
    };
    let body = serde_json::to_vec(&request_body)?;
    ensure!(
        body.len() <= MAX_BYTES,
        "inference request exceeds size limit"
    );
    let mut request = client
        .post(endpoint)
        .timeout(Duration::from_millis(timeout))
        .header("content-type", "application/json")
        .header("accept", "application/json")
        .body(body);
    if let Some(name) = &model.api_key_env {
        let secret = std::env::var(name).context("inference credential unavailable")?;
        ensure!(!secret.is_empty(), "empty inference credential");
        request = request.bearer_auth(secret);
    }
    let response = request
        .send()
        .map_err(|error| error.without_url())
        .context("inference request failed")?;
    ensure!(
        response.status().is_success(),
        "inference endpoint returned HTTP {}",
        response.status().as_u16()
    );
    ensure!(
        response.content_length().unwrap_or(0) <= MAX_BYTES as u64,
        "inference response exceeds size limit"
    );
    let mut bytes = Vec::new();
    response
        .take((MAX_BYTES + 1) as u64)
        .read_to_end(&mut bytes)
        .context("inference response read failed")?;
    ensure!(
        bytes.len() <= MAX_BYTES,
        "inference response exceeds size limit"
    );
    let raw = serde_json::from_slice(&bytes)
        .map_err(|_| anyhow!("inference response is invalid JSON"))?;
    if protocol == Protocol::SystemOne {
        return crate::decision::response(stage, input, raw);
    }
    if is_decision_stage(stage) {
        let labels = serde_json::from_value::<Vec<String>>(input["labels"].clone())
            .context("missing decision labels")?;
        return adapter_decision(raw, &labels);
    }
    Ok(raw)
}

/// Check the label set before any provider scores enter the ledger.
fn label_scores(values: &Value, labels: &[String]) -> Result<BTreeMap<String, f64>> {
    let scores = values
        .as_object()
        .context("expected scores keyed by label")?;
    let expected: BTreeSet<_> = labels.iter().collect();
    ensure!(
        !expected.is_empty()
            && expected.len() == labels.len()
            && labels.iter().all(|s| !s.trim().is_empty()),
        "invalid requested label set"
    );
    ensure!(
        scores.len() == labels.len(),
        "unexpected response label set"
    );
    let mut result = BTreeMap::new();
    for label in labels {
        let score = scores
            .get(label)
            .and_then(Value::as_f64)
            .filter(|score| score.is_finite())
            .with_context(|| format!("missing or invalid numeric score for {label:?}"))?;
        result.insert(label.clone(), score);
    }
    Ok(result)
}

/// Custom classifiers may return the mutually exclusive classes' native logits.
/// Keep those logits as provenance and add normalized probabilities for the gate.
fn adapter_decision(mut output: Value, labels: &[String]) -> Result<Value> {
    match (output.get("labels"), output.get("logits")) {
        (Some(_), None) => {
            validate_distribution(&output, labels)?;
        }
        (None, Some(values)) => {
            let mut probabilities = label_scores(values, labels)?;
            let maximum = probabilities
                .values()
                .copied()
                .fold(f64::NEG_INFINITY, f64::max);
            for score in probabilities.values_mut() {
                *score = (*score - maximum).exp();
            }
            let sum: f64 = probabilities.values().sum();
            for score in probabilities.values_mut() {
                *score /= sum;
            }
            output["labels"] = serde_json::to_value(probabilities)?;
        }
        _ => bail!("decision adapter must return exactly one of labels or logits"),
    }
    Ok(output)
}

/// Validate a fixed-label distribution before a score can affect routing or gating.
pub fn validate_distribution(output: &Value, labels: &[String]) -> Result<BTreeMap<String, f64>> {
    let result = label_scores(&output["labels"], labels)?;
    ensure!(
        result.values().all(|p| (0.0..=1.0).contains(p)),
        "label probability outside [0, 1]"
    );
    ensure!(
        (result.values().sum::<f64>() - 1.0).abs() <= 1e-6,
        "label probabilities do not sum to one"
    );
    Ok(result)
}

fn fixture(stage: &str, input: &Value) -> Result<Value> {
    match stage {
        "orchestrator" => {
            if let Some(tasks) = input["tasks"].as_array().filter(|tasks| !tasks.is_empty()) {
                return Ok(Value::Array(tasks.clone()));
            }
            let goal = input["goal"]
                .as_str()
                .context("fixture planner requires goal text")?;
            let source = goal
                .strip_prefix("Copy this source:\n")
                .filter(|source| !source.trim().is_empty())
                .context("fixture planner needs a supplied task plan or a goal starting with 'Copy this source:' followed by a newline and source text")?;
            Ok(
                json!([{"task_id":"t-001", "description":"Copy the supplied source verbatim", "acceptance_criteria":["Preserve the supplied source text"], "source":source}]),
            )
        }
        "worker" => {
            let source = input["task"]["source"]
                .as_str()
                .context("fixture worker requires task.source text")?;
            Ok(json!(source))
        }
        "extractor" => Ok(extract_fixture(
            input["output"].as_str().context("missing output text")?,
        )),
        "interface" => Ok(json!(
            "Exchange verbatim source text in the ledger summary and preserve decision topic and statement fields."
        )),
        _ => classify_fixture(stage, input),
    }
}

fn extract_fixture(raw: &str) -> Value {
    let mut decisions = Vec::new();
    let mut ruled_out = Vec::new();
    let mut questions = Vec::new();
    let mut needs = Vec::new();
    let mut refs = Vec::new();
    for line in raw.lines().map(str::trim) {
        if let Some((topic, statement)) = line
            .strip_prefix("Decision: ")
            .and_then(|v| v.split_once(" = "))
        {
            decisions.push(json!({"topic": topic.trim(), "statement": statement.trim()}));
        } else if let Some((option, reason)) = line
            .strip_prefix("Ruled out: ")
            .and_then(|v| v.split_once(" | "))
        {
            ruled_out.push(json!({"option": option.trim(), "reason": reason.trim()}));
        } else if let Some(question) = line.strip_prefix("Question: ") {
            questions.push(question);
        } else if let Some(need) = line.strip_prefix("Needs: ") {
            needs.push(need);
        } else if let Some(uri) = line.strip_prefix("Artifact: ") {
            refs.push(uri);
        }
    }
    let summary = (!raw.trim().is_empty()).then(|| raw.chars().take(500).collect::<String>());
    json!({"summary":summary,"decisions":decisions,"ruled_out":ruled_out,"open_questions":questions,"needs_from_others":needs,"artifact_refs":refs})
}

fn classify_fixture(stage: &str, input: &Value) -> Result<Value> {
    let labels: Vec<String> = serde_json::from_value(input["labels"].clone())
        .context("fixture classifier requires label names")?;
    let selected = match stage {
        "router" => labels
            .iter()
            .map(String::as_str)
            .find(|s| !matches!(*s, "already_claimed" | "no_suitable_worker"))
            .unwrap_or("no_suitable_worker"),
        "separability" => {
            let left = &input["left"];
            let right = &input["right"];
            let depends = |task: &Value, other: &Value| {
                task["depends_on"]
                    .as_array()
                    .is_some_and(|deps| deps.contains(&other["task_id"]))
            };
            if depends(left, right)
                || depends(right, left)
                || (left["description"].is_string() && left["description"] == right["description"])
            {
                "coupled"
            } else {
                "independent"
            }
        }
        "consistency" => {
            let proposed = &input["proposed"];
            let prior = &input["prior"];
            if proposed["topic"] != prior["topic"] {
                "unrelated"
            } else if proposed["statement"] == prior["statement"] {
                "consistent"
            } else {
                "contradicts"
            }
        }
        "judge" | "same_family_judge" => {
            let output = input["output"]
                .as_str()
                .context("fixture judge requires output text")?;
            if !output.trim().is_empty() && input["task"]["source"].as_str() == Some(output) {
                "acceptable"
            } else {
                "flawed"
            }
        }
        "goal" => {
            if input["output"].as_str().is_some_and(|out| {
                !out.trim().is_empty() && input["task"]["source"].as_str() == Some(out)
            }) {
                "advances_goal"
            } else {
                "neutral"
            }
        }
        _ => bail!("unknown fixture stage {stage}"),
    };
    ensure!(
        labels.iter().any(|s| s == selected),
        "fixture classifier has no matching label"
    );
    let mut scores = BTreeMap::new();
    for label in &labels {
        let p = if labels.len() == 1 {
            1.0
        } else if label == selected {
            0.99
        } else {
            0.01 / (labels.len() - 1) as f64
        };
        scores.insert(label, p);
    }
    let mut result = json!({"labels": scores});
    if selected == "flawed"
        && let Some(criterion) = input["task"]["acceptance_criteria"]
            .get(0)
            .and_then(Value::as_str)
    {
        result["failed_criterion"] = json!(criterion);
    }
    Ok(result)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::{
        io::{BufRead, BufReader, Write},
        net::TcpListener,
        thread,
    };

    #[test]
    fn validate_exact_labels_and_normalization() {
        let labels = vec!["yes".to_string(), "no".to_string()];
        let valid = json!({"labels":{"yes":0.7,"no":0.3}});
        assert_eq!(validate_distribution(&valid, &labels).unwrap()["yes"], 0.7);
        for invalid in [
            json!({"labels":{"yes":1}}),
            json!({"labels":{"yes":1,"no":0,"extra":0}}),
            json!({"labels":{"yes":0.6,"no":0.6}}),
            json!({"labels":{"yes":1.5,"no":-0.5}}),
            json!({"labels":{"yes":"0.7","no":0.3}}),
        ] {
            assert!(validate_distribution(&invalid, &labels).is_err());
        }
    }

    #[test]
    fn logit_conversion_is_stable_and_preserves_the_provider_receipt() -> Result<()> {
        let labels = vec!["support".into(), "sales".into()];
        let raw = json!({"model":"encoder:v5","usage":{"examples":1},
            "failed_criterion":"Missing quote", "logits":{"support":f64::MAX,"sales":-f64::MAX}});
        let output = adapter_decision(raw.clone(), &labels)?;
        assert_eq!(output["labels"], json!({"support":1.0,"sales":0.0}));
        for key in ["model", "usage", "failed_criterion", "logits"] {
            assert_eq!(output[key], raw[key]);
        }
        let tied = adapter_decision(json!({"logits":{"support":-1e250,"sales":-1e250}}), &labels)?;
        assert_eq!(tied["labels"], json!({"support":0.5,"sales":0.5}));
        let ordinary = adapter_decision(json!({"logits":{"support":1.0,"sales":0.0}}), &labels)?;
        assert!((ordinary["labels"]["support"].as_f64().unwrap() - 0.7310585786).abs() < 1e-9);
        let probabilities =
            json!({"labels":{"support":0.2,"sales":0.8},"model":"calibrated-encoder"});
        assert_eq!(
            adapter_decision(probabilities.clone(), &labels)?,
            probabilities
        );
        Ok(())
    }

    #[test]
    fn logit_input_requires_exactly_one_complete_numeric_class_vector() {
        let labels = vec!["yes".into(), "no".into()];
        for raw in [
            json!({}),
            json!({"labels":{"yes":0.7,"no":0.3},"logits":null}),
            json!({"labels":null,"logits":{"yes":1.0,"no":2.0}}),
            json!({"logits":null}),
            json!({"logits":[0,1]}),
            json!({"logits":{"yes":1}}),
            json!({"logits":{"yes":1,"other":-1}}),
            json!({"logits":{"yes":1,"no":1,"other":-1}}),
            json!({"logits":{"yes":"NaN","no":0}}),
        ] {
            assert!(adapter_decision(raw, &labels).is_err());
        }
        assert!(adapter_decision(json!({"logits":{}}), &[]).is_err());
        assert!(serde_json::from_str::<Value>(r#"{"logits":{"yes":1e999,"no":0}}"#).is_err());
    }

    #[test]
    fn fixture_planner_requires_source_material() {
        let model = Model::default();
        assert!(
            invoke(
                &model,
                "orchestrator",
                &json!({"goal":"Read the archive"}),
                100
            )
            .is_err()
        );
        let tasks = invoke(
            &model,
            "orchestrator",
            &json!({"goal":"Copy this source:\nArchive A"}),
            100,
        )
        .unwrap();
        assert_eq!(tasks[0]["source"], "Archive A");
    }

    #[test]
    fn fixture_extraction_copies_unicode_and_structured_spans() {
        let raw = format!(
            "Decision: café = ouvert\nNeeds: horaires\n{}",
            "é".repeat(550)
        );
        let output = invoke(&Model::default(), "extractor", &json!({"output":raw}), 100).unwrap();
        assert_eq!(output["summary"].as_str().unwrap().chars().count(), 500);
        assert!(raw.starts_with(output["summary"].as_str().unwrap()));
        assert_eq!(
            output["decisions"],
            json!([{"topic":"café","statement":"ouvert"}])
        );
        assert_eq!(output["needs_from_others"], json!(["horaires"]));
    }

    #[test]
    fn http_exchange_sends_exact_input_and_reads_direct_json() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let model = Model {
            endpoint: Some(format!("http://{}/model", listener.local_addr().unwrap())),
            ..Model::default()
        };
        let server = thread::spawn(move || {
            let (mut socket, _) = listener.accept().unwrap();
            let mut reader = BufReader::new(&socket);
            let mut headers = String::new();
            loop {
                let mut line = String::new();
                assert!(reader.read_line(&mut line).unwrap() > 0);
                if line == "\r\n" {
                    break;
                }
                headers.push_str(&line);
            }
            assert!(headers.starts_with("POST /model HTTP/1.1\r\n"));
            let length = headers
                .lines()
                .find_map(|line| {
                    line.to_lowercase()
                        .strip_prefix("content-length: ")
                        .map(|n| n.parse::<usize>().unwrap())
                })
                .unwrap();
            let mut bytes = vec![0; length];
            reader.read_exact(&mut bytes).unwrap();
            let body: Value = serde_json::from_slice(&bytes).unwrap();
            assert_eq!(
                body,
                json!({"model":"fixture","stage":"worker","input":{"task":"hello"}})
            );
            socket
                .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 5\r\n\r\n\"abc\"")
                .unwrap();
        });
        let result = invoke(&model, "worker", &json!({"task":"hello"}), 3000).unwrap();
        server.join().unwrap();
        assert_eq!(result, "abc");
    }

    #[test]
    fn oversized_or_redirected_http_responses_fail() {
        for response in [
            "HTTP/1.1 200 OK\r\nContent-Length: 4194305\r\n\r\n",
            "HTTP/1.1 302 Found\r\nContent-Length: 0\r\nLocation: http://127.0.0.1:1/other\r\n\r\n",
        ] {
            let listener = TcpListener::bind("127.0.0.1:0").unwrap();
            let model = Model {
                endpoint: Some(format!("http://{}", listener.local_addr().unwrap())),
                ..Model::default()
            };
            let server = thread::spawn(move || {
                let (mut socket, _) = listener.accept().unwrap();
                let _ = BufReader::new(&socket)
                    .read_line(&mut String::new())
                    .unwrap();
                socket.write_all(response.as_bytes()).unwrap();
            });
            let error = invoke(&model, "worker", &json!({}), 3000)
                .unwrap_err()
                .to_string();
            server.join().unwrap();
            assert!(
                error.contains("size limit") || error.contains("302"),
                "{error}"
            );
        }
    }
}
