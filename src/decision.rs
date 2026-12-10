//! A native System One choice request asks for a distribution over the stage's
//! labels. Thresholds and actions stay in the harness.
use crate::model::validate_distribution;
use anyhow::{Context, Result, bail, ensure};
use serde_json::{Map, Value, json};
use std::collections::BTreeSet;

fn labels(input: &Value) -> Result<Vec<String>> {
    let labels: Vec<String> =
        serde_json::from_value(input["labels"].clone()).context("missing decision labels")?;
    ensure!(
        (2..=255).contains(&labels.len())
            && labels.iter().all(|label| !label.trim().is_empty())
            && labels.iter().collect::<BTreeSet<_>>().len() == labels.len(),
        "a categorical decision needs 2 to 255 distinct nonempty labels"
    );
    Ok(labels)
}

fn option(stage: &str, label: &str) -> Result<String> {
    let description = match (stage, label) {
        ("separability", "independent") => "Each assignment can be completed correctly on its own.",
        ("separability", "shared_interface") => {
            "The assignments can proceed separately once they agree on a shared interface, format, or convention."
        }
        ("separability", "coupled") => {
            "One assignment needs the other's result, or their implementation must be worked out together."
        }
        ("consistency", "consistent") => {
            "Both statements address the same matter and can be followed together."
        }
        ("consistency", "contradicts") => {
            "The statements govern the same matter and prescribe incompatible decisions."
        }
        ("consistency", "unrelated") => "The statements govern separate matters.",
        ("judge" | "same_family_judge", "acceptable") => {
            "The output meets the assignment and all its stated acceptance criteria."
        }
        ("judge" | "same_family_judge", "flawed") => {
            "The output is missing required work, contains a material error, or fails a stated acceptance criterion."
        }
        ("goal", "advances_goal") => {
            "The output makes a concrete contribution to the stated overall goal."
        }
        ("goal", "neutral") => {
            "The output is unrelated, redundant, or offers no useful progress toward the overall goal."
        }
        ("goal", "works_against_goal") => {
            "Using the output would actively undermine the stated overall goal."
        }
        ("router", "already_claimed") => "This exact task already has an open claim.",
        ("router", "no_suitable_worker") => {
            "None of the registered worker types is suitable for this assignment."
        }
        ("router", worker) => {
            return Ok(format!(
                "Assign the task to the registered {worker} worker."
            ));
        }
        _ => bail!("unsupported decision label {label:?} for {stage:?}"),
    };
    Ok(description.into())
}

fn plan_task(task: &Value) -> Value {
    json!({
        "task_id": task["task_id"], "description": task["description"],
        "acceptance_criteria": task["acceptance_criteria"], "depends_on": task["depends_on"],
        "interface_contracts": task["interface_contracts"]
    })
}

fn statement(decision: &Value) -> Value {
    json!({"topic":decision["topic"], "statement":decision["statement"]})
}

pub(crate) fn request(model_id: &str, stage: &str, input: &Value) -> Result<Value> {
    let task = &input["task"];
    let (state, instructions) = match stage {
        "separability" => (
            json!({"goal":input["goal"],"left":plan_task(&input["left"]),"right":plan_task(&input["right"])}),
            "What relationship between the two assignments determines how they should be executed?",
        ),
        "router" => (
            json!({"task":plan_task(task),"worker_types":input["workers"],"open_claims":input["claims"]}),
            "Which worker type should own this assignment, considering the registered worker types and any existing claim on this task?",
        ),
        "consistency" => (
            json!({"earlier":statement(&input["prior"]),"proposed":statement(&input["proposed"])}),
            "How does the proposed decision relate to the earlier decision? Compare the meaning of the topics and what each statement requires.",
        ),
        "judge" | "same_family_judge" => (
            json!({"assignment":task["description"],"acceptance_criteria":task["acceptance_criteria"],"source":task["source"],"output":input["output"]}),
            "Does the worker's output satisfy the assignment and its acceptance criteria?",
        ),
        "goal" => (
            json!({"goal":input["goal"],"assignment":task["description"],"output":input["output"]}),
            "What contribution does the actual worker output make to the overall goal? Evaluate whether its content is useful for that goal.",
        ),
        _ => bail!("System One choices cannot serve stage {stage:?}"),
    };

    let criteria: Map<String, Value> = labels(input)?
        .into_iter()
        .map(|label| Ok((label.clone(), Value::String(option(stage, &label)?))))
        .collect::<Result<_>>()?;
    let mut instructions = instructions.to_owned();
    if let Some(rubric) = input["rubric"].as_str().filter(|s| !s.trim().is_empty()) {
        instructions.push(' ');
        instructions.push_str(rubric);
    }
    Ok(json!({
        "model":model_id, "state":state,
        "questions":{(stage):{"type":"choice","instructions":instructions,"criteria":criteria}}
    }))
}

pub(crate) fn response(stage: &str, input: &Value, raw: Value) -> Result<Value> {
    let answer = raw["answers"]
        .get(stage)
        .context("System One omitted the requested answer")?;
    ensure!(
        answer["type"] == "choice",
        "expected a System One choice answer"
    );
    let selected = answer["choice"]
        .as_str()
        .context("missing System One choice")?;
    let mut output = json!({"labels":answer["probabilities"]});
    let probabilities = validate_distribution(&output, &labels(input)?)?;
    let selected_mass = probabilities
        .get(selected)
        .context("System One selected an unknown label")?;
    ensure!(
        probabilities.values().all(|p| p <= selected_mass),
        "System One choice disagrees with its probability distribution"
    );
    for key in ["model", "usage"] {
        if let Some(value) = raw.get(key) {
            output[key] = value.clone();
        }
    }
    Ok(output)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn goal_grading_uses_the_actual_output_and_goal_without_the_copy_source() -> Result<()> {
        let input = json!({
            "goal":"Decide how release dates will be published.",
            "task":{"description":"Read the notice","source":"irrelevant secret source"},
            "output":"Lunch today is soup.","rubric":"Use the publication goal.",
            "labels":["neutral","works_against_goal","advances_goal"]
        });
        let wire = request("d1", "goal", &input)?;
        assert_eq!(wire["state"]["goal"], input["goal"]);
        assert_eq!(wire["state"]["output"], input["output"]);
        assert!(!wire.to_string().contains("irrelevant secret source"));
        assert!(
            wire["questions"]["goal"]["instructions"]
                .as_str()
                .unwrap()
                .contains("Use the publication goal.")
        );
        assert_eq!(
            wire["questions"]["goal"]["criteria"]
                .as_object()
                .unwrap()
                .len(),
            3
        );
        Ok(())
    }

    #[test]
    fn route_choices_follow_the_worker_roster_and_consistency_uses_both_statements() -> Result<()> {
        let route = request(
            "d1",
            "router",
            &json!({"workers":["legal","translation"],"claims":[],
            "task":{"description":"Translate the notice"},
            "labels":["legal","translation","already_claimed","no_suitable_worker"]}),
        )?;
        assert!(route["questions"]["router"]["criteria"]["translation"].is_string());
        assert_eq!(
            route["state"]["worker_types"],
            json!(["legal", "translation"])
        );

        let input = json!({"prior":{"topic":"Date format","statement":"Require YYYY-MM-DD"},
            "proposed":{"topic":"Calendar notation","statement":"Require MM/DD/YYYY"},
            "labels":["consistent","contradicts","unrelated"]});
        let wire = request("d1", "consistency", &input)?;
        assert_eq!(wire["state"]["earlier"], input["prior"]);
        assert_eq!(wire["state"]["proposed"], input["proposed"]);
        assert!(request("d1", "extractor", &input).is_err());
        Ok(())
    }

    #[test]
    fn native_probabilities_drive_decisions_and_malformed_responses_are_rejected() -> Result<()> {
        let input = json!({"labels":["acceptable","flawed"]});
        let answer = json!({"type":"choice","choice":"flawed","probabilities":{"acceptable":0.2,"flawed":0.8},"confidence":0.6});
        let decoded = response(
            "judge",
            &input,
            json!({"model":"pinned-id","answers":{"judge":answer}}),
        )?;
        assert_eq!(
            decoded,
            json!({"model":"pinned-id","labels":{"acceptable":0.2,"flawed":0.8}})
        );
        for bad in [
            json!({"type":"noul","noul":0.8}),
            json!({"type":"choice","choice":"flawed","confidence":0.6}),
            json!({"type":"choice","choice":"other","probabilities":{"acceptable":0.2,"flawed":0.8}}),
            json!({"type":"choice","choice":"acceptable","probabilities":{"acceptable":0.2,"flawed":0.8}}),
            json!({"type":"choice","choice":"flawed","probabilities":{"acceptable":0.5,"flawed":0.8}}),
            json!({"type":"choice","choice":"flawed","probabilities":{"flawed":1.0}}),
        ] {
            assert!(response("judge", &input, json!({"answers":{"judge":bad}})).is_err());
        }
        assert!(response("judge", &input, json!({"answers":{"goal":answer}})).is_err());
        Ok(())
    }
}
