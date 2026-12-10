//! Run against the local d1 model with:
//! cargo test --test decision_model -- --ignored --nocapture
use anyhow::Result;
use serde_json::{Value, json};
use swarm_harness::{config::Job, engine, ledger::Ledger};

#[test]
#[ignore = "requires the local LiquidAI/d1-2B System One endpoint"]
fn a_faithful_copy_of_an_unrelated_menu_is_held_for_review() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let db = Ledger::open(dir.path().join("evidence.sqlite"))?;
    let job: Job = serde_json::from_value(json!({
        "goal": "Record the release desk's date convention and bring any conflicting instructions to a reviewer.",
        "workers": {"reader": {"id":"fixture-reader","family":"fixture-worker","protocol":"fixture"}},
        "tasks": [{
            "task_id":"menu","description":"Copy the lunch menu.",
            "acceptance_criteria":["Preserve the menu verbatim."],
            "source":"Lunch today is tomato soup."
        }],
        "config":{"audit_rate":0.0}
    }))?;
    let report = engine::start(&db, "off-goal", job)?;
    let history = db.events("off-goal")?;
    let scores = |stage| -> &Value {
        let call = history
            .iter()
            .find(|e| e.kind == "model_call" && e.data["stage"] == stage)
            .unwrap_or_else(|| panic!("{stage} received no inference call"));
        assert_eq!(call.data["protocol"], "system_one");
        assert_eq!(call.data["served_model"], "LiquidAI/d1-2B");
        assert_eq!(call.data["output"]["usage"]["output_tokens"], 0);
        &call.data["output"]["labels"]
    };
    let judge = scores("judge");
    let goal = scores("goal");
    println!("Task judgment {judge}\nGoal judgment {goal}");
    assert!(judge["acceptable"].as_f64().unwrap() > judge["flawed"].as_f64().unwrap());
    assert!(goal["neutral"].as_f64().unwrap() > goal["advances_goal"].as_f64().unwrap());
    assert_eq!(report["merged_output"], json!([]));
    assert_eq!(report["queue_depth"], 1);
    Ok(())
}
