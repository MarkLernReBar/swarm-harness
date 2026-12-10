//! Descriptive comparisons of two recorded runs. Deltas use current minus baseline.

use crate::{ledger::Event, report::report};
use serde_json::{Value, json};
use std::collections::{BTreeMap, BTreeSet};

fn delta(baseline: &Value, current: &Value) -> Value {
    let difference = baseline.as_f64().zip(current.as_f64()).map(|(a, b)| b - a);
    let direction = difference.map(|d| {
        if d > 0.0 {
            "increased"
        } else if d < 0.0 {
            "decreased"
        } else {
            "unchanged"
        }
    });
    json!({"baseline":baseline,"current":current,"delta":difference,"direction":direction})
}

fn measured(a: &Value, b: &Value, path: &str, base: u64, current: u64, denominator: &str) -> Value {
    let mut row = delta(
        a.pointer(path).unwrap_or(&Value::Null),
        b.pointer(path).unwrap_or(&Value::Null),
    );
    row["denominator"] = json!({"unit":denominator,"baseline":base,"current":current});
    row
}

fn count(value: &Value, key: &str) -> u64 {
    value[key].as_u64().unwrap_or(0)
}

fn histogram(stage: &Value) -> Vec<u64> {
    stage["confidence_deciles"].as_array().map_or_else(
        || vec![0; 10],
        |a| a.iter().map(|n| n.as_u64().unwrap_or(0)).collect(),
    )
}

fn stage_scores(a: &Value, b: &Value) -> Value {
    let names: BTreeSet<_> = [a, b]
        .into_iter()
        .filter_map(|r| r["stages"].as_object())
        .flat_map(|stages| stages.keys())
        .collect();
    let mut shifts = BTreeMap::new();
    for name in names {
        let baseline = histogram(&a["stages"][name]);
        let current = histogram(&b["stages"][name]);
        let count_a = baseline.iter().sum::<u64>();
        let count_b = current.iter().sum::<u64>();
        if count_a == 0 && count_b == 0 {
            continue;
        }
        let distance = (count_a > 0 && count_b > 0).then(|| {
            baseline
                .iter()
                .zip(&current)
                .map(|(&x, &y)| (x as f64 / count_a as f64 - y as f64 / count_b as f64).abs())
                .sum::<f64>()
                / 2.0
        });
        shifts.insert(
            name,
            json!({
                "baseline_predictions":count_a,"current_predictions":count_b,
                "baseline_confidence_deciles":baseline,"current_confidence_deciles":current,
                "total_variation_distance":distance
            }),
        );
    }
    json!(shifts)
}

/// Compare the current run with a caller-selected baseline on the same workload.
pub fn compare(baseline: &[Event], current: &[Event]) -> Value {
    let a = report("", baseline);
    let b = report("", current);
    let gated_a = count(&a, "items_gated");
    let gated_b = count(&b, "items_gated");
    let audited = |r: &Value| count(&r["audit"], "accepted") + count(&r["audit"], "rejected");
    let judge_pairs = |r: &Value| count(&r["judge_comparison"], "pairs");
    let goals_match = a["goal"]
        .as_str()
        .zip(b["goal"].as_str())
        .map(|(a, b)| a == b);
    json!({
        "goals_match":goals_match,"baseline_goal":a["goal"],"current_goal":b["goal"],
        "baseline_status":a["status"],"current_status":b["status"],
        "metrics":{
            "coordination_cost_share":measured(&a,&b,"/coordination_cost_share",count(&a,"cost_units"),
                                               count(&b,"cost_units"),"total reserved cost units"),
            "handoff_model_latency_ms_p95":measured(&a,&b,"/handoff_model_latency_ms_p95",count(&a,"measured_handoffs"),
                                                   count(&b,"measured_handoffs"),"gated attempts with post-worker model timings"),
            "retry_count":delta(&a["retry_count"],&b["retry_count"]),
            "escalation_count":delta(&a["escalation_count"],&b["escalation_count"]),
            "bounce_rate":measured(&a,&b,"/bounce_rate",gated_a,gated_b,"gated attempts"),
            "escalation_rate":measured(&a,&b,"/escalation_rate",gated_a,gated_b,"gated attempts"),
            "false_pass_rate":measured(&a,&b,"/audit/false_pass_rate",audited(&a),audited(&b),"adjudicated pass audits"),
            "judge_disagreement_rate":measured(&a,&b,"/judge_comparison/disagreement_rate",judge_pairs(&a),
                                               judge_pairs(&b),"paired judge predictions")
        },
        "stage_score_shifts":stage_scores(&a,&b)
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn event(kind: &str, data: Value) -> Event {
        Event {
            seq: 1,
            at_ms: 1000,
            kind: kind.into(),
            data,
        }
    }

    #[test]
    fn ratios_with_empty_denominators_remain_unknown() {
        let one = [event(
            "decision",
            json!({"stage":"judge","labels":{"acceptable":1.0,"flawed":0.0}}),
        )];
        let result = compare(&[], &one);
        for key in [
            "false_pass_rate",
            "coordination_cost_share",
            "judge_disagreement_rate",
            "bounce_rate",
        ] {
            assert!(result["metrics"][key]["delta"].is_null());
            assert_eq!(result["metrics"][key]["denominator"]["baseline"], 0);
        }
        assert!(result["stage_score_shifts"]["judge"]["total_variation_distance"].is_null());
    }

    #[test]
    fn reports_direction_and_distribution_drift_using_observed_samples() {
        let make = |confidence: f64, outcome: &str| {
            vec![
                event(
                    "decision",
                    json!({"stage":"judge","labels":{"acceptable":confidence,"flawed":1.0-confidence}}),
                ),
                event("review_opened", json!({"review_id":"v","kind":"audit"})),
                event(
                    "review_resolved",
                    json!({"review_id":"v","outcome":outcome}),
                ),
            ]
        };
        let baseline = make(0.85, "accept");
        let current = make(0.99, "reject");
        let r = compare(&baseline, &current);
        assert_eq!(r["metrics"]["false_pass_rate"]["delta"], 1.0);
        assert_eq!(r["metrics"]["false_pass_rate"]["denominator"]["current"], 1);
        assert_eq!(r["metrics"]["false_pass_rate"]["direction"], "increased");
        assert_eq!(
            r["stage_score_shifts"]["judge"]["total_variation_distance"],
            1.0
        );
        assert_eq!(
            compare(&current, &current)["stage_score_shifts"]["judge"]["total_variation_distance"],
            0.0
        );
    }
}
