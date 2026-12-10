//! Validate plans before admission and reconcile the pair scores before issuing claims.
use crate::config::{Mode, Stop, Task};
use crate::model::validate_distribution;
use anyhow::{Context, Result, ensure};
use serde_json::{Value, json};
use std::collections::{BTreeSet, HashMap, HashSet, VecDeque};

const LABELS: [&str; 3] = ["independent", "shared_interface", "coupled"];

fn topological_order(tasks: &[Task]) -> Result<Vec<usize>> {
    ensure!(!tasks.is_empty(), "plan must contain a task");
    let mut indexes = HashMap::new();
    for (i, task) in tasks.iter().enumerate() {
        ensure!(
            !task.task_id.trim().is_empty() && !task.description.trim().is_empty(),
            "task id and description must be nonempty"
        );
        ensure!(
            task.acceptance_criteria
                .iter()
                .all(|criterion| !criterion.trim().is_empty()),
            "task {} contains a blank acceptance criterion",
            task.task_id
        );
        ensure!(
            indexes.insert(&task.task_id, i).is_none(),
            "duplicate task id {}",
            task.task_id
        );
    }
    let mut successors = vec![Vec::new(); tasks.len()];
    let mut remaining = vec![0; tasks.len()];
    for (i, task) in tasks.iter().enumerate() {
        let mut unique = HashSet::new();
        for id in &task.depends_on {
            let &parent = indexes.get(id).with_context(|| {
                format!("task {} references unknown prerequisite {id}", task.task_id)
            })?;
            ensure!(
                unique.insert(parent),
                "duplicate prerequisite {id} in {}",
                task.task_id
            );
            successors[parent].push(i);
            remaining[i] += 1;
        }
    }
    let mut ready: VecDeque<_> = (0..tasks.len()).filter(|&i| remaining[i] == 0).collect();
    let mut order = Vec::with_capacity(tasks.len());
    while let Some(i) = ready.pop_front() {
        order.push(i);
        for &next in &successors[i] {
            remaining[next] -= 1;
            if remaining[next] == 0 {
                ready.push_back(next);
            }
        }
    }
    ensure!(
        order.len() == tasks.len(),
        "plan contains a dependency cycle"
    );
    Ok(order)
}

pub fn validate(tasks: &[Task]) -> Result<()> {
    topological_order(tasks).map(|_| ())
}

struct Pair {
    left: usize,
    right: usize,
    // Missing when the model failed or confidence was insufficient.
    label: Option<String>,
}

fn clustered_order(tasks: &[Task], limit: usize) -> Vec<usize> {
    let mut order: Vec<_> = (0..tasks.len()).collect();
    if tasks.len() > limit {
        // Group similar declared interfaces and prerequisites first. The normalized
        // description orders the remaining tasks without another model call.
        let keys: Vec<_> = tasks
            .iter()
            .map(|t| {
                (
                    t.interface_contracts.iter().min(),
                    t.depends_on.iter().min(),
                    t.description.to_lowercase(),
                    &t.task_id,
                )
            })
            .collect();
        order.sort_by(|&a, &b| keys[a].cmp(&keys[b]));
    }
    order
}

fn score_pairs(
    goal: &str,
    tasks: &[Task],
    mode: Mode,
    cluster_size: usize,
    min_confidence: f64,
    call: &mut impl FnMut(&str, Value) -> Result<Value>,
    log: &mut impl FnMut(&str, Value) -> Result<()>,
) -> Result<Vec<Pair>> {
    let labels = LABELS.map(String::from);
    let mut pairs = Vec::new();
    for cluster in clustered_order(tasks, cluster_size).chunks(cluster_size) {
        for (i, &left) in cluster.iter().enumerate() {
            for &right in &cluster[i + 1..] {
                let input = json!({
                    "goal":goal, "left":tasks[left], "right":tasks[right], "labels":labels
                });
                let distribution = call("separability", input)
                    .and_then(|output| validate_distribution(&output, &labels));
                let (mut label, mut score, mut error) = (None, None, None);
                match distribution {
                    Ok(scores) => {
                        let mut ranking: Vec<_> = scores.into_iter().collect();
                        ranking.sort_by(|a, b| b.1.total_cmp(&a.1));
                        let (name, confidence) = &ranking[0];
                        score = Some(*confidence);
                        if *confidence >= min_confidence && *confidence > ranking[1].1 {
                            label = Some(name.clone());
                        }
                    }
                    Err(e) if e.is::<Stop>() => return Err(e),
                    Err(e) => error = Some(e.to_string()),
                }
                log(
                    "plan_pair",
                    json!({
                        "left":tasks[left].task_id, "right":tasks[right].task_id,
                        "label":label, "confidence":score,"min_confidence":min_confidence,
                        "action":if label.is_some() {"scored"} else {"uncertain"}, "error":error,"mode":mode
                    }),
                )?;
                pairs.push(Pair { left, right, label });
            }
        }
    }
    Ok(pairs)
}

// Collapsing two unrelated nodes in a DAG preserves acyclicity. Check each
// pair against the current groups, since earlier merges create new paths.
fn reaches(start: usize, target: usize, edges: &[BTreeSet<usize>]) -> bool {
    let mut seen = HashSet::new();
    let mut stack = vec![start];
    while let Some(i) = stack.pop() {
        if i == target {
            return true;
        }
        if seen.insert(i) {
            stack.extend(&edges[i]);
        }
    }
    false
}

fn dependencies(tasks: &[Task], groups: &[usize]) -> Vec<BTreeSet<usize>> {
    let by_id: HashMap<_, _> = tasks
        .iter()
        .zip(groups)
        .map(|(t, &g)| (&t.task_id, g))
        .collect();
    let mut edges = vec![BTreeSet::new(); tasks.len()];
    for (task, &group) in tasks.iter().zip(groups) {
        for dep in &task.depends_on {
            let parent = by_id[dep];
            if group != parent {
                edges[group].insert(parent);
            }
        }
    }
    edges
}

fn build_assignments(
    mut tasks: Vec<Task>,
    groups: &[usize],
    reason: &str,
    log: &mut impl FnMut(&str, Value) -> Result<()>,
) -> Result<Vec<Task>> {
    let order = topological_order(&tasks)?;
    let deps = dependencies(&tasks, groups);
    let ids: Vec<_> = tasks.iter().map(|t| t.task_id.clone()).collect();
    let mut members = vec![Vec::new(); tasks.len()];
    for &i in &order {
        members[groups[i]].push(i);
    }
    let mut result = Vec::new();
    for (group, indices) in members
        .into_iter()
        .enumerate()
        .filter(|(_, v)| !v.is_empty())
    {
        let mut assignment = if indices.len() == 1 {
            std::mem::take(&mut tasks[indices[0]])
        } else {
            let mut combined = Task {
                task_id: ids[group].clone(),
                ..Task::default()
            };
            let mut descriptions = Vec::new();
            let mut sources = Vec::new();
            for &i in &indices {
                let task = std::mem::take(&mut tasks[i]);
                descriptions.push(format!("[{}] {}", task.task_id, task.description));
                combined
                    .acceptance_criteria
                    .extend(task.acceptance_criteria);
                for contract in task.interface_contracts {
                    if !combined.interface_contracts.contains(&contract) {
                        combined.interface_contracts.push(contract);
                    }
                }
                if let Some(source) = task.source {
                    sources.push(source);
                }
            }
            combined.description = descriptions.join("\n");
            if !sources.is_empty() {
                combined.source = Some(sources.join("\n"));
            }
            log(
                "plan_merged",
                json!({
                    "task_id":combined.task_id,"members":indices.iter().map(|&i|&ids[i]).collect::<Vec<_>>(),"reason":reason
                }),
            )?;
            combined
        };
        assignment.depends_on = deps[group].iter().map(|&i| ids[i].clone()).collect();
        result.push(assignment);
    }
    validate(&result)?;
    Ok(result)
}

pub fn prepare(
    goal: &str,
    mut tasks: Vec<Task>,
    mode: Mode,
    cluster_size: usize,
    min_confidence: f64,
    call: &mut impl FnMut(&str, Value) -> Result<Value>,
    log: &mut impl FnMut(&str, Value) -> Result<()>,
) -> Result<Vec<Task>> {
    validate(&tasks)?;
    if matches!(mode, Mode::Off) || tasks.len() < 2 {
        return Ok(tasks);
    }
    ensure!(
        cluster_size >= 2,
        "separability cluster size must be at least 2"
    );
    ensure!(
        (0.0..=1.0).contains(&min_confidence),
        "invalid separability confidence"
    );
    let mut pairs = score_pairs(goal, &tasks, mode, cluster_size, min_confidence, call, log)?;
    if matches!(mode, Mode::Shadow) {
        return Ok(tasks);
    }

    if let Some(pair) = pairs.iter().find(|p| p.label.is_none()) {
        let input = json!({
            "goal":goal,"tasks":tasks,
            "replan":{"left":tasks[pair.left].task_id,"right":tasks[pair.right].task_id,
                      "reason":"uncertain task coupling"}
        });
        let replacement = call("orchestrator", input).and_then(|value| {
            let next: Vec<Task> = serde_json::from_value(value)?;
            validate(&next)?;
            Ok(next)
        });
        match replacement {
            Ok(next) => {
                log("plan_replanned", json!({"tasks":next,"action":"replace"}))?;
                tasks = next;
                pairs = score_pairs(goal, &tasks, mode, cluster_size, min_confidence, call, log)?;
            }
            Err(e) if e.is::<Stop>() => return Err(e),
            Err(e) => log(
                "plan_replanned",
                json!({"action":"conservative_fallback","reason":e.to_string()}),
            )?,
        }
    }
    let coupled = |p: &Pair| p.label.as_deref().unwrap_or("coupled") == "coupled";
    let count = pairs.iter().filter(|p| coupled(p)).count() as u128;
    let n = tasks.len() as u128;
    // Unscored cross-cluster pairs provide no evidence for a global collapse.
    if n > 2 && count * 2 > n * (n - 1) / 2 {
        return build_assignments(tasks, &vec![0; n as usize], "coupled_majority", log);
    }

    let mut groups: Vec<_> = (0..tasks.len()).collect();
    let mut edges = dependencies(&tasks, &groups);
    for p in pairs.iter().filter(|p| coupled(p)) {
        let (a, b) = (groups[p.left], groups[p.right]);
        if a == b {
            continue;
        }
        let sequence = if reaches(a, b, &edges) {
            Some((b, a))
        } else if reaches(b, a, &edges) {
            Some((a, b))
        } else {
            None
        };
        if let Some((before, after)) = sequence {
            log(
                "plan_sequence",
                json!({"before":tasks[before].task_id,"after":tasks[after].task_id}),
            )?;
        } else {
            for group in &mut groups {
                if *group == b {
                    *group = a;
                }
            }
            edges = dependencies(&tasks, &groups);
        }
    }

    // A shared contract is needed only across assignments that still run separately.
    let mut used: HashSet<String> = tasks
        .iter()
        .flat_map(|t| t.interface_contracts.iter().cloned())
        .collect();
    for p in pairs
        .iter()
        .filter(|p| p.label.as_deref() == Some("shared_interface"))
    {
        if groups[p.left] == groups[p.right] {
            continue;
        }
        let value = call(
            "interface",
            json!({"goal":goal,"left":tasks[p.left],"right":tasks[p.right]}),
        )?;
        let body = value
            .as_str()
            .filter(|v| !v.trim().is_empty())
            .context("orchestrator returned empty interface contract")?;
        let mut id = format!("contract-{}-{}", p.left, p.right);
        while !used.insert(id.clone()) {
            id.push('-');
        }
        log(
            "interface_contract",
            json!({"contract_id":id,"body":body,"tasks":[tasks[p.left].task_id,tasks[p.right].task_id]}),
        )?;
        tasks[p.left].interface_contracts.push(id.clone());
        tasks[p.right].interface_contracts.push(id);
    }
    build_assignments(tasks, &groups, "coupled_pair", log)
}

#[cfg(test)]
mod tests {
    use super::*;
    use anyhow::bail;

    fn task(id: &str, depends: &[&str]) -> Task {
        Task {
            task_id: id.into(),
            description: format!("Extract {id}"),
            acceptance_criteria: vec![format!("Return {id}")],
            depends_on: depends.iter().map(|s| s.to_string()).collect(),
            source: Some(format!("Source {id}")),
            ..Default::default()
        }
    }

    fn scores(label: &str) -> Value {
        json!({"labels": LABELS.into_iter().map(|l| (l, if l == label { 1.0 } else { 0.0 })).collect::<HashMap<_,_>>()})
    }

    #[test]
    fn rejects_dangling_duplicate_and_cyclic_plans() {
        for tasks in [
            vec![task("a", &["b"])],
            vec![task("a", &[]), task("a", &[])],
            vec![task("a", &["c"]), task("c", &["a"])],
            vec![task(" ", &[])],
            vec![task("a", &["a"])],
            vec![task("a", &[]), task("b", &["a", "a"])],
        ] {
            assert!(validate(&tasks).is_err());
        }
    }

    #[test]
    fn merge_retains_inputs_and_rewrites_downstream_references() {
        let tasks = vec![task("a", &[]), task("b", &[]), task("c", &["b"])];
        let plan = prepare(
            "goal",
            tasks,
            Mode::Enforce,
            10,
            0.8,
            &mut |_, v| {
                Ok(scores(if v["right"]["task_id"] == "b" {
                    "coupled"
                } else {
                    "independent"
                }))
            },
            &mut |_, _| Ok(()),
        )
        .unwrap();
        assert_eq!(plan.len(), 2);
        assert_eq!(plan[0].acceptance_criteria, ["Return a", "Return b"]);
        assert_eq!(plan[0].source.as_deref(), Some("Source a\nSource b"));
        assert_eq!(plan[1].depends_on, ["a"]);
    }

    #[test]
    fn new_paths_from_previous_merges_are_preserved_as_sequences() {
        let tasks = vec![
            task("a", &[]),
            task("b", &["a"]),
            task("c", &[]),
            task("d", &["c"]),
        ];
        let plan = prepare(
            "goal",
            tasks,
            Mode::Enforce,
            10,
            0.8,
            &mut |_, v| {
                let pair = (
                    v["left"]["task_id"].as_str().unwrap(),
                    v["right"]["task_id"].as_str().unwrap(),
                );
                Ok(scores(if matches!(pair, ("a", "d") | ("b", "c")) {
                    "coupled"
                } else {
                    "independent"
                }))
            },
            &mut |_, _| Ok(()),
        )
        .unwrap();
        validate(&plan).unwrap();
        assert_eq!(plan.len(), 3);
        assert_eq!(
            plan.iter().find(|t| t.task_id == "a").unwrap().depends_on,
            ["c"]
        );
        assert_eq!(
            plan.iter().find(|t| t.task_id == "b").unwrap().depends_on,
            ["a"]
        );
    }

    #[test]
    fn strict_majority_collapses_whole_plan_in_dependency_order() {
        let tasks = vec![
            task("last", &["first"]),
            task("other", &[]),
            task("first", &[]),
        ];
        let plan = prepare(
            "goal",
            tasks,
            Mode::Enforce,
            10,
            0.8,
            &mut |_, v| {
                Ok(scores(if v["left"]["task_id"] == "last" {
                    "coupled"
                } else {
                    "independent"
                }))
            },
            &mut |_, _| Ok(()),
        )
        .unwrap();
        assert_eq!(plan.len(), 1);
        let text = &plan[0].description;
        assert!(text.find("[first]").unwrap() < text.find("[last]").unwrap());
        assert!(plan[0].depends_on.is_empty());
    }

    #[test]
    fn shared_tasks_reference_the_persisted_contract() {
        let mut stored = Value::Null;
        let plan = prepare(
            "goal",
            vec![task("a", &[]), task("b", &[])],
            Mode::Enforce,
            10,
            0.8,
            &mut |stage, _| {
                Ok(if stage == "interface" {
                    json!("Return ISO dates")
                } else {
                    scores("shared_interface")
                })
            },
            &mut |kind, data| {
                if kind == "interface_contract" {
                    stored = data;
                }
                Ok(())
            },
        )
        .unwrap();
        assert_eq!(stored["body"], "Return ISO dates");
        assert_eq!(plan[0].interface_contracts, plan[1].interface_contracts);
        assert_eq!(
            plan[0].interface_contracts[0],
            stored["contract_id"].as_str().unwrap()
        );
    }

    #[test]
    fn replan_once_then_fall_back_to_coupling_on_uncertain_response() {
        let mut stages = Vec::new();
        let plan = prepare(
            "goal",
            vec![task("a", &[]), task("b", &[])],
            Mode::Enforce,
            10,
            0.8,
            &mut |stage, v| {
                stages.push(stage.to_owned());
                if stage == "orchestrator" {
                    return Ok(v["tasks"].clone());
                }
                Ok(json!({"labels":{"independent":0.34,"coupled":0.33,"shared_interface":0.33}}))
            },
            &mut |_, _| Ok(()),
        )
        .unwrap();
        assert_eq!(stages, ["separability", "orchestrator", "separability"]);
        assert_eq!(plan.len(), 1);
    }

    #[test]
    fn shadow_cannot_replan_or_create_contracts_and_large_plans_limit_calls() {
        let tasks: Vec<_> = (0..10).map(|i| task(&format!("t{i}"), &[])).collect();
        let mut calls = 0;
        let mut observed = 0;
        let plan = prepare(
            "goal",
            tasks,
            Mode::Shadow,
            3,
            0.8,
            &mut |stage, _| {
                assert_eq!(stage, "separability");
                calls += 1;
                if calls == 1 {
                    bail!("unavailable");
                }
                Ok(scores("shared_interface"))
            },
            &mut |kind, _| {
                assert_eq!(kind, "plan_pair");
                observed += 1;
                Ok(())
            },
        )
        .unwrap();
        assert_eq!((calls, observed), (9, 9));
        assert_eq!(plan.len(), 10);
        assert!(plan.iter().all(|t| t.interface_contracts.is_empty()));
    }

    #[test]
    fn exhausted_budget_never_triggers_replan() {
        let mut calls = 0;
        let err = prepare(
            "goal",
            vec![task("a", &[]), task("b", &[])],
            Mode::Enforce,
            2,
            0.8,
            &mut |_, _| {
                calls += 1;
                Err(Stop("ceiling".into()).into())
            },
            &mut |_, _| Ok(()),
        )
        .unwrap_err();
        assert!(err.is::<Stop>());
        assert_eq!(calls, 1);
    }
}
