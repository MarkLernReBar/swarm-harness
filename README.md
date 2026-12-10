# Swarm Harness

Large generative models can divide a job and do the work. The hard part is deciding what happens **between** workers. Can two tasks run independently? Has someone already claimed this one? Does a new decision contradict an earlier one? Is the output useful enough to hand to the next worker?

Swarm Harness is a Rust library and CLI built around the argument in Mark Lerner’s *Eight old laws of teamwork are coming for your agent swarm*. Put a small decision model at a handoff, give it a narrow question and a set of allowed answers, and record the probability it assigns to each. Rust applies the thresholds. An extractor captures what the worker decided, ruled out and left open. The next worker gets that record from a shared SQLite ledger.

The harness is most useful for **bounded tasks that can be checked individually**, such as processing a batch of notices under one publication policy. It supports local and hosted decision models. You can choose a different model for each check and measure whether its decisions justify its cost.

## A worker can do its job perfectly and still miss the goal

Imagine a release desk collecting its rules for publishing dates. One worker accidentally gets the assignment “Copy the lunch menu.” It returns “Lunch today is tomato soup.” That is a faithful copy. Putting it in the release policy would still be a mistake.

In a local run with Liquid AI’s d1-2B decision model, the same output received two different judgments.

| Question at the handoff | Model result | Effect |
| --- | --- | --- |
| Did the worker fulfill its assignment? | 93% probability of `acceptable` | Passed the task-quality check |
| Did the output advance the release desk’s goal? | 30% probability of `advances_goal` | Sent the output to review |

The reviewer could see the correct copy, the original goal and both distributions. The menu stayed out of the merged output. These are observations from one reproducible example. An accuracy or cost claim requires independently labeled work representative of your application. [Live integration test](tests/decision_model.rs)

## Eight coordination problems

| Idea from the article | Where it shows up in a swarm | What the harness does |
| --- | --- | --- |
| **Brooks’s law** | Each new worker needs the context held by the other workers. A summary can lose the alternatives already tried. | The extractor writes decisions, ruled-out options, open questions, needs and artifact references into one shared ledger. Workers receive their dependencies’ records. |
| **Amdahl’s law** | A single reviewer becomes the bottleneck even as workers finish faster. | The gate passes eligible outputs, returns repairable work to its owner and queues uncertain results. A configurable sample of passes goes to audit so reviewers can find errors the gate missed. |
| **Conway’s law** | The orchestrator splits a job at a boundary where neither half can succeed alone. | A separability check classifies task pairs as independent, sharing an interface, or coupled. Enforced checks can merge work, preserve a sequence, or require an interface contract before dispatch. The scorer sees the proposed plan. Hidden dependencies can still emerge later. |
| **Conceptual integrity** | Two workers give individually sensible but incompatible directions about the same thing. | The consistency check compares proposed decisions with commitments from the run. A worker can repair a conflict or request a reviewer’s explicit override. |
| **The Ringelmann effect** | Two workers take the obvious task while another task has no owner. | The router selects a worker type from the roster. SQLite records an expiring claim. A late result from a worker that lost its lease cannot displace the current owner’s work. |
| **Linus’s law** | Several reviewers from one model family share the writer’s blind spots. | The task judge must have a different declared family from every worker. An optional same-family judge scores the same output in shadow. Disagreements and adjudicated outcomes let you test whether the second perspective helps. |
| **Compounding error** | One weak result becomes the input for several otherwise successful tasks. | The gate runs before dependent work can proceed. A retry includes the failing check. Repeated failures or an exhausted retry budget go to review. |
| **Goodhart’s law** | The worker meets its local acceptance criteria while the overall goal goes unserved. | A separate goal scorer sees the top-level goal and the actual output. Its rubric stays out of worker prompts and retry feedback. |

The orchestrator or operator supplies a plan. Each assignment then follows this path. The ledger records model calls, claims and decisions for replay.

```mermaid
flowchart LR
    Plan --> Split[Check task relationships] --> Route[Choose an owner]
    Route --> Worker --> Extract[Extract a ledger record]
    Extract --> Checks[Check consistency, quality and goal]
    Checks --> Gate{Gate}
    Gate -->|Pass| Merge[Accept output and release dependents]
    Gate -->|Retry| Worker
    Gate -->|Escalate| Review[Reviewer]
    Merge -. Sample for audit .-> Review
```

## Try it

Clone the repository and build with a current stable Rust toolchain. The regular test suite uses fixtures and local test endpoints.

```sh
git clone https://github.com/MarkLernReBar/swarm-harness.git
cd swarm-harness
cargo build --locked
cargo test --locked
```

The [inventory example](examples/source-inventory.json) provides two independent notices and a follow-up that depends on both. A scripted worker copies the notices and a scripted extractor reads their format. That keeps the source and output predictable while you try different decision models.

**Run with a real decision model.** The default configuration targets a local System One endpoint. One supported setup is a recent llama.cpp build with Liquid AI’s d1-2B weights. Start the server in its own terminal. The first launch downloads the weights. [Model card and serving instructions](https://huggingface.co/LiquidAI/d1-2B-GGUF#use-with-llamacpp)

```sh
llama-server -hf LiquidAI/d1-2B-GGUF:Q4_K_M --alias LiquidAI/d1-2B \
  --host 127.0.0.1 --port 18081 --no-ui --no-mmproj -np 1 \
  -c 8192 -b 8192 -ub 8192
```

Run the job in a second terminal.

```sh
cargo run --locked -- run examples/source-inventory.json --id inventory-1
cargo run --locked -- queue --id inventory-1
```

Look at `merged_output` for accepted work, `queue_depth` for items awaiting review and `stages.judge.models` for the protocol and model behind the judgments. An uncertain score can send a faithfully copied notice to review. Use a fresh ID for each new run. Commands default to `./swarm.sqlite` and accept `--db PATH` for a different ledger. With the model server running, you can reproduce the lunch-menu test using `cargo test --locked --test decision_model -- --ignored --nocapture`.

**Run completely offline after building.** With `jq` installed, explicitly select test decisions. This exercises routing, extraction, gating and replay on fixed rules.

```sh
jq '.config.models.decision = {
      protocol:"fixture", id:"fixture-decider", family:"fixture-judge"
    }' examples/source-inventory.json > target/fixture-inventory.json
cargo run --locked -- run target/fixture-inventory.json --id fixture-1
cargo run --locked -- replay --id fixture-1
```

The fixture accepts three notices. The replay reconstructs the report from the ledger without calling a model.

## Bring your own decision model

The shared contract is **a probability for every allowed answer to the current question**. Model IDs and family names are configurable. A provider can serve all five roles, or a specialized classifier can handle just one. The router’s labels change with the worker roster. A fixed-label classifier is suitable for a role whose labels it covers.

| Role | Allowed choices |
| --- | --- |
| `separability` | `independent`, `shared_interface`, `coupled` |
| `router` | Each registered worker type, plus `already_claimed` and `no_suitable_worker` |
| `consistency` | `consistent`, `contradicts`, `unrelated` |
| `judge` and optional `same_family_judge` | `acceptable`, `flawed` |
| `goal` | `advances_goal`, `neutral`, `works_against_goal` |

Set `config.models.decision` once for the five primary decision roles. Per-stage entries take precedence. The following job fragment uses illustrative service addresses. The gate is a Rust rule and the extractor has its own structured-output contract.

```json
{
  "config": {
    "models": {
      "decision": {
        "protocol": "system_one",
        "id": "my-decider",
        "family": "my-decision-family",
        "endpoint": "http://localhost:8080/v1/systemone"
      },
      "judge": {
        "protocol": "harness",
        "id": "quality-classifier",
        "family": "independent-judge-family",
        "endpoint": "http://localhost:8090/infer"
      }
    }
  }
}
```

**Native System One.** The harness posts the model ID, stage-specific state and a named `choice` question with criteria for each label. It reads the distribution from `answers.<stage>.probabilities`. The selected `choice` must belong to the label set and have maximal probability. Any endpoint implementing this contract can serve the role. [System One API](https://docs.typesafe.ai/api/system-one) · [Rust request and response mapping](src/decision.rs)

For example, this minimal native exchange asks a quality judge to score one copy task. The model name and numbers illustrate the wire format.

```json
{
  "model": "my-decider",
  "state": {"assignment": "Copy the notice", "acceptance_criteria": ["Copy exactly"], "source": "Due Friday", "output": "Due Friday"},
  "questions": {
    "judge": {
      "type": "choice",
      "instructions": "Does the output satisfy the assignment and its acceptance criteria?",
      "criteria": {"acceptable": "Meets all criteria", "flawed": "Misses at least one criterion"}
    }
  }
}
```

```json
{
  "model": "my-decider",
  "answers": {
    "judge": {"type": "choice", "choice": "acceptable", "probabilities": {"acceptable": 0.98, "flawed": 0.02}}
  }
}
```

**Custom HTTP adapter.** To use a provider SDK, an embedded classifier or an inference server with another wire format, expose a JSON endpoint with `protocol: "harness"`. The harness posts `model`, `stage` and `input`. Here is a consistency request with two decisions about a calendar convention.

```json
{
  "model": "my-consistency-model",
  "stage": "consistency",
  "input": {
    "prior": {"topic": "Date format", "statement": "Publish dates as YYYY-MM-DD."},
    "proposed": {"topic": "Date notation", "statement": "Publish dates as MM/DD/YYYY."},
    "labels": ["consistent", "contradicts", "unrelated"],
    "rubric": null
  }
}
```

Use the supplied labels when translating your model’s output. For example, the adapter could return this distribution.

```json
{
  "labels": {"consistent": 0.03, "contradicts": 0.96, "unrelated": 0.01}
}
```

If your classifier exposes **multiclass logits**, the adapter can return them directly. The following is an alternative response to the same request.

```json
{
  "model": "my-consistency-model-v2",
  "logits": {"consistent": -1.5, "contradicts": 2.0, "unrelated": -2.0}
}
```

Supply exactly one map, `labels` or `logits`, keyed by **all** requested labels. Probabilities must be finite, in `[0, 1]`, and sum to one within `0.000001`. Multiclass logits can be any finite numbers. The harness converts them to probabilities with a numerically stable softmax before gating. Include the optional `model` field to identify the served revision. Inputs can include task criteria, the goal, earlier decisions or open claims, depending on the stage. A top-label-only API needs access to the underlying class scores to meet this contract. [Transport and validation](src/model.rs)

**Two models exercised live.** Both Liquid AI’s d1-2B Q4_K_M and SupersonicLabs’ Julia-1 Q8_0 served the five primary roles on the same inventory workload. The Julia run completed 13 native decision calls. It also assigned a 96.5% contradiction probability to two compatible commitments about separate subjects. Changing models can change what gets through a gate even when the inputs and thresholds are identical. [d1-2B model card](https://huggingface.co/LiquidAI/d1-2B-GGUF) · [Julia-1 model card](https://huggingface.co/ggml-org/Julia-1-GGUF)

To repeat the model swap, start the second server in its own terminal.

```sh
llama-server -hf ggml-org/Julia-1-GGUF:Q8_0 --alias SupersonicLabs/Julia-1 \
  --host 127.0.0.1 --port 18082 --no-ui --no-mmproj -np 1 \
  -c 2048 -b 2048 -ub 2048
```

Point the same job at the second endpoint and compare the reports.

```sh
jq '.config.version = "inventory-julia-1" | .config.models.decision = {
      protocol:"system_one", id:"SupersonicLabs/Julia-1", family:"Julia",
      endpoint:"http://127.0.0.1:18082/v1/systemone"
    }' examples/source-inventory.json > target/julia-inventory.json
cargo run --locked -- run target/julia-inventory.json --id inventory-julia-1
cargo run --locked -- compare --baseline inventory-1 --id inventory-julia-1
```

Configure a fallback under `config.fallbacks.<stage>` as a full model entry. Supported endpoints use HTTP or HTTPS and can receive a bearer token from the environment variable named by `api_key_env`. The request/response size limit is 4 MiB each. A hosted endpoint receives the evidence for that call. The local ledger retains inputs, outputs and reviewer decisions.

## Run your own workers

A job contains a goal, a map of worker types and an optional task plan. Each task has a unique ID, a description, acceptance criteria and any prerequisites in `depends_on`. The harness validates the dependency graph. For shared conventions, define IDs and contract text in the top-level `interface_contracts` map and reference those IDs on tasks. If you omit the task plan, configure an orchestrator that can produce one.

The examples use fixture workers. To connect a generative worker, set the worker entry’s `protocol` to `harness` and provide its model ID, family and endpoint. Generative and extraction stages use the same POST envelope with different response contracts.

| Stage | JSON response |
| --- | --- |
| `orchestrator` | An array of tasks with IDs, descriptions, criteria and dependencies |
| `worker` | A string containing the output, or an object containing `output` and an `override_request` with the prior `decision_id` and a `reason` |
| `interface` | A string containing the shared interface contract |
| `extractor` | An object with `summary`, `decisions`, `ruled_out`, `open_questions`, `needs_from_others` and `artifact_refs`. Extracted values must quote the worker output. The summary limit is 500 characters. Missing information can be null. |

Set `concurrency` for worker parallelism and `lease_ms` for task ownership. `retry_budget`, `queue_depth` and `bounce_limit` bound retry work and review pressure. `wall_ms` includes time waiting for review. `cost_ceiling` limits declared cost units reserved per call, including failed calls. Use your provider’s billing data to convert units into currency.

## Review a conflict

Run the [conflicting-notices example](examples/conflicting-notices.json) to see what happens when two sources prescribe different date formats.

```sh
cargo run --locked -- run examples/conflicting-notices.json --id notices-1
cargo run --locked -- queue --id notices-1
```

Review the source, output and decision history on the queued item. An early notice can enter review on quality or goal grounds before the later notice becomes eligible. Use the IDs from your own queue.

```sh
cargo run --locked -- review REVIEW_ID accept --reason 'Verified against the source' --id notices-1
cargo run --locked -- resume --id notices-1
```

`accept` approves an eligible output. `reject` sends the affected work for replanning. An unresolved conflict with a binding decision requires `override`, the prior commitment’s ID in `--override-id`, and a reason. Each review outcome is appended to the ledger. Use `events` to inspect source evidence, probabilities and decisions, and `replay` to reconstruct the report offline.

## Measure whether the checks pay for themselves

The separability, routing, extraction, consistency, judging, goal and gate stages support `off`, `shadow` or `enforce` under `config.modes`. The optional `same_family_judge` supports `off` and `shadow` and is configured separately. Run an independent judge and a same-family comparator with the same rubric. Have a human adjudicate a sample of their disagreements to learn which model was right. A declared family difference establishes the configuration. Its value depends on those outcomes.

Use the same workload and workers for a baseline and a candidate configuration. For a worker-only baseline within the harness, turn off separability, routing decisions, extraction, consistency, judging, goal scoring and the gate, and set `audit_rate` to zero. That baseline still includes scheduling and ledger writes. In a candidate run, start with a single check in shadow and sample passed work for review. A shadow stage records its recommendation. Other enforced stages continue to act.

A reviewer can attach a classifier label with `--label DECISION_RECORD_ID=LABEL` during review, or use the standalone `label` command after inspecting the evidence. The review outcome and the true class for a particular prediction are recorded separately.

```sh
cargo run --locked -- label DECISION_RECORD_ID acceptable --reason 'Verified all acceptance criteria' --id candidate-1
cargo run --locked -- calibration --id candidate-1
cargo run --locked -- compare --baseline baseline-1 --id candidate-1
```

`calibration` reports accuracy, per-label recall and reliability by confidence band for explicitly labeled predictions. `compare` reports observed differences in retries, escalations, model latency, cost share, audited false passes and judge disagreement. A rate with no observations appears as `null`. Use those measurements to choose thresholds for the workload. For example, with `thresholds.judge` set to `{"pass":0.9,"escalate":0.4}`, an acceptable score of 0.9 or higher clears the judge, a score below 0.4 sends the item to review, and scores in between allow repair while the retry budget lasts.

Automated tests exercise concurrent worker claims, lease expiry, review overrides, dependency invalidation, budget limits and recovery after process death. The live model test exercises one semantic handoff. End-to-end accuracy, reviewer time saved and model spend are workload measurements. [Workflow tests](tests/workflows.rs) · [Limit and recovery tests](tests/limits.rs)
