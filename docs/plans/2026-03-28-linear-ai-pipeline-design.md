# Linear AI Software Factory Pipeline — Design Document

**Date:** 2026-03-28
**Status:** Approved

---

## 1. Overview

A local-first, autonomous software production pipeline. The user installs it on their own machine. The system uses the user's existing Claude Code CLI as its AI engine, runs on a cron schedule, and processes Linear/Azure DevOps work items from start to finish — automatically.

The core principle: **no long-running agents, no state inside steps, no loops**. Each pipeline run is a fresh, linear execution that reads state from MongoDB and writes it back.

---

## 2. Execution Model

### Stateless Step Execution

Every step is:
- A `.prompt.txt` file defining role, input schema, and output schema
- Invoked via `echo <input_json> | claude -p "$(cat steps/<step>.prompt.txt)"`
- Completely stateless — all context comes from the JSON input
- Returns raw JSON on stdout

The pipeline runner (`main.py`) is the only orchestrator. It sequences the steps, manages I/O, and owns all side effects.

### Pipeline Trigger

Triggered by OS cron — no Python scheduler dependency:
```
*/30 * * * * cd /path/to/pipeline && python main.py
```

Each execution is a complete pipeline run: fetch → process → persist.

---

## 3. Pipeline Flow (Strict Order)

```
1. CEO Step         — vision, success criteria, priority
2. PO Step          — user stories, acceptance criteria, scope
3. Planning Step    — task breakdown, tech stack
4. Development Step — code changes, branch, PR (via GitHub API)
5. QA Step          — test results, pass/fail verdict
6. Sync Step        — finalize Azure DevOps + GitHub + memory
```

No branching. No loops. No skipping.

### Work Item Priority (Development Step)

```python
items = (
    get_by_status("failed") +
    get_by_status("in_progress") +
    get_by_status("todo")
)
```

Failed items are always processed first. This is enforced in `main.py`, not in the prompt.

### QA Failure Handling

- QA fails → mark work item `failed` → write memory entry → continue pipeline
- DO NOT retry in same run
- Next run picks up `failed` items automatically (fail-first strategy above)

---

## 4. System Components

### 4.1 Pipeline Runner (`pipeline/main.py`)

Single flat script responsible for:
- Generating a `run_id` (UUID) for the current execution
- Fetching work items from Azure DevOps
- Loading `pipeline_state` from MongoDB
- Iterating steps in order
- Building input JSON for each step
- Calling Claude CLI subprocess
- Cleaning and parsing JSON output (with 1x retry on parse failure)
- Writing output back to MongoDB and Azure DevOps/GitHub
- Writing events to the `feed` collection

### 4.2 Step Prompts (`pipeline/steps/`)

| File | Role | Key Output Fields |
|------|------|-------------------|
| `ceo.prompt.txt` | Strategic vision | `vision`, `success_criteria`, `priority` |
| `po.prompt.txt` | Product scope | `user_stories[]`, `acceptance_criteria[]`, `scope_boundaries` |
| `planning.prompt.txt` | Technical plan | `tasks[]`, `tech_stack`, `estimates` |
| `development.prompt.txt` | Code implementation | `files_changed[]`, `branch_name`, `pr_description`, `github_actions[]` |
| `qa.prompt.txt` | Quality assessment | `passed: bool`, `test_results[]`, `issues[]` |

Each prompt follows this contract:
```
INPUT:  JSON object on stdin
OUTPUT: Raw JSON object on stdout
        - First character must be {
        - Last character must be }
        - No markdown, no explanation, no code fences
```

### 4.3 Services (`pipeline/services/`)

| Service | Implementation | Upgrade Path |
|---------|---------------|--------------|
| `github_service.py` | Real GitHub API (PyGithub) | — |
| `azure_devops_service.py` | Real Azure DevOps SDK | — |
| `mongodb_service.py` | pymongo | — |

**Initial setup is manual** (user creates project/repo). The system takes over from branch creation onwards. A future `setup` step will automate project/repo creation for new products.

### 4.4 JSON Parsing Strategy

Claude CLI does not guarantee structured output. Handling:
```
1. Prompt constraint: "Return ONLY raw JSON. First char {, last char }."
2. Strip markdown fences if present (```json ... ```)
3. Extract substring from first { to last }
4. json.loads() → success
5. On failure: retry once with "your previous response was not valid JSON"
6. Second failure: mark step as failed, write feed event, continue
```

---

## 5. MongoDB Schema

### `pipeline_state`
```json
{
  "work_item_id": "WI-123",
  "status": "todo | in_progress | done | failed",
  "retry_count": 0,
  "last_run_at": "2026-03-28T10:00:00Z",
  "current_step": "development",
  "step_outputs": {
    "ceo": {},
    "po": {},
    "planning": {},
    "development": {},
    "qa": {}
  }
}
```

### `memory`
```json
{
  "type": "fail_pattern | fix_pattern",
  "context": "QA failed: missing unit tests for auth module",
  "solution": "Add pytest fixtures for auth endpoints",
  "created_at": "2026-03-28T10:00:00Z"
}
```

### `feed`
```json
{
  "run_id": "abc-123-uuid",
  "work_item_id": "WI-123",
  "step": "qa",
  "event": "step_failed",
  "message": "QA failed: 3 acceptance criteria not met",
  "level": "error | warn | info",
  "timestamp": "2026-03-28T10:05:00Z"
}
```

---

## 6. Data Flow

```
cron trigger
    │
    ▼
main.py — generates run_id
    │
    ├── AzureDevOpsService.get_work_items()
    ├── MongoDB.get_pipeline_state() [failed → in_progress → todo]
    │
    └── for each work_item:
          │
          ├── [CEO step]
          │     input:  work_item + memory patterns
          │     output: → step_outputs["ceo"]
          │     feed:   event written
          │
          ├── [PO step]
          │     input:  work_item + step_outputs["ceo"]
          │     output: → step_outputs["po"]
          │
          ├── [Planning step]
          │     input:  step_outputs["ceo"] + step_outputs["po"]
          │     output: → step_outputs["planning"]
          │
          ├── [Development step]
          │     input:  step_outputs["planning"] + memory
          │     output: → step_outputs["development"]
          │     side:   GitHubService.create_branch() + create_pr()
          │
          ├── [QA step]
          │     input:  step_outputs["development"] + step_outputs["po"]
          │     output: → step_outputs["qa"]
          │     if fail: status=failed, memory entry written
          │
          └── [Sync step] (only if QA passed)
                input:  all step_outputs
                side:   AzureDevOpsService.update_work_item(done)
                        GitHubService.merge_pr()
                        memory entry written (fix_pattern)
                status: → done
```

---

## 7. Project Structure

```
/pipeline
    main.py
    steps/
        ceo.prompt.txt
        po.prompt.txt
        planning.prompt.txt
        development.prompt.txt
        qa.prompt.txt
    services/
        github_service.py
        azure_devops_service.py
        mongodb_service.py
    models/
        pipeline_state.py
        memory.py
        feed.py

/docs
    architecture.md
    plans/
        2026-03-28-linear-ai-pipeline-design.md

.env.example
requirements.txt
```

---

## 8. Phased Roadmap

| Phase | Scope |
|-------|-------|
| **MVP (now)** | Pipeline runner + step prompts + real GitHub + real Azure DevOps (manual setup) + MongoDB + feed logging |
| **Phase 2** | Automated repo/project creation (new `setup` step) |
| **Phase 3** | NextJS monitoring UI — Twitter-like feed from `feed` collection |
| **Phase 4** | Scheduler dashboard, run history, memory management UI |

---

## 9. Constraints & Non-Goals

- NO agent classes
- NO retry logic inside steps
- NO loops inside steps
- NO UI in MVP
- NO Python scheduler dependency (use OS cron)
- NO shared mutable state between steps (MongoDB is the only state store)
