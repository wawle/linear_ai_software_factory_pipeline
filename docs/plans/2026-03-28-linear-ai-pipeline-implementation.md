# Linear AI Software Factory Pipeline — Implementation Plan

> **For Claude:** REQUIRED SUB-SKILL: Use superpowers:executing-plans to implement this plan task-by-task.

**Goal:** Build a stateless, cron-driven Python pipeline that processes Azure DevOps work items through 6 ordered AI steps using Claude Code CLI, persisting state in MongoDB and executing real GitHub/Azure DevOps operations.

**Architecture:** Single `main.py` orchestrator iterates steps in strict order (CEO→PO→Planning→Development→QA→Sync), calling `claude -p` subprocess per step with JSON stdin/stdout. All state lives in MongoDB (`pipeline_state`, `memory`, `feed`). Failed items are always prioritized on next run.

**Tech Stack:** Python 3.11+, pymongo, PyGithub, azure-devops SDK, python-dotenv, uuid, subprocess

---

## Task 1: Project Scaffold

**Files:**
- Create: `pipeline/main.py`
- Create: `pipeline/steps/.gitkeep`
- Create: `pipeline/services/.gitkeep`
- Create: `pipeline/models/.gitkeep`
- Create: `.env.example`
- Create: `requirements.txt`
- Create: `docs/architecture.md`

**Step 1: Create directory structure**

```bash
mkdir -p pipeline/steps pipeline/services pipeline/models docs/plans
touch pipeline/steps/.gitkeep pipeline/services/.gitkeep pipeline/models/.gitkeep
```

**Step 2: Create `requirements.txt`**

```
pymongo==4.7.2
PyGithub==2.3.0
azure-devops==7.1.0b4
msrest==0.7.1
python-dotenv==1.0.1
```

**Step 3: Create `.env.example`**

```ini
# MongoDB
MONGODB_URI=mongodb://localhost:27017
MONGODB_DB=linear_pipeline

# GitHub
GITHUB_TOKEN=ghp_your_token_here
GITHUB_ORG=your-org-or-username

# Azure DevOps
AZURE_DEVOPS_ORG_URL=https://dev.azure.com/your-org
AZURE_DEVOPS_PAT=your_personal_access_token
AZURE_DEVOPS_PROJECT=your-project-name

# Pipeline
PIPELINE_SCHEDULE_MINUTES=30
```

**Step 4: Commit**

```bash
git init
git add .
git commit -m "chore: initial project scaffold"
```

---

## Task 2: MongoDB Models

**Files:**
- Create: `pipeline/models/pipeline_state.py`
- Create: `pipeline/models/memory.py`
- Create: `pipeline/models/feed.py`

**Step 1: Create `pipeline/models/pipeline_state.py`**

```python
from datetime import datetime, timezone
from typing import Literal

STATUS = Literal["todo", "in_progress", "done", "failed"]
STEPS = ["ceo", "po", "planning", "development", "qa", "sync"]


def new_pipeline_state(work_item_id: str) -> dict:
    return {
        "work_item_id": work_item_id,
        "status": "todo",
        "retry_count": 0,
        "last_run_at": None,
        "current_step": None,
        "step_outputs": {},
    }


def update_step_output(state: dict, step: str, output: dict) -> dict:
    state["step_outputs"][step] = output
    state["current_step"] = step
    state["last_run_at"] = datetime.now(timezone.utc).isoformat()
    return state
```

**Step 2: Create `pipeline/models/memory.py`**

```python
from datetime import datetime, timezone
from typing import Literal


def new_memory_entry(
    entry_type: Literal["fail_pattern", "fix_pattern"],
    context: str,
    solution: str,
) -> dict:
    return {
        "type": entry_type,
        "context": context,
        "solution": solution,
        "created_at": datetime.now(timezone.utc).isoformat(),
    }
```

**Step 3: Create `pipeline/models/feed.py`**

```python
from datetime import datetime, timezone
from typing import Literal


def new_feed_event(
    run_id: str,
    work_item_id: str,
    step: str,
    event: str,
    message: str,
    level: Literal["info", "warn", "error"] = "info",
) -> dict:
    return {
        "run_id": run_id,
        "work_item_id": work_item_id,
        "step": step,
        "event": event,
        "message": message,
        "level": level,
        "timestamp": datetime.now(timezone.utc).isoformat(),
    }
```

**Step 4: Commit**

```bash
git add pipeline/models/
git commit -m "feat: add MongoDB document models"
```

---

## Task 3: MongoDB Service

**Files:**
- Create: `pipeline/services/mongodb_service.py`

**Step 1: Write the failing test**

```python
# tests/test_mongodb_service.py
from unittest.mock import MagicMock, patch
from pipeline.services.mongodb_service import MongoDBService


def test_get_work_items_by_priority_order():
    svc = MongoDBService.__new__(MongoDBService)
    svc.pipeline_state = MagicMock()
    svc.pipeline_state.find.side_effect = lambda q, **kw: iter([
        {"work_item_id": f"{q['status']}-1", "status": q["status"]}
    ])
    result = svc.get_work_items_by_priority()
    statuses = [r["status"] for r in result]
    assert statuses == ["failed", "in_progress", "todo"]
```

**Step 2: Run test to verify it fails**

```bash
python -m pytest tests/test_mongodb_service.py -v
```
Expected: FAIL — `MongoDBService` not found.

**Step 3: Create `pipeline/services/mongodb_service.py`**

```python
import os
from pymongo import MongoClient
from pipeline.models.pipeline_state import new_pipeline_state
from pipeline.models.memory import new_memory_entry
from pipeline.models.feed import new_feed_event


class MongoDBService:
    def __init__(self):
        client = MongoClient(os.environ["MONGODB_URI"])
        db = client[os.environ["MONGODB_DB"]]
        self.pipeline_state = db["pipeline_state"]
        self.memory = db["memory"]
        self.feed = db["feed"]

    # --- pipeline_state ---

    def get_work_items_by_priority(self) -> list[dict]:
        result = []
        for status in ["failed", "in_progress", "todo"]:
            result.extend(list(self.pipeline_state.find({"status": status})))
        return result

    def upsert_pipeline_state(self, state: dict) -> None:
        self.pipeline_state.update_one(
            {"work_item_id": state["work_item_id"]},
            {"$set": state},
            upsert=True,
        )

    def get_state(self, work_item_id: str) -> dict | None:
        return self.pipeline_state.find_one({"work_item_id": work_item_id})

    def ensure_state_exists(self, work_item_id: str) -> dict:
        state = self.get_state(work_item_id)
        if not state:
            state = new_pipeline_state(work_item_id)
            self.upsert_pipeline_state(state)
        return state

    # --- memory ---

    def get_recent_memory(self, limit: int = 10) -> list[dict]:
        return list(
            self.memory.find({}, {"_id": 0})
            .sort("created_at", -1)
            .limit(limit)
        )

    def save_memory(self, entry_type: str, context: str, solution: str) -> None:
        entry = new_memory_entry(entry_type, context, solution)
        self.memory.insert_one(entry)

    # --- feed ---

    def write_feed_event(
        self,
        run_id: str,
        work_item_id: str,
        step: str,
        event: str,
        message: str,
        level: str = "info",
    ) -> None:
        event_doc = new_feed_event(run_id, work_item_id, step, event, message, level)
        self.feed.insert_one(event_doc)
```

**Step 4: Run test to verify it passes**

```bash
python -m pytest tests/test_mongodb_service.py -v
```
Expected: PASS

**Step 5: Commit**

```bash
git add pipeline/services/mongodb_service.py tests/
git commit -m "feat: add MongoDB service with priority ordering"
```

---

## Task 4: GitHub Service

**Files:**
- Create: `pipeline/services/github_service.py`

**Step 1: Create `pipeline/services/github_service.py`**

```python
import os
from github import Github, GithubException


class GitHubService:
    def __init__(self):
        self.client = Github(os.environ["GITHUB_TOKEN"])
        self.org = os.environ["GITHUB_ORG"]

    def create_branch(self, repo_name: str, branch_name: str, base: str = "main") -> dict:
        repo = self.client.get_repo(f"{self.org}/{repo_name}")
        base_sha = repo.get_branch(base).commit.sha
        repo.create_git_ref(ref=f"refs/heads/{branch_name}", sha=base_sha)
        return {"repo": repo_name, "branch": branch_name, "base": base}

    def create_pr(
        self,
        repo_name: str,
        title: str,
        body: str,
        head: str,
        base: str = "main",
    ) -> dict:
        repo = self.client.get_repo(f"{self.org}/{repo_name}")
        pr = repo.create_pull(title=title, body=body, head=head, base=base)
        return {"pr_number": pr.number, "pr_url": pr.html_url, "title": title}

    def merge_pr(self, repo_name: str, pr_number: int) -> dict:
        repo = self.client.get_repo(f"{self.org}/{repo_name}")
        pr = repo.get_pull(pr_number)
        result = pr.merge(merge_method="squash")
        return {"merged": result.merged, "sha": result.sha}

    def create_repo(self, repo_name: str, description: str = "") -> dict:
        org = self.client.get_organization(self.org)
        repo = org.create_repo(
            name=repo_name,
            description=description,
            private=True,
            auto_init=True,
        )
        return {"repo_name": repo.name, "clone_url": repo.clone_url}
```

**Step 2: Commit**

```bash
git add pipeline/services/github_service.py
git commit -m "feat: add GitHub service (branches, PRs, merge)"
```

---

## Task 5: Azure DevOps Service

**Files:**
- Create: `pipeline/services/azure_devops_service.py`

**Step 1: Create `pipeline/services/azure_devops_service.py`**

```python
import os
from azure.devops.connection import Connection
from msrest.authentication import BasicAuthentication


class AzureDevOpsService:
    def __init__(self):
        credentials = BasicAuthentication("", os.environ["AZURE_DEVOPS_PAT"])
        connection = Connection(
            base_url=os.environ["AZURE_DEVOPS_ORG_URL"],
            creds=credentials,
        )
        self.wit_client = connection.clients.get_work_item_tracking_client()
        self.project = os.environ["AZURE_DEVOPS_PROJECT"]

    def get_work_items(self, states: list[str] | None = None) -> list[dict]:
        state_filter = ""
        if states:
            quoted = ", ".join(f'"{s}"' for s in states)
            state_filter = f"AND [System.State] IN ({quoted})"

        wiql = {
            "query": f"""
                SELECT [System.Id], [System.Title], [System.Description], [System.State]
                FROM WorkItems
                WHERE [System.TeamProject] = '{self.project}'
                {state_filter}
                ORDER BY [System.CreatedDate] ASC
            """
        }
        result = self.wit_client.query_by_wiql(wiql)
        if not result.work_items:
            return []

        ids = [wi.id for wi in result.work_items]
        items = self.wit_client.get_work_items(ids=ids, fields=[
            "System.Id",
            "System.Title",
            "System.Description",
            "System.State",
        ])
        return [
            {
                "id": str(item.id),
                "title": item.fields.get("System.Title", ""),
                "description": item.fields.get("System.Description", ""),
                "state": item.fields.get("System.State", ""),
            }
            for item in items
        ]

    def create_work_item(self, title: str, description: str, work_item_type: str = "Task") -> dict:
        from azure.devops.v7_1.work_item_tracking.models import JsonPatchOperation
        patch_document = [
            JsonPatchOperation(op="add", path="/fields/System.Title", value=title),
            JsonPatchOperation(op="add", path="/fields/System.Description", value=description),
        ]
        item = self.wit_client.create_work_item(
            document=patch_document,
            project=self.project,
            type=work_item_type,
        )
        return {"id": str(item.id), "title": title}

    def update_work_item(self, work_item_id: str, state: str, comment: str = "") -> dict:
        from azure.devops.v7_1.work_item_tracking.models import JsonPatchOperation
        patch_document = [
            JsonPatchOperation(op="add", path="/fields/System.State", value=state),
        ]
        if comment:
            patch_document.append(
                JsonPatchOperation(op="add", path="/fields/System.History", value=comment)
            )
        item = self.wit_client.update_work_item(
            document=patch_document,
            id=int(work_item_id),
            project=self.project,
        )
        return {"id": str(item.id), "state": state}
```

**Step 2: Commit**

```bash
git add pipeline/services/azure_devops_service.py
git commit -m "feat: add Azure DevOps service (WIQL, create, update)"
```

---

## Task 6: Step Prompts

**Files:**
- Create: `pipeline/steps/ceo.prompt.txt`
- Create: `pipeline/steps/po.prompt.txt`
- Create: `pipeline/steps/planning.prompt.txt`
- Create: `pipeline/steps/development.prompt.txt`
- Create: `pipeline/steps/qa.prompt.txt`

**Step 1: Create `pipeline/steps/ceo.prompt.txt`**

```
You are the CEO of a software company. You receive a work item and define the strategic vision for it.

INPUT: A JSON object with fields:
- work_item_id: string
- title: string
- description: string
- memory_patterns: array of {type, context, solution}

YOUR TASK:
Analyze the work item and produce a clear strategic vision.

OUTPUT RULES:
- Return ONLY a raw JSON object
- First character must be {
- Last character must be }
- No markdown, no code fences, no explanation

OUTPUT SCHEMA:
{
  "vision": "string — one paragraph strategic vision",
  "success_criteria": ["string", "string"],
  "priority": "high | medium | low",
  "risks": ["string"],
  "notes": "string — any important strategic notes"
}
```

**Step 2: Create `pipeline/steps/po.prompt.txt`**

```
You are a Product Owner. You receive the CEO vision and work item to define the product scope.

INPUT: A JSON object with fields:
- work_item_id: string
- title: string
- description: string
- ceo_output: {vision, success_criteria, priority, risks, notes}

YOUR TASK:
Break the vision into actionable user stories with clear acceptance criteria.

OUTPUT RULES:
- Return ONLY a raw JSON object
- First character must be {
- Last character must be }
- No markdown, no code fences, no explanation

OUTPUT SCHEMA:
{
  "user_stories": [
    {
      "id": "US-1",
      "title": "string",
      "as_a": "string",
      "i_want": "string",
      "so_that": "string"
    }
  ],
  "acceptance_criteria": [
    {
      "story_id": "US-1",
      "criteria": ["string", "string"]
    }
  ],
  "scope_boundaries": {
    "in_scope": ["string"],
    "out_of_scope": ["string"]
  }
}
```

**Step 3: Create `pipeline/steps/planning.prompt.txt`**

```
You are a Senior Technical Lead. You receive user stories and produce a detailed implementation plan.

INPUT: A JSON object with fields:
- work_item_id: string
- ceo_output: object
- po_output: {user_stories, acceptance_criteria, scope_boundaries}
- memory_patterns: array of {type, context, solution}

YOUR TASK:
Create a concrete technical implementation plan with tasks, tech stack, and estimates.

OUTPUT RULES:
- Return ONLY a raw JSON object
- First character must be {
- Last character must be }
- No markdown, no code fences, no explanation

OUTPUT SCHEMA:
{
  "tech_stack": ["string"],
  "tasks": [
    {
      "id": "T-1",
      "title": "string",
      "description": "string",
      "files_to_create": ["string"],
      "files_to_modify": ["string"],
      "estimate_hours": 1
    }
  ],
  "repo_name": "string — kebab-case repo name",
  "branch_name": "string — feature/work-item-id-short-description",
  "architecture_notes": "string"
}
```

**Step 4: Create `pipeline/steps/development.prompt.txt`**

```
You are a Senior Software Engineer. You receive a technical plan and implement the solution.

INPUT: A JSON object with fields:
- work_item_id: string
- planning_output: {tech_stack, tasks, repo_name, branch_name, architecture_notes}
- memory_patterns: array of {type, context, solution}

YOUR TASK:
Implement the solution. Produce the file contents and GitHub actions to execute.
Apply lessons from memory_patterns to avoid known failure patterns.

OUTPUT RULES:
- Return ONLY a raw JSON object
- First character must be {
- Last character must be }
- No markdown, no code fences, no explanation
- Escape all newlines in file content as \\n

OUTPUT SCHEMA:
{
  "files_changed": [
    {
      "path": "string — relative file path",
      "content": "string — full file content with \\n for newlines",
      "action": "create | modify"
    }
  ],
  "github_actions": [
    {
      "action": "create_branch | create_pr",
      "repo_name": "string",
      "branch_name": "string",
      "pr_title": "string",
      "pr_description": "string",
      "base_branch": "main"
    }
  ],
  "summary": "string — what was implemented",
  "test_instructions": "string — how to verify this works"
}
```

**Step 5: Create `pipeline/steps/qa.prompt.txt`**

```
You are a QA Engineer. You review the development output against acceptance criteria.

INPUT: A JSON object with fields:
- work_item_id: string
- po_output: {user_stories, acceptance_criteria, scope_boundaries}
- development_output: {files_changed, summary, test_instructions}

YOUR TASK:
Evaluate whether the implementation satisfies all acceptance criteria.
Be strict — partial implementations fail QA.

OUTPUT RULES:
- Return ONLY a raw JSON object
- First character must be {
- Last character must be }
- No markdown, no code fences, no explanation

OUTPUT SCHEMA:
{
  "passed": true,
  "test_results": [
    {
      "criteria_id": "US-1",
      "criteria": "string",
      "result": "pass | fail",
      "reason": "string"
    }
  ],
  "issues": ["string — description of each issue found"],
  "qa_summary": "string — overall assessment",
  "fail_pattern": "string | null — if failed, describe the pattern for memory"
}
```

**Step 6: Commit**

```bash
git add pipeline/steps/
git commit -m "feat: add all 5 step prompt files"
```

---

## Task 7: Claude CLI Executor

**Files:**
- Create: `pipeline/services/claude_executor.py`

**Step 1: Write the failing test**

```python
# tests/test_claude_executor.py
from unittest.mock import patch, MagicMock
from pipeline.services.claude_executor import run_step


def test_run_step_returns_parsed_json():
    mock_result = MagicMock()
    mock_result.returncode = 0
    mock_result.stdout = '{"vision": "Build great software"}'
    mock_result.stderr = ""

    with patch("pipeline.services.claude_executor.subprocess.run", return_value=mock_result):
        result = run_step("ceo", {"work_item_id": "WI-1", "title": "Test"})

    assert result["vision"] == "Build great software"


def test_run_step_strips_markdown_fences():
    mock_result = MagicMock()
    mock_result.returncode = 0
    mock_result.stdout = '```json\n{"vision": "Clean output"}\n```'
    mock_result.stderr = ""

    with patch("pipeline.services.claude_executor.subprocess.run", return_value=mock_result):
        result = run_step("ceo", {"work_item_id": "WI-1", "title": "Test"})

    assert result["vision"] == "Clean output"
```

**Step 2: Run test to verify it fails**

```bash
python -m pytest tests/test_claude_executor.py -v
```
Expected: FAIL

**Step 3: Create `pipeline/services/claude_executor.py`**

```python
import json
import re
import subprocess
from pathlib import Path

STEPS_DIR = Path(__file__).parent.parent / "steps"
TIMEOUT_SECONDS = 120


def _load_prompt(step_name: str) -> str:
    prompt_file = STEPS_DIR / f"{step_name}.prompt.txt"
    return prompt_file.read_text(encoding="utf-8")


def _clean_json(raw: str) -> str:
    # Strip markdown code fences
    raw = re.sub(r"^```(?:json)?\s*", "", raw.strip(), flags=re.MULTILINE)
    raw = re.sub(r"```\s*$", "", raw.strip(), flags=re.MULTILINE)
    raw = raw.strip()

    # Extract from first { to last }
    start = raw.find("{")
    end = raw.rfind("}")
    if start != -1 and end != -1:
        return raw[start : end + 1]
    return raw


def run_step(step_name: str, input_data: dict, retry: bool = True) -> dict:
    prompt = _load_prompt(step_name)
    input_json = json.dumps(input_data, ensure_ascii=False)

    full_prompt = f"{prompt}\n\nINPUT JSON:\n{input_json}"

    result = subprocess.run(
        ["claude", "-p", full_prompt],
        capture_output=True,
        text=True,
        timeout=TIMEOUT_SECONDS,
    )

    if result.returncode != 0:
        raise RuntimeError(
            f"Claude CLI error on step '{step_name}': {result.stderr[:500]}"
        )

    raw = result.stdout.strip()
    cleaned = _clean_json(raw)

    try:
        return json.loads(cleaned)
    except json.JSONDecodeError as e:
        if retry:
            retry_prompt = (
                f"{prompt}\n\nINPUT JSON:\n{input_json}\n\n"
                "IMPORTANT: Your previous response was not valid JSON. "
                "Return ONLY a raw JSON object. No markdown. No explanation. "
                "First character must be {{ and last must be }}."
            )
            retry_result = subprocess.run(
                ["claude", "-p", retry_prompt],
                capture_output=True,
                text=True,
                timeout=TIMEOUT_SECONDS,
            )
            retry_cleaned = _clean_json(retry_result.stdout.strip())
            return json.loads(retry_cleaned)
        raise ValueError(
            f"Step '{step_name}' returned invalid JSON after retry: {e}"
        )
```

**Step 4: Run test to verify it passes**

```bash
python -m pytest tests/test_claude_executor.py -v
```
Expected: PASS

**Step 5: Commit**

```bash
git add pipeline/services/claude_executor.py tests/test_claude_executor.py
git commit -m "feat: add Claude CLI executor with JSON cleaning and 1x retry"
```

---

## Task 8: Pipeline Runner (`main.py`)

**Files:**
- Create: `pipeline/main.py`

**Step 1: Create `pipeline/main.py`**

```python
#!/usr/bin/env python3
"""
Linear AI Software Factory Pipeline
Stateless, step-based execution model.
Triggered via cron: */30 * * * * cd /path && python pipeline/main.py
"""

import os
import uuid
import sys
from datetime import datetime, timezone
from dotenv import load_dotenv

load_dotenv()

from pipeline.services.mongodb_service import MongoDBService
from pipeline.services.azure_devops_service import AzureDevOpsService
from pipeline.services.github_service import GitHubService
from pipeline.services.claude_executor import run_step


STEPS = ["ceo", "po", "planning", "development", "qa"]


def build_step_input(step: str, work_item: dict, state: dict, memory: list) -> dict:
    outputs = state.get("step_outputs", {})
    base = {
        "work_item_id": work_item["id"],
        "title": work_item["title"],
        "description": work_item.get("description", ""),
    }

    if step == "ceo":
        return {**base, "memory_patterns": memory}

    if step == "po":
        return {**base, "ceo_output": outputs.get("ceo", {})}

    if step == "planning":
        return {
            **base,
            "ceo_output": outputs.get("ceo", {}),
            "po_output": outputs.get("po", {}),
            "memory_patterns": memory,
        }

    if step == "development":
        return {
            **base,
            "planning_output": outputs.get("planning", {}),
            "memory_patterns": memory,
        }

    if step == "qa":
        return {
            **base,
            "po_output": outputs.get("po", {}),
            "development_output": outputs.get("development", {}),
        }

    return base


def execute_github_actions(github: GitHubService, actions: list[dict]) -> dict:
    results = {}
    for action in actions:
        act = action.get("action")
        repo = action.get("repo_name", "")
        if act == "create_branch":
            results["branch"] = github.create_branch(
                repo, action.get("branch_name", ""), action.get("base_branch", "main")
            )
        elif act == "create_pr":
            results["pr"] = github.create_pr(
                repo,
                action.get("pr_title", ""),
                action.get("pr_description", ""),
                action.get("branch_name", ""),
                action.get("base_branch", "main"),
            )
    return results


def run_pipeline():
    run_id = str(uuid.uuid4())
    print(f"[{datetime.now(timezone.utc).isoformat()}] Pipeline run started: {run_id}")

    db = MongoDBService()
    ado = AzureDevOpsService()
    github = GitHubService()

    # Fetch work items — failed first, then in_progress, then todo
    ado_items = ado.get_work_items(states=["Active", "New", "To Do"])
    ado_map = {item["id"]: item for item in ado_items}

    pipeline_items = db.get_work_items_by_priority()

    # Ensure new ADO items have pipeline state
    existing_ids = {item["work_item_id"] for item in pipeline_items}
    for item in ado_items:
        if item["id"] not in existing_ids:
            db.ensure_state_exists(item["id"])

    # Reload after potential inserts
    pipeline_items = db.get_work_items_by_priority()

    if not pipeline_items:
        print("No work items to process.")
        return

    memory = db.get_recent_memory(limit=10)

    for state in pipeline_items:
        work_item_id = state["work_item_id"]
        work_item = ado_map.get(work_item_id, {"id": work_item_id, "title": "", "description": ""})

        print(f"  Processing work item: {work_item_id} (status={state['status']})")
        db.write_feed_event(run_id, work_item_id, "pipeline", "run_started", f"Processing {work_item_id}", "info")

        state["status"] = "in_progress"
        db.upsert_pipeline_state(state)

        step_failed = False

        for step in STEPS:
            print(f"    Step: {step}")
            db.write_feed_event(run_id, work_item_id, step, "step_started", f"Running {step} step", "info")

            try:
                step_input = build_step_input(step, work_item, state, memory)
                output = run_step(step, step_input)

                state["step_outputs"][step] = output
                state["current_step"] = step
                db.upsert_pipeline_state(state)

                db.write_feed_event(run_id, work_item_id, step, "step_completed", f"{step} step completed", "info")

                # Development step: execute GitHub actions
                if step == "development":
                    gh_actions = output.get("github_actions", [])
                    if gh_actions:
                        gh_results = execute_github_actions(github, gh_actions)
                        state["step_outputs"]["github"] = gh_results
                        db.upsert_pipeline_state(state)

                # QA step: check pass/fail
                if step == "qa":
                    if not output.get("passed", False):
                        issues = output.get("issues", [])
                        fail_pattern = output.get("fail_pattern", "")
                        msg = f"QA failed: {'; '.join(issues)}"

                        db.write_feed_event(run_id, work_item_id, step, "qa_failed", msg, "error")

                        if fail_pattern:
                            db.save_memory("fail_pattern", fail_pattern, "Pending fix in next run")

                        state["status"] = "failed"
                        state["retry_count"] = state.get("retry_count", 0) + 1
                        db.upsert_pipeline_state(state)
                        ado.update_work_item(work_item_id, "Active", f"QA failed: {msg}")

                        step_failed = True
                        break

            except Exception as e:
                msg = f"Step '{step}' error: {str(e)[:300]}"
                print(f"    ERROR: {msg}")
                db.write_feed_event(run_id, work_item_id, step, "step_error", msg, "error")
                state["status"] = "failed"
                db.upsert_pipeline_state(state)
                step_failed = True
                break

        if not step_failed:
            # Sync: finalize
            print(f"    Step: sync")
            db.write_feed_event(run_id, work_item_id, "sync", "sync_started", "Syncing final state", "info")

            try:
                qa_output = state["step_outputs"].get("qa", {})
                fix_summary = state["step_outputs"].get("development", {}).get("summary", "")
                db.save_memory("fix_pattern", f"Work item {work_item_id} completed", fix_summary)

                pr_info = state["step_outputs"].get("github", {}).get("pr", {})
                if pr_info.get("pr_number"):
                    repo_name = state["step_outputs"].get("planning", {}).get("repo_name", "")
                    if repo_name:
                        github.merge_pr(repo_name, pr_info["pr_number"])

                ado.update_work_item(work_item_id, "Done", f"Pipeline completed. {fix_summary}")

                state["status"] = "done"
                db.upsert_pipeline_state(state)
                db.write_feed_event(run_id, work_item_id, "sync", "work_item_done", f"Work item {work_item_id} completed", "info")
                print(f"    Work item {work_item_id} DONE")

            except Exception as e:
                msg = f"Sync error: {str(e)[:300]}"
                print(f"    ERROR: {msg}")
                db.write_feed_event(run_id, work_item_id, "sync", "sync_error", msg, "error")
                state["status"] = "failed"
                db.upsert_pipeline_state(state)

    print(f"[{datetime.now(timezone.utc).isoformat()}] Pipeline run completed: {run_id}")


if __name__ == "__main__":
    run_pipeline()
```

**Step 2: Commit**

```bash
git add pipeline/main.py
git commit -m "feat: add pipeline runner with fail-first ordering and feed logging"
```

---

## Task 9: Architecture Document

**Files:**
- Create: `docs/architecture.md`

**Step 1: Create `docs/architecture.md`**

```markdown
# Linear AI Software Factory Pipeline — Architecture

## Overview

A local-first, cron-driven autonomous software pipeline. Each run processes Azure DevOps work items through 6 AI-powered steps using Claude Code CLI as the engine.

## Core Principles

- **Stateless steps** — no step holds state; all context comes from MongoDB
- **Linear execution** — steps run in strict order, no branching
- **Fail-first** — failed work items are prioritized in the next run
- **No retry in same run** — QA failure marks item failed; next run picks it up

## Pipeline Steps

| Step | Role | Key Output |
|------|------|-----------|
| CEO | Strategic vision | vision, success_criteria, priority |
| PO | Product scope | user_stories, acceptance_criteria |
| Planning | Technical plan | tasks, tech_stack, branch_name |
| Development | Implementation | files_changed, github_actions |
| QA | Quality gate | passed, issues, fail_pattern |
| Sync | Finalization | Merge PR, update ADO, write memory |

## Data Flow

```
cron → main.py
         │
         ├── AzureDevOps.get_work_items()
         ├── MongoDB.get_work_items_by_priority()  [failed → in_progress → todo]
         │
         └── for each item:
               CEO → PO → Planning → Development → QA → Sync
               Each step: stdin JSON → claude -p → stdout JSON → MongoDB
```

## MongoDB Collections

- **pipeline_state** — one document per work item. Tracks status, current step, all step outputs.
- **memory** — global pattern store. Captures fail/fix patterns to improve future runs.
- **feed** — chronological event log. One document per pipeline event, grouped by run_id.

## Failure Handling

1. QA fails → status=`failed`, fail_pattern saved to memory, ADO marked Active
2. Step error → status=`failed`, feed event written
3. Next run → failed items fetched first automatically
4. No retry logic inside any step — the pipeline always moves forward or stops

## External Integrations

- **GitHub** (PyGithub): branch creation, PR creation, PR merge
- **Azure DevOps** (azure-devops SDK): work item query, status update

## Cron Setup

```bash
*/30 * * * * cd /path/to/pipeline && /path/to/venv/bin/python pipeline/main.py >> /var/log/pipeline.log 2>&1
```
```

**Step 2: Commit**

```bash
git add docs/architecture.md
git commit -m "docs: add architecture document"
```

---

## Task 10: Wire Up & Smoke Test

**Step 1: Install dependencies**

```bash
python -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
```

**Step 2: Copy and configure `.env`**

```bash
cp .env.example .env
# Edit .env with real MongoDB URI, GitHub token, Azure DevOps PAT
```

**Step 3: Run unit tests**

```bash
python -m pytest tests/ -v
```
Expected: All tests PASS

**Step 4: Dry run (MongoDB only, no Claude)**

```bash
# Verify MongoDB connection and work item loading
python -c "
from dotenv import load_dotenv; load_dotenv()
from pipeline.services.mongodb_service import MongoDBService
db = MongoDBService()
print('MongoDB connected:', db.pipeline_state.count_documents({}), 'state docs')
"
```

**Step 5: Run pipeline**

```bash
python pipeline/main.py
```

**Step 6: Final commit**

```bash
git add .
git commit -m "feat: complete Linear AI Software Factory Pipeline MVP"
```

---

## Cron Setup (Post-MVP)

```bash
# Edit crontab
crontab -e

# Add line (every 30 minutes):
*/30 * * * * cd /path/to/linear_ai_software_factory_pipeline && /path/to/.venv/bin/python pipeline/main.py >> /tmp/pipeline.log 2>&1
```
