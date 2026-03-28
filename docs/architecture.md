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
