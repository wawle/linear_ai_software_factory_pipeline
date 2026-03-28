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
from pipeline.models.pipeline_state import update_step_output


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
    order = {"create_branch": 0, "create_pr": 1}
    sorted_actions = sorted(actions, key=lambda a: order.get(a.get("action", ""), 99))
    for action in sorted_actions:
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

                state = update_step_output(state, step, output)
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
