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
