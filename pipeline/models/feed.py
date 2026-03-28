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
