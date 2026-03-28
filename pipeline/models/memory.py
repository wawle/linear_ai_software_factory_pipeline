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
