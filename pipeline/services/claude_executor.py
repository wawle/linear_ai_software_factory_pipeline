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
                "First character must be { and last must be }."
            )
            retry_result = subprocess.run(
                ["claude", "-p", retry_prompt],
                capture_output=True,
                text=True,
                timeout=TIMEOUT_SECONDS,
            )
            if retry_result.returncode != 0:
                raise RuntimeError(
                    f"Claude CLI error on retry for step '{step_name}': {retry_result.stderr[:500]}"
                )
            retry_cleaned = _clean_json(retry_result.stdout.strip())
            try:
                return json.loads(retry_cleaned)
            except json.JSONDecodeError:
                raise ValueError(
                    f"Step '{step_name}' returned invalid JSON after retry"
                )
        raise ValueError(
            f"Step '{step_name}' returned invalid JSON after retry: {e}"
        )
