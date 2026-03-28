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
