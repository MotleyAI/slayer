"""The per-trial output record and the one writer of the output file."""

from __future__ import annotations

from pathlib import Path
from typing import Any, Literal

from pydantic import BaseModel

from slayer.core.format import encode_json
from slayer.evals.grading import ToolCall
from slayer.evals.statuses import Status

TOOL_OUTPUT_CHARS = 4000
SAMPLE_ROWS = 100


class DataTestResult(BaseModel):
    name: str
    type: Literal["data_test"] = "data_test"
    status: Status
    message: str
    sql: str


class JudgeResult(BaseModel):
    name: str
    type: Literal["llm_judge"] = "llm_judge"
    status: Status
    message: str
    rubric: str


class TrialRecord(BaseModel):
    """One JSON line of the output file."""

    run_id: str
    started_at: str
    eval_name: str
    case_name: str
    agent_name: str
    agent_type: str
    ai_model: str
    isolation: Literal["fenced", "unfenced"]
    trial_index: int
    status: Status
    reason: str | None
    min_pass_count: int
    question: str
    answer: str | None
    query: dict[str, Any] | None
    result_row_count: int | None
    result_sample: list[dict[str, Any]]
    result_truncated: bool
    result_error: str | None
    assertions: list[DataTestResult | JudgeResult]
    tool_calls: list[ToolCall]
    input_tokens: int
    cached_input_tokens: int
    output_tokens: int
    reasoning_output_tokens: int
    duration_ms: int


def recorded_calls(calls: list[ToolCall]) -> list[ToolCall]:
    """``calls`` with each output cut to :data:`TOOL_OUTPUT_CHARS`."""
    return [c.model_copy(update={"output": c.output[:TOOL_OUTPUT_CHARS]}) for c in calls]


class TrialWriter:
    """Writes whole, flushed lines to the output file, emptied when it opens."""

    def __init__(self, path: Path) -> None:
        self.path = path
        self._file = path.open("w", encoding="utf-8")  # NOSONAR(S8707) — writing the --output file the CLI user names is the feature

    def write(self, record: TrialRecord) -> None:
        self._file.write(encode_json(record.model_dump()) + "\n")
        self._file.flush()

    def close(self) -> None:
        self._file.close()
