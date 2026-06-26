from __future__ import annotations

import json
from dataclasses import dataclass
from typing import Any


@dataclass(frozen=True, slots=True)
class Job:
    """A JSON-serializable job with exactly two attributes."""

    type: str
    message: str

    def __post_init__(self) -> None:
        if not isinstance(self.type, str):
            raise TypeError("Job type must be a string")
        if not isinstance(self.message, str):
            raise TypeError("Job message must be a string")

    def to_json(self) -> str:
        return json.dumps(
            {"type": self.type, "message": self.message},
            separators=(",", ":"),
        )

    @classmethod
    def from_json(cls, payload: str) -> Job:
        loaded: Any = json.loads(payload)
        if not isinstance(loaded, dict):
            raise ValueError("Job JSON must be an object")
        if set(loaded) != {"type", "message"}:
            raise ValueError("Job JSON must contain exactly type and message")
        if not isinstance(loaded["type"], str) or not isinstance(loaded["message"], str):
            raise ValueError("Job type and message must be strings")
        return cls(type=loaded["type"], message=loaded["message"])


def execute_job(job: Job) -> str:
    """Execute a supported job and return its result."""
    if job.type == "echo":
        return job.message
    raise ValueError(f"Unsupported job type: {job.type}")
