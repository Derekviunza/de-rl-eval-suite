"""Core RLVR environment, check rubric, and reward dataclasses."""

from __future__ import annotations

from abc import ABC, abstractmethod
from dataclasses import asdict, dataclass, field
from pathlib import Path
from typing import Any, Dict, List


@dataclass
class CheckResult:
    name: str
    passed: bool
    weight: float
    detail: str = ""


@dataclass
class RewardResult:
    task_id: str
    reward: float  # Normalized [0.0, 1.0]
    passed: bool
    checks: List[CheckResult] = field(default_factory=list)
    error: str = ""

    def to_dict(self) -> Dict[str, Any]:
        return {
            "task_id": self.task_id,
            "reward": round(self.reward, 4),
            "passed": self.passed,
            "error": self.error,
            "checks": [asdict(c) for c in self.checks],
        }


def compute_reward(task_id: str, checks: List[CheckResult], error: str = "") -> RewardResult:
    total_weight = sum(c.weight for c in checks) or 1.0
    earned = sum(c.weight for c in checks if c.passed)
    reward = max(0.0, min(1.0, earned / total_weight))
    all_passed = (not error) and all(c.passed for c in checks)
    return RewardResult(task_id=task_id, reward=reward, passed=all_passed, checks=checks, error=error)


class DataEngineeringTask(ABC):
    task_id: str
    title: str
    difficulty: str
    tags: List[str]

    @abstractmethod
    def prompt(self) -> str:
        """Return the agent-facing engineering problem statement."""

    @abstractmethod
    def setup_workspace(self, workspace_dir: Path) -> None:
        """Populate an isolated mutable sandbox with realistic broken code and data."""

    @abstractmethod
    def apply_oracle_solution(self, workspace_dir: Path) -> None:
        """Apply the reference gold patch (used for CI solvability verification only)."""

    @abstractmethod
    def verify(self, workspace_dir: Path) -> RewardResult:
        """Deterministically grade the workspace and return a [0.0, 1.0] RewardResult."""
