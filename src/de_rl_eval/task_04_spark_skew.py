"""Task 4: Big Data — Spark/Hadoop Join Data Skew, Broadcast Threshold & Shuffle Partition Sizing."""

from __future__ import annotations

import importlib.util
from pathlib import Path
from typing import List

from .types import CheckResult, DataEngineeringTask, RewardResult, compute_reward

BROKEN_SPARK_TUNER_PY = '''"""Broken Spark/Hadoop distributed job planner & salted-join helper."""

from __future__ import annotations

from collections import Counter
from typing import Any, Dict, List, Tuple


def plan_spark_job(
    fact_gb: float,
    dim_mb: float,
    key_counts: Dict[str, int],
    target_partition_mb: float = 128.0,
    broadcast_threshold_mb: float = 64.0,
) -> Dict[str, Any]:
    # BUG 1: Always hardcodes 200 shuffle partitions (classic Spark default -> tiny files or OOM spills!)
    # BUG 2: Never recommends broadcast join for small dimensions, never detects hot-key skew!
    return {
        "join_strategy": "sort_merge_join",
        "shuffle_partitions": 200,
        "skew_detected": False,
        "hot_keys": [],
        "recommended_salt_buckets": 1,
    }


def apply_salted_join(
    fact_rows: List[Tuple[str, float]],
    dim_rows: List[Tuple[str, str]],
    hot_keys: List[str],
    salt_buckets: int = 4,
) -> List[Tuple[str, float, str]]:
    # BUG 3: Naive implementation drops hot keys or duplicates non-hot keys!
    dim_map = {k: v for k, v in dim_rows}
    return [(k, amt, dim_map[k]) for k, amt in fact_rows if k in dim_map and k not in hot_keys]
'''

ORACLE_SPARK_TUNER_PY = '''"""Optimized Spark/Hadoop distributed job planner & deterministic salted-join engine."""

from __future__ import annotations

import hashlib
import math
from typing import Any, Dict, List, Tuple


def plan_spark_job(
    fact_gb: float,
    dim_mb: float,
    key_counts: Dict[str, int],
    target_partition_mb: float = 128.0,
    broadcast_threshold_mb: float = 64.0,
) -> Dict[str, Any]:
    total_rows = sum(key_counts.values()) or 1
    avg_per_key = total_rows / float(max(len(key_counts), 1))
    hot_keys = sorted(
        k
        for k, cnt in key_counts.items()
        if (cnt >= avg_per_key * 3.0 and (cnt / float(total_rows)) >= 0.25) or cnt >= avg_per_key * 5.0
    )
    skew_detected = len(hot_keys) > 0

    # Size shuffle partitions to keep each partition near target_partition_mb (clamped 8..4096)
    raw_parts = int(math.ceil((fact_gb * 1024.0) / max(target_partition_mb, 16.0)))
    shuffle_partitions = max(8, min(4096, raw_parts))

    if dim_mb <= broadcast_threshold_mb:
        join_strategy = "broadcast_hash_join"
        salt_buckets = 1
    elif skew_detected:
        join_strategy = "salted_sort_merge_join"
        max_key_share = max(key_counts[k] for k in hot_keys) / float(total_rows)
        salt_buckets = max(4, min(64, int(math.ceil(max_key_share * 20.0))))
    else:
        join_strategy = "sort_merge_join"
        salt_buckets = 1

    return {
        "join_strategy": join_strategy,
        "shuffle_partitions": shuffle_partitions,
        "skew_detected": skew_detected,
        "hot_keys": hot_keys,
        "recommended_salt_buckets": salt_buckets,
    }


def apply_salted_join(
    fact_rows: List[Tuple[str, float]],
    dim_rows: List[Tuple[str, str]],
    hot_keys: List[str],
    salt_buckets: int = 4,
) -> List[Tuple[str, float, str]]:
    """
    Deterministic salted equi-join simulating distributed Spark skew mitigation:
    - Hot keys on fact side are salted across `0..salt_buckets-1`; dim side hot keys are replicated across all buckets.
    - Non-hot keys stay unsalted (bucket 0) to avoid inflating dimension broadcast/shuffle volume.
    - Preserves exact 1-to-1 join semantics (zero dropped rows, zero duplicated rows).
    """
    hot_set = set(hot_keys)
    buckets = max(1, int(salt_buckets))

    # Replicate only hot keys on the dimension side
    salted_dim: Dict[Tuple[str, int], str] = {}
    for k, label in dim_rows:
        if k in hot_set:
            for b in range(buckets):
                salted_dim[(k, b)] = label
        else:
            salted_dim[(k, 0)] = label

    joined: List[Tuple[str, float, str]] = []
    for idx, (k, amt) in enumerate(fact_rows):
        if k in hot_set:
            digest = hashlib.md5(f"{k}:{idx}".encode("utf-8")).hexdigest()
            b = int(digest[:8], 16) % buckets
        else:
            b = 0
        if (k, b) in salted_dim:
            joined.append((k, amt, salted_dim[(k, b)]))

    return joined
'''


class SparkSkewOptimizerTask(DataEngineeringTask):
    task_id = "de_04_spark_skew_optimizer"
    title = "Fix Spark/Hadoop Join Skew Salting, Broadcast Plan & Shuffle Partitions"
    difficulty = "hard"
    tags = ["spark", "hadoop", "big-data", "skew", "partitioning", "distributed-systems"]

    def prompt(self) -> str:
        return (
            "Fix `spark_tuner.py` in the workspace:\n"
            "1. `plan_spark_job(fact_gb, dim_mb, key_counts, target_partition_mb=128.0, broadcast_threshold_mb=64.0)` must:\n"
            "   - Size `shuffle_partitions` to `ceil(fact_gb * 1024 / target_partition_mb)` clamped to `[8, 4096]`.\n"
            "   - Flag `skew_detected=True` and list sorted `hot_keys` whenever any key holds (>=3x mean key count AND >=25% of rows) OR >=5x mean key count.\n"
            "   - Choose `broadcast_hash_join` when `dim_mb <= broadcast_threshold_mb`, `salted_sort_merge_join` with `recommended_salt_buckets >= 4` when skewed & too large to broadcast, else `sort_merge_join`.\n"
            "2. `apply_salted_join(fact_rows, dim_rows, hot_keys, salt_buckets)` must implement exact salted-join semantics "
            "(replicate hot keys on dim side, bucket hot keys on fact side, preserve exact row count and summed amount with zero drops or duplicates)."
        )

    def setup_workspace(self, workspace_dir: Path) -> None:
        workspace_dir.mkdir(parents=True, exist_ok=True)
        (workspace_dir / "spark_tuner.py").write_text(BROKEN_SPARK_TUNER_PY, encoding="utf-8")
        (workspace_dir / "README_TASK.md").write_text(self.prompt() + "\n", encoding="utf-8")

    def apply_oracle_solution(self, workspace_dir: Path) -> None:
        (workspace_dir / "spark_tuner.py").write_text(ORACLE_SPARK_TUNER_PY, encoding="utf-8")

    def verify(self, workspace_dir: Path) -> RewardResult:
        checks: List[CheckResult] = []
        mod_path = workspace_dir / "spark_tuner.py"
        try:
            spec = importlib.util.spec_from_file_location("candidate_spark_tuner", str(mod_path))
            if spec is None or spec.loader is None:
                raise RuntimeError("Could not load spark_tuner.py")
            mod = importlib.util.module_from_spec(spec)
            spec.loader.exec_module(mod)
        except Exception as exc:
            return compute_reward(self.task_id, [CheckResult("import_module", False, 1.0, str(exc))], error=str(exc))

        # Case A: Small dim -> broadcast_hash_join + exact partition sizing (64 GB / 128 MB = 512 partitions)
        p_bcast = mod.plan_spark_job(64.0, 24.0, {"A": 100, "B": 120, "C": 110})
        checks.append(
            CheckResult(
                "broadcast_and_partition_sizing",
                p_bcast.get("join_strategy") == "broadcast_hash_join"
                and p_bcast.get("shuffle_partitions") == 512
                and p_bcast.get("skew_detected") is False,
                0.30,
                f"Broadcast plan output: {p_bcast}",
            )
        )

        # Case B: Large dim (450 MB) + severe skew ("NULL_CUST" = 80% of fact rows) -> salted_sort_merge_join
        skew_counts = {"NULL_CUST": 800_000, "C1": 50_000, "C2": 50_000, "C3": 50_000, "C4": 50_000}
        p_skew = mod.plan_spark_job(128.0, 450.0, skew_counts)
        checks.append(
            CheckResult(
                "skew_detection_and_salted_strategy",
                p_skew.get("join_strategy") == "salted_sort_merge_join"
                and p_skew.get("skew_detected") is True
                and p_skew.get("hot_keys") == ["NULL_CUST"]
                and int(p_skew.get("recommended_salt_buckets", 0)) >= 4
                and p_skew.get("shuffle_partitions") == 1024,
                0.35,
                f"Skewed plan output: {p_skew}",
            )
        )

        # Case C: Exact salted-join row & sum preservation
        fact_rows = [("NULL_CUST", 10.0)] * 80 + [("C1", 25.0)] * 10 + [("C2", 15.0)] * 10
        dim_rows = [("NULL_CUST", "Unknown"), ("C1", "Enterprise"), ("C2", "SMB")]
        out = mod.apply_salted_join(fact_rows, dim_rows, ["NULL_CUST"], salt_buckets=8)
        total_amt = round(sum(r[1] for r in out), 2)
        expected_amt = round(80 * 10.0 + 10 * 25.0 + 10 * 15.0, 2)
        hot_preserved = sum(1 for r in out if r[0] == "NULL_CUST" and r[2] == "Unknown") == 80
        checks.append(
            CheckResult(
                "salted_join_exact_reconciliation",
                len(out) == 100 and abs(total_amt - expected_amt) < 0.01 and hot_preserved,
                0.35,
                f"Joined rows={len(out)} (expected 100), sum={total_amt} (expected {expected_amt}), hot_preserved={hot_preserved}.",
            )
        )

        return compute_reward(self.task_id, checks)
