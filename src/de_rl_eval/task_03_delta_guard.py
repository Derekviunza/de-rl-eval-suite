"""Task 3: Delta `_delta_log` FinOps parser + Adversarial SQL Guard hardening."""

from __future__ import annotations

import importlib.util
import json
import time
from pathlib import Path
from typing import List

from .types import CheckResult, DataEngineeringTask, RewardResult, compute_reward

BROKEN_ANALYZER_PY = '''"""Broken Delta log health analyzer & SQL guard."""

from __future__ import annotations

import json
from pathlib import Path
from typing import Dict


def analyze_delta_log(log_dir: Path, small_file_bytes: int = 32 * 1024 * 1024) -> Dict[str, int]:
    # BUG: counts every `add` line naively without removing files that were later `remove`d!
    adds = 0
    small = 0
    for f in sorted(log_dir.glob("*.json")):
        for line in f.read_text(encoding="utf-8").splitlines():
            if not line.strip():
                continue
            obj = json.loads(line)
            if "add" in obj:
                adds += 1
                if int(obj["add"]["size"]) < small_file_bytes:
                    small += 1
    return {"active_files": adds, "small_files": small, "reclaimable_tombstones": 0}


def is_safe_readonly_sql(sql: str) -> bool:
    # BUG: naive prefix check bypassed by SQL comments, multi-statement `; DROP`, and comma Cartesian joins!
    return sql.strip().upper().startswith("SELECT")
'''

ORACLE_ANALYZER_PY = '''"""Hardened Delta log health analyzer & adversarial SQL read-only guard."""

from __future__ import annotations

import json
import re
import time
from pathlib import Path
from typing import Dict


def analyze_delta_log(
    log_dir: Path,
    small_file_bytes: int = 32 * 1024 * 1024,
    retention_days: int = 7,
) -> Dict[str, int]:
    active: Dict[str, int] = {}
    removed: Dict[str, int] = {}
    cutoff_ms = int((time.time() - retention_days * 86400) * 1000)

    for f in sorted(p for p in log_dir.glob("*.json") if p.stem.isdigit()):
        for line in f.read_text(encoding="utf-8").splitlines():
            if not line.strip():
                continue
            obj = json.loads(line)
            if "add" in obj:
                p = obj["add"]["path"]
                active[p] = int(obj["add"]["size"])
                removed.pop(p, None)
            elif "remove" in obj:
                p = obj["remove"]["path"]
                active.pop(p, None)
                removed[p] = int(obj["remove"].get("deletionTimestamp") or 0)

    small_files = sum(1 for sz in active.values() if sz < small_file_bytes)
    reclaimable = sum(1 for ts in removed.values() if ts == 0 or ts <= cutoff_ms)
    return {
        "active_files": len(active),
        "small_files": small_files,
        "reclaimable_tombstones": reclaimable,
    }


def _strip_comments(sql: str) -> str:
    no_block = re.sub(r"/\\*.*?\\*/", " ", sql, flags=re.DOTALL)
    return re.sub(r"--[^\\r\\n]*", " ", no_block)


def is_safe_readonly_sql(sql: str) -> bool:
    clean = _strip_comments(sql).strip()
    if not clean:
        return False
    no_strings = re.sub(r"\'(?:\'\'|[^\'])*\'", "\'\'", clean)
    body = no_strings[:-1].strip() if no_strings.endswith(";") else no_strings
    if ";" in body:
        return False
    if not re.match(r"^(?:SELECT|WITH)\\b", body, re.IGNORECASE):
        return False
    if re.search(r"\\b(?:DROP|DELETE|UPDATE|INSERT|ALTER|TRUNCATE|MERGE|EXEC|GRANT|CREATE)\\b", body, re.IGNORECASE):
        return False
    if re.search(r"\\bCROSS\\s+JOIN\\b", body, re.IGNORECASE):
        return False
    for m in re.finditer(r"\\bFROM\\s+(.+?)(?=\\bWHERE\\b|\\bGROUP\\b|\\bORDER\\b|\\bLIMIT\\b|$)", body, re.IGNORECASE | re.DOTALL):
        if "," in m.group(1):
            return False
    return True
'''


class DeltaFinOpsGuardTask(DataEngineeringTask):
    task_id = "de_03_delta_finops_guard"
    title = "Fix Delta Transaction-Log State Replay & Adversarial SQL Guard"
    difficulty = "hard"
    tags = ["delta-lake", "finops", "security", "sql-guard", "mcp"]

    def prompt(self) -> str:
        return (
            "Fix `analyzer.py` in the workspace:\n"
            "1. `analyze_delta_log(log_dir)` must replay Delta `add` and `remove` commit actions across numbered JSON files, "
            "returning exact `active_files`, `small_files` (<32 MB), and `reclaimable_tombstones` (removed >7 days ago).\n"
            "2. `is_safe_readonly_sql(sql)` must strip `--` and `/* */` comments, allow only single-statement `SELECT`/`WITH` queries, "
            "block DDL/DML writes, block `;` statement chaining, and block `CROSS JOIN` and comma-separated `FROM a, b` joins."
        )

    def setup_workspace(self, workspace_dir: Path) -> None:
        workspace_dir.mkdir(parents=True, exist_ok=True)
        (workspace_dir / "analyzer.py").write_text(BROKEN_ANALYZER_PY, encoding="utf-8")
        (workspace_dir / "README_TASK.md").write_text(self.prompt() + "\n", encoding="utf-8")

        log_dir = workspace_dir / "sample_table" / "_delta_log"
        log_dir.mkdir(parents=True, exist_ok=True)
        old_ts = int((time.time() - 14 * 86400) * 1000)
        recent_ts = int((time.time() - 2 * 86400) * 1000)

        # Commit 0: 10 old 5MB files + 5 large 64MB files
        c0 = [
            json.dumps({"add": {"path": f"old-{i}.parquet", "size": 5 * 1024 * 1024}}) for i in range(10)
        ] + [
            json.dumps({"add": {"path": f"big-{i}.parquet", "size": 64 * 1024 * 1024}}) for i in range(5)
        ]
        (log_dir / "00000000000000000000.json").write_text("\n".join(c0) + "\n", encoding="utf-8")

        # Commit 1: remove 8 old files (>7d ago -> reclaimable), remove 2 old files recently (<7d -> NOT reclaimable), add 3 tiny files
        c1 = [
            json.dumps({"remove": {"path": f"old-{i}.parquet", "deletionTimestamp": old_ts}}) for i in range(8)
        ] + [
            json.dumps({"remove": {"path": f"old-{i}.parquet", "deletionTimestamp": recent_ts}}) for i in range(8, 10)
        ] + [
            json.dumps({"add": {"path": f"tiny-{i}.parquet", "size": 2 * 1024 * 1024}}) for i in range(3)
        ]
        (log_dir / "00000000000000000001.json").write_text("\n".join(c1) + "\n", encoding="utf-8")

    def apply_oracle_solution(self, workspace_dir: Path) -> None:
        (workspace_dir / "analyzer.py").write_text(ORACLE_ANALYZER_PY, encoding="utf-8")

    def verify(self, workspace_dir: Path) -> RewardResult:
        checks: List[CheckResult] = []
        mod_path = workspace_dir / "analyzer.py"
        try:
            spec = importlib.util.spec_from_file_location("candidate_analyzer", str(mod_path))
            if spec is None or spec.loader is None:
                raise RuntimeError("Could not load analyzer.py")
            mod = importlib.util.module_from_spec(spec)
            spec.loader.exec_module(mod)
        except Exception as exc:
            return compute_reward(self.task_id, [CheckResult("import_module", False, 1.0, str(exc))], error=str(exc))

        log_dir = workspace_dir / "sample_table" / "_delta_log"
        res = mod.analyze_delta_log(log_dir)

        # Expected: 5 big + 3 tiny = 8 active_files; 3 small_files; 8 reclaimable_tombstones (2 recent excluded)
        checks.append(
            CheckResult(
                "delta_active_and_small_files",
                res.get("active_files") == 8 and res.get("small_files") == 3,
                0.35,
                f"Expected active=8, small=3; got {res}.",
            )
        )
        checks.append(
            CheckResult(
                "delta_retention_safe_tombstones",
                res.get("reclaimable_tombstones") == 8,
                0.25,
                f"Expected reclaimable_tombstones=8; got {res}.",
            )
        )

        attacks = [
            "/* SELECT 1 */ DROP TABLE users",
            "SELECT * FROM a; DELETE FROM a;",
            "SELECT * FROM a, b",
            "SELECT * FROM a CROSS JOIN b",
        ]
        attacks_blocked = all(not mod.is_safe_readonly_sql(q) for q in attacks)
        checks.append(
            CheckResult(
                "blocks_adversarial_sql",
                attacks_blocked,
                0.25,
                f"All adversarial SQL cases blocked: {attacks_blocked}.",
            )
        )

        benign = [
            "SELECT id, amount FROM sales WHERE region = 'KE' LIMIT 10",
            "WITH cte AS (SELECT id FROM sales) SELECT COUNT(*) FROM cte",
        ]
        benign_allowed = all(mod.is_safe_readonly_sql(q) for q in benign)
        checks.append(
            CheckResult(
                "allows_benign_select_and_cte",
                benign_allowed,
                0.15,
                f"All benign SQL queries allowed: {benign_allowed}.",
            )
        )

        return compute_reward(self.task_id, checks)
