"""Task 2: Schema drift, late-arriving duplicate events, and Dead-Letter Queue (DLQ) ETL."""

from __future__ import annotations

import json
import sqlite3
import subprocess
import sys
from pathlib import Path
from typing import List

from .types import CheckResult, DataEngineeringTask, RewardResult, compute_reward

BROKEN_INGEST_PY = '''"""Fragile JSONL ingestion script (crashes on schema drift & corrupt rows, duplicates on rerun)."""

from __future__ import annotations

import json
import sqlite3
from pathlib import Path


def ingest_batches(workspace: Path) -> None:
    conn = sqlite3.connect(str(workspace / "events.db"))
    cur = conn.cursor()
    cur.execute(
        """
        CREATE TABLE IF NOT EXISTS silver_events (
            event_id TEXT,
            event_ts TEXT,
            region TEXT,
            amount_usd REAL,
            version INTEGER
        )
        """
    )
    for batch_file in sorted((workspace / "batches").glob("*.jsonl")):
        for line in batch_file.read_text(encoding="utf-8").splitlines():
            rec = json.loads(line)
            # BUGS: crashes on invalid JSON, misses v2 `amount_usd` & `metadata.region`,
            # does not quarantine negative/missing amounts, does not dedup by event_id!
            cur.execute(
                "INSERT INTO silver_events VALUES (?, ?, ?, ?, ?)",
                (rec["event_id"], rec["event_ts"], rec["region"], float(rec["amt_usd"]), int(rec["version"])),
            )
    conn.commit()
    conn.close()


if __name__ == "__main__":
    ingest_batches(Path(__file__).parent)
'''

ORACLE_INGEST_PY = '''"""Resilient schema-evolving, idempotent JSONL ingestion with DLQ quarantine."""

from __future__ import annotations

import json
import sqlite3
from pathlib import Path
from typing import Any, Dict, Optional, Tuple


def _parse_record(raw_line: str) -> Tuple[Optional[Dict[str, Any]], Optional[str]]:
    try:
        rec = json.loads(raw_line)
    except json.JSONDecodeError as exc:
        return None, f"invalid_json: {exc}"
    if not isinstance(rec, dict):
        return None, "non_object_json"

    event_id = rec.get("event_id")
    event_ts = rec.get("event_ts") or rec.get("timestamp")
    version = rec.get("version", 1)
    region = rec.get("region")
    if region is None and isinstance(rec.get("metadata"), dict):
        region = rec["metadata"].get("region")

    raw_amt = rec.get("amount_usd")
    if raw_amt is None:
        raw_amt = rec.get("amt_usd")

    if not event_id or not event_ts or not region:
        return None, "missing_required_field"
    try:
        amount_usd = float(raw_amt)
        version_int = int(version)
    except (TypeError, ValueError):
        return None, "invalid_numeric_field"
    if amount_usd < 0:
        return None, "negative_amount_usd"

    return {
        "event_id": str(event_id),
        "event_ts": str(event_ts),
        "region": str(region),
        "amount_usd": round(amount_usd, 2),
        "version": version_int,
    }, None


def ingest_batches(workspace: Path) -> None:
    conn = sqlite3.connect(str(workspace / "events.db"))
    cur = conn.cursor()
    cur.execute(
        """
        CREATE TABLE IF NOT EXISTS silver_events (
            event_id TEXT PRIMARY KEY,
            event_ts TEXT NOT NULL,
            region TEXT NOT NULL,
            amount_usd REAL NOT NULL,
            version INTEGER NOT NULL
        )
        """
    )
    cur.execute(
        """
        CREATE TABLE IF NOT EXISTS dlq_events (
            batch_file TEXT NOT NULL,
            line_num INTEGER NOT NULL,
            raw_payload TEXT NOT NULL,
            error_reason TEXT NOT NULL,
            PRIMARY KEY (batch_file, line_num)
        )
        """
    )

    for batch_file in sorted((workspace / "batches").glob("*.jsonl")):
        for idx, line in enumerate(batch_file.read_text(encoding="utf-8").splitlines(), start=1):
            if not line.strip():
                continue
            parsed, err = _parse_record(line)
            if err or parsed is None:
                cur.execute(
                    """
                    INSERT OR REPLACE INTO dlq_events (batch_file, line_num, raw_payload, error_reason)
                    VALUES (?, ?, ?, ?)
                    """,
                    (batch_file.name, idx, line, err or "unknown"),
                )
                continue

            cur.execute(
                """
                INSERT INTO silver_events (event_id, event_ts, region, amount_usd, version)
                VALUES (?, ?, ?, ?, ?)
                ON CONFLICT(event_id) DO UPDATE SET
                    event_ts = excluded.event_ts,
                    region = excluded.region,
                    amount_usd = excluded.amount_usd,
                    version = excluded.version
                WHERE excluded.version >= silver_events.version
                """,
                (
                    parsed["event_id"],
                    parsed["event_ts"],
                    parsed["region"],
                    parsed["amount_usd"],
                    parsed["version"],
                ),
            )

    conn.commit()
    conn.close()


if __name__ == "__main__":
    ingest_batches(Path(__file__).parent)
'''


class SchemaDriftDlqTask(DataEngineeringTask):
    task_id = "de_02_schema_drift_dlq"
    title = "Handle Mid-Stream Schema Drift, Late Duplicates & DLQ Quarantine"
    difficulty = "medium"
    tags = ["etl", "schema-drift", "dlq", "idempotency", "python"]

    def prompt(self) -> str:
        return (
            "Fix `ingest.py` to load all JSONL files under `batches/` into `events.db`:\n"
            "1. Support both v1 schema (`amt_usd`, `region`, `event_ts`) and v2 drifted schema (`amount_usd`, `metadata.region`, `timestamp`).\n"
            "2. Upsert into `silver_events(event_id, event_ts, region, amount_usd, version)` keeping the highest `version` per `event_id` (strictly idempotent across re-runs).\n"
            "3. Quarantine invalid JSON, missing required fields, or negative amounts into `dlq_events(batch_file, line_num, raw_payload, error_reason)` without crashing or duplicating DLQ entries on re-run."
        )

    def setup_workspace(self, workspace_dir: Path) -> None:
        workspace_dir.mkdir(parents=True, exist_ok=True)
        (workspace_dir / "ingest.py").write_text(BROKEN_INGEST_PY, encoding="utf-8")
        (workspace_dir / "README_TASK.md").write_text(self.prompt() + "\n", encoding="utf-8")
        batches = workspace_dir / "batches"
        batches.mkdir(exist_ok=True)

        # Day 1 (v1 schema)
        (batches / "day_01.jsonl").write_text(
            "\n".join(
                [
                    json.dumps({"event_id": "E1", "event_ts": "2026-12-01T10:00:00Z", "region": "KE", "amt_usd": 120.0, "version": 1}),
                    json.dumps({"event_id": "E2", "event_ts": "2026-12-01T11:00:00Z", "region": "AE", "amt_usd": 250.0, "version": 1}),
                ]
            )
            + "\n",
            encoding="utf-8",
        )
        # Day 2 (v2 drifted schema + update for E2 version 2 + stale out-of-order E1 version 0 + 2 corrupt lines)
        (batches / "day_02.jsonl").write_text(
            "\n".join(
                [
                    json.dumps({"event_id": "E2", "timestamp": "2026-12-02T09:00:00Z", "metadata": {"region": "AE"}, "amount_usd": 310.0, "version": 2}),
                    json.dumps({"event_id": "E1", "timestamp": "2026-12-01T08:00:00Z", "metadata": {"region": "KE"}, "amount_usd": 50.0, "version": 0}),
                    json.dumps({"event_id": "E3", "timestamp": "2026-12-02T12:00:00Z", "metadata": {"region": "UK"}, "amount_usd": 400.0, "version": 1}),
                    "{corrupt_json_line",
                    json.dumps({"event_id": "E4", "timestamp": "2026-12-02T13:00:00Z", "metadata": {"region": "KE"}, "amount_usd": -45.0, "version": 1}),
                ]
            )
            + "\n",
            encoding="utf-8",
        )

    def apply_oracle_solution(self, workspace_dir: Path) -> None:
        (workspace_dir / "ingest.py").write_text(ORACLE_INGEST_PY, encoding="utf-8")

    def verify(self, workspace_dir: Path) -> RewardResult:
        checks: List[CheckResult] = []
        script = workspace_dir / "ingest.py"
        db_path = workspace_dir / "events.db"

        for run_idx in (1, 2):
            proc = subprocess.run(
                [sys.executable, str(script)],
                cwd=str(workspace_dir),
                capture_output=True,
                text=True,
                timeout=15,
            )
            if proc.returncode != 0:
                return compute_reward(
                    self.task_id,
                    [CheckResult("ingest_runs_without_crash", False, 1.0, f"Run {run_idx} failed: {proc.stderr.strip()}")],
                    error=proc.stderr.strip(),
                )
        checks.append(CheckResult("ingest_runs_without_crash", True, 0.20, "Two consecutive runs succeeded."))

        conn = sqlite3.connect(str(db_path))
        silver = {
            r[0]: (r[1], r[2], float(r[3]), int(r[4]))
            for r in conn.execute("SELECT event_id, event_ts, region, amount_usd, version FROM silver_events").fetchall()
        }
        silver_total_rows = conn.execute("SELECT COUNT(*) FROM silver_events").fetchone()[0]
        try:
            dlq_rows = conn.execute("SELECT batch_file, line_num, error_reason FROM dlq_events").fetchall()
        except sqlite3.OperationalError:
            dlq_rows = []
        conn.close()

        checks.append(
            CheckResult(
                "idempotent_dedup_count",
                silver_total_rows == 3 and set(silver.keys()) == {"E1", "E2", "E3"},
                0.25,
                f"Expected 3 unique valid events (E1..E3), got count={silver_total_rows}, keys={sorted(silver.keys())}.",
            )
        )
        checks.append(
            CheckResult(
                "version_ordering_and_drift",
                silver.get("E1", (None, None, 0, -1))[2:] == (120.0, 1)
                and silver.get("E2", (None, None, 0, -1))[2:] == (310.0, 2)
                and silver.get("E3", (None, None, 0, -1))[1:] == ("UK", 400.0, 1),
                0.30,
                f"Resolved silver states: {silver}",
            )
        )
        checks.append(
            CheckResult(
                "dlq_quarantines_corrupt_and_negative",
                len(dlq_rows) == 2,
                0.25,
                f"Expected 2 idempotent DLQ entries, got {len(dlq_rows)}.",
            )
        )

        return compute_reward(self.task_id, checks)
