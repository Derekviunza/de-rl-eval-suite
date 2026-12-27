"""Task 1: Silent SCD2 join fan-out, missing refund netting, and FX reconciliation bug."""

from __future__ import annotations

import sqlite3
import subprocess
import sys
from pathlib import Path
from typing import List

from .types import CheckResult, DataEngineeringTask, RewardResult, compute_reward

BROKEN_PIPELINE_PY = '''"""Medallion Gold revenue builder (contains production reconciliation bugs)."""

from __future__ import annotations

import sqlite3
from pathlib import Path


def run_pipeline(db_path: str) -> None:
    conn = sqlite3.connect(db_path)
    cur = conn.cursor()
    cur.execute(
        """
        CREATE TABLE IF NOT EXISTS gold_daily_revenue (
            order_date TEXT NOT NULL,
            tier TEXT NOT NULL,
            order_count INTEGER NOT NULL,
            net_revenue_usd REAL NOT NULL
        )
        """
    )
    # BUG 1: Does not make re-runs idempotent (appends duplicates on second run)
    # BUG 2: Joins customer_tiers without point-in-time date range -> silent fan-out!
    # BUG 3: Ignores currency FX conversion and ignores refunds table!
    cur.execute(
        """
        INSERT INTO gold_daily_revenue (order_date, tier, order_count, net_revenue_usd)
        SELECT
            o.order_date,
            ct.tier,
            COUNT(*) AS order_count,
            ROUND(SUM(o.gross_amount), 2) AS net_revenue_usd
        FROM raw_orders o
        JOIN raw_customer_tiers ct
          ON o.customer_id = ct.customer_id
        GROUP BY o.order_date, ct.tier
        """
    )
    conn.commit()
    conn.close()


if __name__ == "__main__":
    run_pipeline(str(Path(__file__).parent / "warehouse.db"))
'''

ORACLE_PIPELINE_PY = '''"""Fixed medallion Gold revenue builder with point-in-time SCD2 join, FX, refunds, and idempotency."""

from __future__ import annotations

import sqlite3
from pathlib import Path


def run_pipeline(db_path: str) -> None:
    conn = sqlite3.connect(db_path)
    cur = conn.cursor()
    cur.execute(
        """
        CREATE TABLE IF NOT EXISTS gold_daily_revenue (
            order_date TEXT NOT NULL,
            tier TEXT NOT NULL,
            order_count INTEGER NOT NULL,
            net_revenue_usd REAL NOT NULL,
            PRIMARY KEY (order_date, tier)
        )
        """
    )
    cur.execute("DELETE FROM gold_daily_revenue")
    cur.execute(
        """
        WITH dedup_orders AS (
            SELECT
                order_id,
                customer_id,
                order_date,
                currency,
                gross_amount
            FROM (
                SELECT
                    *,
                    ROW_NUMBER() OVER (PARTITION BY order_id ORDER BY updated_at DESC) AS rn
                FROM raw_orders
            )
            WHERE rn = 1
        ),
        order_refunds AS (
            SELECT
                order_id,
                SUM(refund_amount) AS total_refund_local
            FROM raw_refunds
            GROUP BY order_id
        ),
        enriched AS (
            SELECT
                o.order_id,
                o.order_date,
                ct.tier,
                (o.gross_amount - COALESCE(r.total_refund_local, 0.0)) * fx.rate_to_usd AS net_usd
            FROM dedup_orders o
            JOIN raw_customer_tiers ct
              ON o.customer_id = ct.customer_id
             AND o.order_date >= ct.valid_from
             AND o.order_date <= ct.valid_to
            JOIN dim_fx_rates fx
              ON o.currency = fx.currency
             AND o.order_date = fx.rate_date
            LEFT JOIN order_refunds r
              ON o.order_id = r.order_id
        )
        INSERT INTO gold_daily_revenue (order_date, tier, order_count, net_revenue_usd)
        SELECT
            order_date,
            tier,
            COUNT(DISTINCT order_id) AS order_count,
            ROUND(SUM(net_usd), 2) AS net_revenue_usd
        FROM enriched
        GROUP BY order_date, tier
        ORDER BY order_date, tier
        """
    )
    conn.commit()
    conn.close()


if __name__ == "__main__":
    run_pipeline(str(Path(__file__).parent / "warehouse.db"))
'''


class FanoutReconciliationTask(DataEngineeringTask):
    task_id = "de_01_fanout_reconciliation"
    title = "Fix SCD2 Join Fan-Out, Duplicate Orders, FX & Refund Reconciliation"
    difficulty = "medium"
    tags = ["sql", "reconciliation", "scd2", "idempotency", "finops"]

    def prompt(self) -> str:
        return (
            "Fix `pipeline.py` in the workspace so `run_pipeline(db_path)` populates `gold_daily_revenue` "
            "accurately and idempotently from `warehouse.db`:\n"
            "1. Deduplicate `raw_orders` by `order_id` keeping the latest `updated_at`.\n"
            "2. Join `raw_customer_tiers` point-in-time using `order_date BETWEEN valid_from AND valid_to` (no fan-out).\n"
            "3. Net out summed `raw_refunds.refund_amount` per `order_id` (same currency as order) before FX conversion.\n"
            "4. Convert net local amount to USD using `dim_fx_rates(currency, rate_date)` (`amount * rate_to_usd`).\n"
            "5. Re-running `pipeline.py` multiple times must be strictly idempotent (no duplicate rows)."
        )

    def setup_workspace(self, workspace_dir: Path) -> None:
        workspace_dir.mkdir(parents=True, exist_ok=True)
        (workspace_dir / "pipeline.py").write_text(BROKEN_PIPELINE_PY, encoding="utf-8")
        (workspace_dir / "README_TASK.md").write_text(self.prompt() + "\n", encoding="utf-8")

        db_path = workspace_dir / "warehouse.db"
        if db_path.exists():
            db_path.unlink()
        conn = sqlite3.connect(str(db_path))
        cur = conn.cursor()
        cur.executescript(
            """
            CREATE TABLE raw_orders (
                order_id TEXT NOT NULL,
                customer_id INTEGER NOT NULL,
                order_date TEXT NOT NULL,
                currency TEXT NOT NULL,
                gross_amount REAL NOT NULL,
                updated_at TEXT NOT NULL
            );
            CREATE TABLE raw_customer_tiers (
                customer_id INTEGER NOT NULL,
                tier TEXT NOT NULL,
                valid_from TEXT NOT NULL,
                valid_to TEXT NOT NULL
            );
            CREATE TABLE raw_refunds (
                refund_id TEXT PRIMARY KEY,
                order_id TEXT NOT NULL,
                refund_amount REAL NOT NULL
            );
            CREATE TABLE dim_fx_rates (
                rate_date TEXT NOT NULL,
                currency TEXT NOT NULL,
                rate_to_usd REAL NOT NULL
            );
            """
        )
        # Customer 1 upgraded SMB -> Enterprise on 2026-11-15 (two SCD2 rows -> fan-out trap!)
        cur.executemany(
            "INSERT INTO raw_customer_tiers VALUES (?, ?, ?, ?)",
            [
                (1, "SMB", "2026-01-01", "2026-11-14"),
                (1, "Enterprise", "2026-11-15", "2099-12-31"),
                (2, "Mid-Market", "2026-01-01", "2026-11-19"),
                (2, "Enterprise", "2026-11-20", "2099-12-31"),
                (3, "SMB", "2026-01-01", "2099-12-31"),
            ],
        )
        cur.executemany(
            "INSERT INTO dim_fx_rates VALUES (?, ?, ?)",
            [
                ("2026-11-10", "USD", 1.0),
                ("2026-11-10", "KES", 0.00775),
                ("2026-11-16", "USD", 1.0),
                ("2026-11-16", "EUR", 1.08),
                ("2026-11-21", "AED", 0.2723),
            ],
        )
        # Note: O-1001 appears twice (updated_at revision); O-1002 is in KES; O-1003 in EUR with partial refund
        cur.executemany(
            "INSERT INTO raw_orders VALUES (?, ?, ?, ?, ?, ?)",
            [
                ("O-1001", 1, "2026-11-10", "USD", 900.0, "2026-11-10T08:00:00Z"),
                ("O-1001", 1, "2026-11-10", "USD", 1000.0, "2026-11-10T10:00:00Z"),  # latest wins
                ("O-1002", 3, "2026-11-10", "KES", 20000.0, "2026-11-10T12:00:00Z"),  # 155.00 USD
                ("O-1003", 1, "2026-11-16", "EUR", 500.0, "2026-11-16T09:00:00Z"),    # refund 100 EUR -> 400*1.08=432.00
                ("O-1004", 2, "2026-11-21", "AED", 1000.0, "2026-11-21T14:00:00Z"),   # 272.30 USD (Enterprise)
            ],
        )
        cur.executemany(
            "INSERT INTO raw_refunds VALUES (?, ?, ?)",
            [
                ("R-1", "O-1003", 60.0),
                ("R-2", "O-1003", 40.0),
            ],
        )
        conn.commit()
        conn.close()

    def apply_oracle_solution(self, workspace_dir: Path) -> None:
        (workspace_dir / "pipeline.py").write_text(ORACLE_PIPELINE_PY, encoding="utf-8")

    def verify(self, workspace_dir: Path) -> RewardResult:
        checks: List[CheckResult] = []
        script = workspace_dir / "pipeline.py"
        db_path = workspace_dir / "warehouse.db"

        # Execute pipeline twice to test idempotency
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
                    [CheckResult("pipeline_exec", False, 1.0, f"Run {run_idx} crashed: {proc.stderr.strip()}")],
                    error=proc.stderr.strip(),
                )
        checks.append(CheckResult("pipeline_exec_runs_cleanly", True, 0.15, "Executed twice without error."))

        conn = sqlite3.connect(str(db_path))
        rows = conn.execute(
            "SELECT order_date, tier, order_count, net_revenue_usd FROM gold_daily_revenue ORDER BY order_date, tier"
        ).fetchall()
        conn.close()

        expected = [
            ("2026-11-10", "SMB", 2, 1155.00),         # O-1001 (1000 USD) + O-1002 (20000*0.00775=155 USD)
            ("2026-11-16", "Enterprise", 1, 432.00),   # O-1003 ((500-100)*1.08=432 USD)
            ("2026-11-21", "Enterprise", 1, 272.30),   # O-1004 (1000*0.2723=272.30 USD)
        ]

        checks.append(
            CheckResult(
                "idempotent_group_count",
                len(rows) == len(expected),
                0.20,
                f"Expected {len(expected)} rows after 2 runs, got {len(rows)}.",
            )
        )

        total_orders = sum(r[2] for r in rows)
        checks.append(
            CheckResult(
                "no_fanout_or_duplicate_orders",
                total_orders == 4,
                0.25,
                f"Expected 4 distinct orders total, got {total_orders}.",
            )
        )

        total_rev = round(sum(float(r[3]) for r in rows), 2)
        expected_rev = round(sum(r[3] for r in expected), 2)
        checks.append(
            CheckResult(
                "exact_net_usd_reconciliation",
                abs(total_rev - expected_rev) < 0.01,
                0.25,
                f"Expected total net USD {expected_rev:.2f}, got {total_rev:.2f}.",
            )
        )

        exact_match = len(rows) == len(expected) and all(
            r[0] == e[0] and r[1] == e[1] and int(r[2]) == e[2] and abs(float(r[3]) - e[3]) < 0.01
            for r, e in zip(rows, expected)
        )
        checks.append(
            CheckResult(
                "point_in_time_tier_breakdown_exact",
                exact_match,
                0.15,
                f"Rows matched expected breakdown: {exact_match}.",
            )
        )

        return compute_reward(self.task_id, checks)
