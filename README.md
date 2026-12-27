# de-rl-eval-suite

**Containerized Data-Engineering RLVR (Reinforcement Learning from Verifiable Rewards) Environments & Deterministic Verifiers.**

Built to evaluate and train autonomous coding agents on **realistic production data-engineering failure modes**—not toy LeetCode puzzles. Every task includes:
- An **isolated mutable sandbox workspace** (Docker-ready, zero external network dependencies)
- A realistic **broken baseline pipeline** (verified to score `< 0.35` reward)
- A **hidden deterministic multi-check verifier** returning granular `[0.0, 1.0]` partial-credit rewards compatible with GRPO/RLOO and Prime Intellect `verifiers` patterns
- A **verified oracle reference patch** (strictly asserted to achieve `1.00` reward and pass idempotency/re-run checks)

---

## Included Environments

| Task ID | Production Failure Mode | What the Verifier Grades (Deterministic Rubric) |
|---|---|---|
| `de_01_fanout_reconciliation` | Silent many-to-many join fan-out against SCD2 customer-tier history + missing refund netting & FX conversion | Exact daily net USD revenue to `0.01`, zero duplicate order keys, accurate tier point-in-time attribution, re-run idempotency |
| `de_02_schema_drift_dlq` | Mid-stream JSONL schema evolution (`amt_usd` -> `amount_usd`, nested `metadata.region`), late duplicate events, malformed rows | Clean evolution across all batches, deterministic dedup by `event_id` keeping latest version, DLQ quarantine of corrupt records with reasons, idempotency |
| `de_03_delta_finops_guard` | Uncompacted Delta `_delta_log` bloat analysis + comment-obfuscated SQL write/Cartesian bypasses | Exact active/small-file & reclaimable tombstone metrics from real `_delta_log/*.json`, adversarial SQL attack blocking, safe query pass-through |
| `de_04_spark_skew_optimizer` | Big-Data Spark/Hadoop hot-key join skew, suboptimal 200-partition default, missing broadcast thresholds | Exact 128 MB shuffle partition sizing, hot-key detection, broadcast vs salted sort-merge selection, zero-drop/zero-dup salted-join reconciliation |

---

## Quickstart

```bash
# 1. Verify all environments (asserts baseline fails AND oracle achieves 1.00 reward)
PYTHONPATH=src python -m de_rl_eval verify-all

# 2. Materialize an isolated sandbox workspace for an agent to solve Task 1
PYTHONPATH=src python -m de_rl_eval spawn --task de_01_fanout_reconciliation --out ./sandbox_run

# 3. Grade a completed agent sandbox directory and emit JSON reward payload
PYTHONPATH=src python -m de_rl_eval grade --task de_01_fanout_reconciliation --workspace ./sandbox_run

# 4. Run full suite unit tests
PYTHONPATH=src python -m unittest discover -s tests -v
```

---

## Prime Intellect / GRPO Verifier Integration

See [`src/de_rl_eval/verifiers_adapter.py`](src/de_rl_eval/verifiers_adapter.py) for a drop-in stateless `score_completion(task_id, patched_files) -> RewardResult` adapter suitable for RLVR post-training loops.
