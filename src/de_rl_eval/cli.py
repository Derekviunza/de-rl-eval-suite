"""CLI for de-rl-eval-suite."""

from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path
from typing import List, Optional

from .verifiers_adapter import get_registry, verify_environment_integrity


def main(argv: Optional[List[str]] = None) -> int:
    parser = argparse.ArgumentParser(prog="de-rl-eval", description="Data-Engineering RLVR Environment Suite")
    sub = parser.add_subparsers(dest="cmd", required=True)

    sub.add_parser("list", help="List available Data-Engineering RLVR environments.")
    sub.add_parser("verify-all", help="Run baseline-fail + oracle-pass integrity check across all tasks.")

    p_spawn = sub.add_parser("spawn", help="Create an isolated sandbox directory for an agent.")
    p_spawn.add_argument("--task", required=True)
    p_spawn.add_argument("--out", required=True)

    p_grade = sub.add_parser("grade", help="Grade a workspace directory and output JSON reward.")
    p_grade.add_argument("--task", required=True)
    p_grade.add_argument("--workspace", required=True)

    args = parser.parse_args(argv)
    reg = get_registry()

    if args.cmd == "list":
        print(
            json.dumps(
                [{"task_id": t.task_id, "title": t.title, "difficulty": t.difficulty, "tags": t.tags} for t in reg.values()],
                indent=2,
            )
        )
        return 0

    if args.cmd == "verify-all":
        results = [verify_environment_integrity(t) for t in reg.values()]
        summary = {
            "all_healthy": all(r["environment_healthy"] for r in results),
            "environments": [
                {
                    "task_id": r["task_id"],
                    "difficulty": r["difficulty"],
                    "baseline_reward": r["baseline_reward"],
                    "oracle_reward": r["oracle_reward"],
                    "environment_healthy": r["environment_healthy"],
                }
                for r in results
            ],
        }
        print(json.dumps(summary, indent=2))
        return 0 if summary["all_healthy"] else 1

    if args.cmd == "spawn":
        if args.task not in reg:
            print(f"Unknown task: {args.task}", file=sys.stderr)
            return 2
        out_dir = Path(args.out)
        reg[args.task].setup_workspace(out_dir)
        print(f"Spawned {args.task} sandbox at {out_dir}")
        return 0

    if args.cmd == "grade":
        if args.task not in reg:
            print(f"Unknown task: {args.task}", file=sys.stderr)
            return 2
        res = reg[args.task].verify(Path(args.workspace))
        print(json.dumps(res.to_dict(), indent=2))
        return 0 if res.passed else 1

    return 1


if __name__ == "__main__":
    sys.exit(main())
