"""Automated RLVR environment integrity & stateless verifier tests."""

from __future__ import annotations

import unittest

from de_rl_eval.task_01_fanout import ORACLE_PIPELINE_PY
from de_rl_eval.verifiers_adapter import get_registry, score_completion, verify_environment_integrity


class TestDeRlEvalSuite(unittest.TestCase):
    def test_all_environments_pass_baseline_fail_and_oracle_pass_gate(self) -> None:
        reg = get_registry()
        self.assertEqual(len(reg), 4)
        for task_id, task in reg.items():
            report = verify_environment_integrity(task)
            self.assertTrue(
                report["environment_healthy"],
                f"Task {task_id} failed integrity gate: {report}",
            )
            self.assertLess(report["baseline_reward"], 0.5)
            self.assertEqual(report["oracle_reward"], 1.0)

    def test_stateless_verifier_adapter_and_path_traversal_guard(self) -> None:
        res = score_completion("de_01_fanout_reconciliation", {"pipeline.py": ORACLE_PIPELINE_PY})
        self.assertTrue(res.passed)
        self.assertEqual(res.reward, 1.0)

        with self.assertRaises(ValueError):
            score_completion("de_01_fanout_reconciliation", {"../escape.py": "print(1)"})


if __name__ == "__main__":
    unittest.main()
