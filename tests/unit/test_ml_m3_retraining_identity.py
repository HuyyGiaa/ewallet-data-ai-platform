"""P3 M3 F07: a KFP retraining run is reused only with identical inputs.

    uv run --locked --project ai_platform/ml/pipelines python -m unittest \\
      tests.unit.test_ml_m3_retraining_identity
"""

from __future__ import annotations

import unittest
from types import SimpleNamespace

from ops.mlops.submit_f9_run import _parameter, run_identity, submit_once, with_decision


class FakeKfp:
    def __init__(self) -> None:
        self.runs = []

    def create_experiment(self, name):
        return SimpleNamespace(experiment_id="e1")

    def list_runs(self, experiment_id, page_size, filter):
        return SimpleNamespace(runs=list(self.runs))

    def get_run(self, run_id):
        return next(run for run in self.runs if run.run_id == run_id)

    def create_run_from_pipeline_package(self, package, arguments, run_name, **kwargs):
        run = SimpleNamespace(run_id=f"r{len(self.runs) + 1}", display_name=run_name,
                              runtime_config=SimpleNamespace(parameters=dict(arguments)))
        self.runs.append(run)
        return run


class RetrainingIdentityTest(unittest.TestCase):
    # 10. retraining run identity
    def test_identity_changes_with_lineage_and_split(self) -> None:
        base = {"label_as_of": "2026-07-31T23:59:59+00:00", "maturity_days": 7, "test_start": "a"}
        self.assertEqual(run_identity("p", base), run_identity("p", dict(base)))
        for change in ({"label_as_of": "2026-08-31T23:59:59+00:00"}, {"test_start": "b"}, {"maturity_days": 14}):
            self.assertNotEqual(run_identity("p", base), run_identity("p", {**base, **change}))
        self.assertNotEqual(run_identity("p", base), run_identity("q", base))

    def test_existing_run_with_other_parameters_is_never_followed(self) -> None:
        client = FakeKfp()
        submit_once(client, "p.yaml", "f9", "f9-retrain-w1-x", {"label_as_of": "A", "maturity_days": 7})
        reused = submit_once(client, "p.yaml", "f9", "f9-retrain-w1-x", {"label_as_of": "A", "maturity_days": 7})
        self.assertEqual(("r1", "e1", True), reused)
        client.runs[0].runtime_config.parameters["maturity_days"] = 7.0  # KFP returns integers as floats
        self.assertTrue(submit_once(client, "p.yaml", "f9", "f9-retrain-w1-x",
                                    {"label_as_of": "A", "maturity_days": 7})[2])
        with self.assertRaises(SystemExit):
            submit_once(client, "p.yaml", "f9", "f9-retrain-w1-x", {"label_as_of": "B", "maturity_days": 7})
        self.assertEqual(1, len(client.runs))

    def test_submission_requires_a_retraining_recommendation(self) -> None:
        with self.assertRaises(SystemExit):
            with_decision({"retrain": False, "retrain_blockers": ["SYNTHETIC_SHIFT"]}, {})
        decision = {"retrain": True, "retraining_request": {"parameters": {"label_as_of": "A"}}}
        self.assertEqual({"label_as_of": "A", "git_commit_sha": "c"}, with_decision(decision, {"git_commit_sha": "c"}))
        with self.assertRaises(SystemExit):
            with_decision(decision, {"label_as_of": "B"})

    def test_pair_mode_flag_reaches_kfp_as_a_boolean(self) -> None:
        self.assertEqual((True, False, "7", "rehearsal-5gb-v1"),
                         tuple(map(_parameter, ("true", "false", "7", "rehearsal-5gb-v1"))))
        self.assertNotEqual(run_identity("p", {"ab_pair": True}), run_identity("p", {}))


if __name__ == "__main__":
    unittest.main()
