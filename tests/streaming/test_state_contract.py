"""State-compatibility fingerprint (class C1 gate of the streaming production release)."""

from __future__ import annotations

import json
from pathlib import Path
import unittest

from data_platform.streaming.flink import state_contract

ROOT = Path(__file__).resolve().parents[2]


def sources() -> dict[str, str]:
    return {path: (ROOT / path).read_text(encoding="utf-8") for path in state_contract.FILES}


class StateContractTests(unittest.TestCase):
    def test_the_reviewed_contract_records_the_current_fingerprint(self) -> None:
        # A failure here means a state-relevant change: it is class C2 (an owner state campaign), not a
        # release; update jenkins/cd/streaming-production.contract.json only with that approval.
        contract = json.loads((ROOT / "jenkins/cd/streaming-production.contract.json").read_text(encoding="utf-8"))
        self.assertEqual(contract["state_fingerprint"], state_contract.fingerprint(sources())["all"])

    def test_comments_and_docstrings_change_nothing(self) -> None:
        base = sources()
        edited = dict(base)
        edited[state_contract.OPERATORS] = "# a new comment\n" + base[state_contract.OPERATORS].replace(
            "class ", "# note\nclass ", 1)
        self.assertEqual([], state_contract.differences(state_contract.fingerprint(base),
                                                         state_contract.fingerprint(edited)))

    def test_state_relevant_changes_are_detected(self) -> None:
        base = sources()
        cases = {
            "descriptors": (state_contract.OPERATORS, '"transaction-seen"', '"transaction-seen-v2"'),
            "uids": (state_contract.JOB, '"block-a-transaction-dedup-v1"', '"block-a-transaction-dedup-v2"'),
            "kafka": (state_contract.TOPICS, "ewallet-block-a-flink-v1", "ewallet-block-a-flink-v2"),
        }
        for fact, (path, old, new) in cases.items():
            with self.subTest(fact):
                self.assertIn(old, base[path])
                edited = {**base, path: base[path].replace(old, new)}
                changed = state_contract.differences(state_contract.fingerprint(base), state_contract.fingerprint(edited))
                self.assertTrue(any(fact in item for item in changed), changed)

    def test_the_canonical_form_does_not_depend_on_the_python_version(self) -> None:
        # ast.dump differs between 3.10 (Flink image), 3.12 (Jenkins tooling) and 3.13; this form must not.
        import ast

        tree = ast.parse("class A:\n    def f(self, x=None):\n        return g(x, k=1)\n")
        self.assertEqual(
            "Module(body=[ClassDef(name='A',body=[FunctionDef(name='f',args=arguments(args=[arg(arg='self'),"
            "arg(arg='x')],defaults=[Constant()]),body=[Return(value=Call(func=Name(id='g'),"
            "args=[Name(id='x')],keywords=[keyword(arg='k',value=Constant(value=1))]))])])])",
            state_contract._dump(tree))

    def test_a_missing_file_is_an_error_not_a_match(self) -> None:
        with self.assertRaises(state_contract.StateContractError):
            state_contract.fingerprint({**sources(), state_contract.RECORDS: None})  # type: ignore[dict-item]

    def test_the_flink_version_comes_from_the_image_dockerfile(self) -> None:
        text = (ROOT / "infra/docker/flink-benchmark/Dockerfile").read_text(encoding="utf-8")
        self.assertRegex(state_contract.flink_version_of_dockerfile(text) or "", r"^[0-9]+\.[0-9]+\.[0-9]+$")
        self.assertIsNone(state_contract.flink_version_of_dockerfile("FROM python:3.11"))


if __name__ == "__main__":
    unittest.main()
