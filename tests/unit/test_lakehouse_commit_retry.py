"""DP3 reconcile retries a Delta commit conflict a bounded number of times."""

import unittest

from delta import exceptions as dx

from data_platform.processing.spark.lakehouse.stages import retry_on_commit_conflict


class Conflict(dx.ConcurrentAppendException):
    def __init__(self):
        Exception.__init__(self, "concurrent append")


class RetryOnCommitConflictTest(unittest.TestCase):
    def test_conflict_is_retried_then_succeeds(self):
        calls = []

        def action():
            calls.append(1)
            if len(calls) < 3:
                raise Conflict()
            return "done"

        self.assertEqual(retry_on_commit_conflict(action, what="t"), "done")
        self.assertEqual(len(calls), 3)

    def test_gives_up_after_the_last_attempt(self):
        calls = []

        def action():
            calls.append(1)
            raise Conflict()

        with self.assertRaises(dx.ConcurrentAppendException):
            retry_on_commit_conflict(action, what="t", attempts=2)
        self.assertEqual(len(calls), 2)

    def test_other_errors_are_not_retried(self):
        calls = []

        def action():
            calls.append(1)
            raise ValueError("bad data")

        with self.assertRaises(ValueError):
            retry_on_commit_conflict(action, what="t")
        self.assertEqual(len(calls), 1)


if __name__ == "__main__":
    unittest.main()
