"""CDC landing job SQL: the Debezium filter and the landing contract (no Flink needed)."""

from __future__ import annotations

import unittest

from data_platform.streaming.flink import cdc_landing_job as job


class CdcLandingStatementsTest(unittest.TestCase):
    def setUp(self):
        self.catalog, self.source, self.sink, self.insert = job.statements(
            bootstrap_servers="redpanda:29092", topic="ewallet.transactions.raw.v1", group_id="g",
            landing_path="gs://bucket/root/bronze/transactions_cdc")

    def test_sink_is_the_delta_landing_table_with_cdc_and_audit_columns(self):
        self.assertIn("'connector'='delta'", self.sink)
        self.assertIn("'table-path'='gs://bucket/root/bronze/transactions_cdc'", self.sink)
        for column in ("_cdc_op STRING", "_cdc_version BIGINT", "_kafka_partition INT", "_kafka_offset BIGINT"):
            self.assertIn(column, self.sink)
        for column in job.COLUMNS:
            self.assertIn(f"`{column}`", self.insert)

    def test_only_ordered_debezium_changes_with_an_id_are_landed(self):
        self.assertIn("op IN ('c', 'r', 'u', 'd')", self.insert)
        self.assertIn("source.lsn IS NOT NULL", self.insert)
        self.assertIn("transaction_id END IS NOT NULL", self.insert)
        self.assertIn("CASE WHEN op = 'd' THEN `before`.`amount` ELSE `after`.`amount` END", self.insert)

    def test_source_reads_committed_records_of_the_raw_topic(self):
        self.assertIn("'topic'='ewallet.transactions.raw.v1'", self.source)
        self.assertIn("'properties.isolation.level'='read_committed'", self.source)
        self.assertIn("'json.ignore-parse-errors'='true'", self.source)

    def test_landing_path_must_be_the_dp1_contract(self):
        with self.assertRaises(SystemExit):
            job.main(["--bootstrap-servers", "x:1", "--landing-path", "gs://bucket/root/bronze/transactions"])


if __name__ == "__main__":
    unittest.main()
