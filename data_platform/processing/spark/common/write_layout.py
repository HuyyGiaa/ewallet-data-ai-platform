"""Deterministic physical write layout independent of compute shuffle sizing."""

from __future__ import annotations

from dataclasses import asdict, dataclass
from typing import Any, Mapping, Sequence


@dataclass(frozen=True)
class WriteLayout:
    """``target_tasks`` writer tasks, hashed by the table's partition columns.

    With ``salt_buckets`` > 1 each partition value (one ``event_date``) is split into
    that many slices by ``pmod(xxhash64(salt_column), salt_buckets)``, so one date
    no longer has to be written by a single task. Rows, columns and the Delta
    partition directories are unchanged; only the number of files per date grows.
    """

    target_tasks: int
    max_records_per_file: int
    salt_buckets: int = 1
    salt_column: str | None = None

    def __post_init__(self) -> None:
        if self.target_tasks <= 0 or self.max_records_per_file <= 0 or self.salt_buckets <= 0:
            raise ValueError("write-layout limits must be positive")
        if (self.salt_buckets > 1) != (self.salt_column is not None):
            raise ValueError("salt_buckets > 1 and salt_column must be set together")

    def evidence(self, partition_columns: Sequence[str]) -> dict[str, Any]:
        strategy = (
            "fixed_hash_tasks_by_partition_columns_and_salt"
            if self.salt_buckets > 1
            else "fixed_hash_tasks_by_physical_partition_columns"
        )
        return {
            **asdict(self),
            "partition_columns": list(partition_columns),
            "strategy": strategy,
        }


SILVER_WRITE_LAYOUTS: Mapping[str, WriteLayout] = {
    "transactions": WriteLayout(target_tasks=128, max_records_per_file=2_500_000),
    "balance_snapshots": WriteLayout(target_tasks=48, max_records_per_file=2_500_000),
    "login_events": WriteLayout(target_tasks=48, max_records_per_file=2_500_000),
}

GOLD_WRITE_LAYOUTS: Mapping[str, WriteLayout] = {
    "fact_transactions": WriteLayout(target_tasks=128, max_records_per_file=2_500_000),
    "fact_login_events": WriteLayout(target_tasks=48, max_records_per_file=2_500_000),
    "fact_balance_snapshot": WriteLayout(target_tasks=48, max_records_per_file=2_500_000),
    "obt_transaction_enriched": WriteLayout(
        target_tasks=160, max_records_per_file=2_000_000
    ),
}

#: Optimized profile only (canonical-100gb-v2). The transaction-grain tables are the
#: largest writes; hashing 151 dates into 128/160 tasks leaves ~30 % of the tasks
#: empty and gives others 3-4 whole dates (~2 GB at 100 GB). Eight slices per date
#: in 512 tasks bound a task near 0.4 GB. Other tables keep the shared layout.
OPTIMIZED_WRITE_LAYOUTS: Mapping[tuple[str, str], WriteLayout] = {
    ("dp2-silver", "transactions"): WriteLayout(
        target_tasks=512, max_records_per_file=2_500_000, salt_buckets=8, salt_column="transaction_id"
    ),
    ("dp2-gold", "fact_transactions"): WriteLayout(
        target_tasks=512, max_records_per_file=2_500_000, salt_buckets=8, salt_column="transaction_id"
    ),
    ("dp2-gold", "obt_transaction_enriched"): WriteLayout(
        target_tasks=512, max_records_per_file=2_000_000, salt_buckets=8, salt_column="transaction_id"
    ),
}

FEATURE_WRITE_LAYOUT = WriteLayout(target_tasks=64, max_records_per_file=2_000_000)
DEFAULT_WRITE_LAYOUT = WriteLayout(target_tasks=16, max_records_per_file=2_500_000)


def resolve_write_layout(*, stage: str, table_name: str, optimized: bool = False) -> WriteLayout:
    """Resolve one writer policy without consulting compute shuffle settings."""

    if optimized and (stage, table_name) in OPTIMIZED_WRITE_LAYOUTS:
        return OPTIMIZED_WRITE_LAYOUTS[(stage, table_name)]
    if stage == "dp2-silver":
        return SILVER_WRITE_LAYOUTS.get(table_name, DEFAULT_WRITE_LAYOUT)
    if stage == "dp2-gold":
        return GOLD_WRITE_LAYOUTS.get(table_name, DEFAULT_WRITE_LAYOUT)
    if stage == "dp3-features":
        return FEATURE_WRITE_LAYOUT
    raise ValueError(f"unsupported write-layout stage: {stage}")


def apply_write_layout(
    dataframe: Any,
    *,
    layout: WriteLayout,
    partition_columns: Sequence[str] = (),
) -> Any:
    """Plan a bounded number of output tasks without changing table partitions.

    Hash repartitioning by the existing physical partition columns yields a
    fixed total number of writer tasks. It therefore cannot create
    ``dates × spark.sql.shuffle.partitions`` files by construction.
    """

    if layout.salt_buckets > 1:
        from pyspark.sql import functions as F

        salt = F.pmod(F.xxhash64(F.col(layout.salt_column)), F.lit(layout.salt_buckets))
        return dataframe.repartition(layout.target_tasks, *partition_columns, salt)
    if partition_columns:
        return dataframe.repartition(layout.target_tasks, *partition_columns)
    return dataframe.repartition(layout.target_tasks)
