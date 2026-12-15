"""Render (default) or submit the Dataproc batch of ops/gcp/rewrite_gold_money.py.

    python -m ops.gcp.submit_rewrite_gold_money --gold-run-id <run> --batch-id <id> [--execute]
"""

from __future__ import annotations

import argparse
import json
import re
import shlex
import subprocess
from collections.abc import Sequence
from pathlib import Path

from ops.gcp.dataproc_batch_properties import (
    build_dataproc_batch_properties,
    serialize_dataproc_batch_properties,
)
from ops.gcp.rewrite_gold_money import MONEY_COLUMNS
from ops.gcp.submit_dataproc_delta_smoke import (
    TERRAFORM_DEV_ROOT,
    dependency_jar_paths,
    ensure_delta_dependencies,
)
from ops.gcp.submit_source_to_bronze import REPOSITORY_ROOT, CloudRuntime, _validate_id, load_cloud_runtime

JOB_SCRIPT = REPOSITORY_ROOT / "ops/gcp/rewrite_gold_money.py"
_GOLD_RUN = re.compile(r"^[a-z0-9-]+-gold-r[0-9]+$")


def build_command(runtime: CloudRuntime, *, gold_run_id: str, batch_id: str, tables: Sequence[str],
                  drop_dim_merchant: bool, jars: Sequence[Path]) -> tuple[str, ...]:
    batch_id = _validate_id(batch_id, "batch_id")
    if not _GOLD_RUN.fullmatch(gold_run_id):
        raise ValueError("gold_run_id must be a Gold run id such as ab-...-optimized-gold-r261213065158")
    unknown = sorted(set(tables) - set(MONEY_COLUMNS))
    if unknown or not tables:
        raise ValueError(f"unknown or empty tables: {unknown}")
    run_root = f"gs://{runtime.data_bucket}/lakehouse/runs/{gold_run_id}"
    properties = serialize_dataproc_batch_properties(list(build_dataproc_batch_properties(
        performance_tier=runtime.performance_tier, data_bucket=runtime.data_bucket,
        profile="optimized", stage="dp2-gold")))
    return (
        "gcloud", "dataproc", "batches", "submit", "pyspark", str(JOB_SCRIPT),
        f"--batch={batch_id}", f"--project={runtime.project_id}", f"--region={runtime.region}",
        "--version=2.2", f"--service-account={runtime.service_account_email}",
        f"--subnet={runtime.subnet}", "--jars=" + ",".join(str(path) for path in jars),
        f"--deps-bucket=gs://{runtime.temporary_bucket}", f"--staging-bucket={runtime.temporary_bucket}",
        "--ttl=4h", "--labels=component=gold-money-decimal",
        f"--properties={properties}", "--",
        f"--gold-root={run_root}/gold",
        *(f"--table={name}" for name in tables),
        *(("--drop-dim-merchant",) if drop_dim_merchant else ()),
        f"--report={run_root}/evidence/{batch_id}.json",
    )


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--gold-run-id", required=True)
    parser.add_argument("--batch-id", required=True)
    parser.add_argument("--table", action="append", dest="tables", choices=sorted(MONEY_COLUMNS))
    parser.add_argument("--keep-dim-merchant", action="store_true")
    parser.add_argument("--terraform-output-json", type=Path)
    parser.add_argument("--execute", action="store_true")
    args = parser.parse_args(argv)

    if args.terraform_output_json:
        outputs = json.loads(args.terraform_output_json.read_text(encoding="utf-8"))
    else:
        outputs = json.loads(subprocess.run(["terraform", f"-chdir={TERRAFORM_DEV_ROOT}", "output", "-json"],
                                            check=True, text=True, capture_output=True).stdout)
    runtime = load_cloud_runtime(outputs)
    jars = ensure_delta_dependencies() if args.execute else dependency_jar_paths()
    command = build_command(runtime, gold_run_id=args.gold_run_id, batch_id=args.batch_id,
                            tables=args.tables or list(MONEY_COLUMNS),
                            drop_dim_merchant=not args.keep_dim_merchant, jars=jars)
    if not args.execute:
        print("DRY RUN: nothing submitted")
        print(shlex.join(command))
        return 0
    subprocess.run(command, check=True)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
