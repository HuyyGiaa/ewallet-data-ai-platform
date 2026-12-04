"""Run one stable-lakehouse stage (DP1, DP2 or DP3) in full or incremental mode.

The same entry point runs on Dataproc Serverless (``--environment gcp``) and on a
local Spark (``--environment local`` with a ``file://`` root). It writes only below
``--lakehouse-root`` and prints a JSON summary as its last line.

Examples::

    python -m data_platform.processing.spark.lakehouse.run_stage --stage dp1 --mode full \\
        --lakehouse-root file:///tmp/lh --source-dir /tmp/source --run-id local-dp1-001 \\
        --dataset-version local-fixture-v1
    python -m data_platform.processing.spark.lakehouse.run_stage --stage dp3 --mode incremental \\
        --lakehouse-root file:///tmp/lh --run-id local-dp3-002 --dataset-version local-fixture-v1
"""

from __future__ import annotations

import argparse
import json
import logging
import sys
from datetime import timedelta
from pathlib import Path
from typing import Sequence

from data_platform.processing.spark.lakehouse.layout import (
    MODES,
    STAGES,
    LakehouseLayout,
    RunContext,
    add_runtime_arguments,
    runtime_environ,
)

logging.basicConfig(level=logging.INFO, format="%(asctime)s | %(levelname)-8s | %(message)s")
logger = logging.getLogger(__name__)
_SPARK_STAGE = {"dp1": "dp1-bronze", "dp2": "dp2-gold", "dp3": "dp3-features"}


def parse_args(argv: Sequence[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--stage", choices=STAGES, required=True)
    parser.add_argument("--mode", choices=MODES, required=True)
    parser.add_argument("--lakehouse-root", required=True)
    parser.add_argument("--run-id", required=True)
    parser.add_argument("--dataset-version", required=True)
    parser.add_argument("--git-sha", default="unknown")
    parser.add_argument("--airflow-run-id")
    parser.add_argument("--environment", choices=("local", "dev", "gcp"), default="local")
    parser.add_argument("--runtime-config-file", type=Path)
    add_runtime_arguments(parser)
    parser.add_argument("--source-dir", type=Path, help="local fixture source (DP1 full)")
    parser.add_argument("--source-manifest-uri", help="canonical source manifest (DP1 full)")
    parser.add_argument("--no-merchant-history", action="store_true")
    parser.add_argument("--overwrite-existing", action="store_true",
                        help="allow mode=full to replace existing stable tables (approved rebuild)")
    parser.add_argument("--allow-legacy-root", action="store_true")
    parser.add_argument("--allow-backfill", action="store_true")
    parser.add_argument("--max-lateness-days", type=int, default=45)
    parser.add_argument("--pit-sample-modulus", type=int, default=1000)
    args = parser.parse_args(argv)
    if args.stage == "dp1" and args.mode == "full" and not (args.source_dir or args.source_manifest_uri):
        parser.error("DP1 mode=full needs --source-dir or --source-manifest-uri")
    return args


def main(argv: Sequence[str] | None = None) -> int:
    args = parse_args(argv)
    from data_platform.config import load_runtime_config, load_runtime_config_file
    from data_platform.processing.spark.common.spark_session import create_spark_session
    from data_platform.processing.spark.lakehouse.stages import run_stage

    layout = LakehouseLayout(args.lakehouse_root, allow_legacy_root=args.allow_legacy_root)
    run = RunContext(stage=args.stage, mode=args.mode, run_id=args.run_id, dataset_version=args.dataset_version,
                     git_sha=args.git_sha, airflow_run_id=args.airflow_run_id)
    environ = runtime_environ(args)
    base = (load_runtime_config_file(args.runtime_config_file, args.environment, environ=environ)
            if args.runtime_config_file else load_runtime_config(args.environment, environ=environ))
    spark = create_spark_session(app_name=f"ewallet-lakehouse-{args.stage}-{args.mode}",
                                 stage=_SPARK_STAGE[args.stage], optimized=True,
                                 runtime_config=layout.runtime_config(base))
    try:
        result = run_stage(
            spark, layout, run,
            include_merchant_history=not args.no_merchant_history,
            overwrite_existing=args.overwrite_existing,
            local_source_dir=args.source_dir, source_manifest_uri=args.source_manifest_uri,
            pit_sample_modulus=args.pit_sample_modulus,
            max_lateness=timedelta(days=args.max_lateness_days), allow_backfill=args.allow_backfill,
        )
    except Exception:
        logger.exception("lakehouse stage %s %s failed", args.stage, args.mode)
        return 1
    finally:
        spark.stop()
    print(json.dumps({"stage": result.stage, "mode": result.mode, "skipped": result.skipped,
                      "source_versions": result.source_versions, "output_versions": result.output_versions,
                      "details": result.details}, default=str, sort_keys=True))
    return 0


if __name__ == "__main__":
    sys.exit(main())
