"""Isolated acceptance copy of an accepted stable root: Delta SHALLOW CLONE, no data copied.

Every table recorded in the accepted root's ``_control/progress`` (the latest dp1,
dp2 and dp3 rows) is cloned at exactly the recorded output version into a fresh
root, and the progress rows are copied. The clone has its own transaction log:
incremental runs, MERGE and deletes on it write new files below the clone root
and never modify the accepted root (its data files are only referenced). Never
VACUUM a clone root: the referenced files belong to the accepted root.
"""

from __future__ import annotations

import argparse
import json
import sys
from datetime import datetime, timezone
from pathlib import Path
from typing import Sequence

from data_platform.processing.spark.lakehouse.layout import (
    LakehouseLayout,
    LayoutError,
    add_runtime_arguments,
    runtime_environ,
)


def accepted_versions(progress_rows) -> dict[str, int]:
    """``zone.table -> version``: the last version each table got from a recorded stage run.

    Rows are applied in completion order, so a later no-op run (empty output) keeps the
    earlier version instead of dropping the table.
    """
    versions: dict[str, int] = {}
    stages = set()
    for row in sorted(progress_rows, key=lambda r: (r["completed_at"], r["run_id"])):
        stages.add(row["stage"])
        versions.update({k: int(v) for k, v in dict(row["output_versions"] or {}).items()})
    missing = {"dp1", "dp2", "dp3"} - stages
    if missing:
        raise LayoutError(f"accepted root has no progress row for {sorted(missing)}")
    return versions


def clone(spark, source_root: str, output_root: str, *, zones=("bronze", "silver", "gold", "features"),
          copy_progress: bool = True) -> dict:
    from data_platform.processing.spark.lakehouse import delta_io as dio

    src, out = LakehouseLayout(source_root), LakehouseLayout(output_root)
    if src.root == out.root:
        raise LayoutError("the clone root must differ from the accepted root")
    if dio.table_exists(spark, out.progress_uri):
        raise LayoutError(f"{out.root} already holds a lakehouse; use a fresh clone root")
    progress = spark.read.format("delta").load(src.progress_uri)
    versions = accepted_versions(progress.collect())
    cloned = {}
    for name, version in sorted(versions.items()):
        zone, table = name.split(".", 1)
        if zone not in zones:
            continue
        source, target = src.table_uri(zone, table), out.table_uri(zone, table)
        spark.sql(f"CREATE TABLE delta.`{target}` SHALLOW CLONE delta.`{source}` VERSION AS OF {version}")
        files = int(spark.sql(f"DESCRIBE DETAIL delta.`{target}`").first()["numFiles"])
        source_files = len(dio.read_at(spark, source, version).inputFiles())
        if files != source_files:
            raise LayoutError(f"{name}: clone has {files} files, source v{version} has {source_files}")
        cloned[name] = {"source_version": version, "files": files, "clone_version": 0}
    if copy_progress:
        progress.write.format("delta").mode("errorifexists").save(out.progress_uri)
    return {"source_root": src.root, "output_root": out.root, "zones": list(zones), "tables": cloned,
            "progress_rows": progress.count() if copy_progress else 0,
            "created_at": datetime.now(timezone.utc).isoformat()}


def parse_args(argv: Sequence[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--source-root", required=True)
    parser.add_argument("--output-root", required=True)
    parser.add_argument("--zones", default="bronze,silver,gold,features",
                        help="zones to clone; 'bronze' alone builds an A4 reference root")
    parser.add_argument("--no-progress", action="store_true", help="do not copy _control/progress (A4 reference)")
    parser.add_argument("--environment", choices=("local", "dev", "gcp"), default="local")
    parser.add_argument("--runtime-config-file")
    add_runtime_arguments(parser)
    args = parser.parse_args(argv)
    if "acceptance" not in args.output_root.rstrip("/").rsplit("/", 1)[-1]:
        parser.error("the clone root's last path segment must contain 'acceptance'")
    LakehouseLayout(args.source_root)
    LakehouseLayout(args.output_root)
    return args


def main(argv: Sequence[str] | None = None) -> int:
    args = parse_args(argv)
    from data_platform.config import load_runtime_config, load_runtime_config_file
    from data_platform.processing.spark.common.spark_session import create_spark_session

    environ = runtime_environ(args)
    base = (load_runtime_config_file(Path(args.runtime_config_file), args.environment, environ=environ)
            if args.runtime_config_file else load_runtime_config(args.environment, environ=environ))
    layout = LakehouseLayout(args.output_root)
    spark = create_spark_session(app_name="ewallet-lakehouse-clone", stage="dp1-bronze", optimized=True,
                                 runtime_config=layout.runtime_config(base))
    try:
        result = clone(spark, args.source_root, args.output_root, zones=tuple(args.zones.split(",")),
                       copy_progress=not args.no_progress)
    finally:
        spark.stop()
    print(json.dumps({"clone": result}, default=str, sort_keys=True))
    return 0


if __name__ == "__main__":
    sys.exit(main())
