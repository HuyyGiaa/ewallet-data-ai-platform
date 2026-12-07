"""Build the fraud training dataset from the canonical lakehouse through Feast.

This is KFP step 1 (``build_training_set``) and the window builder of the
monitoring DAG. It replaces the old external training snapshot:

1. read ``silver.transactions`` and ``silver.fraud_labels`` (Delta) and keep a
   deterministic, label-independent hash sample of transactions;
2. keep only matured labels: Silver labels carry no assignment time, so the
   transaction event time is the maturity proxy
   (``event_timestamp <= label_as_of - maturity_days``);
3. retrieve the 31 historical features point-in-time through Feast 0.68 with
   the DuckDB offline store reading the four feature Delta tables in place;
4. add the request fields and the 6 derived features (41 model inputs), assign
   the temporal split and validate with the existing F7 contract;
5. write ``split=<name>/part-00000.parquet`` plus ``manifest.json`` into the
   output directory (a KFP artifact), with the Delta versions read.

Labels never enter the Feast entity dataframe.

``purpose="monitoring"`` builds a drift window instead: rows after the
maturity cut-off and live transactions without a label are kept with a null
label (counted in the manifest, never filled with 0), so drift covers the whole
window while supervised metrics use only the matured, labelled rows. Training
keeps the strict one-to-one label join.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import shutil
import tempfile
import time
from datetime import timedelta
from pathlib import Path

import numpy as np
import pandas as pd
import pyarrow as pa
import pyarrow.compute as pc

from ai_platform.features.feast.schema import FEATURE_SPECS
from ai_platform.ml.training.build import (
    FEAST_ENTITY_COLUMNS,
    assemble_training_frame,
    null_rates,
)
from ai_platform.ml.training.contract import MODEL_FEATURE_COLUMNS, OUTPUT_COLUMNS
from ai_platform.ml.training.source import join_monitoring_labels, join_transactions_labels
from ai_platform.ml.training.temporal import SPLIT_ORDER, split_boundaries
from ai_platform.ml.training.validation import validate_training_frame

DATASET_SCHEMA_VERSION = "ml-r1-training-dataset-v1"
DEFAULT_LABEL_AS_OF = "2026-05-31T23:59:59Z"
DEFAULT_MATURITY_DAYS = 7
DEFAULT_SAMPLE_MODULUS = 100
PURPOSES = ("training", "monitoring")
TRANSACTION_COLUMNS = (
    "transaction_id", "user_id", "account_id", "device_id", "merchant_id",
    "amount", "type", "channel", "timestamp",
)
LABEL_COLUMNS = ("transaction_id", "label", "fraud_type")

# XXH64 primes. ``xxhash64_long`` reproduces Spark's ``xxhash64(<bigint>)``
# (seed 42), so the sample is the one the old Dataproc exporter selected with
# ``pmod(xxhash64(event_timestamp_us), modulus) = 0``.
_P1, _P2 = np.uint64(0x9E3779B185EBCA87), np.uint64(0xC2B2AE3D27D4EB4F)
_P3, _P4 = np.uint64(0x165667B19E3779F9), np.uint64(0x85EBCA77C2B2AE63)
_P5 = np.uint64(0x27D4EB2F165667C5)
SPARK_XXHASH_SEED = 42


def _rotl(value: np.ndarray, bits: int) -> np.ndarray:
    return (value << np.uint64(bits)) | (value >> np.uint64(64 - bits))


def xxhash64_long(values: np.ndarray, seed: int = SPARK_XXHASH_SEED) -> np.ndarray:
    """Vectorised XXH64 of 8-byte little-endian integers (Spark ``hashLong``)."""
    with np.errstate(over="ignore"):
        k1 = np.asarray(values, dtype=np.int64).view(np.uint64) * _P2
        k1 = _rotl(k1, 31) * _P1
        h = np.uint64(seed) + _P5 + np.uint64(8)
        h = _rotl(h ^ k1, 27) * _P1 + _P4
        h ^= h >> np.uint64(33)
        h *= _P2
        h ^= h >> np.uint64(29)
        h *= _P3
        h ^= h >> np.uint64(32)
    return h.view(np.int64)


def sample_mask(event_timestamp_us: np.ndarray, modulus: int) -> np.ndarray:
    """Label-independent sample: ``pmod(xxhash64(event_timestamp_us), modulus) == 0``."""
    if modulus <= 0:
        raise ValueError("sample modulus must be positive")
    return np.mod(xxhash64_long(event_timestamp_us), modulus) == 0


def delta_version(path: str | Path) -> int:
    from deltalake import DeltaTable

    return int(DeltaTable(str(path)).version())


def read_sampled_transactions(
    path: str | Path,
    *,
    modulus: int,
    start: pd.Timestamp | None,
    end: pd.Timestamp,
) -> pd.DataFrame:
    """Scan Silver transactions batch by batch and keep the sampled, matured rows.

    Only about ``1/modulus`` of the rows is ever held in memory.
    """
    from deltalake import DeltaTable

    dataset = DeltaTable(str(path)).to_pyarrow_dataset()
    kept = []
    for batch in dataset.to_batches(columns=list(TRANSACTION_COLUMNS)):
        micros = pc.cast(batch.column("timestamp"), pa.timestamp("us")).cast(pa.int64())
        micros = micros.to_numpy(zero_copy_only=False)
        mask = sample_mask(micros, modulus) & (micros <= end.value // 1000)
        if start is not None:
            mask &= micros >= start.value // 1000
        if mask.any():
            kept.append(batch.filter(pa.array(mask)).to_pandas())
    if not kept:
        raise ValueError("no sampled transactions in the requested window")
    frame = pd.concat(kept, ignore_index=True)
    frame["event_timestamp"] = pd.to_datetime(frame.pop("timestamp"), utc=True).astype(
        "datetime64[ns, UTC]"
    )
    return frame


def read_labels(path: str | Path, transaction_ids: pd.Series) -> pd.DataFrame:
    from deltalake import DeltaTable

    dataset = DeltaTable(str(path)).to_pyarrow_dataset()
    table = dataset.to_table(
        columns=list(LABEL_COLUMNS),
        filter=pc.field("transaction_id").isin(pa.array(transaction_ids.astype(str))),
    )
    return table.to_pandas()


def feast_store(features_root: str | Path, work_dir: Path, memory_limit: str):
    """A throwaway Feast repo whose FileSources are the canonical Delta tables."""
    import ibis
    from feast import FeatureStore

    from ai_platform.features.feast.feature_repo.feature_definitions import (
        build_feature_objects,
    )

    backend = ibis.get_backend()  # the DuckDB connection Feast's offline store uses
    backend.raw_sql(f"SET memory_limit='{memory_limit}'")
    backend.raw_sql(f"SET temp_directory='{work_dir / 'duckdb-spill'}'")
    backend.raw_sql("SET preserve_insertion_order=false")
    (work_dir / "feature_store.yaml").write_text(
        "project: ewallet_fraud\nregistry: registry.db\nprovider: local\n"
        "offline_store:\n  type: duckdb\nonline_store: null\n"
        "entity_key_serialization_version: 3\nauth:\n  type: no_auth\n",
        encoding="utf-8",
    )
    entities, _, views = build_feature_objects(str(features_root), source_format="delta")
    store = FeatureStore(repo_path=str(work_dir))
    store.apply([*entities.values(), *views.values()])
    return store


def retrieve_historical(store, entity_frame: pd.DataFrame) -> pd.DataFrame:
    """Per-view PIT retrieval; rows without a merchant keep null merchant features."""
    from ai_platform.features.feast.retrieval.historical import retrieve_feature_view

    result = entity_frame.reset_index(drop=True).copy()
    for view_name in FEATURE_SPECS:
        retrieved = retrieve_feature_view(store, view_name, entity_frame)
        columns = [f"{view_name}__{name}" for name in FEATURE_SPECS[view_name]["features"]]
        result[columns] = retrieved[columns].to_numpy()
    return result


def _file_sha256(path: Path) -> str:
    return hashlib.sha256(path.read_bytes()).hexdigest()


def registry_sha256(store) -> str:
    """Fingerprint of the applied Feast definitions (entity and view specs).

    Feast's created/updated timestamps are cleared, so the same definitions
    over the same roots always give the same value; the raw ``registry.db``
    bytes change on every apply.
    """
    digest = hashlib.sha256()
    for item in sorted([*store.list_entities(), *store.list_feature_views()], key=lambda o: o.name):
        spec = item.to_proto().spec
        if "batch_source" in spec.DESCRIPTOR.fields_by_name:
            spec.batch_source.ClearField("meta")
        digest.update(spec.SerializeToString(deterministic=True))
    return digest.hexdigest()


def build_training_set(
    *,
    features_root: str,
    transactions_root: str,
    labels_root: str,
    output: Path,
    dataset_version: str,
    label_as_of: str = DEFAULT_LABEL_AS_OF,
    maturity_days: int = DEFAULT_MATURITY_DAYS,
    sample_modulus: int = DEFAULT_SAMPLE_MODULUS,
    validation_start: str = "",
    test_start: str = "",
    window_start: str = "",
    window_end: str = "",
    duckdb_memory_limit: str = "2GB",
    purpose: str = "training",
) -> dict[str, object]:
    """``window_start``/``window_end`` bound the transactions. For training the
    end is never later than the label maturity cut-off; a monitoring window
    keeps its end and needs ``label_as_of`` at or after it."""
    started = time.perf_counter()
    request = window_request(
        features_root=features_root, transactions_root=transactions_root, labels_root=labels_root,
        dataset_version=dataset_version, label_as_of=label_as_of, maturity_days=maturity_days,
        sample_modulus=sample_modulus, validation_start=validation_start, test_start=test_start,
        window_start=window_start, window_end=window_end, purpose=purpose,
    )
    monitoring = purpose == "monitoring"
    validation, test = split_boundaries(validation_start, test_start)
    as_of = pd.Timestamp(label_as_of).tz_convert("UTC")
    matured_until = as_of - timedelta(days=maturity_days)
    start = pd.Timestamp(window_start).tz_convert("UTC") if window_start else None
    if monitoring:
        if not window_end:
            raise ValueError("a monitoring window needs window_end")
        end = pd.Timestamp(window_end).tz_convert("UTC")
        if as_of < end:
            # Typically the historical default cut-off reused for newer data.
            raise ValueError(f"label_as_of {as_of.isoformat()} precedes the window end {end.isoformat()}")
    else:
        end = min(matured_until, pd.Timestamp(window_end).tz_convert("UTC")) if window_end else matured_until
    feature_tables = {
        spec["table"]: f"{features_root.rstrip('/')}/{spec['table']}"
        for spec in FEATURE_SPECS.values()
    }
    versions_before = {name: delta_version(path) for name, path in feature_tables.items()}
    source_versions = {
        "silver.transactions": delta_version(transactions_root),
        "silver.fraud_labels": delta_version(labels_root),
    }

    transactions = read_sampled_transactions(
        transactions_root, modulus=sample_modulus, start=start, end=end
    )
    labels = read_labels(labels_root, transactions["transaction_id"])
    if monitoring:
        source = join_monitoring_labels(transactions, labels)
        unlabeled = int(source["label"].isna().sum())
        immature = source["label"].notna() & (source["event_timestamp"] > matured_until)
        source.loc[immature, ["label", "fraud_type"]] = None
        label_coverage = {"matured_labeled": int(source["label"].notna().sum()),
                          "immature_label_withheld": int(immature.sum()), "unlabeled": unlabeled}
    else:
        source = join_transactions_labels(transactions, labels)
        label_coverage = {"matured_labeled": int(len(source)), "immature_label_withheld": 0,
                          "unlabeled": 0}
    source["merchant_present"] = source["merchant_id"].notna()
    source = source.sort_values(["event_timestamp", "transaction_id"]).reset_index(drop=True)

    with tempfile.TemporaryDirectory(prefix="ml-r1-feast-") as work:
        store = feast_store(features_root, Path(work), duckdb_memory_limit)
        historical = retrieve_historical(store, source[list(FEAST_ENTITY_COLUMNS)])
        registry_fingerprint = registry_sha256(store)
    versions_after = {name: delta_version(path) for name, path in feature_tables.items()}
    if versions_after != versions_before:
        raise RuntimeError(
            f"feature tables changed during retrieval: {versions_before} -> {versions_after}"
        )

    frame = assemble_training_frame(source, historical, validation, test)
    validation_report = validate_training_frame(
        frame, source, validation, test, allow_unlabeled=monitoring
    )
    if not monitoring:
        empty = [split for split in SPLIT_ORDER if not (frame["split"] == split).any()]
        if empty:
            raise ValueError(
                f"temporal split leaves {empty} empty: pass validation_start/test_start "
                f"before the maturity cut-off {matured_until.isoformat()}"
            )

    output.mkdir(parents=True, exist_ok=True)
    files = {}
    split_summary = {}
    for split in SPLIT_ORDER:
        part = frame[frame["split"] == split]
        split_summary[split] = {
            "rows": int(len(part)),
            "fraud": int((part["label"] == 1).sum()),
            "normal": int((part["label"] == 0).sum()),
        }
        if part.empty:
            continue
        target = output / f"split={split}" / "part-00000.parquet"
        target.parent.mkdir(parents=True, exist_ok=True)
        part.to_parquet(target, index=False)
        files[target.relative_to(output).as_posix()] = _file_sha256(target)

    manifest = {
        "schema_version": DATASET_SCHEMA_VERSION,
        "purpose": purpose,
        "request": request,
        "label_coverage": label_coverage,
        "dataset_version": dataset_version,
        "source": "canonical lakehouse Delta through Feast 0.68 DuckDB",
        "features_root": features_root,
        "transactions_root": transactions_root,
        "labels_root": labels_root,
        "feature_table_versions": versions_before,
        "source_versions": source_versions,
        "feast_registry_sha256": registry_fingerprint,
        "sampling": {
            "predicate": "pmod(xxhash64(event_timestamp_us), modulus) = 0",
            "modulus": sample_modulus,
            "label_independent": True,
        },
        "labels": {
            "label_as_of": as_of.isoformat(),
            "maturity_days": maturity_days,
            "matured_until": matured_until.isoformat(),
            "maturity_proxy": "transaction event_timestamp (Silver labels carry no assignment time)",
        },
        "window_start": start.isoformat() if start is not None else None,
        "window_end": end.isoformat(),
        "split_boundaries_utc": {
            "validation_start": validation.isoformat(),
            "test_start": test.isoformat(),
        },
        "rows": int(len(frame)),
        "split_summary": split_summary,
        "output_columns": list(OUTPUT_COLUMNS),
        "model_feature_count": len(MODEL_FEATURE_COLUMNS),
        "feature_schema_sha256": hashlib.sha256(
            json.dumps(list(OUTPUT_COLUMNS)).encode()
        ).hexdigest(),
        "files_sha256": files,
        "null_rates": null_rates(frame),
        "labels_passed_to_feast": False,
        "validation": validation_report,
        "runtime_seconds": round(time.perf_counter() - started, 1),
    }
    (output / "manifest.json").write_text(
        json.dumps(manifest, indent=2, sort_keys=True) + "\n", encoding="utf-8"
    )
    return manifest


def window_request(**parameters: object) -> dict[str, object]:
    """Every input that defines a prepared dataset; part of its reuse identity."""
    if parameters["purpose"] not in PURPOSES:
        raise ValueError(f"purpose must be one of {PURPOSES}")
    return {key: ("" if value is None else value) for key, value in sorted(parameters.items())}


def check_reusable(output: Path, request: dict[str, object]) -> dict[str, object]:
    """An existing dataset may be reused only if it was built from the same
    request and its Delta tables have not moved since; otherwise fail closed."""
    manifest = json.loads((output / "manifest.json").read_text(encoding="utf-8"))
    if manifest.get("request") != request:
        raise ValueError(f"{output} was prepared from a different request; use a new output directory")
    current_sources = {
        "silver.transactions": delta_version(request["transactions_root"]),
        "silver.fraud_labels": delta_version(request["labels_root"]),
    }
    current_features = {
        spec["table"]: delta_version(f"{str(request['features_root']).rstrip('/')}/{spec['table']}")
        for spec in FEATURE_SPECS.values()
    }
    if current_sources != manifest["source_versions"] or current_features != manifest["feature_table_versions"]:
        raise ValueError(f"{output} was prepared from other Delta versions; use a new output directory")
    return manifest


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--features-root", required=True)
    parser.add_argument("--transactions-root", required=True)
    parser.add_argument("--labels-root", required=True)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--dataset-version", required=True)
    parser.add_argument("--label-as-of", default=DEFAULT_LABEL_AS_OF)
    parser.add_argument("--maturity-days", type=int, default=DEFAULT_MATURITY_DAYS)
    parser.add_argument("--sample-modulus", type=int, default=DEFAULT_SAMPLE_MODULUS)
    parser.add_argument("--validation-start", default="")
    parser.add_argument("--test-start", default="")
    parser.add_argument("--window-start", default="")
    parser.add_argument("--window-end", default="")
    parser.add_argument("--duckdb-memory-limit", default="2GB")
    parser.add_argument("--purpose", choices=PURPOSES, default="training")
    parser.add_argument("--reuse-if-identical", action="store_true",
                        help="reuse --output if it holds the same request and Delta versions; "
                             "fail if it holds another; else build into <output>.partial and rename")
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    args = parse_args(argv)
    if args.reuse_if_identical and (args.output / "manifest.json").exists():
        request = window_request(
            features_root=args.features_root, transactions_root=args.transactions_root,
            labels_root=args.labels_root, dataset_version=args.dataset_version,
            label_as_of=args.label_as_of, maturity_days=args.maturity_days,
            sample_modulus=args.sample_modulus, validation_start=args.validation_start,
            test_start=args.test_start, window_start=args.window_start,
            window_end=args.window_end, purpose=args.purpose,
        )
        check_reusable(args.output, request)
        print(json.dumps({"reused": str(args.output)}))
        return 0
    target = args.output.with_name(args.output.name + ".partial") if args.reuse_if_identical else args.output
    if target != args.output and target.exists():
        shutil.rmtree(target)  # leftover of an interrupted build of this command
    manifest = build_training_set(
        features_root=args.features_root,
        transactions_root=args.transactions_root,
        labels_root=args.labels_root,
        output=target,
        dataset_version=args.dataset_version,
        label_as_of=args.label_as_of,
        maturity_days=args.maturity_days,
        sample_modulus=args.sample_modulus,
        validation_start=args.validation_start,
        test_start=args.test_start,
        window_start=args.window_start,
        window_end=args.window_end,
        duckdb_memory_limit=args.duckdb_memory_limit,
        purpose=args.purpose,
    )
    if target != args.output:
        target.rename(args.output)
    summary = {key: manifest[key] for key in (
        "dataset_version", "rows", "split_summary", "feature_table_versions",
        "source_versions", "runtime_seconds",
    )}
    print(json.dumps(summary, sort_keys=True))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
