"""First-deployment Silver replay feeder with bounded-memory external sorting.

Stable layout (``--silver-version-transactions/--silver-version-devices``): the
cutover is derived from the pinned Silver snapshot (:class:`CutoverContract`),
checked against the DP2/DP3 progress of the same lakehouse root, and written
next to the bootstrap as ``--cutover-out`` before any record is published.

Compact by construction: only the snapshot's last ``history_window`` (30 d 10 min,
the longest feature window plus allowed lateness) is replayed as events. Older
history contributes one seed per entity instead: device ``first_seen_at`` and the
account's last transaction time before the window (aggregated in Arrow). When the
snapshot already holds live CDC transactions (P1: May history, December CDC), the
window holds only those, so the bootstrap is the seeds plus a handful of events.

The CDC barrier is the largest source LSN (``_cdc_version``) in
``bronze/transactions`` at the version DP2 consumed for the pinned Silver snapshot:
every change at or below it is in the snapshot, every later change is live. A
``--cdc-barrier-lsn`` that differs from it is refused. A summary JSON (window,
seeds, barrier) is printed at the end.
"""

from __future__ import annotations

import argparse
import heapq
import json
import tempfile
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path
from urllib.parse import urlparse

from data_platform.streaming.bootstrap.silver import (
    BootstrapProvenance,
    CanonicalSilverBootstrapSource,
    CutoverContract,
    DeltaSilverBootstrapReader,
    SilverBootstrapAdapter,
)
from data_platform.streaming.contracts.topics import TOPICS
from data_platform.streaming.messaging.redpanda import RedpandaConfig, RedpandaEventPublisher


def _manifest(source, client=None):
    parsed = urlparse(source.manifest_uri)
    if parsed.scheme == "file":
        return BootstrapProvenance.validate(json.loads(Path(parsed.path).read_text()), source)
    if client is None:
        from google.cloud import storage

        client = storage.Client()
    payload = json.loads(client.bucket(parsed.netloc).blob(parsed.path.lstrip("/")).download_as_text())
    return BootstrapProvenance.validate(payload, source)


def latest_progress(lakehouse_root: str, storage_options=None) -> dict[str, dict]:
    """Latest ``_control/progress`` row per stage of a stable lakehouse root."""
    from deltalake import DeltaTable

    rows = DeltaTable(f"{lakehouse_root.rstrip('/')}/_control/progress",
                      storage_options=dict(storage_options or {})).to_pyarrow_table().to_pylist()
    latest: dict[str, dict] = {}
    for row in sorted(rows, key=lambda item: (item["completed_at"], item["run_id"])):
        latest[row["stage"]] = {
            "run_id": row["run_id"],
            "source_versions": dict(row["source_versions"] or []),
            "output_versions": dict(row["output_versions"] or []),
        }
    return latest


def cdc_barrier_lsn(lakehouse_root: str, progress: dict[str, dict], storage_options=None) -> int:
    """Largest ``_cdc_version`` of ``bronze/transactions`` at the version DP2 consumed (0 if none)."""
    import pyarrow.compute as pc
    from deltalake import DeltaTable

    version = (progress.get("dp2") or {}).get("source_versions", {}).get("bronze.transactions")
    if version is None:
        raise ValueError("DP2 progress records no bronze.transactions source version")
    table = DeltaTable(f"{lakehouse_root.rstrip('/')}/bronze/transactions", version=int(version),
                       storage_options=dict(storage_options or {}))
    dataset = table.to_pyarrow_dataset()
    if "_cdc_version" not in dataset.schema.names:
        return 0
    barrier = 0
    for batch in dataset.scanner(columns=["_cdc_version"], batch_size=1_000_000).to_batches():
        value = pc.max(batch.column(0)).as_py()
        if value is not None and value > barrier:
            barrier = int(value)
    return barrier


def _external_order(events, directory: Path, chunk_size: int = 50_000):
    paths = []
    chunk = []
    for event in events:
        chunk.append(event)
        if len(chunk) >= chunk_size:
            paths.append(_write_chunk(chunk, directory, len(paths)))
            chunk = []
    if chunk:
        paths.append(_write_chunk(chunk, directory, len(paths)))
    streams = [path.open(encoding="utf-8") for path in paths]
    try:
        keyed = []
        for index, stream in enumerate(streams):
            line = stream.readline()
            if line:
                event = json.loads(line)
                heapq.heappush(keyed, (event["event_time"], event["transaction_id"], index, line))
        while keyed:
            _, _, index, line = heapq.heappop(keyed)
            yield line.rstrip("\n")
            next_line = streams[index].readline()
            if next_line:
                event = json.loads(next_line)
                heapq.heappush(keyed, (event["event_time"], event["transaction_id"], index, next_line))
    finally:
        for stream in streams:
            stream.close()


def _write_chunk(events, directory: Path, index: int) -> Path:
    events.sort(key=lambda event: (event.event_time, event.transaction_id))
    path = directory / f"bootstrap-{index:06d}.jsonl"
    with path.open("w", encoding="utf-8") as stream:
        for event in events:
            stream.write(event.to_json() + "\n")
    return path


def main(argv=None) -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--bootstrap-servers", required=True)
    parser.add_argument("--silver-root", required=True)
    parser.add_argument("--manifest-uri", required=True)
    parser.add_argument("--source-run-id", required=True)
    parser.add_argument("--dataset-version", required=True)
    parser.add_argument("--cutover", help="legacy run-scoped mode; stable mode derives T0")
    parser.add_argument("--silver-version-transactions", type=int)
    parser.add_argument("--silver-version-devices", type=int)
    parser.add_argument("--cdc-barrier-lsn", type=int,
                        help="stable mode, optional: expected barrier; refused if it differs from the snapshot's")
    parser.add_argument("--cutover-out", help="stable mode: local path of the cutover contract JSON")
    parser.add_argument("--staging-dir")
    args = parser.parse_args(argv)
    versions = None
    if args.silver_version_transactions is not None or args.silver_version_devices is not None:
        versions = {"transactions": args.silver_version_transactions, "devices": args.silver_version_devices}
    source = CanonicalSilverBootstrapSource(args.silver_root, args.source_run_id, args.dataset_version,
                                            manifest_uri=args.manifest_uri, silver_versions=versions)
    _manifest(source)
    reader = DeltaSilverBootstrapReader(source)
    adapter = SilverBootstrapAdapter(source)
    started = time.monotonic()
    barrier = None
    if source.stable:
        if not args.cutover_out:
            raise ValueError("stable bootstrap requires --cutover-out")
        lakehouse_root = source.silver_root[: -len("/silver")]
        progress = latest_progress(lakehouse_root)
        barrier = cdc_barrier_lsn(lakehouse_root, progress)
        if args.cdc_barrier_lsn is not None and args.cdc_barrier_lsn != barrier:
            raise ValueError(f"--cdc-barrier-lsn {args.cdc_barrier_lsn} differs from the snapshot barrier {barrier}")
        contract = CutoverContract.from_snapshot(
            dataset_version=source.dataset_version, silver_root=source.silver_root, silver_versions=versions,
            latest_event_time=reader.latest_event_time(), cdc_barrier_lsn=barrier)
        contract.require_consistent_snapshot(progress)
        Path(args.cutover_out).write_text(contract.to_json() + "\n")
        cutover, replay_start = contract.t0, contract.replay_start
    else:
        cutover = datetime.fromisoformat(args.cutover.replace("Z", "+00:00"))
        if cutover.tzinfo is None:
            raise ValueError("cutover must be timezone-aware")
        cutover = cutover.astimezone(timezone.utc)
        replay_start = cutover - timedelta(days=30)
    first_seen = adapter.device_first_seen(reader.device_rows())
    anchors = reader.pre_window_account_anchors(replay_start)
    publisher = RedpandaEventPublisher(RedpandaConfig(args.bootstrap_servers, client_id="ewallet-bootstrap-v1"))
    context = tempfile.TemporaryDirectory(dir=args.staging_dir)
    in_window = {"device": set(), "account": set()}
    counts = {"window_events": 0, "device_seeds": 0, "account_seeds": 0}

    def window_events():
        for row in reader.transaction_rows(replay_start, cutover):
            event = adapter.to_event(row)
            in_window["device"].add(event.device_id)
            in_window["account"].add(event.account_id)
            counts["window_events"] += 1
            yield event

    try:
        identity = {"dataset_version": source.dataset_version, "source_run_id": source.source_run_id,
                    "cutover": cutover.isoformat()}
        for event_json in _external_order(window_events(), Path(context.name)):
            event = json.loads(event_json)
            envelope = {
                "kind": "BOOTSTRAP",
                "dataset_version": source.dataset_version,
                "source_run_id": source.source_run_id,
                "cutover": cutover.isoformat(),
                "online_enabled": False,
                "device_first_seen_iso": first_seen.get(event["device_id"]).isoformat() if event["device_id"] in first_seen else None,
                "account_anchor_iso": anchors.get(event["account_id"]).isoformat() if event["account_id"] in anchors else None,
                "event": event,
            }
            publisher.publish_payload(TOPICS["raw"].name, event["transaction_id"], json.dumps(envelope, sort_keys=True, separators=(",", ":")), partition=0)
        # Entities with history but no event in the replay window still need their
        # device first-seen / account pre-window anchor (otherwise the first live event
        # gets device_age 0 / no seconds-since-last): seed state only, no features.
        for kind, values in (("device", first_seen), ("account", anchors)):
            for entity_id in sorted(set(values) - in_window[kind]):
                seed = {"kind": "BOOTSTRAP_SEED", **identity, "entity": kind, "entity_id": entity_id,
                        "device_first_seen_iso" if kind == "device" else "account_anchor_iso":
                            values[entity_id].isoformat()}
                publisher.publish_payload(TOPICS["raw"].name, f"seed:{kind}:{entity_id}",
                                          json.dumps(seed, sort_keys=True, separators=(",", ":")), partition=0)
                counts[f"{kind}_seeds"] += 1
        marker = {"kind": "BOOTSTRAP_COMPLETE", **identity}
        publisher.publish_payload(TOPICS["raw"].name, "bootstrap-control", json.dumps(marker, sort_keys=True), partition=0)
        if publisher.flush(timeout=60.0) != 0:
            raise RuntimeError("bootstrap replay stopped with undelivered records")
    finally:
        context.cleanup()
    print(json.dumps({"status": "PUBLISHED", **identity, "replay_start": replay_start.isoformat(),
                      "cdc_barrier_lsn": barrier, "silver_versions": versions, **counts,
                      "devices_with_first_seen": len(first_seen), "accounts_with_anchor": len(anchors),
                      "elapsed_seconds": round(time.monotonic() - started, 1)}, sort_keys=True), flush=True)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
