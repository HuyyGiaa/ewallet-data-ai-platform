"""Canonical Silver workloads for Flink benchmark R2 (prepared on the host, read-only source).

``prepare`` reads one pinned, time-contiguous slice of ``silver/transactions`` (full
population, no entity sampling) and the DP3 feature rows of the same keys, and writes:

* ``performance-p1/`` and ``performance-p2/``: canonical events only (first 30,000 and all),
  published keyed over the 12 raw partitions;
* ``correctness-small/`` (C1-Small, the R2 correctness workload): one deterministic block of
  3,000 consecutive canonical transactions (full population of that interval, so merchant
  windows inside it are complete) plus 20 duplicate re-deliveries, 10 late-accepted, 5
  too-late and 3 malformed records, keyed over the 12 raw partitions (D7);
* ``correctness/``: the retired 125,681-record C1 (all events + injections); still prepared,
  byte-identical, only so the failed 2026-12-07 C1-B run stays traceable to its input;
* ``dp3_expected.jsonl.gz``: the O1 reference rows;
* manifests with Delta versions, file-list, row, payload and file SHA-256.

The bench image has no deltalake, so extraction runs on the host (see the R2 runbook);
replay and the oracles read only these files. ``selfcheck`` validates the oracles on the
real slice without Flink: the independent O2 recomputation must equal DP3 on every covered
cell, and a deliberately corrupted value must be caught.
"""

from __future__ import annotations

import argparse
import bisect
import gzip
import hashlib
import json
import platform
import subprocess
from dataclasses import replace
from datetime import datetime, timedelta, timezone
from pathlib import Path
from uuid import NAMESPACE_URL, uuid5

from data_platform.streaming.benchmark import oracle
from data_platform.streaming.contracts.events import TransactionEvent

UTC = timezone.utc
SLICE_START = "2026-05-30T00:00:00+00:00"
SLICE_END = "2026-05-31T02:00:00+00:00"
SILVER_VERSION = 2
FEATURE_VERSION = 2
SEED = "flink-r2-v1"
INJECTION_COUNTS = {"LATE_ACCEPTED": 100, "TOO_LATE": 50, "DUPLICATE": 300, "MALFORMED": 3}
LATE_DELAY = timedelta(seconds=300)  # 120 s < lateness <= 720 s -> LATE_ACCEPTED
TOO_LATE_DELAY = timedelta(seconds=1800)  # > 720 s -> TOO_LATE
EDGE_GUARD = timedelta(hours=1)  # injected events stay away from both slice edges
DUPLICATE_SPREAD = 50  # a duplicate re-arrives 1..50 records after its original
P1_EVENTS = 30_000
# C1-Small (R2 simplification). Users/accounts/devices almost never repeat in the slice, so the
# windows that can show a fault are merchant windows; the block is the one with most merchant
# 10-minute peers among blocks spanning >= 45 min of event time (a peak-hour block spans only
# ~12 min, too short for a too-late arrival, which must trail the watermark by > 600 s).
SMALL_EVENTS = 3_000
SMALL_INJECTION_COUNTS = {"LATE_ACCEPTED": 10, "TOO_LATE": 5, "DUPLICATE": 20, "MALFORMED": 3}
SMALL_MIN_SPAN = timedelta(minutes=45)
SMALL_SCAN_STEP = 100
SMALL_PEER_WINDOW = timedelta(minutes=10)  # merchant_tx_count_10m
SMALL_TOO_LATE_DELAY = timedelta(seconds=900)  # watermark trails it by >= 780 s > 600 s lateness
SMALL_GUARD_START = timedelta(minutes=5)  # the logical watermark exists before any injection
SMALL_GUARD_END = {"LATE_ACCEPTED": timedelta(minutes=8), "TOO_LATE": timedelta(minutes=20),
                   "DUPLICATE": timedelta(minutes=5)}  # each delay must still find later records
# Prefer faults whose entity recurs within the feature window the demonstration shows
# (merchant_tx_count_10m); LATE_ACCEPTED keeps 300 s so its peer is published before it.
SMALL_IMPACT_FIELDS = ("merchant_id",)  # impact is judged on merchant windows (merchant_tx_count_10m)
SMALL_IMPACT_HORIZONS = {"LATE_ACCEPTED": LATE_DELAY, "TOO_LATE": SMALL_PEER_WINDOW,
                         "DUPLICATE": SMALL_PEER_WINDOW}
CORRECTNESS_PARTITIONING = "keyed"  # D7 (owner-approved trial); "single" is the R2-0 fallback
RATES = {"correctness": 200.0, "correctness-small": 30.0, "performance-p1": 100.0, "performance-p2": 500.0}
# correctness-small: 30 eps, about half the measured baseline completion capacity (~56 eps,
# P1-B/C1-B 2026-12-07), so the run finishes instead of building a backlog (~100 s publish).
SILVER_FIELDS = ("transaction_id", "account_id", "user_id", "device_id", "type", "amount", "currency", "status",
                 "old_balance", "new_balance", "merchant_id", "counterparty_account_id", "timestamp",
                 "ingested_at", "channel")


def sha256_file(path: Path) -> str:
    digest = hashlib.sha256()
    with open(path, "rb") as handle:
        for chunk in iter(lambda: handle.read(1 << 20), b""):
            digest.update(chunk)
    return digest.hexdigest()


def payload_digest(records) -> str:
    """Same digest as ``dataset.build_payloads``: (key, payload) lines in publish order."""
    digest = hashlib.sha256()
    for key, payload in records:
        digest.update(key.encode() + b"\0" + payload.encode() + b"\n")
    return digest.hexdigest()


def _rank(kind: str, transaction_id: str) -> str:
    return hashlib.sha256(f"{SEED}:{kind}:{transaction_id}".encode()).hexdigest()


def _iso(value) -> str:
    return value.astimezone(UTC).isoformat()


# --------------------------------------------------------------------------- source


def read_silver_slice(root: str, version: int, start: datetime, end: datetime):
    """Rows with ``timestamp in [start, end)`` of the pinned version, plus provenance."""
    import pyarrow.dataset as ds
    from deltalake import DeltaTable

    table = DeltaTable(f"{root.rstrip('/')}/transactions", version=version)
    files = sorted(table.files())
    dataset = table.to_pyarrow_dataset()
    rows = dataset.to_table(
        columns=list(SILVER_FIELDS),
        filter=(ds.field("event_date") >= start.date()) & (ds.field("event_date") <= end.date())
        & (ds.field("timestamp") >= start) & (ds.field("timestamp") < end),
    ).to_pylist()
    rows.sort(key=lambda row: row["transaction_id"])
    return rows, {
        "table": f"{root.rstrip('/')}/transactions", "delta_version": table.version(),
        "file_count": len(files), "file_list_sha256": hashlib.sha256("\n".join(files).encode()).hexdigest(),
        "rows": len(rows), "rows_sha256": rows_sha256(rows),
    }


def rows_sha256(rows) -> str:
    """Order-independent identity of the extracted source rows (sorted by transaction id)."""
    digest = hashlib.sha256()
    for row in sorted(rows, key=lambda item: item["transaction_id"]):
        canonical = {key: (_iso(value) if isinstance(value, datetime) else value) for key, value in row.items()}
        digest.update(json.dumps(canonical, sort_keys=True, separators=(",", ":")).encode() + b"\n")
    return digest.hexdigest()


def canonical_events(rows, silver_version: int) -> list[TransactionEvent]:
    """Silver rows -> the streaming contract, in arrival order ``(ingested_at, transaction_id)``."""
    events = []
    for row in rows:
        identity = f"silver-v{silver_version}/{row['transaction_id']}"
        events.append(TransactionEvent.from_offline_record(
            row, event_id=str(uuid5(NAMESPACE_URL, f"flink-r2-event/{identity}")),
            trace_id=str(uuid5(NAMESPACE_URL, f"flink-r2-trace/{identity}"))))
    events.sort(key=lambda event: (event.arrival_time, event.transaction_id))
    return events


def read_dp3(root: str, version: int, start: datetime, end: datetime, out: Path) -> dict:
    """DP3 rows with ``event_timestamp in [start, end)`` -> gzip JSON lines (O1 reference)."""
    import pyarrow.dataset as ds
    from deltalake import DeltaTable

    provenance, lines = {}, []
    for view, (table_name, entity) in oracle.DP3_TABLES.items():
        table = DeltaTable(f"{root.rstrip('/')}/{table_name}", version=version)
        features = list(oracle.FEATURE_WINDOWS[view])
        rows = table.to_pyarrow_dataset().to_table(
            columns=[entity, "event_timestamp", *features],
            filter=(ds.field("event_timestamp") >= start) & (ds.field("event_timestamp") < end)).to_pylist()
        for row in rows:
            at_us = (row["event_timestamp"] - oracle.EPOCH) // timedelta(microseconds=1)
            lines.append(json.dumps({"view": view, "entity": row[entity], "event_timestamp_us": at_us,
                                     "values": {name: row[name] for name in features}},
                                    sort_keys=True, separators=(",", ":")))
        files = sorted(table.files())
        provenance[view] = {"table": f"{root.rstrip('/')}/{table_name}", "delta_version": table.version(),
                            "file_list_sha256": hashlib.sha256("\n".join(files).encode()).hexdigest(),
                            "rows": len(rows)}
    lines.sort()
    with gzip.GzipFile(out, "wb", mtime=0) as handle:  # mtime 0: byte-identical reruns
        handle.write(("\n".join(lines) + "\n").encode())
    return {"tables": provenance, "rows": len(lines), "sha256": sha256_file(out)}


# --------------------------------------------------------------------------- injections


ENTITY_FIELDS = ("user_id", "account_id", "device_id", "merchant_id")


def _next_gap_us(events: list[TransactionEvent], fields: tuple = ENTITY_FIELDS) -> dict[str, int]:
    """Per transaction: gap to the next event of any of its entities (event-time order)."""
    by_entity = {}
    for event in events:
        for field in fields:
            value = getattr(event, field)
            if value is not None and (field != "merchant_id" or event.transaction_type == "payment"):
                by_entity.setdefault((field, value), []).append(event)
    gap = {}
    for items in by_entity.values():
        items.sort(key=lambda e: (e.event_time, e.transaction_id))
        for current, following in zip(items, items[1:]):
            delta = (following.event_time - current.event_time) // timedelta(microseconds=1)
            if delta > 0:
                gap[current.transaction_id] = min(gap.get(current.transaction_id, delta), delta)
    return gap


def select_injections(events: list[TransactionEvent], start: datetime, end: datetime, *,
                      counts: dict | None = None, guard_start: timedelta | None = None,
                      guard_end: dict | None = None, horizons: dict | None = None,
                      gap_fields: tuple = ENTITY_FIELDS) -> dict[str, list]:
    """Deterministic, disjoint choice of the transactions to re-deliver or delay.

    Preferred are transactions whose entities have a later event that the fault would
    visibly change: within 300 s for late arrivals (that peer is published before the
    late event and its snapshot must still include it), within 24 h for duplicates and
    too-late events. The rest is filled by rank; each choice records whether it is
    window-impacting.
    """
    counts = INJECTION_COUNTS if counts is None else counts
    lo = start + (EDGE_GUARD if guard_start is None else guard_start)
    gap = _next_gap_us(events, gap_fields)
    chosen, used = {}, set()
    horizons = horizons or {"LATE_ACCEPTED": LATE_DELAY, "TOO_LATE": timedelta(hours=24),
                            "DUPLICATE": timedelta(hours=24)}
    for kind, horizon in horizons.items():
        hi = end - (EDGE_GUARD if guard_end is None else guard_end[kind])
        pool = [event for event in events if lo <= event.event_time < hi]
        limit = horizon // timedelta(microseconds=1)
        candidates = sorted((event for event in pool if event.transaction_id not in used),
                            key=lambda event: (gap.get(event.transaction_id, 1 << 62) > limit,
                                               _rank(kind, event.transaction_id)))
        picked = candidates[:counts[kind]]
        if len(picked) < counts[kind]:
            raise ValueError(f"not enough candidates for {kind}")
        chosen[kind] = [(event, gap.get(event.transaction_id, 1 << 62) <= limit) for event in picked]
        used.update(event.transaction_id for event in picked)
    return chosen


def malformed_payloads(reference: TransactionEvent) -> list[tuple[str, str, str]]:
    """(key, payload, layer) of the three malformed records; keys are sanitized markers."""
    broken = reference.to_dict()
    broken.update(event_id="r2-malformed-2", transaction_id="r2-malformed-2", amount=-1.0)
    return [
        ("r2-malformed-0", "r2-malformed-0 {not json", "JSON parse (ParseAndValidate)"),
        ("r2-malformed-1", json.dumps({"event_id": "r2-malformed-1", "transaction_id": "",
                                       "schema_version": "1.0", "trace_id": "r2-malformed-trace-1",
                                       "error_fixture": "missing required identity"}, sort_keys=True),
         "contract fields (TransactionEvent.from_dict)"),
        ("r2-malformed-2", json.dumps({"kind": "BENCHMARK_EVENT", "event": broken, "logical_watermark_ms": 0},
                                      sort_keys=True, separators=(",", ":")),
         "domain rule amount > 0 (TransactionEvent)"),
    ]


def build_correctness(events: list[TransactionEvent], start: datetime, end: datetime, *,
                      counts: dict | None = None, guard_start: timedelta | None = None,
                      guard_end: dict | None = None, too_late_delay: timedelta | None = None,
                      horizons: dict | None = None, gap_fields: tuple = ENTITY_FIELDS):
    """Canonical events + injections -> (logical records in publish order, injection rows).

    The keyword arguments are C1-Small's; their defaults reproduce the original C1 exactly."""
    chosen = select_injections(events, start, end, counts=counts, guard_start=guard_start, guard_end=guard_end,
                               horizons=horizons, gap_fields=gap_fields)
    too_late_delay = TOO_LATE_DELAY if too_late_delay is None else too_late_delay
    moved = {event.transaction_id for kind in ("LATE_ACCEPTED", "TOO_LATE") for event, _ in chosen[kind]}
    base = [event for event in events if event.transaction_id not in moved]
    position = {event.transaction_id: index for index, event in enumerate(base)}
    prefix_max, running = [], None
    for event in base:
        running = event.event_time if running is None else max(running, event.event_time)
        prefix_max.append(running)
    slots: dict[int, list] = {}

    def put(after: int, order: tuple, key: str, payload: str, meta: dict) -> None:
        slots.setdefault(after, []).append((order, key, payload, meta))

    for kind, delay in (("LATE_ACCEPTED", LATE_DELAY), ("TOO_LATE", too_late_delay)):
        for event, impacting in chosen[kind]:
            after = bisect.bisect_left(prefix_max, event.event_time + delay)
            late = replace(event, arrival_time=base[after].arrival_time)
            put(after, (0, _rank(kind, event.transaction_id)), event.transaction_id, late.to_json(),
                {"type": kind, "transaction_id": event.transaction_id, "event_id": event.event_id,
                 "event_time": _iso(event.event_time), "window_impacting": impacting,
                 "published_after_transaction_id": base[after].transaction_id})
    for event, impacting in chosen["DUPLICATE"]:
        rank = _rank("DUPLICATE", event.transaction_id)
        after = min(len(base) - 1, position[event.transaction_id] + 1 + int(rank, 16) % DUPLICATE_SPREAD)
        # Exact re-delivery, as in the generator contract (scenarios.duplicate): same
        # transaction and event id, only a later arrival. Dedup keys on transaction_id.
        duplicate = replace(event, arrival_time=base[after].arrival_time)
        put(after, (1, rank), event.transaction_id, duplicate.to_json(),
            {"type": "DUPLICATE", "transaction_id": event.transaction_id, "event_id": duplicate.event_id,
             "event_time": _iso(event.event_time),
             "window_impacting": impacting, "published_after_transaction_id": base[after].transaction_id})
    for index, (key, payload, layer) in enumerate(malformed_payloads(base[0])):
        after = round(len(base) * (index + 1) / 4)
        put(after, (2, key), key, payload, {"type": "MALFORMED", "marker": key, "layer": layer})
    records, injections, first_index = [], [], {}
    for index, event in enumerate(base):
        first_index[event.transaction_id] = len(records)
        records.append((event.transaction_id, event.to_json()))
        for _order, key, payload, meta in sorted(slots.get(index, []), key=lambda item: item[0]):
            extra = {"original_publish_index": first_index[key]} if meta["type"] == "DUPLICATE" else {}
            injections.append({**meta, **extra, "publish_index": len(records)})
            records.append((key, payload))
    return records, injections


def select_small_window(events: list[TransactionEvent], size: int = SMALL_EVENTS) -> tuple[int, dict]:
    """Deterministic C1-Small block: ``size`` consecutive events (publish order) starting at a
    multiple of SMALL_SCAN_STEP, spanning >= SMALL_MIN_SPAN of event time, with the most
    merchant payments whose previous payment at the same merchant is in the block and at
    most 10 min earlier (merchant_tx_count_10m peers). Ties: the earliest block."""
    peer_us = SMALL_PEER_WINDOW // timedelta(microseconds=1)
    previous, last = [None] * len(events), {}
    for index, event in enumerate(events):
        if event.transaction_type == "payment" and event.merchant_id is not None:
            before = last.get(event.merchant_id)
            if before is not None and abs(event.event_time - events[before].event_time) // timedelta(microseconds=1) <= peer_us:
                previous[index] = before
            last[event.merchant_id] = index
    best = None
    for begin in range(0, len(events) - size + 1, SMALL_SCAN_STEP):
        block = events[begin:begin + size]
        times = [event.event_time for event in block]
        span = max(times) - min(times)
        if span < SMALL_MIN_SPAN:
            continue
        score = sum(1 for index in range(begin, begin + size) if previous[index] is not None and previous[index] >= begin)
        if best is None or score > best[1]:
            best = (begin, score, span, min(times), max(times))
    if best is None:
        raise ValueError(f"no block of {size} events spans {SMALL_MIN_SPAN}")
    begin, score, span, first, last_time = best
    return begin, {"method": "max merchant 10-min peers; >= 45 min event-time span; step 100; earliest on tie",
                   "events": size, "publish_index_range": [begin, begin + size - 1],
                   "first_transaction_id": events[begin].transaction_id,
                   "last_transaction_id": events[begin + size - 1].transaction_id,
                   "event_time_start": _iso(first), "event_time_end": _iso(last_time),
                   "event_time_span_s": span.total_seconds(), "merchant_10m_peers": score}


def build_correctness_small(events: list[TransactionEvent]):
    """C1-Small: the selected block + its injections; refuses a block that cannot show every fault."""
    begin, selection = select_small_window(events)
    block = events[begin:begin + SMALL_EVENTS]
    start, end = min(e.event_time for e in block), max(e.event_time for e in block)
    records, injections = build_correctness(block, start, end, counts=SMALL_INJECTION_COUNTS,
                                            guard_start=SMALL_GUARD_START, guard_end=SMALL_GUARD_END,
                                            too_late_delay=SMALL_TOO_LATE_DELAY, horizons=SMALL_IMPACT_HORIZONS,
                                            gap_fields=SMALL_IMPACT_FIELDS)
    impacting = {kind: sum(1 for row in injections if row["type"] == kind and row.get("window_impacting"))
                 for kind in ("LATE_ACCEPTED", "TOO_LATE", "DUPLICATE")}
    missing = [kind for kind, count in impacting.items() if count == 0]
    if missing:
        raise ValueError(f"C1-Small block has no window-impacting {missing}; demonstrations impossible")
    selection = {**selection, "window_impacting": impacting}
    return records, injections, selection, {"start": _iso(start), "end": _iso(end)}


def annotate(records, injections) -> tuple[list[dict], list[dict]]:
    """Attach the contract's expected disposition and reference watermark; verify the design."""
    expected = oracle.expected_dispositions(records)
    for row in injections:
        item = expected[row["publish_index"]]
        row["expected"] = item["expected"]
        row["reference_watermark_ms"] = item["reference_watermark_ms"]
    wanted = {"LATE_ACCEPTED": "LATE_ACCEPTED", "TOO_LATE": "TOO_LATE", "DUPLICATE": "DUPLICATE", "MALFORMED": "DLQ"}
    wrong = [row for row in injections if row["expected"] != wanted[row["type"]]]
    if wrong:
        raise ValueError(f"injection does not have its intended disposition: {wrong[:3]}")
    injected = {row["publish_index"] for row in injections}
    natural = [item for index, item in enumerate(expected) if index not in injected and item["expected"] != "ON_TIME"]
    if natural:
        raise ValueError(f"canonical events not ON_TIME before injection: {natural[:3]}")
    return expected, injections


# --------------------------------------------------------------------------- workloads


RAW_PARTITIONS = 12  # contracts.topics TOPICS["raw"].partitions


def keyed_source_watermark_bound(records, partitions: int = RAW_PARTITIONS) -> dict:
    """Offline model of the physical KafkaSource watermark under the keyed layout (D7).

    Per partition the bounded-out-of-orderness watermark before a record is ``max record
    timestamp already in that partition - 120 s - 1 ms`` (none before its first record); the
    source emits the minimum over partitions. This is an upper bound of the real physical
    watermark (Flink emits it periodically and later), so ``bound <= logical reference`` for
    every event means no feature timer can fire before an eligible event reaches state. The
    counts of injections already behind the bound are informational only: physical lateness
    is a runtime metric.
    """
    from data_platform.streaming.benchmark.replay import partition_plan, record_timestamps

    expected = oracle.expected_dispositions(records)
    stamps = record_timestamps(records)
    plan = partition_plan(records, partitions)
    latest: dict[int, int] = {}
    violations, physically_late, beyond_lateness, all_active_at = [], 0, 0, None
    for index, (item, stamp, partition) in enumerate(zip(expected, stamps, plan)):
        bound = (min(latest.values()) - oracle.MAX_OUT_OF_ORDERNESS_MS - 1
                 if len(latest) == partitions else None)
        if all_active_at is None and bound is not None:
            all_active_at = index
        reference = item.get("reference_watermark_ms")
        if item["expected"] in {"ON_TIME", "LATE_ACCEPTED", "TOO_LATE"} and bound is not None:
            if reference is None or bound > reference:
                violations.append(index)
            event_ms = item["event_time_us"] // 1000
            if item["expected"] == "LATE_ACCEPTED" and bound > event_ms:
                physically_late += 1
            if item["expected"] == "TOO_LATE" and bound - oracle.ALLOWED_LATENESS_MS > event_ms:
                beyond_lateness += 1
        latest[partition] = max(latest.get(partition, stamp), stamp)
    return {"partitions": partitions, "records": len(records), "all_partitions_active_from_index": all_active_at,
            "bound_above_logical_reference": len(violations), "violation_sample": violations[:10],
            "late_accepted_behind_source_bound": physically_late,
            "too_late_beyond_lateness_at_source_bound": beyond_lateness,
            "passed": not violations and all_active_at is not None}


def write_workload(out: Path, name: str, records, *, kind: str, partitioning: str, extra: dict) -> dict:
    from data_platform.streaming.benchmark.replay import instrument_records, partition_distribution, partition_plan

    out.mkdir(parents=True)
    path = out / "records.jsonl"
    with open(path, "w") as handle:
        for key, payload in records:
            handle.write(json.dumps({"key": key, "payload": payload}, separators=(",", ":")) + "\n")
    expected = oracle.expected_dispositions(records)
    counts = {}
    for item in expected:
        counts[item["expected"]] = counts.get(item["expected"], 0) + 1
    transport, _max_ms = instrument_records(records)
    for item, (_key, payload) in zip(expected, transport):
        if item["expected"] in {"DLQ"}:
            continue
        logical = json.loads(payload).get("logical_watermark_ms")
        reference = item["reference_watermark_ms"]
        if logical != (reference if reference is not None else -(2**63)):
            raise ValueError(f"replay logical watermark differs from the oracle at record {item['index']}")
    valid = len(records) - counts.get("DLQ", 0)
    manifest = {
        "workload": name, "kind": kind, "partitioning": partitioning, "default_rate_eps": RATES[name],
        "emitted_records": len(records), "valid_events": valid,
        "unique_transactions": valid - counts.get("DUPLICATE", 0),
        "duplicate_events": counts.get("DUPLICATE", 0),
        # outputs.functional_checks compares the late topic with this field: TOO_LATE only.
        "late_arrival_transactions": counts.get("TOO_LATE", 0),
        "invalid_records": counts.get("DLQ", 0), "expected_counts": dict(sorted(counts.items())),
        "payload_sha256": payload_digest(records), "transport_payload_sha256": payload_digest(transport),
        "records_file_sha256": sha256_file(path), **extra,
    }
    if partitioning == "keyed":
        # Frozen layout: replay refuses to publish a different one (identical for both profiles).
        manifest["partition_distribution"] = partition_distribution(partition_plan(records, RAW_PARTITIONS))
    if kind == "correctness" and partitioning == "keyed":
        bound = keyed_source_watermark_bound(records)
        if not bound["passed"]:
            raise ValueError(f"keyed layout lets the source watermark pass a logical reference: {bound}")
        manifest["keyed_source_watermark_model"] = bound
    (out / "manifest.json").write_text(json.dumps(manifest, indent=2, sort_keys=True))
    return manifest


def load_workload(directory: Path) -> tuple[list[tuple[str, str]], dict]:
    """Records in publish order; refuses a file that differs from its manifest."""
    manifest = json.loads((directory / "manifest.json").read_text())
    path = directory / "records.jsonl"
    if sha256_file(path) != manifest["records_file_sha256"]:
        raise ValueError(f"{path}: SHA-256 differs from manifest.json")
    records = []
    with open(path) as handle:
        for line in handle:
            item = json.loads(line)
            records.append((item["key"], item["payload"]))
    if payload_digest(records) != manifest["payload_sha256"]:
        raise ValueError(f"{directory}: payload digest differs from manifest.json")
    return records, manifest


def _environment() -> dict:
    def version(module):
        try:
            return __import__(module).__version__
        except Exception:  # pragma: no cover - environment dependent
            return None
    try:
        git = subprocess.run(["git", "rev-parse", "HEAD"], capture_output=True, text=True, check=True).stdout.strip()
        dirty = bool(subprocess.run(["git", "status", "--porcelain"], capture_output=True, text=True).stdout.strip())
    except (OSError, subprocess.CalledProcessError):
        git, dirty = None, None
    return {"python": platform.python_version(), "deltalake": version("deltalake"), "pyarrow": version("pyarrow"),
            "git_sha": git, "git_dirty": dirty}


def prepare(args) -> dict:
    start, end = datetime.fromisoformat(args.start), datetime.fromisoformat(args.end)
    out = args.out
    if out.exists():
        raise SystemExit(f"{out} exists; prepare never overwrites a prepared slice")
    rows, silver = read_silver_slice(args.silver_root, args.silver_version, start, end)
    if args.expect_rows is not None and len(rows) != args.expect_rows:
        raise SystemExit(f"slice has {len(rows)} rows, expected {args.expect_rows}")
    events = canonical_events(rows, args.silver_version)
    canonical = [(event.transaction_id, event.to_json()) for event in events]
    correctness, injections = build_correctness(events, start, end)
    _expected, injections = annotate(correctness, injections)
    small, small_injections, selection, replay_window = build_correctness_small(events)
    _expected, small_injections = annotate(small, small_injections)
    out.mkdir(parents=True)
    dp3 = read_dp3(args.features_root, args.feature_version, start, end, out / "dp3_expected.jsonl.gz")
    slice_info = {"start": _iso(start), "end": _iso(end), "events": len(events),
                  "ordering": "publish order = (ingested_at, transaction_id); event_time = timestamp",
                  "event_id": "uuid5(URL, 'flink-r2-event/silver-v<version>/<transaction_id>')"}
    common = {"slice": slice_info, "silver": silver, "dp3": dp3, "seed": SEED}
    workloads = {
        "performance-p1": write_workload(out / "performance-p1", "performance-p1", canonical[:P1_EVENTS],
                                         kind="performance", partitioning="keyed", extra=common),
        "performance-p2": write_workload(out / "performance-p2", "performance-p2", canonical,
                                         kind="performance", partitioning="keyed", extra=common),
        "correctness": write_workload(out / "correctness", "correctness", correctness, kind="correctness",
                                      partitioning=CORRECTNESS_PARTITIONING,
                                      extra={**common, "injection_counts": INJECTION_COUNTS,
                                             "late_delay_s": LATE_DELAY.total_seconds(),
                                             "too_late_delay_s": TOO_LATE_DELAY.total_seconds()}),
        "correctness-small": write_workload(
            out / "correctness-small", "correctness-small", small, kind="correctness",
            partitioning=CORRECTNESS_PARTITIONING,
            extra={**common, "selection": selection, "replay_window": replay_window,
                   "injection_counts": SMALL_INJECTION_COUNTS, "late_delay_s": LATE_DELAY.total_seconds(),
                   "too_late_delay_s": SMALL_TOO_LATE_DELAY.total_seconds()}),
    }
    (out / "correctness" / "injections.json").write_text(json.dumps(injections, indent=2, sort_keys=True))
    (out / "correctness-small" / "injections.json").write_text(
        json.dumps(small_injections, indent=2, sort_keys=True))
    summary = {"environment": _environment(), **common,
               "workloads": {name: {k: m[k] for k in ("emitted_records", "expected_counts", "payload_sha256",
                                                      "transport_payload_sha256", "records_file_sha256")}
                             for name, m in workloads.items()},
               "injections_sha256": sha256_file(out / "correctness" / "injections.json"),
               "correctness_small": {"selection": selection, "replay_window": replay_window,
                                     "injections_sha256": sha256_file(out / "correctness-small" / "injections.json")},
               "window_impacting": {kind: sum(1 for row in injections if row["type"] == kind and row.get("window_impacting"))
                                    for kind in ("LATE_ACCEPTED", "TOO_LATE", "DUPLICATE")}}
    (out / "SLICE_MANIFEST.json").write_text(json.dumps(summary, indent=2, sort_keys=True))
    sums = sorted(path for path in out.rglob("*") if path.is_file())
    (out / "SHA256SUMS").write_text("".join(f"{sha256_file(p)}  {p.relative_to(out)}\n" for p in sums))
    return summary


def selfcheck(args) -> dict:
    """Validate O1/O2 on the real slice without Flink: O2 must equal DP3 where covered."""
    records, manifest = load_workload(args.slice_dir / "performance-p2")
    start_us = oracle.iso_us(manifest["slice"]["start"])
    expected = oracle.expected_dispositions(records)
    events = oracle.eligible_events(records, expected)
    o2 = oracle.o2_expected(events)
    online = [{"view_name": view, "entity_value": entity, "source_event_id": event_id,
               "feature_timestamp": (oracle.EPOCH + timedelta(microseconds=at_us)).isoformat(), "values": values}
              for (view, entity, event_id), (at_us, values) in o2.items()]
    dp3 = oracle.read_dp3(args.slice_dir / "dp3_expected.jsonl.gz")
    clean = oracle.o1_compare(dp3, online, start_us, [])
    corrupted = [dict(row) for row in online]
    target = next(i for i, row in enumerate(corrupted) if row["view_name"] == "merchant_behavior"
                  and oracle.iso_us(row["feature_timestamp"]) - oracle.WINDOW_US["24h"] >= start_us)
    corrupted[target] = {**corrupted[target], "values": {**corrupted[target]["values"],
                                                         "merchant_tx_count_24h":
                                                         corrupted[target]["values"]["merchant_tx_count_24h"] + 1}}
    broken = oracle.o1_compare(dp3, corrupted, start_us, [])
    result = {"slice": manifest["slice"], "o2_rows": len(online), "o1_on_o2": clean,
              "corruption_detected": not broken["passed"] and broken["mismatch_count"] == 1,
              "corruption_sample": broken["mismatches"][:1],
              "verdict": "PASS" if clean["passed"] and not broken["passed"] and broken["mismatch_count"] == 1
              else "FAIL"}
    return result


def parser() -> argparse.ArgumentParser:
    result = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    sub = result.add_subparsers(dest="command", required=True)
    prep = sub.add_parser("prepare")
    prep.add_argument("--silver-root", required=True, help="directory holding transactions/ (Delta)")
    prep.add_argument("--features-root", required=True, help="directory holding feat_*_behavior/ (Delta)")
    prep.add_argument("--silver-version", type=int, default=SILVER_VERSION)
    prep.add_argument("--feature-version", type=int, default=FEATURE_VERSION)
    prep.add_argument("--start", default=SLICE_START)
    prep.add_argument("--end", default=SLICE_END)
    prep.add_argument("--expect-rows", type=int, help="refuse a slice of another size (125378 for the default)")
    prep.add_argument("--out", type=Path, required=True)
    check = sub.add_parser("selfcheck")
    check.add_argument("--slice-dir", type=Path, required=True)
    check.add_argument("--out", type=Path, required=True)
    return result


def main(argv=None) -> int:
    args = parser().parse_args(argv)
    if args.command == "prepare":
        summary = prepare(args)
        print(json.dumps({"slice": summary["slice"], "workloads": summary["workloads"],
                          "window_impacting": summary["window_impacting"]}, indent=2))
        return 0
    result = selfcheck(args)
    args.out.write_text(json.dumps(result, indent=2, sort_keys=True))
    print(json.dumps({"verdict": result["verdict"], "o2_rows": result["o2_rows"],
                      "o1_mismatches": result["o1_on_o2"]["mismatch_count"],
                      "corruption_detected": result["corruption_detected"]}))
    return 0 if result["verdict"] == "PASS" else 2


if __name__ == "__main__":
    raise SystemExit(main())
