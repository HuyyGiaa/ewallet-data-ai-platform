"""Independent correctness oracles of Flink benchmark R2 (standard library only).

Nothing here imports the Flink job, its operators or the in-memory feature reference:

* **O1** compares Flink online rows with the DP3 Spark feature tables (pinned Delta
  version, extracted by ``canonical.py``) wherever the replay slice holds the full
  window (coverage rule ``T - window >= slice_start``);
* **O2** recomputes all 31 features from the expected eligible events with its own
  window arithmetic and labels each cell full-history or slice-only;
* **O3** derives every record's expected disposition from the publish order and the
  watermark contract and compares it, record by record, with what the pipeline wrote;
* **O4** diffs the normalized outputs of two runs (a consistency check, not an oracle).

Times are integer microseconds since the epoch; windows are ``[T - w, T)``.
"""

from __future__ import annotations

import bisect
import gzip
import json
import math
from collections import Counter, defaultdict
from datetime import datetime, timedelta, timezone

UTC = timezone.utc
EPOCH = datetime(1970, 1, 1, tzinfo=UTC)
MAX_OUT_OF_ORDERNESS_MS = 120_000  # configs/streaming/block-a.yaml event_time
ALLOWED_LATENESS_MS = 600_000
REL_TOL = ABS_TOL = 1e-9  # tests/streaming/test_feature_parity_dp3.py
WINDOW_US = {"5m": 300_000_000, "10m": 600_000_000, "1h": 3_600_000_000,
             "24h": 86_400_000_000, "30d": 2_592_000_000_000}
VIEW_ENTITY = {"user_behavior": "user", "account_behavior": "account",
               "device_behavior": "device", "merchant_behavior": "merchant"}
DP3_TABLES = {"user_behavior": ("feat_user_behavior", "user_id"),
              "account_behavior": ("feat_account_behavior", "account_id"),
              "device_behavior": ("feat_device_behavior", "device_id"),
              "merchant_behavior": ("feat_merchant_behavior", "merchant_id")}
# feature -> window it reads. None: needs state the slice cannot hold (device first-seen
# from silver/devices); "last": the latest earlier transaction of any age.
FEATURE_WINDOWS = {
    "user_behavior": {
        "user_tx_count_5m": "5m", "user_tx_count_1h": "1h", "user_tx_count_24h": "24h",
        "user_amount_sum_1h": "1h", "user_amount_observation_count_30d": "30d",
        "user_avg_amount_30d": "30d", "user_std_amount_30d": "30d",
        "user_failed_rate_24h": "24h", "user_distinct_merchants_24h": "24h"},
    "account_behavior": {
        "account_tx_count_5m": "5m", "account_tx_count_1h": "1h", "account_tx_count_24h": "24h",
        "account_amount_sum_1h": "1h", "account_amount_sum_24h": "24h",
        "account_amount_observation_count_30d": "30d", "account_avg_amount_30d": "30d",
        "account_std_amount_30d": "30d", "account_failed_rate_24h": "24h",
        "account_seconds_since_last_tx": "last"},
    "device_behavior": {
        "device_age_seconds": None, "device_tx_count_1h": "1h", "device_tx_count_24h": "24h",
        "device_amount_sum_24h": "24h", "device_failed_rate_24h": "24h"},
    "merchant_behavior": {
        "merchant_tx_count_10m": "10m", "merchant_tx_count_1h": "1h", "merchant_tx_count_24h": "24h",
        "merchant_unique_users_10m": "10m", "merchant_unique_users_1h": "1h",
        "merchant_amount_sum_1h": "1h", "merchant_avg_amount_24h": "24h"},
}
SAMPLE = 50
NOT_APPLICABLE_PARTIAL_REPLAY = "NOT_APPLICABLE_PARTIAL_REPLAY"


def replay_scope(manifest: dict) -> str:
    """FULL_SLICE when the workload replays every canonical transaction of the slice (the
    population the DP3 reference was extracted for), else PARTIAL_REPLAY (e.g. P1's prefix)."""
    slice_events = (manifest.get("slice") or {}).get("events")
    return "FULL_SLICE" if slice_events and manifest.get("unique_transactions") == slice_events else "PARTIAL_REPLAY"


def o1_not_applicable(manifest: dict) -> dict:
    return {"verdict": NOT_APPLICABLE_PARTIAL_REPLAY, "passed": None, "mismatch_count": 0, "mismatches": [],
            "reason": (f"workload replays {manifest.get('unique_transactions')} of "
                       f"{(manifest.get('slice') or {}).get('events')} slice transactions; the DP3 reference "
                       "covers the whole slice, so missing later rows and windows straddling the replay end "
                       "would be false mismatches. O2 (slice-local, all 31 features) and O3 still apply.")}


def iso_us(value: str) -> int:
    """Exact epoch microseconds of an ISO-8601 timestamp (offset required)."""
    parsed = datetime.fromisoformat(value)
    if parsed.tzinfo is None:
        raise ValueError(f"timestamp without offset: {value}")
    return (parsed - EPOCH) // timedelta(microseconds=1)


def close(expected, actual) -> bool:
    if expected is None or actual is None:
        return expected is None and actual is None
    if isinstance(expected, bool) or isinstance(actual, bool):
        return False
    if isinstance(expected, int) and isinstance(actual, int):
        return expected == actual
    return math.isclose(float(actual), float(expected), rel_tol=REL_TOL, abs_tol=ABS_TOL)


def coverage(view: str, feature: str, at_us: int, slice_start_us: int, value=None) -> str:
    """``FULL`` when the slice holds every event the feature reads, else why not."""
    window = FEATURE_WINDOWS[view][feature]
    if window is None:
        return "NOT_FULLY_COVERED"  # device first-seen lives in silver/devices
    if window == "last":
        # ``value`` is the reference value (O2 or DP3, never Flink's): covered only when
        # the latest earlier transaction it points at lies inside the slice.
        if value is None:
            return "NOT_FULLY_COVERED"
        return "FULL" if at_us - round(float(value) * 1_000_000) >= slice_start_us else "NOT_FULLY_COVERED"
    return "FULL" if at_us - WINDOW_US[window] >= slice_start_us else "NOT_FULLY_COVERED"


# --------------------------------------------------------------------------- O3


def _event_fields(payload: str) -> dict | None:
    """The fields O3/O2 need from a logical record, or None when it is not a valid event."""
    try:
        raw = json.loads(payload)
    except (TypeError, ValueError):
        return None
    required = ("event_id", "transaction_id", "user_id", "account_id", "device_id", "transaction_type",
                "amount", "status", "event_time", "arrival_time", "currency", "schema_version", "trace_id",
                "channel", "old_balance", "new_balance", "merchant_id", "counterparty_account_id")
    if not isinstance(raw, dict) or "kind" in raw or any(key not in raw for key in required):
        return None
    if not raw["transaction_id"] or not raw["event_id"] or not isinstance(raw["amount"], (int, float)):
        return None
    if raw["amount"] <= 0:
        return None
    try:
        at_us = iso_us(raw["event_time"])
    except (TypeError, ValueError):
        return None
    return {"event_id": raw["event_id"], "transaction_id": raw["transaction_id"], "us": at_us,
            "user": raw["user_id"], "account": raw["account_id"], "device": raw["device_id"],
            "merchant": raw["merchant_id"] if raw["transaction_type"] == "payment" else None,
            "merchant_id": raw["merchant_id"],
            "amount": float(raw["amount"]), "status": raw["status"]}


def fan_out(event: dict) -> int:
    """Online rows one eligible event produces: one per entity view it belongs to."""
    return sum(1 for field in VIEW_ENTITY.values() if event[field] is not None)


def expected_dispositions(records: list[tuple[str, str]]) -> list[dict]:
    """Expected route of every logical record, in publish order.

    Contract: the reference watermark of a record is ``max event ms published before it
    - 120 s - 1 ms`` (none before the first event); ON_TIME at or above it,
    LATE_ACCEPTED within 600 s below it, TOO_LATE further below. A later record with an
    already-seen transaction id is a DUPLICATE (dropped before disposition); a record that
    is not a valid event is DLQ.
    """
    result, seen, max_ms = [], set(), None
    for index, (key, payload) in enumerate(records):
        event = _event_fields(payload)
        if event is None:
            result.append({"index": index, "key": key, "expected": "DLQ", "reference_watermark_ms": None})
            continue
        event_ms = event["us"] // 1000
        watermark = None if max_ms is None else max_ms - MAX_OUT_OF_ORDERNESS_MS - 1
        if event["transaction_id"] in seen:
            expected = "DUPLICATE"
        elif watermark is None or event_ms >= watermark:
            expected = "ON_TIME"
        elif event_ms >= watermark - ALLOWED_LATENESS_MS:
            expected = "LATE_ACCEPTED"
        else:
            expected = "TOO_LATE"
        seen.add(event["transaction_id"])
        max_ms = event_ms if max_ms is None else max(max_ms, event_ms)
        result.append({"index": index, "key": key, "expected": expected, "reference_watermark_ms": watermark,
                       "event_id": event["event_id"], "transaction_id": event["transaction_id"],
                       "event_time_us": event["us"], "views": fan_out(event)})
    return result


def observed_routes(accepted: list[dict], late: list[dict], dlq: list[dict], online: list[dict]) -> dict:
    by_tx = defaultdict(list)
    for item in accepted:
        by_tx[item["transaction_id"]].append((item["event_id"], item["disposition"]))
    return {
        "accepted": by_tx,
        "late_tx": Counter(item["transaction_id"] for item in late),
        "late_by_tx": {item["transaction_id"]: item for item in late},
        "dlq_payloads": [json.dumps(item, sort_keys=True) for item in dlq],
        "online_sources": Counter(item["source_event_id"] for item in online),
    }


def o3_dispositions(expected: list[dict], injections: list[dict], observed: dict) -> dict:
    """Record-level comparison; injections are also reported one row each."""
    rows, mismatches = {}, []
    for item in expected:
        if item["expected"] == "DLQ":
            continue
        tx = item["transaction_id"]
        accepted = observed["accepted"].get(tx, [])
        if item["expected"] == "DUPLICATE":
            # An exact re-delivery (same event id): the transaction is accepted once and its
            # event feeds each entity view once; a second accept or online row = not deduped.
            dropped = (len(accepted) == 1 and accepted[0][0] == item["event_id"]
                       and observed["online_sources"][item["event_id"]] <= item["views"])
            observed_route = "DROPPED_AS_DUPLICATE" if dropped else f"ACCEPTED_{len(accepted)}"
            ok = dropped
        else:
            if len(accepted) == 1 and accepted[0][0] == item["event_id"]:
                observed_route = accepted[0][1]
            else:
                observed_route = f"ACCEPTED_{len(accepted)}"
            in_late = observed["late_tx"][tx]
            ok = observed_route == item["expected"] and in_late == (1 if item["expected"] == "TOO_LATE" else 0)
            if item["expected"] == "TOO_LATE":
                ok = ok and observed["online_sources"][item["event_id"]] == 0
        rows[item["index"]] = {**item, "observed": observed_route, "passed": ok}
        if not ok:
            mismatches.append(rows[item["index"]])
    dlq_expected = [item for item in expected if item["expected"] == "DLQ"]
    injected_rows = []
    for injection in injections:
        if injection["type"] == "MALFORMED":
            marker = injection["marker"]
            hits = sum(marker in payload for payload in observed["dlq_payloads"])
            # The job keeps going: the next valid record after the malformed one is processed.
            following = next((rows[i] for i in range(injection["publish_index"] + 1, len(expected)) if i in rows), None)
            row = {**injection, "observed": "DLQ" if hits == 1 else f"DLQ_MATCHES_{hits}",
                   "next_valid_record": None if following is None else {
                       k: following[k] for k in ("index", "transaction_id", "expected", "observed", "passed")},
                   "passed": hits == 1 and following is not None and following["passed"]}
        else:
            item = rows[injection["publish_index"]]
            row = {**injection, **{k: item[k] for k in ("expected", "observed", "passed", "reference_watermark_ms")},
                   # The logical watermark carried in the payload (drives disposition in replay); the
                   # physical Flink watermark (drives timers) is a runtime metric, never inferred here.
                   "reference_watermark_kind": "LOGICAL_PAYLOAD",
                   "event_time_ms": item["event_time_us"] // 1000, "allowed_lateness_ms": ALLOWED_LATENESS_MS,
                   "behind_reference_watermark_ms": (None if item["reference_watermark_ms"] is None
                                                     else item["reference_watermark_ms"] - item["event_time_us"] // 1000),
                   "entity_views": item["views"],
                   "online_rows_for_event_id": observed["online_sources"][item["event_id"]]}
            late = observed["late_by_tx"].get(injection["transaction_id"])
            if late is not None:
                row["late_topic_reason"] = late.get("reconciliation_reason")
                row["late_topic_observed_watermark"] = late.get("observed_watermark")
        injected_rows.append(row)
        if not row["passed"] and row not in mismatches:
            mismatches.append(row)
    counts = Counter(item["expected"] for item in expected)
    dlq_ok = len(observed["dlq_payloads"]) == len(dlq_expected)
    if not dlq_ok:
        mismatches.append({"check": "dlq_count", "expected": len(dlq_expected),
                           "observed": len(observed["dlq_payloads"])})
    late_extra = set(observed["late_tx"]) - {item["transaction_id"] for item in expected
                                            if item["expected"] == "TOO_LATE"}
    if late_extra:
        mismatches.append({"check": "unexpected_late_topic_records", "transaction_ids": sorted(late_extra)[:SAMPLE]})
    expected_keys = {item["transaction_id"] for item in expected if "transaction_id" in item}
    extra_accepted = set(observed["accepted"]) - expected_keys
    if extra_accepted:
        mismatches.append({"check": "unexpected_accepted_records", "transaction_ids": sorted(extra_accepted)[:SAMPLE]})
    return {
        "expected_counts": dict(sorted(counts.items())),
        "records_checked": len(rows) + len(dlq_expected),
        "injections": injected_rows,
        "mismatch_count": len(mismatches),
        "mismatches": mismatches[:SAMPLE],
        "passed": not mismatches,
    }


# --------------------------------------------------------------------------- O2


def eligible_events(records: list[tuple[str, str]], expected: list[dict]) -> list[dict]:
    """First arrivals that the contract lets into feature state (ON_TIME/LATE_ACCEPTED)."""
    keep = {item["index"] for item in expected if item["expected"] in {"ON_TIME", "LATE_ACCEPTED"}}
    return [_event_fields(records[index][1]) for index in sorted(keep)]


def _history_index(events: list[dict]) -> dict[tuple[str, str], list[dict]]:
    index = defaultdict(list)
    for event in events:
        for view, field in VIEW_ENTITY.items():
            value = event[field]
            if value is not None:
                index[(view, value)].append(event)
    for items in index.values():
        items.sort(key=lambda e: (e["us"], e["transaction_id"]))
    return index


def _stats(amounts: list[float]):
    count = len(amounts)
    if not count:
        return None, None
    mean = sum(amounts) / count
    if count < 2:
        return mean, None
    return mean, math.sqrt(sum((value - mean) ** 2 for value in amounts) / (count - 1))


def features_at(view: str, history: list[dict], times: list[int], at_us: int, first_seen_us: int | None) -> dict:
    """The view's features at ``at_us`` from ``history`` (sorted, all of the entity)."""
    end = bisect.bisect_left(times, at_us)  # strictly earlier events only

    def window(name):
        return history[bisect.bisect_left(times, at_us - WINDOW_US[name], 0, end):end]

    def failed_rate(events):
        return None if not events else sum(e["status"] == "failed" for e in events) / len(events)

    w5, w10, w1, w24, w30 = (window(name) for name in ("5m", "10m", "1h", "24h", "30d"))
    amounts30 = [e["amount"] for e in w30]
    avg30, std30 = _stats(amounts30)
    if view == "user_behavior":
        return {"user_tx_count_5m": len(w5), "user_tx_count_1h": len(w1), "user_tx_count_24h": len(w24),
                "user_amount_sum_1h": sum(e["amount"] for e in w1), "user_amount_observation_count_30d": len(w30),
                "user_avg_amount_30d": avg30, "user_std_amount_30d": std30, "user_failed_rate_24h": failed_rate(w24),
                "user_distinct_merchants_24h": len({e["merchant_id"] for e in w24 if e["merchant_id"]})}
    if view == "account_behavior":
        return {"account_tx_count_5m": len(w5), "account_tx_count_1h": len(w1), "account_tx_count_24h": len(w24),
                "account_amount_sum_1h": sum(e["amount"] for e in w1),
                "account_amount_sum_24h": sum(e["amount"] for e in w24),
                "account_amount_observation_count_30d": len(w30), "account_avg_amount_30d": avg30,
                "account_std_amount_30d": std30, "account_failed_rate_24h": failed_rate(w24),
                "account_seconds_since_last_tx": (at_us - times[end - 1]) / 1_000_000 if end else None}
    if view == "device_behavior":
        age = max(0.0, (at_us - first_seen_us) / 1_000_000) if first_seen_us is not None else 0.0
        return {"device_age_seconds": age, "device_tx_count_1h": len(w1), "device_tx_count_24h": len(w24),
                "device_amount_sum_24h": sum(e["amount"] for e in w24), "device_failed_rate_24h": failed_rate(w24)}
    w24_amounts = [e["amount"] for e in w24]
    return {"merchant_tx_count_10m": len(w10), "merchant_tx_count_1h": len(w1), "merchant_tx_count_24h": len(w24),
            "merchant_unique_users_10m": len({e["user"] for e in w10}),
            "merchant_unique_users_1h": len({e["user"] for e in w1}),
            "merchant_amount_sum_1h": sum(e["amount"] for e in w1),
            "merchant_avg_amount_24h": sum(w24_amounts) / len(w24_amounts) if w24_amounts else None}


def o2_expected(events: list[dict]) -> dict[tuple[str, str, str], tuple[int, dict]]:
    """(view, entity, source event id) -> (feature time us, 31-feature values of the view)."""
    index = _history_index(events)
    result = {}
    for (view, entity), history in index.items():
        times = [e["us"] for e in history]
        # Slice semantics: no bootstrap seed, so a device is first seen at its earliest
        # eligible event in the replay.
        first_seen = times[0] if view == "device_behavior" else None
        for event in history:
            result[(view, entity, event["event_id"])] = (
                event["us"], features_at(view, history, times, event["us"], first_seen))
    return result


def _online_key(item: dict) -> tuple[str, str, str]:
    return item["view_name"], item["entity_value"], item["source_event_id"]


def o2_compare(expected: dict, online: list[dict], slice_start_us: int) -> dict:
    per_feature = defaultdict(lambda: Counter())
    mismatches, missing, extra, duplicates = [], 0, 0, 0
    seen = set()
    for item in online:
        key = _online_key(item)
        if key in seen:
            duplicates += 1
            mismatches.append({"key": list(key), "problem": "duplicate online row"})
            continue
        seen.add(key)
        want = expected.get(key)
        if want is None:
            extra += 1
            mismatches.append({"key": list(key), "problem": "online row without an eligible source event"})
            continue
        at_us, values = want
        if iso_us(item["feature_timestamp"]) != at_us:
            mismatches.append({"key": list(key), "problem": "feature_timestamp", "expected_us": at_us,
                               "actual": item["feature_timestamp"]})
        for feature, value in values.items():
            stats = per_feature[(item["view_name"], feature)]
            stats["compared"] += 1
            stats[coverage(item["view_name"], feature, at_us, slice_start_us, value).lower()] += 1
            actual = item["values"].get(feature, "<missing>")
            if not close(value, actual):
                stats["mismatches"] += 1
                mismatches.append({"key": list(key), "feature": feature, "expected": value, "actual": actual})
    for key in expected.keys() - seen:
        missing += 1
        mismatches.append({"key": list(key), "problem": "missing online row"})
    features = {}
    for (view, feature), stats in sorted(per_feature.items()):
        full = stats["full"]
        status = "FULL" if full == stats["compared"] else ("PARTIAL" if full else "NOT_FULLY_COVERED")
        features[f"{view}.{feature}"] = {"compared": stats["compared"], "mismatches": stats["mismatches"],
                                         "full_history_cells": full,
                                         "slice_only_cells": stats["not_fully_covered"],
                                         "full_history_status": status}
    return {"expected_rows": len(expected), "online_rows": len(online), "missing_rows": missing,
            "extra_rows": extra, "duplicate_rows": duplicates, "features": features,
            "mismatch_count": len(mismatches), "mismatches": mismatches[:SAMPLE], "passed": not mismatches}


# --------------------------------------------------------------------------- O1


def read_dp3(path) -> dict[tuple[str, str, int], dict]:
    """``dp3_expected.jsonl.gz`` written by canonical.py: one DP3 row per line."""
    rows = {}
    with gzip.open(path, "rt") as handle:
        for line in handle:
            item = json.loads(line)
            key = (item["view"], item["entity"], item["event_timestamp_us"])
            if key in rows and rows[key] != item["values"]:
                raise ValueError(f"DP3 reference has conflicting rows for {key}")
            rows[key] = item["values"]
    return rows


def too_late_cells(too_late_events: list[dict]):
    """(view, entity) -> event times of TOO_LATE transactions DP3 has and streaming drops."""
    affected = defaultdict(list)
    for event in too_late_events:
        for view, field in VIEW_ENTITY.items():
            if event[field] is not None:
                affected[(view, event[field])].append(event["us"])
    return affected


def _too_late_hit(view, feature, at_us, late_times) -> bool:
    window = FEATURE_WINDOWS[view][feature]
    if window == "last":
        return any(t < at_us for t in late_times)
    if window is None:
        return bool(late_times)
    return any(at_us - WINDOW_US[window] <= t < at_us for t in late_times)


def o1_compare(dp3: dict, online: list[dict], slice_start_us: int, too_late_events: list[dict]) -> dict:
    flink = defaultdict(list)
    for item in online:
        flink[(item["view_name"], item["entity_value"], iso_us(item["feature_timestamp"]))].append(item["values"])
    affected = too_late_cells(too_late_events)
    too_late_only = {(view, e[field], e["us"]) for e in too_late_events
                     for view, field in VIEW_ENTITY.items() if e[field] is not None}
    per_feature = defaultdict(Counter)
    mismatches, missing, excluded_rows = [], 0, 0
    for key, want in dp3.items():
        view, entity, at_us = key
        rows = flink.get(key)
        if rows is None:
            if key in too_late_only:
                excluded_rows += 1  # only a TOO_LATE transaction happened at this key
            else:
                missing += 1
                mismatches.append({"key": [view, entity, at_us], "problem": "DP3 row without a Flink row"})
            continue
        if any(row != rows[0] for row in rows[1:]):
            mismatches.append({"key": [view, entity, at_us], "problem": "same-timestamp peers disagree"})
        got = rows[0]
        late_times = affected.get((view, entity), [])
        for feature in FEATURE_WINDOWS[view]:
            stats = per_feature[(view, feature)]
            cover = coverage(view, feature, at_us, slice_start_us, want.get(feature))
            if cover != "FULL":
                stats["not_covered"] += 1
                continue
            if _too_late_hit(view, feature, at_us, late_times):
                stats["excluded_too_late"] += 1
                continue
            stats["compared"] += 1
            if not close(want.get(feature), got.get(feature)):
                stats["mismatches"] += 1
                mismatches.append({"key": [view, entity, at_us], "feature": feature,
                                   "dp3": want.get(feature), "flink": got.get(feature)})
    extra = [key for key in flink if key not in dp3]
    for key in extra[:SAMPLE]:
        mismatches.append({"key": list(key), "problem": "Flink row without a DP3 row"})
    features = {}
    for view, names in FEATURE_WINDOWS.items():
        for feature in names:
            stats = per_feature[(view, feature)]
            status = ("NOT_FULLY_COVERED" if not stats["compared"] else
                      "COMPARED_ALL" if not stats["not_covered"] else "COMPARED_WHERE_COVERED")
            features[f"{view}.{feature}"] = {"compared": stats["compared"], "mismatches": stats["mismatches"],
                                             "not_covered": stats["not_covered"],
                                             "excluded_too_late": stats["excluded_too_late"], "status": status}
    compared_features = sum(1 for item in features.values() if item["compared"])
    mismatch_count = sum(item["mismatches"] for item in features.values()) + missing + len(extra) + sum(
        1 for item in mismatches if item.get("problem") == "same-timestamp peers disagree")
    return {"dp3_rows": len(dp3), "flink_keys": len(flink), "missing_rows": missing, "extra_rows": len(extra),
            "excluded_too_late_rows": excluded_rows, "features_compared": compared_features,
            "features": features, "mismatch_count": mismatch_count, "mismatches": mismatches[:SAMPLE],
            "passed": mismatch_count == 0 and compared_features > 0}


# --------------------------------------------------------------------------- O4


def normalized_outputs(accepted, late, dlq, online) -> dict[str, set[str]]:
    def canon(item):
        return json.dumps(item, sort_keys=True, separators=(",", ":"))
    return {
        "accepted": {canon({"tx": a["transaction_id"], "event_id": a["event_id"], "disposition": a["disposition"]})
                     for a in accepted},
        "late": {canon({"tx": a["transaction_id"], "event_id": a["event_id"]}) for a in late},
        "dlq": {canon(a) for a in dlq},
        "online": {canon({k: a[k] for k in ("view_name", "entity_value", "source_event_id",
                                             "feature_timestamp", "values")}) for a in online},
    }


def o4_diff(left: dict[str, set[str]], right: dict[str, set[str]]) -> dict:
    result = {}
    for name in sorted(set(left) | set(right)):
        only_left = sorted(left.get(name, set()) - right.get(name, set()))
        only_right = sorted(right.get(name, set()) - left.get(name, set()))
        result[name] = {"left": len(left.get(name, ())), "right": len(right.get(name, ())),
                        "only_left": len(only_left), "only_right": len(only_right),
                        "sample_only_left": only_left[:20], "sample_only_right": only_right[:20]}
    return {"streams": result, "identical": all(not v["only_left"] and not v["only_right"] for v in result.values())}
