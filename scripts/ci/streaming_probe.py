"""Read and control the Flink session cluster from inside its JobManager Pod.

``scripts/ci/streaming_release.py`` streams this file to the JobManager's Python
(``kubectl exec -i ... -- /opt/venv/bin/python - <command> <json>``): the JobManager REST port 8081
admits no network peer (CVE-2026-35194 mitigation), and only the streaming workloads may reach
Redpanda. The script uses the standard library and the image's confluent-kafka; it prints one JSON
object. Kafka access is read-only (metadata, watermarks, committed offsets, group membership); the
only Flink writes are stop-with-savepoint (never ``drain``) and cancel.

    overview                      cluster, configuration and every job with plan, vertices, checkpoints
    stop    {"job", "directory", "timeout"}    stop with a savepoint, drain=false; returns its location
    cancel  {"job", "timeout"}
    kafka   {"bootstrap", "topics", "groups"} end offsets, committed offsets, members
    files   {"root", "paths"}     source files of this image (state-contract fingerprint)
"""

from __future__ import annotations

import json
import os
import sys
import time
import urllib.error
import urllib.request

REST = os.environ.get("EWALLET_FLINK_REST", "http://localhost:8081")


def _call(method, path, body=None):
    data = None if body is None else json.dumps(body).encode()
    request = urllib.request.Request(REST + path, data=data, method=method,
                                     headers={"Content-Type": "application/json"})
    with urllib.request.urlopen(request, timeout=30) as response:
        payload = response.read()
    return json.loads(payload) if payload else {}


def _job(jid):
    detail = _call("GET", f"/jobs/{jid}")
    checkpoints = _call("GET", f"/jobs/{jid}/checkpoints")
    latest = checkpoints.get("latest") or {}
    completed, restored = latest.get("completed") or {}, latest.get("restored") or {}
    return {
        "id": jid, "name": detail.get("name"), "state": detail.get("state"),
        "operators": sorted({node.get("description", "") for node in (detail.get("plan") or {}).get("nodes", [])}),
        "vertices": [{"name": v.get("name"), "status": v.get("status"),
                      "read_records": (v.get("metrics") or {}).get("read-records"),
                      "write_records": (v.get("metrics") or {}).get("write-records")}
                     for v in detail.get("vertices", [])],
        "checkpoints": {"completed": (checkpoints.get("counts") or {}).get("completed"),
                        "latest_completed": {"id": completed.get("id"), "path": completed.get("external_path")},
                        "restored": {"id": restored.get("id"), "path": restored.get("external_path")}},
    }


def overview(_args):
    config = {item["key"]: item["value"] for item in _call("GET", "/jobmanager/config")}
    cluster = _call("GET", "/overview")
    return {
        "flink_version": _call("GET", "/config").get("flink-version"),
        "savepoints_dir": config.get("state.savepoints.dir"), "checkpoints_dir": config.get("state.checkpoints.dir"),
        "taskmanagers": cluster.get("taskmanagers"), "slots_total": cluster.get("slots-total"),
        "slots_available": cluster.get("slots-available"),
        "jobs": [_job(job["jid"]) for job in _call("GET", "/jobs/overview").get("jobs", [])],
    }


def stop(args):
    trigger = _call("POST", f"/jobs/{args['job']}/stop", {"targetDirectory": args["directory"], "drain": False})
    deadline = time.monotonic() + int(args.get("timeout", 600))
    while time.monotonic() < deadline:
        status = _call("GET", f"/jobs/{args['job']}/savepoints/{trigger['request-id']}")
        if (status.get("status") or {}).get("id") == "COMPLETED":
            operation = status.get("operation") or {}
            if operation.get("location"):
                return {"status": "COMPLETED", "location": operation["location"]}
            return {"status": "FAILED", "cause": str(operation.get("failure-cause"))[:2000]}
        time.sleep(2)
    return {"status": "TIMEOUT"}


def cancel(args):
    _call("PATCH", f"/jobs/{args['job']}?mode=cancel")
    deadline = time.monotonic() + int(args.get("timeout", 120))
    while time.monotonic() < deadline:
        state = _call("GET", f"/jobs/{args['job']}").get("state")
        if state in {"CANCELED", "FAILED", "FINISHED"}:
            return {"status": state}
        time.sleep(2)
    return {"status": "TIMEOUT"}


def kafka(args):
    from confluent_kafka import Consumer, ConsumerGroupTopicPartitions, TopicPartition
    from confluent_kafka.admin import AdminClient

    config = {"bootstrap.servers": args["bootstrap"]}
    admin = AdminClient(config)
    reader = Consumer({**config, "group.id": "ewallet-release-probe-unused", "enable.auto.commit": False})
    try:
        metadata = reader.list_topics(timeout=30).topics
        end, partitions = {}, {}
        for topic in args["topics"]:
            if topic not in metadata or metadata[topic].error is not None:
                raise SystemExit(json.dumps({"error": f"topic {topic} is missing"}))
            partitions[topic] = sorted(metadata[topic].partitions)
            end[topic] = {str(p): reader.get_watermark_offsets(TopicPartition(topic, p), timeout=30)[1]
                          for p in partitions[topic]}
        committed, members, states = {}, {}, {}
        for group in args["groups"]:
            request = [ConsumerGroupTopicPartitions(group, [TopicPartition(t, p) for t in args["topics"]
                                                            for p in partitions[t]])]
            result = admin.list_consumer_group_offsets(request)[group].result()
            offsets = {}
            for item in result.topic_partitions:
                if item.error is None and item.offset >= 0:
                    offsets.setdefault(item.topic, {})[str(item.partition)] = item.offset
            committed[group] = offsets
            description = admin.describe_consumer_groups([group])[group].result()
            states[group] = str(description.state).rsplit(".", 1)[-1]
            members[group] = [{"client_id": m.client_id, "host": m.host,
                               "partitions": sorted(f"{tp.topic}:{tp.partition}" for tp in
                                                    (m.assignment.topic_partitions if m.assignment else []))}
                              for m in description.members]
        return {"end": end, "committed": committed, "members": members, "group_state": states}
    finally:
        reader.close()


def files(args):
    root = args["root"].rstrip("/")
    result = {}
    for path in args["paths"]:
        try:
            with open(f"{root}/{path}", encoding="utf-8") as handle:
                result[path] = handle.read()
        except OSError:
            result[path] = None
    return result


COMMANDS = {"overview": overview, "stop": stop, "cancel": cancel, "kafka": kafka, "files": files}


def main(argv):
    if len(argv) < 2 or argv[1] not in COMMANDS:
        print(json.dumps({"error": f"usage: probe {'|'.join(COMMANDS)} [json]"}))
        return 2
    try:
        print(json.dumps(COMMANDS[argv[1]](json.loads(argv[2]) if len(argv) > 2 else {}), sort_keys=True))
    except urllib.error.HTTPError as error:
        print(json.dumps({"error": f"HTTP {error.code} {error.read().decode(errors='replace')[:500]}"}))
        return 1
    except Exception as error:  # the caller fails closed on any error object
        print(json.dumps({"error": f"{type(error).__name__}: {str(error)[:500]}"}))
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main(sys.argv))
