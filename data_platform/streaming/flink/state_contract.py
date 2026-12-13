"""State-compatibility fingerprint of the two official Flink jobs (standard library only).

A production image release restores both jobs from savepoints taken a minute earlier
(``scripts/ci/streaming_release.sh``; a restore that fails is rolled back to the previous image). Flink matches savepoint state by operator id and checks
each state serializer; the JSON stored inside MapState and the Kafka offsets per topic partition
are checked by nothing. The release therefore computes this fingerprint twice, with this same
function: from the source files of the running JobManager image and from the release checkout.
Equal facts allow the image-only release (class C1). Any difference blocks the release before any
mutation (class C2: a separate, owner-approved state campaign).

The facts are what a restore depends on, so a change confined to the bootstrap path (the P1
watermark fix) keeps the fingerprint:

* ``uids``          explicit operator uids of the feature job;
* ``descriptors``   every keyed-state descriptor and TTL configuration;
* ``state_layout``  the record classes stored in state and the history/entity key functions;
* ``topology``      the job graph functions whose auto-generated operator ids restore depends on;
* ``landing``       the CDC landing job's SQL plan and configuration;
* ``profile``       the runtime profile and semantic settings files;
* ``kafka``         topic names and consumer groups (state carries offsets per topic partition)
                    and the Kafka connector build (source split state serializer);
* ``writer``        the Feature Writer's idempotency contract: ``FEATURE_SPECS`` (feature tables,
                    entity keys) and its Delta app-transaction ids ``<group>/...``. Both images are
                    built from one release SHA, and the Flink image carries these files too, so the
                    running JobManager image also answers for the running writer.

Comments, docstrings and formatting never change a fact. The Flink version is compared separately
(the release reads it from the image Dockerfile, the running cluster from its REST API).
"""

from __future__ import annotations

import ast
import hashlib
import json
import re
from typing import Mapping

JOB = "data_platform/streaming/flink/job.py"
OPERATORS = "data_platform/streaming/flink/operators.py"
RECORDS = "data_platform/streaming/flink/records.py"
LANDING = "data_platform/streaming/flink/cdc_landing_job.py"
TOPICS = "data_platform/streaming/contracts/topics.py"
PROFILE = "configs/streaming/flink-optimized-shared.yaml"
SEMANTICS = "configs/streaming/block-a.yaml"
FEATURE_SCHEMA = "ai_platform/features/feast/schema.py"
WRITER = "data_platform/streaming/sinks/feature_writer.py"
FILES = (JOB, OPERATORS, RECORDS, LANDING, TOPICS, PROFILE, SEMANTICS, FEATURE_SCHEMA, WRITER)
TOPOLOGY_FUNCTIONS = ("build_executable_job", "_from_source_with_watermarks", "_from_source_with_event_time",
                      "_add_kafka_sink", "_add_control_log_sink", "_outbound_row", "source_topic_names",
                      "_state_backend")
KEY_FUNCTIONS = ("entity_state_key", "_history_key")
FLINK_IMAGE = re.compile(r"^FROM\s+flink:([0-9]+\.[0-9]+\.[0-9]+)\b", re.MULTILINE)
CONNECTOR = re.compile(r"flink-sql-connector-kafka-[0-9][0-9.]*-[0-9.]+\.jar")


class StateContractError(ValueError):
    """A required source file is missing or does not parse."""


def _strip_docstrings(tree: ast.AST) -> ast.AST:
    for node in ast.walk(tree):
        body = getattr(node, "body", None)
        if (isinstance(node, (ast.Module, ast.ClassDef, ast.FunctionDef, ast.AsyncFunctionDef)) and body
                and isinstance(body[0], ast.Expr) and isinstance(body[0].value, ast.Constant)
                and isinstance(body[0].value.value, str)):
            node.body = body[1:] or [ast.Pass()]
    return tree


def _parse(sources: Mapping[str, str], path: str) -> ast.Module:
    text = sources.get(path)
    if text is None:
        raise StateContractError(f"missing {path}")
    try:
        return _strip_docstrings(ast.parse(text))  # type: ignore[return-value]
    except SyntaxError as error:
        raise StateContractError(f"{path} does not parse: {error}") from error


def _dump(node: object) -> str:
    """Canonical form of a syntax tree, identical on every supported Python (3.10 in the Flink image,
    3.12 in the Jenkins tooling): ``ast.dump`` differs between versions (3.12 adds empty
    ``type_params``, 3.13 omits empty fields), so empty fields are skipped and names are explicit."""

    if isinstance(node, ast.AST):
        fields = []
        for name in node._fields:
            value = getattr(node, name, None)
            if value is None or value == [] or (name == "ctx"):
                continue
            fields.append(f"{name}={_dump(value)}")
        return f"{type(node).__name__}({','.join(fields)})"
    if isinstance(node, list):
        return "[" + ",".join(_dump(item) for item in node) + "]"
    return repr(node)


def _definitions(tree: ast.Module, names: tuple[str, ...], path: str) -> dict[str, str]:
    found = {node.name: _dump(node) for node in tree.body
             if isinstance(node, (ast.FunctionDef, ast.ClassDef)) and node.name in names}
    missing = sorted(set(names) - set(found))
    if missing:
        raise StateContractError(f"{path} no longer defines {missing}")
    return found


def _call_name(node: ast.Call) -> str:
    func = node.func
    return func.attr if isinstance(func, ast.Attribute) else func.id if isinstance(func, ast.Name) else ""


def _uids(tree: ast.Module) -> list[str]:
    return sorted({node.args[0].value for node in ast.walk(tree)
                   if isinstance(node, ast.Call) and _call_name(node) == "uid" and node.args
                   and isinstance(node.args[0], ast.Constant) and isinstance(node.args[0].value, str)})


def _descriptors(tree: ast.Module) -> dict[str, list[str]]:
    """Per keyed operator class: its state descriptors, TTL builders and TTL activations."""

    result: dict[str, list[str]] = {}
    for node in tree.body:
        if not isinstance(node, ast.ClassDef):
            continue
        calls = sorted({ast.unparse(call) for call in ast.walk(node) if isinstance(call, ast.Call) and (
            _call_name(call).endswith("StateDescriptor") or _call_name(call) == "enable_time_to_live"
            or (_call_name(call) == "build" and "StateTtlConfig" in ast.unparse(call)))})
        if calls:
            result[node.name] = calls
    return result


def _assignments(tree: ast.Module, names: tuple[str, ...]) -> dict[str, str]:
    return {target.id: _dump(node.value) for node in tree.body if isinstance(node, ast.Assign)
            for target in node.targets if isinstance(target, ast.Name) and target.id in names}


def _app_ids(tree: ast.Module) -> list[str]:
    """The f-string templates of Delta app-transaction ids (``{group}/...``)."""

    return sorted({ast.unparse(node) for node in ast.walk(tree)
                   if isinstance(node, ast.JoinedStr) and "group}/" in ast.unparse(node)})


def _settings_text(text: str | None, path: str) -> str:
    if text is None:
        raise StateContractError(f"missing {path}")
    lines = (line.split(" #", 1)[0].rstrip() for line in text.splitlines() if not line.lstrip().startswith("#"))
    return "\n".join(line for line in lines if line.strip())


def facts(sources: Mapping[str, str]) -> dict[str, object]:
    """The state-relevant facts of one source tree (``sources`` maps each of ``FILES`` to its text)."""

    job, operators, writer = _parse(sources, JOB), _parse(sources, OPERATORS), _parse(sources, WRITER)
    connectors = sorted(set(CONNECTOR.findall(sources[JOB])))
    if not connectors:
        raise StateContractError(f"{JOB} names no Kafka connector JAR")
    return {
        "uids": _uids(job),
        "descriptors": _descriptors(operators),
        "state_layout": {"records": _dump(_parse(sources, RECORDS)),
                         **_definitions(operators, KEY_FUNCTIONS, OPERATORS)},
        "topology": _definitions(job, TOPOLOGY_FUNCTIONS, JOB),
        "landing": _definitions(_parse(sources, LANDING), ("statements", "main"), LANDING),
        "profile": {PROFILE: _settings_text(sources.get(PROFILE), PROFILE),
                    SEMANTICS: _settings_text(sources.get(SEMANTICS), SEMANTICS)},
        "kafka": {**_assignments(_parse(sources, TOPICS), ("TOPICS", "CONSUMER_GROUPS")), "connector": connectors},
        "writer": {**_assignments(_parse(sources, FEATURE_SCHEMA), ("FEATURE_SPECS",)),
                   **_assignments(writer, ("WRITER_GROUP",)), "app_ids": _app_ids(writer)},
    }


def digest(value: object) -> str:
    return hashlib.sha256(json.dumps(value, sort_keys=True).encode()).hexdigest()


def fingerprint(sources: Mapping[str, str]) -> dict[str, str]:
    """One SHA-256 per fact plus ``all``: comparable across trees, small enough to journal."""

    per_fact = {name: digest(value) for name, value in facts(sources).items()}
    return {**per_fact, "all": digest(per_fact)}


def differences(deployed: Mapping[str, str], release: Mapping[str, str]) -> list[str]:
    return sorted(name for name in set(deployed) | set(release) if name != "all"
                  and deployed.get(name) != release.get(name))


def flink_version_of_dockerfile(text: str) -> str | None:
    match = FLINK_IMAGE.search(text)
    return match.group(1) if match else None
