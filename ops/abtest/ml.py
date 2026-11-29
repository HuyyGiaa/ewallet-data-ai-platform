"""AB-3: the ML (fraud-detector) adapters of the AB-2 controller. Runtime-neutral: no process, cluster or MLflow here.

* ``ML_QUERIES`` — the AB-2.3 ``TrafficQueries`` contract on the Fraud API metrics (``fraud_ab_*``). Counts are
  ``increase(...[$range])`` over the verified window; every value query has a ``timestamp()`` companion with the
  same label set. A Fraud API restart resets its counters to 0, which ``increase()`` treats as a counter reset;
  the Fraud API creates every series at 0 on start, so first requests after a restart are not lost. Per-arm
  ratios drop an arm without requests (``> 0`` guard) instead of returning NaN.
* ``HashedArtifactReader`` — offline evidence: the ``offline_eval`` artifact recorded in ``ab.artifact_refs``,
  re-hashed from its bytes on every read (``verified_sha256``).
* ``MlPlanner`` — target runtime per stage; the current revision is a *live* readback (``RuntimeReadback``).
* ``offline_artifact`` — builds the labelled offline comparison (PR-AUC, precision, recall, calibration,
  FP/FN, rows, provenance) from per-row scores of both arms on one hashed test set.

The runtime document compared by FINALIZE is ``runtime_document(view)``: what the Fraud API reports at
``GET /v1/runtime`` (experiment, revision, weights, served versions). Exposure is reported beside it.
"""

from __future__ import annotations

from dataclasses import dataclass
import hashlib
import json
from pathlib import Path
from typing import Any, Callable, Mapping, Sequence
from urllib.parse import urlsplit

from ops.abtest import store
from ops.abtest.controller import EvidenceUnavailable, PrometheusEvidenceReader, SeriesQuery, TrafficQueries
from ops.abtest.evaluate import CANDIDATE, CONTROL, OfflineArtifact, TrafficEvidence
from ops.abtest.state import STAGE_WEIGHTS, State
from ops.experiments.ab_stats import classification_report

_E = 'experiment="$experiment"'


def _by_arm(expr: str) -> str:
    """Relabel ``served_arm`` as ``arm`` (the contract label) and sum per arm."""
    return f'sum by (arm) (label_replace({expr}, "arm", "$1", "served_arm", "(.*)"))'


def _ts_by_arm(metric: str, where: str) -> str:
    return f'max by (arm) (label_replace(timestamp({metric}{{{where}}}), "arm", "$1", "served_arm", "(.*)"))'


_REQUESTS = f"increase(fraud_ab_requests_total{{{_E}}}[$range])"
_ERRORS = f'increase(fraud_ab_requests_total{{{_E},outcome="error"}}[$range])'
_ARM_HAS_REQUESTS = f"({_by_arm(_REQUESTS)} > 0)"
_SERVED_TS = _ts_by_arm("fraud_ab_requests_total", _E)

ML_QUERIES = TrafficQueries(
    new_units=SeriesQuery(
        f"sum by (arm) (increase(fraud_ab_new_units_total{{{_E}}}[$range]))",
        f"max by (arm) (timestamp(fraud_ab_new_units_total{{{_E}}}))"),
    # Only label sets with requests in the window: a series created earlier (e.g. cohort="unknown" from an
    # assignment-store outage before this window) stays in the process for its lifetime, and with value 0 it
    # must not make every later window MALFORMED. Inside the window it still is (HOLD).
    served=SeriesQuery(
        f"sum by (cohort, assigned_arm, served_arm, fallback) ({_REQUESTS}) > 0",
        f"max by (cohort, assigned_arm, served_arm, fallback) (timestamp(fraud_ab_requests_total{{{_E}}})) "
        f"and on (cohort, assigned_arm, served_arm, fallback) "
        f"(sum by (cohort, assigned_arm, served_arm, fallback) ({_REQUESTS}) > 0)"),
    version_mismatches=SeriesQuery(
        f"sum(increase(fraud_ab_version_mismatches_total{{{_E}}}[$range]))",
        f"max(timestamp(fraud_ab_version_mismatches_total{{{_E}}}))"),
    metrics={
        "error_rate": SeriesQuery(
            f"{_by_arm(_ERRORS)} / {_ARM_HAS_REQUESTS}",
            f"{_SERVED_TS} and on (arm) {_ARM_HAS_REQUESTS}"),
        "latency_p95_s": SeriesQuery(
            "histogram_quantile(0.95, sum by (arm, le) (label_replace("
            f'increase(fraud_ab_model_latency_seconds_bucket{{{_E}}}[$range]), "arm", "$1", "served_arm", "(.*)")))'
            f" and on (arm) {_ARM_HAS_REQUESTS}",
            f'{_ts_by_arm("fraud_ab_model_latency_seconds_count", _E)} and on (arm) {_ARM_HAS_REQUESTS}'),
        # Readiness of each arm's predictor as seen by the Fraud API (the PREPARED gate: the candidate serves no
        # traffic yet). Not experiment-labelled: one Fraud API runs one experiment.
        "arm_ready": SeriesQuery(
            'sum by (arm) (increase(fraud_ab_readiness_checks_total{available="true"}[$range])) '
            "/ (sum by (arm) (increase(fraud_ab_readiness_checks_total[$range])) > 0)",
            "max by (arm) (timestamp(fraud_ab_readiness_checks_total)) and on (arm) "
            "(sum by (arm) (increase(fraud_ab_readiness_checks_total[$range])) > 0)"),
        # Predictor CPU (resource_cost), scraped with a static ``arm`` label per predictor.
        "cpu_cores": SeriesQuery(
            'sum by (arm) (rate(process_cpu_seconds_total{job="ab-predictor"}[$range]))',
            'max by (arm) (timestamp(process_cpu_seconds_total{job="ab-predictor"}))'),
    },
)


def _sha256_file(path: Path) -> str:
    return hashlib.sha256(path.read_bytes()).hexdigest()


def tree_sha256(root: Path) -> str:
    """A stable digest of a model directory (relative paths and bytes), used as the local artifact digest."""
    digest = hashlib.sha256()
    for path in sorted(p for p in root.rglob("*") if p.is_file() and "__pycache__" not in p.parts):
        digest.update(str(path.relative_to(root)).encode() + b"\0" + hashlib.sha256(path.read_bytes()).digest())
    return digest.hexdigest()


def _file_path(uri: str) -> Path:
    parts = urlsplit(uri)
    if parts.scheme != "file" or parts.netloc not in ("", "localhost"):
        raise EvidenceUnavailable("UNSUPPORTED_ARTIFACT_URI", f"{uri!r} is not a local file:// artifact")
    return Path(parts.path)


@dataclass
class HashedArtifactReader:
    """Offline artifacts recorded in ``ab.artifact_refs`` (kind ``offline_eval``), re-hashed on every read."""

    conn: Any

    def offline_artifacts(self, exp: store.Experiment) -> Mapping[str, OfflineArtifact]:
        with store._tx(self.conn) as cur:
            cur.execute("SELECT uri, sha256, detail FROM ab.artifact_refs WHERE experiment_id = %s "
                        "AND kind = 'offline_eval' ORDER BY id", (exp.key,))
            rows = cur.fetchall()
        out: dict[str, OfflineArtifact] = {}
        for row in rows:   # a later record of the same name replaces an earlier one
            path = _file_path(row["uri"])
            try:
                raw = path.read_bytes()
            except OSError:
                raw = None
            doc = json.loads(raw) if raw else {}
            name = str((row["detail"] or {}).get("name") or doc.get("name") or "")
            out[name] = OfflineArtifact(
                name=name, uri=row["uri"], sha256=row["sha256"],
                verified_sha256=hashlib.sha256(raw).hexdigest() if raw is not None else None,
                labelled=doc.get("labelled") is True, rows=int(doc.get("rows", 0)),
                arm_identity_sha256=dict(doc.get("arm_identity_sha256") or {}),
                dataset_ref=doc.get("dataset_ref"), metrics=dict(doc.get("metrics") or {}))
        return out


@dataclass
class MlEvidenceReader:
    """The AB-2 ``EvidenceReader`` for ML: hashed offline artifacts plus Prometheus traffic (``ML_QUERIES``)."""

    artifacts: HashedArtifactReader
    prometheus: PrometheusEvidenceReader

    def offline_artifacts(self, exp: store.Experiment) -> Mapping[str, OfflineArtifact]:
        return self.artifacts.offline_artifacts(exp)

    def traffic(self, exp: store.Experiment, window: Mapping[str, Any], *, now: float) -> TrafficEvidence:
        return self.prometheus.traffic(exp, window, now=now)


def runtime_document(view: Mapping[str, Any]) -> dict[str, Any]:
    """The comparable runtime from ``GET /v1/runtime``: no stamp, no counters, no config hash."""
    weights = view.get("weights")
    versions = dict(view.get("versions") or {})
    return {"experiment": view.get("experiment"), "revision": view.get("revision"), "salt": view.get("salt"),
            "weights": [100, 0] if weights is None else [int(weights.get(CONTROL, 0)), int(weights.get(CANDIDATE, 0))],
            "versions": versions}


RuntimeReadback = Callable[[str], Mapping[str, Any]]   # experiment key -> GET /v1/runtime body


@dataclass
class MlPlanner:
    """The AB-2 ``RuntimePlanner`` for ML. Read-only: the current revision is a live readback, never a file."""

    readback: RuntimeReadback

    def target_runtime(self, exp: store.Experiment, target: State) -> Mapping[str, Any]:
        if target not in STAGE_WEIGHTS:
            # PROMOTE changes MLflow/KServe release ownership: not automated by AB-3 (owner decision).
            raise EvidenceUnavailable("UNSUPPORTED_TARGET", f"AB-3 plans stage weights only, not {target.value}")
        return {"experiment": exp.key, "revision": target.value, "salt": exp.definition.cohort_salt,
                "weights": list(STAGE_WEIGHTS[target]),
                "versions": {CONTROL: exp.definition.control.fields["mlflow_version"],
                             CANDIDATE: exp.definition.candidate.fields["mlflow_version"]}}

    def current_revision(self, exp: store.Experiment) -> Mapping[str, Any]:
        return runtime_document(self.readback(exp.key))


def expected_calibration_error(labels: Sequence[int], scores: Sequence[float], bins: int = 10) -> float:
    """Equal-width ECE over ``bins`` score bins (reported, never a hidden gate)."""
    total, error = len(labels), 0.0
    for index in range(bins):
        low, high = index / bins, (index + 1) / bins
        members = [(l, s) for l, s in zip(labels, scores) if low <= s < high or (index == bins - 1 and s == 1.0)]
        if members:
            error += len(members) / total * abs(sum(l for l, _ in members) / len(members)
                                                - sum(s for _, s in members) / len(members))
    return round(error, 6)


def arm_metrics(rows: Sequence[Mapping[str, Any]]) -> dict[str, Any]:
    """Quality of one arm from per-row scores; any failed row blocks the comparison."""
    if not rows or any("error" in row for row in rows):
        raise ValueError("an arm has failed or no rows: the offline comparison is BLOCKED")
    labels = [int(r["label"]) for r in rows]
    scores = [float(r["score"]) for r in rows]
    report = classification_report(labels, scores, [int(r["prediction"]) for r in rows])
    report["false_negatives"] = sum(1 for r in rows if r["label"] == 1 and r["prediction"] == 0)
    report["calibration_ece"] = expected_calibration_error(labels, scores)
    report["model_versions"] = sorted({str(r["model_version"]) for r in rows})
    return report


METRICS = ("pr_auc", "precision", "recall", "f1", "brier", "calibration_ece", "false_positives", "false_negatives")


def offline_artifact(exp: store.Experiment, *, scored: Mapping[str, Sequence[Mapping[str, Any]]],
                     identities: Mapping[str, Mapping[str, Any]], test_rows_sha256: str,
                     provenance: Mapping[str, Any]) -> dict[str, Any]:
    """The ``labelled_eval`` artifact. Arm identities are those *actually scored*: when they differ from the
    approved ones the recorded sha256 differs too, and the evaluator FAILs (ARM_IDENTITY_MISMATCH)."""
    per_arm = {arm: arm_metrics(scored[arm]) for arm in (CONTROL, CANDIDATE)}
    rows = {len(scored[arm]) for arm in (CONTROL, CANDIDATE)}
    if len(rows) != 1:
        raise ValueError("both arms must score the same rows")
    approved = {CONTROL: exp.definition.control, CANDIDATE: exp.definition.candidate}
    recorded = {}
    for arm in (CONTROL, CANDIDATE):
        observed = dict(identities[arm])
        recorded[arm] = approved[arm].sha256 if observed == dict(approved[arm].fields) else \
            hashlib.sha256(json.dumps(observed, sort_keys=True).encode()).hexdigest()
    datasets = {identities[arm].get("dataset_ref") for arm in (CONTROL, CANDIDATE)}
    return {
        "name": "labelled_eval", "scope": "LOCAL_OFFLINE: held-out test split of the approved snapshot",
        "experiment": exp.key, "policy_sha256": exp.definition.policy_sha256,
        "labelled": True, "rows": rows.pop(), "positives": per_arm[CONTROL]["positives"],
        "dataset_ref": datasets.pop() if len(datasets) == 1 else None,
        "test_rows_sha256": test_rows_sha256,
        "arm_identity_sha256": recorded, "arm_identities_scored": {a: dict(identities[a]) for a in identities},
        "metrics": {name: {arm: per_arm[arm][name] for arm in per_arm} for name in METRICS},
        "model_versions": {arm: per_arm[arm]["model_versions"] for arm in per_arm},
        "provenance": dict(provenance),
    }


__all__ = ["HashedArtifactReader", "ML_QUERIES", "MlEvidenceReader", "MlPlanner", "METRICS", "arm_metrics",
           "expected_calibration_error", "offline_artifact", "runtime_document", "tree_sha256"]
