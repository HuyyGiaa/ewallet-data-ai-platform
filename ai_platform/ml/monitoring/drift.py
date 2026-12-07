"""PSI drift of the model inputs and score against the training baseline.

The math is the agent drift tool's (``ai_platform/llm_agent/tools/drift.py``
``population_stability_index`` and ``ops/llm_agent/drift_artifacts.py``
quantile bins): bins ``(-inf, c1], (c1, c2], ..., (ck, inf)``, proportions
floored at ``smoothing``, ``PSI = sum((q - p) * ln(q / p))``. It is kept here,
vectorised, because the agent images ship only ``ai_platform/llm_agent``;
``tests/unit/test_ml_monitoring.py`` checks both give the same PSI.
"""

from __future__ import annotations

import math

import numpy as np
import pandas as pd

from ai_platform.ml.training.contract import MODEL_FEATURE_COLUMNS

CATEGORICAL_INPUTS = ("type", "channel")
MONITORED_INPUTS = tuple(c for c in MODEL_FEATURE_COLUMNS if c not in CATEGORICAL_INPUTS)
SCORE = "score"
BINS = 10
SMOOTHING = 1e-4
WARNING_PSI = 0.1  # initial demonstration thresholds, not tuned for production
BREACH_PSI = 0.2
# Reported but never decisive: device age grows with calendar time, so every
# later window drifts on it without any change in behaviour (ML-R1 run 045748).
DECISION_EXCLUDED_INPUTS = ("device_behavior__device_age_seconds",)


def quantile_cut_points(values: np.ndarray, bins: int = BINS) -> tuple[float, ...]:
    """Distinct reference quantiles; ties collapse into fewer, wider bins."""
    ordered = np.sort(values)
    cuts: list[float] = []
    for position in range(1, bins):
        candidate = float(ordered[min(len(ordered) - 1, math.ceil(position * len(ordered) / bins) - 1)])
        if (not cuts or candidate > cuts[-1]) and candidate < ordered[-1]:
            cuts.append(candidate)
    return tuple(cuts)


def proportions(values: np.ndarray, cut_points: tuple[float, ...]) -> tuple[float, ...]:
    counts = np.bincount(np.searchsorted(cut_points, values, side="left"), minlength=len(cut_points) + 1)
    return tuple(float(count) / len(values) for count in counts)


def psi(reference: tuple[float, ...], current: tuple[float, ...], smoothing: float = SMOOTHING) -> float:
    p = np.maximum(np.asarray(reference), smoothing)
    q = np.maximum(np.asarray(current), smoothing)
    return float(np.sum((q - p) * np.log(q / p)))


def _columns(frame: pd.DataFrame, scores: np.ndarray) -> dict[str, np.ndarray]:
    columns = {name: pd.to_numeric(frame[name], errors="coerce").astype(float).to_numpy()
               for name in MONITORED_INPUTS}
    columns[SCORE] = np.asarray(scores, dtype=float)
    return {name: values[~np.isnan(values)] for name, values in columns.items()}


def build_baseline(frame: pd.DataFrame, scores: np.ndarray) -> dict[str, object]:
    """Reference bins from the training split; logged with the model in MLflow."""
    features = {}
    for name, values in _columns(frame, scores).items():
        cuts = quantile_cut_points(values) if len(values) else ()
        if cuts:  # a constant column cannot form PSI bins
            features[name] = {"cut_points": list(cuts),
                              "reference_proportions": list(proportions(values, cuts)),
                              "reference_count": int(len(values))}
    return {"method": "psi", "bins": BINS, "smoothing": SMOOTHING,
            "thresholds": {"warning": WARNING_PSI, "breach": BREACH_PSI}, "features": features}


def evaluate_drift(baseline: dict, frame: pd.DataFrame, scores: np.ndarray) -> dict[str, object]:
    """PSI per monitored input and score; BREACH if any decisive PSI >= 0.2, WARNING if >= 0.1.

    ``DECISION_EXCLUDED_INPUTS`` keep their PSI in the report but cannot set the
    status; ``excluded_breach`` names those that crossed the breach threshold.
    """
    values = _columns(frame, scores)
    result = {}
    for name, reference in baseline["features"].items():
        current = values.get(name)
        if current is None or not len(current):
            continue
        result[name] = psi(tuple(reference["reference_proportions"]),
                           proportions(current, tuple(reference["cut_points"])), baseline["smoothing"])
    decisive = {name: value for name, value in result.items() if name not in DECISION_EXCLUDED_INPUTS}
    if not decisive:
        raise ValueError("no decisive input could be compared with the baseline")
    worst = max(decisive, key=decisive.get)
    status = "BREACH" if decisive[worst] >= BREACH_PSI else "WARNING" if decisive[worst] >= WARNING_PSI else "OK"
    return {"status": status, "max_psi": decisive[worst], "max_psi_feature": worst,
            "score_psi": result.get(SCORE), "psi": result,
            "decision_excluded_inputs": list(DECISION_EXCLUDED_INPUTS),
            "excluded_breach": sorted(name for name in DECISION_EXCLUDED_INPUTS
                                      if result.get(name, 0.0) >= BREACH_PSI)}
