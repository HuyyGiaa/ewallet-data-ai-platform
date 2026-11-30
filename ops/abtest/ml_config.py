"""AB-3: the Fraud API experiment config that realises one planned runtime document (dependency-free).

Shared by the local executor (``ml_local``: loopback predictor URLs) and the GKE static check
(``scripts/ab/gke_static_check.py``: in-cluster KServe Service URLs), so both render the same document shape:
two arms named ``control`` and ``candidate`` (the AB-2 contract labels), sticky assignment, the stage as
``revision``, and ``initialize_exposure`` only for PREPARED (a new experiment's first runtime).
"""

from __future__ import annotations

from typing import Any, Mapping

MODEL = "fraud-detector"
GKE_URLS = {"control": "http://fraud-detector-predictor.fraud-serving.svc.cluster.local",
            "candidate": "http://fraud-detector-v2-predictor.fraud-serving.svc.cluster.local"}


def experiment_config(target: Mapping[str, Any], urls: Mapping[str, str]) -> dict[str, Any]:
    weights, versions = target["weights"], target["versions"]
    return {"experiment_id": target["experiment"], "salt": target["salt"], "unit": "user_id", "model_name": MODEL,
            "revision": target["revision"], "sticky": True,
            "initialize_exposure": target["revision"] == "PREPARED",
            "arms": [{"name": "control", "weight": weights[0], "base_url": urls["control"],
                      "model_version": versions["control"], "timeout_seconds": 2.0},
                     {"name": "candidate", "weight": weights[1], "base_url": urls["candidate"],
                      "model_version": versions["candidate"], "timeout_seconds": 1.0}]}
