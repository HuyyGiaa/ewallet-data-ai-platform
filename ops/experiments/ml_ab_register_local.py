"""AB-3: register the exported v1 (control) and v2 (candidate) in a *local* MLflow registry, with lineage.

Run with the serving interpreter (it owns MLflow). Only a ``sqlite:///`` tracking URI is accepted, so the
production MLflow, its aliases and its registry are never touched. One run per version logs the parameters,
held-out test metrics, the snapshot manifest and report digests, and the model directory; the model is then
registered as ``fraud-detector`` and must receive the version its ``model_identity.json`` declares.

Writes ``registry.json``: per arm the AB-2 ML identity fields (``mlflow_model``, ``mlflow_version``, ``run_id``,
``image_digest``, ``dataset_ref``). Locally there is no image, so ``image_digest`` is the digest of the model
directory (``local-model@sha256:...``); a GKE run uses the predictor image digest instead.
"""

from __future__ import annotations

import argparse
import hashlib
import json
from pathlib import Path
import subprocess


def tree_sha256(root: Path) -> str:
    """Same digest as ``ops.abtest.ml.tree_sha256`` (kept dependency-free for the serving interpreter)."""
    digest = hashlib.sha256()
    for path in sorted(p for p in root.rglob("*") if p.is_file() and "__pycache__" not in p.parts):
        digest.update(str(path.relative_to(root)).encode() + b"\0" + hashlib.sha256(path.read_bytes()).digest())
    return digest.hexdigest()


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--models", type=Path, required=True, help="ml_ab_candidate --export-dir")
    parser.add_argument("--report", type=Path, required=True, help="ml_ab_candidate --out")
    parser.add_argument("--snapshot", type=Path, required=True)
    parser.add_argument("--dataset-ref", required=True)
    parser.add_argument("--tracking-uri", required=True)
    parser.add_argument("--out", type=Path, required=True)
    parser.add_argument("--champion-alias", default="champion", help="alias set to the control version (v1)")
    args = parser.parse_args()
    if not args.tracking_uri.startswith("sqlite:///"):
        raise SystemExit("ml_ab_register_local: only a local sqlite:/// MLflow is allowed")
    import mlflow
    from mlflow import MlflowClient

    mlflow.set_tracking_uri(args.tracking_uri)
    # artifacts next to the sqlite file, never in the working directory
    artifacts = Path(args.tracking_uri.removeprefix("sqlite:///")).resolve().parent / "artifacts"
    if mlflow.get_experiment_by_name("ab3-local-fraud-detector") is None:
        mlflow.create_experiment("ab3-local-fraud-detector", artifact_location=artifacts.as_uri())
    mlflow.set_experiment("ab3-local-fraud-detector")
    report = json.loads(args.report.read_text(encoding="utf-8"))
    lineage = {
        "scope": "LOCAL_ONLY",
        "snapshot_id": args.dataset_ref,
        "snapshot_manifest_sha256": hashlib.sha256((args.snapshot / "manifest.json").read_bytes()).hexdigest(),
        "candidate_report_sha256": hashlib.sha256(args.report.read_bytes()).hexdigest(),
        "candidate_config_sha256": report["config_sha256"],
        "seed": str(report["seed"]),
        "source_git_sha": subprocess.run(["git", "rev-parse", "HEAD"], capture_output=True, text=True,
                                         check=True).stdout.strip(),
    }
    client, out = MlflowClient(), {}
    for arm, version, side in (("control", "1", "control"), ("candidate", "2", "candidate")):
        folder = args.models / f"v{version}"
        declared = json.loads((folder / "model_identity.json").read_text())["registered_model_version"]
        if str(declared) != version:
            raise SystemExit(f"{folder} declares version {declared}, expected {version}")
        test = report["test"][side]
        digest = tree_sha256(folder)
        with mlflow.start_run(run_name=f"{arm}-{test['model']}") as run:
            mlflow.set_tags({**lineage, "arm": arm, "model_tree_sha256": digest})
            mlflow.log_params({"model": test["model"], "threshold": test["threshold"]})
            mlflow.log_metrics({k: float(v) for k, v in test["metrics"].items() if isinstance(v, (int, float))})
            mlflow.log_artifacts(str(folder / "model"), "model")
        registered = mlflow.register_model(f"runs:/{run.info.run_id}/model", "fraud-detector",
                                           tags={"arm": arm, "scope": "LOCAL_ONLY"})
        if str(registered.version) != version:
            raise SystemExit(f"local registry gave version {registered.version}, expected {version}: "
                             "use a fresh --tracking-uri")
        client.set_model_version_tag("fraud-detector", registered.version, "model_tree_sha256", digest)
        out[arm] = {"mlflow_model": "fraud-detector", "mlflow_version": version, "run_id": run.info.run_id,
                    "image_digest": f"local-model@sha256:{digest}", "dataset_ref": args.dataset_ref}
    # the initial production state this rehearsal starts from: v1 is the champion
    client.set_registered_model_alias("fraud-detector", args.champion_alias, out["control"]["mlflow_version"])
    args.out.write_text(json.dumps({"arms": out, "lineage": lineage, "tracking_uri": args.tracking_uri,
                                    "champion_alias": args.champion_alias},
                                   indent=1, sort_keys=True) + "\n", encoding="utf-8")
    print(json.dumps(out))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
