"""Run the canonical KFP pipeline end to end on the laptop (``kfp.local``, Docker).

The same pipeline function and the same two images as GKE; the canonical data
comes from host paths (a Delta fixture or a local read-only mount) instead of
the GKE PersistentVolumeClaims, and MLflow is a local server. Used for the
local acceptance run before any cloud execution:

    F9_RUNTIME_IMAGE=ml-r1/f9-runtime:local F9_FEAST_IMAGE=ml-r1/feast-prep:local \\
    F9_MOUNT_CANONICAL_DATA=false uv run --project ai_platform/ml/pipelines \\
      python ops/mlops/run_local_pipeline.py --data-root <dir>/lake \\
      --pipeline-root <dir> --mlflow-tracking-uri http://127.0.0.1:5055
"""

from __future__ import annotations

import argparse
import json
import os
import subprocess
from pathlib import Path


def _record_declared_artifacts() -> None:
    """Make kfp.local record container-component output artifacts.

    kfp.local only reads artifacts a task lists in ``executor_output.json``;
    lightweight Python components write that file, container components do not.
    On a cluster the KFP launcher records the declared outputs itself; this does
    the same locally. Nothing changes in the pipeline or the images.
    """
    from kfp.local import executor_output_utils as utils

    original = utils.get_outputs_for_task

    def get_outputs_for_task(executor_input, component_spec):
        if os.path.isfile(executor_input.outputs.output_file):
            return original(executor_input, component_spec)
        output = utils.pipeline_spec_pb2.ExecutorOutput()
        for name, artifacts in executor_input.outputs.artifacts.items():
            output.artifacts[name].CopyFrom(artifacts)
        return utils.get_outputs_from_executor_output(
            executor_output=output, executor_input=executor_input, component_spec=component_spec)

    utils.get_outputs_for_task = get_outputs_for_task


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--data-root", type=Path, required=True,
                        help="features/ and silver/{transactions,fraud_labels}; inside --pipeline-root")
    parser.add_argument("--pipeline-root", type=Path, required=True)
    parser.add_argument("--mlflow-tracking-uri", required=True)
    parser.add_argument("--dataset-version", default="local-fixture")
    parser.add_argument("--sample-modulus", type=int, default=100)
    parser.add_argument("--validation-start", default="")
    parser.add_argument("--test-start", default="")
    parser.add_argument("--ab-pair", action="store_true", help="register RF control and HGB candidate (P4)")
    args = parser.parse_args(argv)
    if os.environ.get("F9_MOUNT_CANONICAL_DATA") != "false":
        raise SystemExit("set F9_MOUNT_CANONICAL_DATA=false: local runs use host paths, not GKE PVCs")

    from kfp import local

    from ai_platform.ml.pipelines.pipeline import f9_canonical_pipeline

    _record_declared_artifacts()
    data = args.data_root.resolve()
    root = args.pipeline_root.resolve()
    # kfp.local mounts only the pipeline root into the task containers.
    if not data.is_relative_to(root):
        raise SystemExit(f"--data-root must be inside --pipeline-root ({root})")
    root.mkdir(parents=True, exist_ok=True)
    root.chmod(0o777)  # the images run as non-root users
    # entrypoint="": like Kubernetes, the component command replaces the image ENTRYPOINT.
    local.init(runner=local.DockerRunner(network_mode="host", entrypoint=""), pipeline_root=str(root))
    git_sha = subprocess.run(["git", "rev-parse", "HEAD"], capture_output=True, text=True,
                             check=True).stdout.strip()
    run = f9_canonical_pipeline(
        mlflow_tracking_uri=args.mlflow_tracking_uri,
        runtime_image=os.environ["F9_RUNTIME_IMAGE"],
        git_commit_sha=git_sha,
        dataset_version=args.dataset_version,
        features_root=str(data / "features"),
        transactions_root=str(data / "silver" / "transactions"),
        labels_root=str(data / "silver" / "fraud_labels"),
        sample_modulus=args.sample_modulus,
        validation_start=args.validation_start,
        test_start=args.test_start,
        ab_pair=args.ab_pair,
    )
    print(json.dumps({"status": "SUCCEEDED", "outputs": str(run)}, default=str))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
