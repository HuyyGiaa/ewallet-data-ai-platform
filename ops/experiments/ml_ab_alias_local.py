"""AB-3: read and move a model alias in the *local* MLflow registry (serving interpreter). sqlite:/// only.

  get     --alias NAME                  -> {"alias", "version"} (version null when the alias does not exist)
  set     --alias NAME --version V      -> moves the alias; prints the new readback
  version --version V                   -> {"version", "run_id", "dataset_ref", "source_git_sha", "model_tree_sha256"}

Used by the local release executor (ops.abtest.ml_local) to verify and move the champion. The production
registry, its aliases and its credentials are never reachable from here.
"""

from __future__ import annotations

import argparse
import json
import sys

MODEL = "fraud-detector"


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--tracking-uri", required=True)
    sub = parser.add_subparsers(dest="command", required=True)
    sub.add_parser("get").add_argument("--alias", required=True)
    p = sub.add_parser("set")
    p.add_argument("--alias", required=True)
    p.add_argument("--version", required=True)
    sub.add_parser("version").add_argument("--version", required=True)
    args = parser.parse_args(argv)
    if not args.tracking_uri.startswith("sqlite:///"):
        print(json.dumps({"error": "only a local sqlite:/// MLflow is allowed"}), file=sys.stderr)
        return 2
    import mlflow
    from mlflow import MlflowClient
    from mlflow.exceptions import MlflowException

    mlflow.set_tracking_uri(args.tracking_uri)
    client = MlflowClient()
    try:
        if args.command == "set":
            client.set_registered_model_alias(MODEL, args.alias, args.version)
        if args.command in ("get", "set"):
            try:
                version = client.get_model_version_by_alias(MODEL, args.alias).version
            except MlflowException:
                version = None
            out = {"alias": args.alias, "version": None if version is None else str(version)}
        else:
            mv = client.get_model_version(MODEL, args.version)
            run = client.get_run(mv.run_id)
            out = {"version": str(mv.version), "run_id": mv.run_id, "dataset_ref": run.data.tags.get("snapshot_id"),
                   "source_git_sha": run.data.tags.get("source_git_sha"),
                   "model_tree_sha256": mv.tags.get("model_tree_sha256")}
    except MlflowException as error:
        print(json.dumps({"error": type(error).__name__, "detail": str(error)[:300]}), file=sys.stderr)
        return 1
    print(json.dumps(out, sort_keys=True))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
