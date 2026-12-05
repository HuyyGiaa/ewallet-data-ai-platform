"""Compile the canonical F9 KFP definition without contacting a cluster."""

from __future__ import annotations

import argparse
import os
from pathlib import Path

from kfp import compiler


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--output",
        type=Path,
        default=Path("ai_platform/ml/pipelines/compiled/f9_canonical_pipeline.yaml"),
    )
    parser.add_argument(
        "--runtime-image",
        required=True,
        help="Explicit non-latest image used by every KFP runtime component.",
    )
    parser.add_argument(
        "--feast-image",
        required=True,
        help="Explicit non-latest image of the build_training_set step (Feast 0.68).",
    )
    args = parser.parse_args()
    os.environ["F9_RUNTIME_IMAGE"] = args.runtime_image
    os.environ["F9_FEAST_IMAGE"] = args.feast_image
    from ai_platform.ml.pipelines.pipeline import f9_canonical_pipeline

    args.output.parent.mkdir(parents=True, exist_ok=True)
    compiler.Compiler().compile(
        pipeline_func=f9_canonical_pipeline,
        package_path=str(args.output),
    )
    print(args.output)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
