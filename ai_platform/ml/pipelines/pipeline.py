"""Canonical Kubeflow Pipelines DAG for fraud training (ML-R1).

load (Feast PIT over canonical Delta) -> temporal split check -> 4 candidates
-> validation-only winner -> winner-only test -> MLflow (lineage, aliases, gate).

``ab_pair=True`` (P4) replaces only the last step: the random forest (control)
and histogram gradient boosting (candidate) trained above from the same
training set are evaluated on the same splits and registered as two versions,
each with its own baseline; no alias is set. The default run is unchanged.

Two pinned images: step 1 runs Feast 0.68 on Python 3.11 (``F9_FEAST_IMAGE``);
every other step runs the existing Python 3.10 training runtime
(``F9_RUNTIME_IMAGE``) so the logged model stays loadable by the serving image.
The prepared dataset moves between steps as a KFP ``Dataset`` artifact.
"""

import os

from kfp import dsl, kubernetes
from kfp.dsl import Artifact, Dataset, Input, Model, Output


KFP_VERSION = "2.17.3"
CANDIDATE_NAMES = (
    "dummy_baseline",
    "logistic_regression",
    "random_forest",
    "hist_gradient_boosting",
)
RUNTIME_MODULE = "ai_platform.ml.pipelines.runtime"
PREP_MODULE = "ai_platform.ml.training.canonical"
# Read-only GCS FUSE PersistentVolumeClaims (infra/kubernetes/kfp/canonical-data.yaml)
# holding the canonical Delta tables, and where step 1 mounts them.
CANONICAL_MOUNTS = {
    "ml-canonical-features": "/data/features",
    "ml-canonical-transactions": "/data/silver/transactions",
    "ml-canonical-fraud-labels": "/data/silver/fraud_labels",
}


def _required_image(variable: str) -> str:
    """Resolve an image before KFP constructs component specifications."""

    normalized = os.environ.get(variable, "").strip()
    if not normalized or normalized.endswith(":latest") or ":" not in normalized:
        raise ValueError(f"{variable} must use an explicit non-latest tag or digest")
    return normalized


F9_RUNTIME_IMAGE = _required_image("F9_RUNTIME_IMAGE")
F9_FEAST_IMAGE = _required_image("F9_FEAST_IMAGE")
# GKE compiles mount the canonical PVCs; a local kfp.local run passes host paths.
MOUNT_CANONICAL_DATA = os.environ.get("F9_MOUNT_CANONICAL_DATA", "true") == "true"


def _runtime_spec(command: str, arguments: list[str]) -> dsl.ContainerSpec:
    return dsl.ContainerSpec(
        image=F9_RUNTIME_IMAGE,
        command=["python", "-m", RUNTIME_MODULE, command],
        args=arguments,
    )


def _image_arguments(runtime_image: str) -> list[str]:
    return ["--runtime-image", runtime_image, "--compiled-runtime-image", F9_RUNTIME_IMAGE]


@dsl.container_component
def build_training_set(
    dataset_version: str,
    features_root: str,
    transactions_root: str,
    labels_root: str,
    label_as_of: str,
    maturity_days: int,
    sample_modulus: int,
    validation_start: str,
    test_start: str,
    training_set: Output[Dataset],
) -> dsl.ContainerSpec:
    return dsl.ContainerSpec(
        image=F9_FEAST_IMAGE,
        command=["python", "-m", PREP_MODULE],
        args=[
            "--dataset-version", dataset_version,
            "--features-root", features_root,
            "--transactions-root", transactions_root,
            "--labels-root", labels_root,
            "--label-as-of", label_as_of,
            "--maturity-days", maturity_days,
            "--sample-modulus", sample_modulus,
            "--validation-start", validation_start,
            "--test-start", test_start,
            "--output", training_set.path,
        ],
    )


@dsl.container_component
def verify_chronological_splits(
    runtime_image: str,
    training_set: Input[Dataset],
    split_validation: Output[Artifact],
) -> dsl.ContainerSpec:
    return _runtime_spec(
        "verify-chronological-splits",
        ["--training-set", training_set.path, *_image_arguments(runtime_image),
         "--output", split_validation.path],
    )


def _train_spec(
    candidate: str, runtime_image: str, training_set: Input[Dataset], model: Output[Model]
) -> dsl.ContainerSpec:
    return _runtime_spec(
        "train-candidate",
        ["--training-set", training_set.path, *_image_arguments(runtime_image),
         "--candidate", candidate, "--output", model.path],
    )


@dsl.container_component
def train_dummy_baseline(
    runtime_image: str, training_set: Input[Dataset], model: Output[Model]
) -> dsl.ContainerSpec:
    return _train_spec("dummy_baseline", runtime_image, training_set, model)


@dsl.container_component
def train_logistic_regression(
    runtime_image: str, training_set: Input[Dataset], model: Output[Model]
) -> dsl.ContainerSpec:
    return _train_spec("logistic_regression", runtime_image, training_set, model)


@dsl.container_component
def train_random_forest(
    runtime_image: str, training_set: Input[Dataset], model: Output[Model]
) -> dsl.ContainerSpec:
    return _train_spec("random_forest", runtime_image, training_set, model)


@dsl.container_component
def train_hist_gradient_boosting(
    runtime_image: str, training_set: Input[Dataset], model: Output[Model]
) -> dsl.ContainerSpec:
    return _train_spec("hist_gradient_boosting", runtime_image, training_set, model)


def _candidate_arguments(
    dummy_baseline: Input[Model],
    logistic_regression: Input[Model],
    random_forest: Input[Model],
    hist_gradient_boosting: Input[Model],
) -> list[str]:
    return [
        "--dummy-baseline", dummy_baseline.path,
        "--logistic-regression", logistic_regression.path,
        "--random-forest", random_forest.path,
        "--hist-gradient-boosting", hist_gradient_boosting.path,
    ]


@dsl.container_component
def select_validation_winner(
    dummy_baseline: Input[Model],
    logistic_regression: Input[Model],
    random_forest: Input[Model],
    hist_gradient_boosting: Input[Model],
    winner: Output[Artifact],
) -> dsl.ContainerSpec:
    return _runtime_spec(
        "select-winner",
        _candidate_arguments(
            dummy_baseline, logistic_regression, random_forest, hist_gradient_boosting
        ) + ["--output", winner.path],
    )


@dsl.container_component
def evaluate_test_winner(
    runtime_image: str,
    training_set: Input[Dataset],
    dummy_baseline: Input[Model],
    logistic_regression: Input[Model],
    random_forest: Input[Model],
    hist_gradient_boosting: Input[Model],
    winner: Input[Artifact],
    experiment_result: Output[Artifact],
) -> dsl.ContainerSpec:
    return _runtime_spec(
        "evaluate-winner",
        ["--training-set", training_set.path, *_image_arguments(runtime_image)]
        + _candidate_arguments(
            dummy_baseline, logistic_regression, random_forest, hist_gradient_boosting
        )
        + ["--winner", winner.path, "--output", experiment_result.path],
    )


@dsl.container_component
def publish_winner_to_mlflow(
    runtime_image: str,
    mlflow_tracking_uri: str,
    experiment_name: str,
    registered_model_name: str,
    git_commit_sha: str,
    training_set: Input[Dataset],
    experiment_result: Input[Artifact],
    evidence: Output[Artifact],
) -> dsl.ContainerSpec:
    return _runtime_spec(
        "publish-mlflow",
        [
            "--training-set", training_set.path,
            *_image_arguments(runtime_image),
            "--feast-image", F9_FEAST_IMAGE,
            "--mlflow-tracking-uri", mlflow_tracking_uri,
            "--experiment-name", experiment_name,
            "--registered-model-name", registered_model_name,
            "--git-commit-sha", git_commit_sha,
            "--experiment-result", experiment_result.path,
            "--output", evidence.path,
        ],
    )


@dsl.container_component
def publish_ab_pair_to_mlflow(
    runtime_image: str,
    mlflow_tracking_uri: str,
    experiment_name: str,
    registered_model_name: str,
    git_commit_sha: str,
    training_set: Input[Dataset],
    random_forest: Input[Model],
    hist_gradient_boosting: Input[Model],
    evidence: Output[Artifact],
) -> dsl.ContainerSpec:
    return _runtime_spec(
        "publish-ab-pair",
        [
            "--training-set", training_set.path,
            *_image_arguments(runtime_image),
            "--random-forest", random_forest.path,
            "--hist-gradient-boosting", hist_gradient_boosting.path,
            "--feast-image", F9_FEAST_IMAGE,
            "--mlflow-tracking-uri", mlflow_tracking_uri,
            "--experiment-name", experiment_name,
            "--registered-model-name", registered_model_name,
            "--git-commit-sha", git_commit_sha,
            "--output", evidence.path,
        ],
    )


# (cpu request, cpu limit, memory request, memory limit)
SMALL = ("100m", "500m", "256Mi", "1Gi")
TRAINING = ("500m", "2", "1Gi", "3Gi")
PREPARATION = ("1", "2", "3Gi", "6Gi")


def _bounded(task: dsl.PipelineTask, profile: tuple[str, str, str, str] = SMALL) -> dsl.PipelineTask:
    cpu_request, cpu_limit, memory_request, memory_limit = profile
    return (
        task.set_cpu_request(cpu_request).set_cpu_limit(cpu_limit)
        .set_memory_request(memory_request).set_memory_limit(memory_limit)
        .set_caching_options(False)
    )


def _mount_canonical_data(task: dsl.PipelineTask) -> dsl.PipelineTask:
    """Read-only GCS FUSE mounts; the gcsfuse sidecar is injected by annotation."""
    if not MOUNT_CANONICAL_DATA:
        return task
    kubernetes.add_pod_annotation(task, "gke-gcsfuse/volumes", "true")
    for claim, path in CANONICAL_MOUNTS.items():
        kubernetes.mount_pvc(task, pvc_name=claim, mount_path=path)
    return task


@dsl.pipeline(
    name="f9-canonical-bounded-experiment",
    description="Feast PIT over canonical Delta, validation-only selection, "
    "winner-only test, MLflow registration with the challenger gate.",
)
def f9_canonical_pipeline(
    mlflow_tracking_uri: str,
    runtime_image: str,
    git_commit_sha: str,
    experiment_name: str = "f9-fraud-canonical",
    registered_model_name: str = "fraud-detector",
    dataset_version: str = "rehearsal-5gb-v1",
    features_root: str = "/data/features",
    transactions_root: str = "/data/silver/transactions",
    labels_root: str = "/data/silver/fraud_labels",
    label_as_of: str = "2026-05-31T23:59:59Z",
    maturity_days: int = 7,
    sample_modulus: int = 100,
    validation_start: str = "",
    test_start: str = "",
    ab_pair: bool = False,
) -> None:
    prepared = _mount_canonical_data(
        _bounded(
            build_training_set(
                dataset_version=dataset_version,
                features_root=features_root,
                transactions_root=transactions_root,
                labels_root=labels_root,
                label_as_of=label_as_of,
                maturity_days=maturity_days,
                sample_modulus=sample_modulus,
                validation_start=validation_start,
                test_start=test_start,
            ),
            PREPARATION,
        )
    )
    training_set = prepared.outputs["training_set"]
    split_gate = _bounded(
        verify_chronological_splits(runtime_image=runtime_image, training_set=training_set)
    )

    trainers = [
        train_dummy_baseline(runtime_image=runtime_image, training_set=training_set),
        train_logistic_regression(runtime_image=runtime_image, training_set=training_set),
        train_random_forest(runtime_image=runtime_image, training_set=training_set),
        train_hist_gradient_boosting(runtime_image=runtime_image, training_set=training_set),
    ]
    for task in trainers:
        _bounded(task, TRAINING).after(split_gate)

    candidate_outputs = dict(
        dummy_baseline=trainers[0].outputs["model"],
        logistic_regression=trainers[1].outputs["model"],
        random_forest=trainers[2].outputs["model"],
        hist_gradient_boosting=trainers[3].outputs["model"],
    )
    selection = _bounded(select_validation_winner(**candidate_outputs))
    evaluation = _bounded(
        evaluate_test_winner(
            runtime_image=runtime_image,
            training_set=training_set,
            **candidate_outputs,
            winner=selection.outputs["winner"],
        ),
        TRAINING,
    )
    with dsl.If(ab_pair == True, name="ab-pair"):  # noqa: E712 (KFP condition)
        _bounded(
            publish_ab_pair_to_mlflow(
                runtime_image=runtime_image,
                mlflow_tracking_uri=mlflow_tracking_uri,
                experiment_name=experiment_name,
                registered_model_name=registered_model_name,
                git_commit_sha=git_commit_sha,
                training_set=training_set,
                random_forest=candidate_outputs["random_forest"],
                hist_gradient_boosting=candidate_outputs["hist_gradient_boosting"],
            ),
            TRAINING,
        ).after(evaluation)
    with dsl.Else(name="winner-only"):
        _bounded(
            publish_winner_to_mlflow(
                runtime_image=runtime_image,
                mlflow_tracking_uri=mlflow_tracking_uri,
                experiment_name=experiment_name,
                registered_model_name=registered_model_name,
                git_commit_sha=git_commit_sha,
                training_set=training_set,
                experiment_result=evaluation.outputs["experiment_result"],
            ),
            TRAINING,
        )
