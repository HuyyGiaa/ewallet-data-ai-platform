"""Batch model monitoring -> conditional KFP retraining (ML-R1).

Three tasks, each in its own uv project:

1. ``prepare_window`` (``ai_platform/ml/feast_prep``): rebuild one bounded
   canonical monitoring window (Silver transactions, labels matured by
   ``label_as_of`` - ``maturity_days``, Feast PIT features) with the training
   preparation code. Unlabeled live transactions stay with a null label. The
   directory is reused only when its manifest holds the same request and the
   Delta tables have not moved; otherwise the task fails.
2. ``evaluate_window`` (``ai_platform/ml``): score it with the exact monitored
   ``model_version`` (no alias, no ``latest``), checked against the deployed
   ``model_identity.json`` unless ``require_deployed_identity`` is off. PSI
   against that model's own baseline (device age reported, not decisive) and,
   with enough matured labels, PR-AUC and recall at 1% FPR.
3. ``trigger_retraining`` (``ai_platform/ml/pipelines``): only when the decision
   recommends it (decisive BREACH, supervised evaluation, real data, split
   boundaries before maturity), submit the SAME F9 pipeline with the window's
   lineage parameters. The KFP run name carries a hash of every parameter, so
   a repeat follows the identical run and any other input gets a new run.

Batch re-scoring of canonical data, not of live prediction traffic.
``synthetic_amount_factor`` != 1 scales ``amount`` only inside the evaluation;
a synthetic breach never recommends retraining. Retraining registers a new
version (``challenger`` if the gate passes) and never moves ``production``.

Manual by default; a daily cadence is optional (``schedule="@daily"``).
"""

from __future__ import annotations

from datetime import timedelta
from pathlib import Path

import pendulum
from airflow.providers.standard.operators.bash import BashOperator
from airflow.sdk import DAG, Param

REPOSITORY_ROOT = Path(__file__).resolve().parents[4]
NO_RETRAIN_EXIT_CODE = 99
_INSTANT = r"^[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}Z$"
_OPTIONAL_INSTANT = r"^(|[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}Z)$"
_PATH = r"^/[A-Za-z0-9._/-]+$"
_URL = r"^https?://[A-Za-z0-9._:/-]+$"

PARAMS = {
    "window_start": Param("2026-05-09T02:38:44Z", type="string", pattern=_INSTANT),
    "window_end": Param("2026-05-24T23:59:59Z", type="string", pattern=_INSTANT),
    # Required at trigger time: the empty defaults fail their patterns.
    "model_version": Param("", type="string", pattern=r"^[0-9]+$"),
    "label_as_of": Param("", type="string", pattern=_INSTANT),
    "maturity_days": Param(7, type="integer", minimum=1, maximum=90),
    "deployed_identity_path": Param("", type="string", pattern=r"^(|/[A-Za-z0-9._/-]+)$"),
    "require_deployed_identity": Param(True, type="boolean"),
    "synthetic_amount_factor": Param(1.0, type="number", minimum=0.1, maximum=100),
    "features_root": Param("/mnt/ewallet-canonical/features", type="string", pattern=_PATH),
    "transactions_root": Param("/mnt/ewallet-canonical/silver/transactions", type="string", pattern=_PATH),
    "labels_root": Param("/mnt/ewallet-canonical/silver/fraud_labels", type="string", pattern=_PATH),
    "dataset_version": Param("rehearsal-5gb-v1", type="string", pattern=r"^[a-z0-9][a-z0-9.-]{1,62}$"),
    "sample_modulus": Param(100, type="integer", minimum=1, maximum=100000),
    "output_dir": Param(str(Path.home() / "ewallet-evidence/ml-monitoring"), type="string", pattern=_PATH),
    "mlflow_tracking_uri": Param("http://127.0.0.1:5000", type="string", pattern=_URL),
    "kfp_host": Param("http://127.0.0.1:8888", type="string", pattern=_URL),
    "kfp_package": Param(str(REPOSITORY_ROOT / "ai_platform/ml/pipelines/compiled/f9_canonical_pipeline.yaml"),
                         type="string", pattern=_PATH),
    "kfp_package_sha256": Param("0" * 64, type="string", pattern=r"^[0-9a-f]{64}$"),
    # Parameters of the retraining run (in-cluster URIs and images).
    "pipeline_mlflow_uri": Param("http://mlflow.ml-platform.svc.cluster.local:5000", type="string", pattern=_URL),
    "pipeline_runtime_image": Param("unset", type="string", pattern=r"^[A-Za-z0-9._/:@-]+$"),
    "git_sha": Param("unknown", type="string", pattern=r"^([0-9a-f]{7,40}|unknown)$"),
    "retrain_validation_start": Param("", type="string", pattern=_OPTIONAL_INSTANT),
    "retrain_test_start": Param("", type="string", pattern=_OPTIONAL_INSTANT),
}

ENVIRONMENT = {
    "UV": "{{ var.value.get('ewallet_uv', 'uv') }}",
    "PYTHONPATH": str(REPOSITORY_ROOT),
    "PYTHONDONTWRITEBYTECODE": "1",
    "WINDOW_START": "{{ params.window_start }}",
    "WINDOW_END": "{{ params.window_end }}",
    "WINDOW_DIR": "{{ params.output_dir }}/windows/{{ params.window_start | replace(':', '') }}_"
                  "{{ params.window_end | replace(':', '') }}_asof{{ params.label_as_of | replace(':', '') }}",
    "RUN_DIR": "{{ params.output_dir }}/runs/{{ run_id | replace(':', '') | replace('+', '') }}",
    # Prefix only: submit_f9_run.py appends a hash of the package and every parameter.
    "RETRAIN_RUN_NAME": "f9-retrain-{{ params.window_start | replace(':', '') | lower }}-"
                        "{{ params.window_end | replace(':', '') | lower }}",
}

PREPARE = (
    '"$UV" run --locked --project ai_platform/ml/feast_prep python -m ai_platform.ml.training.canonical'
    ' --purpose monitoring --reuse-if-identical'
    ' --features-root "{{ params.features_root }}" --transactions-root "{{ params.transactions_root }}"'
    ' --labels-root "{{ params.labels_root }}" --dataset-version "{{ params.dataset_version }}"'
    ' --label-as-of "{{ params.label_as_of }}" --maturity-days "{{ params.maturity_days }}"'
    ' --sample-modulus "{{ params.sample_modulus }}" --window-start "$WINDOW_START"'
    ' --window-end "$WINDOW_END" --output "$WINDOW_DIR"'
)
EVALUATE = (
    '"$UV" run --locked --project ai_platform/ml python -m ai_platform.ml.monitoring.run'
    ' --window "$WINDOW_DIR" --tracking-uri "{{ params.mlflow_tracking_uri }}"'
    ' --model-version "{{ params.model_version }}"'
    '{% if params.deployed_identity_path %} --deployed-identity "{{ params.deployed_identity_path }}"{% endif %}'
    '{% if params.require_deployed_identity %} --require-deployed-identity{% endif %}'
    ' --window-start "$WINDOW_START" --window-end "$WINDOW_END"'
    ' --retrain-validation-start "{{ params.retrain_validation_start }}"'
    ' --retrain-test-start "{{ params.retrain_test_start }}"'
    ' --synthetic-amount-factor "{{ params.synthetic_amount_factor }}" --output "$RUN_DIR/decision.json"'
)
TRIGGER = (
    'retrain=$(python3 -c "import json,sys; print(json.load(open(sys.argv[1]))[\'retrain\'])" "$RUN_DIR/decision.json")\n'
    f'if [ "$retrain" != "True" ]; then echo "no retraining recommended"; exit {NO_RETRAIN_EXIT_CODE}; fi\n'
    '"$UV" run --locked --project ai_platform/ml/pipelines python ops/mlops/submit_f9_run.py'
    ' --host "{{ params.kfp_host }}" --package "{{ params.kfp_package }}"'
    ' --expected-package-sha256 "{{ params.kfp_package_sha256 }}" --run-name "$RETRAIN_RUN_NAME"'
    ' --evidence "$RUN_DIR/retraining_run.json" --decision "$RUN_DIR/decision.json"'
    ' --param "mlflow_tracking_uri={{ params.pipeline_mlflow_uri }}"'
    ' --param "runtime_image={{ params.pipeline_runtime_image }}"'
    ' --param "git_commit_sha={{ params.git_sha }}"'
)

with DAG(
    dag_id="model_monitoring",
    description="Batch PSI/performance monitoring of one window; KFP retraining only on breach",
    schedule=None,
    params=PARAMS,
    start_date=pendulum.datetime(2026, 12, 1, tz="UTC"),
    catchup=False,
    max_active_runs=1,
    default_args={"retries": 0},
    tags=["ewallet", "ml", "ml-r1", "monitoring", "manual"],
) as dag:
    common = dict(env=ENVIRONMENT, append_env=True, cwd=str(REPOSITORY_ROOT))
    prepare_window = BashOperator(
        task_id="prepare_window", bash_command=PREPARE, execution_timeout=timedelta(hours=1), **common
    )
    evaluate_window = BashOperator(
        task_id="evaluate_window", bash_command=EVALUATE, execution_timeout=timedelta(minutes=30), **common
    )
    trigger_retraining = BashOperator(
        task_id="trigger_retraining",
        bash_command=TRIGGER,
        skip_on_exit_code=NO_RETRAIN_EXIT_CODE,
        execution_timeout=timedelta(hours=2),
        **common,
    )
    prepare_window >> evaluate_window >> trigger_retraining
