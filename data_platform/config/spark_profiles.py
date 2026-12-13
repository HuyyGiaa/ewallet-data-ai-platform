"""Stage-aware Spark execution profiles and benchmark lineage rules.

``baseline`` and ``optimized`` remain benchmark identities so historical run
IDs stay readable. Runtime properties are resolved from both the stage and
identity; there is deliberately no global optimized tuning package.
"""

from __future__ import annotations

import re
from dataclasses import asdict, dataclass


BASELINE_SPARK_PROFILE = "baseline"
OPTIMIZED_SPARK_PROFILE = "optimized"
SPARK_PROFILES = (BASELINE_SPARK_PROFILE, OPTIMIZED_SPARK_PROFILE)

BRONZE_STAGE = "dp1-bronze"
SILVER_STAGE = "dp2-silver"
GOLD_STAGE = "dp2-gold"
FEATURES_STAGE = "dp3-features"
SPARK_STAGES = (BRONZE_STAGE, SILVER_STAGE, GOLD_STAGE, FEATURES_STAGE)

_STAGE_ALIASES = {
    "bronze": BRONZE_STAGE,
    "silver": SILVER_STAGE,
    "gold": GOLD_STAGE,
    "feat": FEATURES_STAGE,
}
_BENCHMARK_ID = re.compile(r"^ab-[0-9]{14}$")
_ATTEMPT_ID = re.compile(r"^r[0-9]{12}$")
_RUN_STAGES = {"bronze", "silver", "gold", "feat", "dp1", "dp2", "dp3"}
_RUN_ID = re.compile(
    r"^(ab-[0-9]{14})-(baseline|optimized)-"
    r"(bronze|silver|gold|feat|dp1|dp2|dp3)-(r[0-9]{12})$"
)
_GIT_SHA = re.compile(r"^[0-9a-f]{40}$")


@dataclass(frozen=True)
class SparkResourceContract:
    driver_cores: int = 4
    executor_cores: int = 4
    driver_memory: str = "9600m"
    executor_memory: str = "9600m"
    driver_memory_overhead: str = "3840m"
    executor_memory_overhead: str = "3840m"
    min_executors: int = 2
    initial_executors: int = 6
    max_executors: int = 7
    executor_allocation_ratio: float = 0.3
    broadcast_threshold: str = "192m"
    executor_idle_timeout: str = "300s"

    @property
    def spark_properties(self) -> tuple[str, ...]:
        return (
            f"spark.driver.cores={self.driver_cores}",
            f"spark.executor.cores={self.executor_cores}",
            f"spark.driver.memory={self.driver_memory}",
            f"spark.executor.memory={self.executor_memory}",
            f"spark.driver.memoryOverhead={self.driver_memory_overhead}",
            f"spark.executor.memoryOverhead={self.executor_memory_overhead}",
            "spark.dynamicAllocation.enabled=true",
            f"spark.dynamicAllocation.minExecutors={self.min_executors}",
            f"spark.dynamicAllocation.initialExecutors={self.initial_executors}",
            f"spark.dynamicAllocation.maxExecutors={self.max_executors}",
            "spark.dynamicAllocation.executorAllocationRatio="
            f"{self.executor_allocation_ratio}",
            f"spark.sql.autoBroadcastJoinThreshold={self.broadcast_threshold}",
            f"spark.dynamicAllocation.executorIdleTimeout={self.executor_idle_timeout}",
        )


COMMON_RESOURCE_CONTRACT = SparkResourceContract()


@dataclass(frozen=True)
class SparkProfileIdentity:
    name: str

    @property
    def initial_executors(self) -> int:
        return COMMON_RESOURCE_CONTRACT.initial_executors

    @property
    def max_executors(self) -> int:
        return COMMON_RESOURCE_CONTRACT.max_executors


BASELINE_PROFILE = SparkProfileIdentity(BASELINE_SPARK_PROFILE)
OPTIMIZED_PROFILE = SparkProfileIdentity(OPTIMIZED_SPARK_PROFILE)
_PROFILE_IDENTITIES = {
    BASELINE_PROFILE.name: BASELINE_PROFILE,
    OPTIMIZED_PROFILE.name: OPTIMIZED_PROFILE,
}


ADAPTIVE_COALESCE_PROPERTY = "spark.sql.adaptive.coalescePartitions.enabled"
ADAPTIVE_PARALLELISM_FIRST_PROPERTY = (
    "spark.sql.adaptive.coalescePartitions.parallelismFirst"
)
ADAPTIVE_ADVISORY_SIZE_PROPERTY = "spark.sql.adaptive.advisoryPartitionSizeInBytes"
#: SQL properties a stage profile may set; SparkSession and Dataproc both derive
#: them from :meth:`SparkExecutionProfile.sql_properties`.
PROFILE_SQL_PROPERTY_KEYS = (
    "spark.sql.shuffle.partitions",
    "spark.sql.adaptive.enabled",
    "spark.sql.adaptive.skewJoin.enabled",
    ADAPTIVE_COALESCE_PROPERTY,
    ADAPTIVE_PARALLELISM_FIRST_PROPERTY,
    ADAPTIVE_ADVISORY_SIZE_PROPERTY,
)


@dataclass(frozen=True)
class SparkExecutionProfile:
    """One stage's Spark execution contract.

    The three optional AQE coalescing settings are emitted only when set, so a
    profile that leaves them ``None`` produces exactly the properties it did
    before they existed. They require ``adaptive_enabled``; parallelism-first and
    the advisory size also require coalescing to be enabled.
    """

    stage: str
    name: str
    adaptive_enabled: bool
    skew_join_enabled: bool
    shuffle_partitions: int
    dynamic_allocation_profile: str | None = None
    resources: SparkResourceContract = COMMON_RESOURCE_CONTRACT
    coalesce_partitions_enabled: bool | None = None
    coalesce_parallelism_first: bool | None = None
    advisory_partition_size_bytes: int | None = None

    def __post_init__(self) -> None:
        if (isinstance(self.shuffle_partitions, bool)
                or not isinstance(self.shuffle_partitions, int)
                or self.shuffle_partitions <= 0):
            raise ValueError("shuffle_partitions must be a positive integer")
        size = self.advisory_partition_size_bytes
        if size is not None and (
            isinstance(size, bool) or not isinstance(size, int) or size <= 0
        ):
            raise ValueError("advisory_partition_size_bytes must be a positive integer")
        for name in ("coalesce_partitions_enabled", "coalesce_parallelism_first"):
            value = getattr(self, name)
            if value is not None and not isinstance(value, bool):
                raise ValueError(f"{name} must be a boolean or None")
        coalescing_settings = (
            self.coalesce_partitions_enabled,
            self.coalesce_parallelism_first,
            self.advisory_partition_size_bytes,
        )
        if not self.adaptive_enabled and any(v is not None for v in coalescing_settings):
            raise ValueError("AQE coalescing settings require adaptive_enabled=True")
        if self.skew_join_enabled and not self.adaptive_enabled:
            raise ValueError("skew join optimization requires adaptive_enabled=True")
        if self.coalesce_partitions_enabled is not True and (
            self.coalesce_parallelism_first is not None
            or self.advisory_partition_size_bytes is not None
        ):
            raise ValueError(
                "parallelism-first and advisory partition size require "
                "coalesce_partitions_enabled=True"
            )

    @property
    def stage_profile(self) -> str:
        return f"{self.stage}:{self.name}"

    @property
    def initial_executors(self) -> int:
        return self.resources.initial_executors

    @property
    def max_executors(self) -> int:
        return self.resources.max_executors

    def sql_properties(self) -> dict[str, str]:
        """The profile's SQL settings, in emission order; unset options are absent."""

        properties = {
            "spark.sql.shuffle.partitions": str(self.shuffle_partitions),
            "spark.sql.adaptive.enabled": str(self.adaptive_enabled).lower(),
            "spark.sql.adaptive.skewJoin.enabled": str(self.skew_join_enabled).lower(),
        }
        if self.coalesce_partitions_enabled is not None:
            properties[ADAPTIVE_COALESCE_PROPERTY] = str(
                self.coalesce_partitions_enabled
            ).lower()
        if self.coalesce_parallelism_first is not None:
            properties[ADAPTIVE_PARALLELISM_FIRST_PROPERTY] = str(
                self.coalesce_parallelism_first
            ).lower()
        if self.advisory_partition_size_bytes is not None:
            properties[ADAPTIVE_ADVISORY_SIZE_PROPERTY] = str(
                self.advisory_partition_size_bytes
            )
        return properties

    @property
    def spark_properties(self) -> tuple[str, ...]:
        properties = [
            *self.resources.spark_properties,
            *(f"{key}={value}" for key, value in self.sql_properties().items()),
        ]
        if self.dynamic_allocation_profile is not None:
            properties.append(
                "spark.dynamicAllocation.profile="
                f"{self.dynamic_allocation_profile}"
            )
        return tuple(properties)

    def evidence(self) -> dict[str, object]:
        return {
            "stage": self.stage,
            "profile": self.name,
            "stage_profile": self.stage_profile,
            "adaptive_enabled": self.adaptive_enabled,
            "skew_join_enabled": self.skew_join_enabled,
            "shuffle_partitions": self.shuffle_partitions,
            "coalesce_partitions_enabled": self.coalesce_partitions_enabled,
            "coalesce_parallelism_first": self.coalesce_parallelism_first,
            "advisory_partition_size_bytes": self.advisory_partition_size_bytes,
            "dynamic_allocation_profile": self.dynamic_allocation_profile,
            "resources": asdict(self.resources),
            "spark_properties": dict(
                item.split("=", 1) for item in self.spark_properties
            ),
        }


def _profile(
    stage: str,
    name: str,
    *,
    adaptive: bool,
    shuffle: int,
    allocation_profile: str | None = None,
    advisory_partition_size_bytes: int | None = None,
) -> SparkExecutionProfile:
    """Build a profile. An advisory size selects size-driven AQE coalescing:
    coalescing on and parallelism-first off, so partitions are merged toward the
    advisory size instead of being kept at the cluster's default parallelism."""

    coalescing = advisory_partition_size_bytes is not None
    return SparkExecutionProfile(
        stage=stage,
        name=name,
        adaptive_enabled=adaptive,
        skew_join_enabled=False,
        shuffle_partitions=shuffle,
        dynamic_allocation_profile=allocation_profile,
        coalesce_partitions_enabled=True if coalescing else None,
        coalesce_parallelism_first=False if coalescing else None,
        advisory_partition_size_bytes=advisory_partition_size_bytes,
    )


#: 128 MiB. Revised 2026-12-13 for canonical-100gb-v2. At 100 GB the shuffles are
#: tens of GB, so 200 partitions are ~400 MB each and spill (100 GB v1: Silver 187 GB,
#: Gold 682 GB of spill). The optimized profiles raise the initial partition count so
#: the largest shuffle lands near 100 MB per partition, and let AQE coalesce the
#: smaller shuffles toward this size. The 5 GB rehearsal used 64 MiB with 200
#: partitions, which over-coalesced small shuffles below the core count.
OPTIMIZED_ADVISORY_PARTITION_SIZE_BYTES = 128 * 1024 * 1024
_STAGE_PROFILES = {
    (stage, BASELINE_SPARK_PROFILE): _profile(
        stage, BASELINE_SPARK_PROFILE, adaptive=False, shuffle=200
    )
    for stage in SPARK_STAGES
}
_STAGE_PROFILES.update(
    {
        # DP1 barely shuffles; AQE only. The ``performance`` allocation profile was
        # dropped: it was slower in both earlier A/B runs (100 GB v1, 5 GB).
        (BRONZE_STAGE, OPTIMIZED_SPARK_PROFILE): _profile(
            BRONZE_STAGE, OPTIMIZED_SPARK_PROFILE, adaptive=True, shuffle=200
        ),
        # Largest Silver shuffle (transaction dedup window) is ~80 GB at 100 GB.
        (SILVER_STAGE, OPTIMIZED_SPARK_PROFILE): _profile(
            SILVER_STAGE,
            OPTIMIZED_SPARK_PROFILE,
            adaptive=True,
            shuffle=800,
            advisory_partition_size_bytes=OPTIMIZED_ADVISORY_PARTITION_SIZE_BYTES,
        ),
        # Largest Gold shuffle is ~100 GB; AQE also turns small join sides into broadcasts.
        (GOLD_STAGE, OPTIMIZED_SPARK_PROFILE): _profile(
            GOLD_STAGE,
            OPTIMIZED_SPARK_PROFILE,
            adaptive=True,
            shuffle=1000,
            advisory_partition_size_bytes=OPTIMIZED_ADVISORY_PARTITION_SIZE_BYTES,
        ),
        # Largest DP3 window shuffle is ~27 GB.
        (FEATURES_STAGE, OPTIMIZED_SPARK_PROFILE): _profile(
            FEATURES_STAGE,
            OPTIMIZED_SPARK_PROFILE,
            adaptive=True,
            shuffle=400,
            advisory_partition_size_bytes=OPTIMIZED_ADVISORY_PARTITION_SIZE_BYTES,
        ),
    }
)


def resolve_spark_profile(value: str) -> SparkProfileIdentity:
    """Resolve benchmark identity only; this function never chooses tuning."""

    normalized = value.strip().lower()
    try:
        return _PROFILE_IDENTITIES[normalized]
    except KeyError as exc:
        raise ValueError(
            f"spark profile must be one of {SPARK_PROFILES}, got {value!r}"
        ) from exc


def resolve_spark_stage(value: str) -> str:
    normalized = value.strip().lower()
    normalized = _STAGE_ALIASES.get(normalized, normalized)
    if normalized not in SPARK_STAGES:
        raise ValueError(f"Spark stage must be one of {SPARK_STAGES}, got {value!r}")
    return normalized


def resolve_stage_profile(stage: str, profile: str) -> SparkExecutionProfile:
    resolved_stage = resolve_spark_stage(stage)
    resolved_profile = resolve_spark_profile(profile).name
    try:
        return _STAGE_PROFILES[(resolved_stage, resolved_profile)]
    except KeyError as exc:
        raise ValueError(
            f"no Spark profile for stage={resolved_stage!r}, "
            f"profile={resolved_profile!r}"
        ) from exc


def quota_ceiling(
    profile: str,
    *,
    process_vcpus: int = 4,
    process_disk_gb: int = 400,
) -> dict[str, int]:
    return quota_requirements(
        profile,
        process_vcpus=process_vcpus,
        process_disk_gb=process_disk_gb,
    )["maximum"]


def quota_requirements(
    profile: str,
    *,
    process_vcpus: int = 4,
    process_disk_gb: int = 400,
) -> dict[str, dict[str, int]]:
    if process_vcpus <= 0 or process_disk_gb <= 0:
        raise ValueError("Dataproc process resources must be positive")
    resolve_spark_profile(profile)

    def resources(executors: int) -> dict[str, int]:
        process_count = 1 + executors
        return {
            "process_count": process_count,
            "vcpus": process_count * process_vcpus,
            "disk_gb": process_count * process_disk_gb,
        }

    return {
        "initial": resources(COMMON_RESOURCE_CONTRACT.initial_executors),
        "maximum": resources(COMMON_RESOURCE_CONTRACT.max_executors),
    }


def require_campaign_lineage(
    run_id: str,
    *,
    benchmark_id: str,
    profile: str,
    stage: str,
    upstream: dict[str, str] | None = None,
) -> str:
    """Bind one campaign stage and its upstream runs to the same benchmark and profile.

    The DP1-DP3 campaign runs one profile end to end, so unlike Method 2 each stage
    reads only upstream runs of its own profile. ``upstream`` maps a stage alias
    (bronze, silver, gold) to the run ID the stage reads.
    """

    bound = require_profile_binding(run_id, benchmark_id=benchmark_id, profile=profile, stage=stage)
    for upstream_stage, upstream_run_id in (upstream or {}).items():
        require_profile_binding(upstream_run_id, benchmark_id=benchmark_id, profile=profile, stage=upstream_stage)
    return bound


def validate_benchmark_id(value: str) -> str:
    if not _BENCHMARK_ID.fullmatch(value):
        raise ValueError("benchmark_id must match ab-YYYYMMDDhhmmss")
    return value


def benchmark_run_id(
    benchmark_id: str,
    profile: str,
    stage: str,
    attempt_id: str,
) -> str:
    benchmark_id = validate_benchmark_id(benchmark_id)
    profile = resolve_spark_profile(profile).name
    if stage not in _RUN_STAGES:
        raise ValueError(f"unsupported benchmark stage: {stage}")
    if not _ATTEMPT_ID.fullmatch(attempt_id):
        raise ValueError("attempt_id must match rYYMMDDhhmmss")
    value = f"{benchmark_id}-{profile}-{stage}-{attempt_id}"
    if len(value) > 50:
        raise ValueError("benchmark run ID exceeds the GCP 50-character limit")
    return value


def require_profile_binding(
    run_id: str,
    *,
    benchmark_id: str,
    profile: str,
    stage: str,
) -> str:
    benchmark_id = validate_benchmark_id(benchmark_id)
    profile = resolve_spark_profile(profile).name
    if stage not in _RUN_STAGES:
        raise ValueError(f"unsupported benchmark stage: {stage}")
    prefix = f"{benchmark_id}-{profile}-{stage}-"
    if not run_id.startswith(prefix) or not _ATTEMPT_ID.fullmatch(
        run_id.removeprefix(prefix)
    ):
        raise ValueError(
            f"{stage} run {run_id!r} is not bound to benchmark "
            f"{benchmark_id!r} and profile {profile!r}"
        )
    return run_id


def parse_benchmark_run_id(run_id: str) -> dict[str, str]:
    match = _RUN_ID.fullmatch(run_id)
    if match is None:
        raise ValueError(f"run ID is not a benchmark lineage ID: {run_id!r}")
    benchmark_id, profile, stage, attempt_id = match.groups()
    return {
        "benchmark_id": benchmark_id,
        "spark_profile": profile,
        "stage": stage,
        "attempt_id": attempt_id,
    }


def validate_git_sha(value: str) -> str:
    normalized = value.strip().lower()
    if not _GIT_SHA.fullmatch(normalized):
        raise ValueError("git_sha must be a full 40-character lowercase hex SHA")
    return normalized


def require_benchmark_pair(
    *, spark_profile: str | None, benchmark_id: str | None
) -> None:
    if bool(spark_profile) != bool(benchmark_id):
        raise ValueError("--spark-profile and --benchmark-id must be supplied together")


def require_optimized_lineage(
    profile: str,
    *,
    allow_baseline_for_test: bool = False,
) -> None:
    resolved = resolve_spark_profile(profile)
    if resolved.name != OPTIMIZED_SPARK_PROFILE and not allow_baseline_for_test:
        raise ValueError(
            "canonical Feast/ML inputs require selected optimized Spark lineage; "
            "baseline is benchmark-only"
        )
