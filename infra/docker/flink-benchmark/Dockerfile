# One image for the Flink JobManager/TaskManager, the replay generator and the
# isolated output reader. Build context: repository root.
#
# JVM side (not covered by uv.lock): Flink 1.19.1 / Scala 2.12 / Java 11 pinned
# by digest, plus the committed flink-sql-connector-kafka-3.3.0-1.19.jar.
# Python side: CPython 3.10 from Ubuntu 22.04 (the Flink base) and the reviewed
# uv.lock beside this file. --locked fails if the lock no longer matches
# pyproject.toml and never re-resolves; uv verifies every artifact hash. Six
# locked pure-Python sdists (apache-flink-libraries, avro-python3, crcmod, dill,
# docopt, hdfs) are built from their hashed sdists with the build backend pinned
# by [tool.uv] build-constraint-dependencies, so --no-build cannot be used.
FROM flink:1.19.1-scala_2.12-java11@sha256:ab8afa8fc74fb7138499be1ead80a4057669785efc7c43cc6944aa22a50c0339

ARG SOURCE_SHA
LABEL org.opencontainers.image.revision="${SOURCE_SHA}"

COPY --from=ghcr.io/astral-sh/uv:0.13.5@sha256:32a7bb39b496babbd997b0a39a4d66c126bdaf5661b302bf6f06abda8deca6ff /uv /usr/local/bin/uv

# Ubuntu security updates for the base image's packages (apt, GnuPG, OpenSSL, brotli; Trivy 2026-11-20).
RUN apt-get update \
    && apt-get -y --no-install-recommends upgrade \
    && apt-get install -y --no-install-recommends python3.10 \
    && rm -rf /var/lib/apt/lists/*

ENV UV_PROJECT_ENVIRONMENT=/opt/venv \
    UV_PYTHON_DOWNLOADS=never \
    UV_LINK_MODE=copy \
    UV_NO_CACHE=1
WORKDIR /opt/uv-project
COPY infra/docker/flink-benchmark/pyproject.toml infra/docker/flink-benchmark/uv.lock ./
RUN uv sync --locked --no-dev --extra flink --no-install-project --python /usr/bin/python3.10 \
    && /opt/venv/bin/python -c "import pyflink, confluent_kafka, yaml; print('pyflink ok')"

# PyFlink's Java bridge ships in opt/ and must be on the cluster classpath.
RUN cp /opt/flink/opt/flink-python-1.19.1.jar /opt/flink/lib/ \
    && mkdir -p /flink-data && chown flink:flink /flink-data

# CDC landing job (data_platform/streaming/flink/cdc_landing_job.py): the delta-flink
# 3.2.1 jar set it loads through pipeline.jars, outside /opt/flink/lib so the feature
# job's classpath is unchanged: the set used by the DATA-R1 B2 landing run (Delta,
# Hadoop, Parquet, Scala, Guava + failureaccess, Jackson 2.15.2 incl. the Scala
# module). Delta Standalone commits its log through Hadoop, so gs:// also needs the
# shaded GCS connector; it authenticates with the Pod's Workload Identity (metadata
# server), never a key file. Checkpoints use Flink's own gs plugin instead
# (ENABLE_BUILT_IN_PLUGINS=flink-gs-fs-hadoop-1.19.1.jar in the GKE manifest).
ARG MAVEN=https://repo1.maven.org/maven2
# Each jar is checked against its SHA-256 (sha256sum -c) before the layer is kept.
RUN set -eu; mkdir -p /opt/delta-flink-jars; cd /opt/delta-flink-jars; \
    for spec in \
      d75558fb9edca17a5c8d6075f5bde01424cb8f1ae252d98c0b1c5993173a8c92=io/delta/delta-flink/3.2.1/delta-flink-3.2.1.jar \
      d18f4794a2a1c7f9dff7940d1445ad262bc39adda7fac568ddd2809b5ecc158d=io/delta/delta-standalone_2.12/3.2.1/delta-standalone_2.12-3.2.1.jar \
      4dcc179fc4076bda5060a4038f979c53e1f5916cf04971e28f9441db390763c7=io/delta/delta-storage/3.2.1/delta-storage-3.2.1.jar \
      5eebd72e0419218653a977adfa389b8509bb9ee0c6678a8e000ec344b7e72199=org/apache/flink/flink-parquet/1.19.1/flink-parquet-1.19.1.jar \
      f3d2347a6e1c6885d5bcfd4f60c3ac3810ec11068fc161e04329baabf412d963=org/apache/hadoop/hadoop-client-api/3.3.6/hadoop-client-api-3.3.6.jar \
      15f01bc804294df06d2effc87de363a83cf589f50558bdbf48f72541ad8de854=org/apache/hadoop/hadoop-client-runtime/3.3.6/hadoop-client-runtime-3.3.6.jar \
      7dde5a2e427057b5391577923eb111012d965259c1cfbba24fc83ad7a1c09ebe=org/apache/parquet/parquet-hadoop-bundle/1.13.1/parquet-hadoop-bundle-1.13.1.jar \
      e51e6636c003359e106bea4ad99def70e613c290190c8c84f10f9560dd5b00ae=org/scala-lang/scala-library/2.12.18/scala-library-2.12.18.jar \
      148d118f2fab77217bee022edd399062aab1d36ef389c2e8bd59b0850e2a12a5=com/chuusai/shapeless_2.12/2.3.4/shapeless_2.12-2.3.4.jar \
      daddea1ea0be0f56978ab3006b8ac92834afeefbd9b7e4e6316fca57df0fa636=commons-logging/commons-logging/1.2/commons-logging-1.2.jar \
      6d4e2b5a118aab62e6e5e29d185a0224eed82c85c40ac3d33cf04a270c3b3744=com/google/guava/guava/32.1.3-jre/guava-32.1.3-jre.jar \
      a171ee4c734dd2da837e4b16be9df4661afab72a41adaf31eb84dfdaf936ca26=com/google/guava/failureaccess/1.0.1/failureaccess-1.0.1.jar \
      303c99e82b1faa91a0bae5d8fbeb56f7e2adf9b526a900dd723bf140d62bd4b4=com/fasterxml/jackson/core/jackson-core/2.15.2/jackson-core-2.15.2.jar \
      0eb2fdad6e40ab8832a78c9b22f58196dd970594e8d3d5a26ead87847c4f3a96=com/fasterxml/jackson/core/jackson-databind/2.15.2/jackson-databind-2.15.2.jar \
      04e21f94dcfee4b078fa5a5f53047b785aaba69d19de392f616e7a7fe5d3882f=com/fasterxml/jackson/core/jackson-annotations/2.15.2/jackson-annotations-2.15.2.jar \
      81259ec6730f6d4b85d5586c9eaa6e75a6885b34bfca572be03126a9179719fe=com/fasterxml/jackson/module/jackson-module-scala_2.12/2.15.2/jackson-module-scala_2.12-2.15.2.jar \
      5be6e20504b1eab7a40f98c4f98bd92e9177d6e6e20f183928e7d207fc66cb78=com/fasterxml/jackson/datatype/jackson-datatype-jdk8/2.15.2/jackson-datatype-jdk8-2.15.2.jar \
      688cb118a6021d819138e855208c956031688be4b47a24bb615becc63acedf07=com/thoughtworks/paranamer/paranamer/2.8/paranamer-2.8.jar \
      dd7959e4d59a74023781c9e0666e8c2207528a0e7871eaf5f9b42eea0430a079=com/google/cloud/bigdataoss/gcs-connector/hadoop3-2.2.30/gcs-connector-hadoop3-2.2.30-shaded.jar \
    ; do sum="${spec%%=*}"; path="${spec#*=}"; file="${path##*/}"; \
      curl -fsSL --retry 3 -o "$file" "${MAVEN}/${path}"; \
      echo "$sum  $file" | sha256sum -c -; \
    done
COPY infra/docker/flink-benchmark/hadoop-conf/core-site.xml /opt/hadoop-conf/core-site.xml
RUN chmod 0644 /opt/delta-flink-jars/*.jar /opt/hadoop-conf/core-site.xml

ENV PATH=/opt/venv/bin:$PATH \
    EWALLET_DELTA_FLINK_JARS=/opt/delta-flink-jars \
    HADOOP_CONF_DIR=/opt/hadoop-conf \
    PYTHONPATH=/opt/ewallet \
    PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1
WORKDIR /opt/ewallet
COPY ai_platform/__init__.py ai_platform/__init__.py
COPY ai_platform/features/__init__.py ai_platform/features/__init__.py
COPY ai_platform/features/feast/__init__.py ai_platform/features/feast/schema.py ai_platform/features/feast/
COPY data_platform/__init__.py data_platform/__init__.py
COPY data_platform/generation/__init__.py data_platform/generation/__init__.py
COPY data_platform/generation/src/__init__.py data_platform/generation/src/fintech_schema.py data_platform/generation/src/
COPY data_platform/processing/flink/jars/flink-sql-connector-kafka-3.3.0-1.19.jar data_platform/processing/flink/jars/
# Make Kafka connector available on the Flink JVM classpath
COPY data_platform/processing/flink/jars/flink-sql-connector-kafka-3.3.0-1.19.jar /opt/flink/lib/
COPY data_platform/streaming data_platform/streaming
COPY configs/streaming configs/streaming
RUN python -m compileall -q data_platform/streaming \
    && python -c "from data_platform.streaming.config.settings import BASELINE, OPTIMIZED; print(BASELINE.config_sha256, OPTIMIZED.config_sha256)"
