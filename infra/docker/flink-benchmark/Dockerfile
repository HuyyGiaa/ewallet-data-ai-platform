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
# Hadoop, Parquet, Scala, Guava + failureaccess, Jackson incl. the Scala module).
# P2-C security remediation: Jackson 2.18.12, Guava 33.7.2 (+ failureaccess 1.0.3 it
# declares), parquet-hadoop-bundle 1.18.2 and gcs-connector 3.1.24 (built for Hadoop
# 3.3.6 / Java 11) are the first releases the pinned Trivy reports clean (Parquet 1.18
# needs jts-core 1.20.0, which its bundle does not include). Hadoop 3.3.6 is unshaded:
# hadoop-common/-annotations/-auth/-mapreduce-client-core plus only the libraries this job loads
# (measured with class-load tracing), at the versions Hadoop 3.3.6 declares, except
# hadoop-shaded-guava 1.6.0 (Guava 33.7.2); no hadoop-client-runtime release is clean.
# scala-collection-compat_2.12 2.4.3 is a declared dependency of delta-standalone 3.2.1: its Delta log
# checkpoint (every 10 commits) needs scala.jdk.CollectionConverters (P2-C C4: landing failed at v10 without it).
# Delta Standalone commits its log through Hadoop, so gs:// also needs the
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
      10b8edb304bccc10a939d29edde128d0f6d95129427ec69f5cc7003ba8c6b737=org/apache/hadoop/hadoop-common/3.3.6/hadoop-common-3.3.6.jar \
      02444e5dec3ef67251b61816001d3a0b1374b0334ed847b1d77f0750234c12d9=org/apache/hadoop/hadoop-annotations/3.3.6/hadoop-annotations-3.3.6.jar \
      bb477b94b2a653cdca1e83d7525152108d9faeca74409c22b8f989659abea607=org/apache/hadoop/hadoop-auth/3.3.6/hadoop-auth-3.3.6.jar \
      deb286d201c2ef7621e6eaddd477992a8b8523ae030fe57c9e80b255ad759db3=org/apache/hadoop/hadoop-mapreduce-client-core/3.3.6/hadoop-mapreduce-client-core-3.3.6.jar \
      f747a38003e7fd4c2e9219b39eb67025767a5794bec1874a4a0fc80170aab63d=org/apache/hadoop/thirdparty/hadoop-shaded-guava/1.6.0/hadoop-shaded-guava-1.6.0.jar \
      dbb958cb89f1d45238b061e146249494ff887f5f42b671a3956e98956e0d5c53=com/fasterxml/woodstox/woodstox-core/5.4.0/woodstox-core-5.4.0.jar \
      678567e48b51a42c65c699f266539ad3d676d4b1a5b0ad7d89ece8b9d5772579=org/codehaus/woodstox/stax2-api/4.2.1/stax2-api-4.2.1.jar \
      e5c46e4b0b1acddbc96651838c19d3df70da92dfb5107a6e4c42cb92d3a300bd=org/apache/commons/commons-configuration2/2.8.0/commons-configuration2-2.8.0.jar \
      770cd903fa7b604d1f7ef7ba17f84108667294b2b478be8ed1af3bffb4ae0018=org/apache/commons/commons-text/1.10.0/commons-text-1.10.0.jar \
      d919d904486c037f8d193412da0c92e22a9fa24230b9d67a57855c5c31c7e94e=org/apache/commons/commons-lang3/3.12.0/commons-lang3-3.12.0.jar \
      e7cd8951956d349b568b7ccfd4f5b2529a8c113e67c32b028f52ffda371259d9=commons-cli/commons-cli/1.2/commons-cli-1.2.jar \
      eeeae917917144a68a741d4c0dff66aa5c5c5fd85593ff217bced3fc8ca783b8=commons-collections/commons-collections/3.2.2/commons-collections-3.2.2.jar \
      6aecfd5459728a595601cfa07258d131972ffc39b492eb48bdd596577a2f244a=org/apache/commons/commons-compress/1.21/commons-compress-1.21.jar \
      24ada84d1b5de584e3e84b06f0c7dd562cee6eafe8dea8083bd8eb123823bbe7=com/google/re2j/re2j/1.1/re2j-1.1.jar \
      d2dd293c2d13f66db0d04313860190ab74801571f0ca300d12fa14ffbcb960be=org/apache/parquet/parquet-hadoop-bundle/1.18.2/parquet-hadoop-bundle-1.18.2.jar \
      6a783d8f9dba3d3cf7265435f134402f63c05838aa6cbcc4297ad3a5b2842baf=org/locationtech/jts/jts-core/1.20.0/jts-core-1.20.0.jar \
      e51e6636c003359e106bea4ad99def70e613c290190c8c84f10f9560dd5b00ae=org/scala-lang/scala-library/2.12.18/scala-library-2.12.18.jar \
      148d118f2fab77217bee022edd399062aab1d36ef389c2e8bd59b0850e2a12a5=com/chuusai/shapeless_2.12/2.3.4/shapeless_2.12-2.3.4.jar \
      8499054aa4e490ae94703b2be653af954db5193e277673f17886bd2e57d16c90=org/scala-lang/modules/scala-collection-compat_2.12/2.4.3/scala-collection-compat_2.12-2.4.3.jar \
      daddea1ea0be0f56978ab3006b8ac92834afeefbd9b7e4e6316fca57df0fa636=commons-logging/commons-logging/1.2/commons-logging-1.2.jar \
      b530942257fb935f8b2cfaa5f8eb5bd59c555fd8e8d01b8ce98912e077ea606c=com/google/guava/guava/33.7.2-jre/guava-33.7.2-jre.jar \
      cbfc3906b19b8f55dd7cfd6dfe0aa4532e834250d7f080bd8d211a3e246b59cb=com/google/guava/failureaccess/1.0.3/failureaccess-1.0.3.jar \
      367afb4be3efa8a1636200b5faefb67d7d0a1b730f64ec55a971229cb673bc23=com/fasterxml/jackson/core/jackson-core/2.18.12/jackson-core-2.18.12.jar \
      02b62d64819bc1dbad7f1195c805f950ab3dceef1a479d0e9c55d99b7a04c255=com/fasterxml/jackson/core/jackson-databind/2.18.12/jackson-databind-2.18.12.jar \
      143b94dd8caa3d5eb4417672f7d00472cec33626cbcb0fd35f0616de0dbccabf=com/fasterxml/jackson/core/jackson-annotations/2.18.12/jackson-annotations-2.18.12.jar \
      02222e2b190ce393558e34ce20e809c91f4dd7df4b09a624db13ee1a233932da=com/fasterxml/jackson/module/jackson-module-scala_2.12/2.18.12/jackson-module-scala_2.12-2.18.12.jar \
      e1dbd54f793aaf73bdb9e8f4f44a56f90dc3156977b6cb8974ad70d554b0d4e1=com/fasterxml/jackson/datatype/jackson-datatype-jdk8/2.18.12/jackson-datatype-jdk8-2.18.12.jar \
      688cb118a6021d819138e855208c956031688be4b47a24bb615becc63acedf07=com/thoughtworks/paranamer/paranamer/2.8/paranamer-2.8.jar \
      5620c3792efe43f43590c8da4dff8b892e91eaab69dee0a06c6ebcfdf70e4ae3=com/google/cloud/bigdataoss/gcs-connector/3.1.24/gcs-connector-3.1.24-shaded.jar \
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
