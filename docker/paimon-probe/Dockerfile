ARG HADOOP_VERSION=3.3.6

FROM eclipse-temurin:21-jre-jammy AS hadoop-downloader
ARG HADOOP_VERSION
ARG HADOOP_TARBALL_URL=""
ARG DUCKDB_VERSION=1.5.6
COPY docker/paimon-probe/.hadoop-cache/ /tmp/hadoop-cache/
RUN apt-get update \
    && apt-get install -y --no-install-recommends curl ca-certificates \
    && rm -rf /var/lib/apt/lists/* \
    && if ls /tmp/hadoop-cache/hadoop-*.tar.gz >/dev/null 2>&1; then \
         echo "==> Using cached Hadoop tarball"; \
         cp /tmp/hadoop-cache/hadoop-*.tar.gz /tmp/hadoop.tar.gz; \
       else \
         urls="${HADOOP_TARBALL_URL} \
           https://mirror.yandex.ru/mirrors/apache/hadoop/common/hadoop-${HADOOP_VERSION}/hadoop-${HADOOP_VERSION}.tar.gz \
           https://dlcdn.apache.org/hadoop/common/hadoop-${HADOOP_VERSION}/hadoop-${HADOOP_VERSION}.tar.gz \
           https://archive.apache.org/dist/hadoop/common/hadoop-${HADOOP_VERSION}/hadoop-${HADOOP_VERSION}.tar.gz"; \
         for url in $urls; do \
           [ -n "$url" ] || continue; \
           echo "==> Downloading Hadoop from ${url}"; \
           if curl -fL --connect-timeout 20 --retry 3 --retry-all-errors --retry-delay 5 -o /tmp/hadoop.tar.gz "$url"; then \
             break; \
           fi; \
           rm -f /tmp/hadoop.tar.gz; \
         done; \
       fi \
    && test -f /tmp/hadoop.tar.gz \
    && tar -xzf /tmp/hadoop.tar.gz -C /opt \
    && mv "/opt/hadoop-${HADOOP_VERSION}" /opt/hadoop \
    && rm -rf /tmp/hadoop.tar.gz /opt/hadoop/share/doc /tmp/hadoop-cache
RUN apt-get update \
    && apt-get install -y --no-install-recommends gzip \
    && rm -rf /var/lib/apt/lists/* \
    && arch="$(uname -m)" \
    && case "$arch" in x86_64|amd64) duckdb_arch=linux_amd64 ;; aarch64|arm64) duckdb_arch=linux_arm64 ;; *) echo "Unsupported arch: $arch" >&2; exit 1 ;; esac \
    && mkdir -p /opt/duckdb/extensions \
    && echo "==> Downloading DuckDB paimon extension v${DUCKDB_VERSION} (${duckdb_arch})" \
    && curl -fL --connect-timeout 20 --retry 3 --retry-all-errors --retry-delay 5 \
         -o /tmp/paimon.duckdb_extension.gz \
         "https://community-extensions.duckdb.org/v${DUCKDB_VERSION}/${duckdb_arch}/paimon.duckdb_extension.gz" \
    && gunzip /tmp/paimon.duckdb_extension.gz \
    && mv /tmp/paimon.duckdb_extension /opt/duckdb/extensions/paimon.duckdb_extension

FROM eclipse-temurin:21-jdk-jammy AS probe-compiler
ARG SERVER_JAR=docker/paimon-probe/app.jar
COPY ${SERVER_JAR} /tmp/server.jar
COPY docker/paimon-probe/PaimonFlightProbe.java docker/paimon-probe/HdfsPaimonFixture.java /tmp/
COPY --from=hadoop-downloader /opt/hadoop /opt/hadoop
RUN javac --release 21 -cp "/tmp/server.jar:$(/opt/hadoop/bin/hadoop classpath --glob)" -d /classes /tmp/PaimonFlightProbe.java /tmp/HdfsPaimonFixture.java

FROM eclipse-temurin:21-jre-jammy
ARG SERVER_JAR=docker/paimon-probe/app.jar
RUN apt-get update \
    && apt-get install -y --no-install-recommends bash ca-certificates \
    && rm -rf /var/lib/apt/lists/*
ENV HADOOP_HOME=/opt/hadoop
ENV HADOOP_CONF_DIR=/opt/hadoop/etc/hadoop
ENV APP_JAR=/opt/arrowflight/app.jar
ENV DUCKDB_PAIMON_EXTENSION_PATH=/opt/duckdb/extensions/paimon.duckdb_extension
ENV PAIMON_EXTENSION=/opt/duckdb/extensions/paimon.duckdb_extension
WORKDIR /opt/arrowflight
COPY --from=hadoop-downloader /opt/hadoop /opt/hadoop
COPY --from=hadoop-downloader /opt/duckdb/extensions /opt/duckdb/extensions
COPY docker/paimon-probe/hadoop-conf/ ${HADOOP_CONF_DIR}/
COPY ${SERVER_JAR} /opt/arrowflight/app.jar
COPY --from=probe-compiler /classes /paimon-probe/classes
COPY docker/paimon-probe/probe.sh /paimon-probe/probe.sh
RUN chmod +x /paimon-probe/probe.sh
