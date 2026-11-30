# Kafka Connect worker with the Apache Iceberg sink connector.
# Apache publishes no ready-made connector package (only thin jars on Maven Central), so stage 1 builds the
# connector distribution from the release tarball, checked against its .sha512 fetched from the same server: that
# catches a corrupt download, it is not a signature check. First build takes several minutes, then it is cached.
# The build stage runs on the builder's own architecture and its output is Java jars, so one build serves a multi-platform
# image (amd64 and arm64) without emulation (published by .github/workflows/publish-connector.yml).
FROM --platform=$BUILDPLATFORM eclipse-temurin:21-jdk AS build
ARG ICEBERG_VERSION=1.12.0
WORKDIR /src
RUN curl -fsSLO https://archive.apache.org/dist/iceberg/apache-iceberg-${ICEBERG_VERSION}/apache-iceberg-${ICEBERG_VERSION}.tar.gz \
 && curl -fsSLO https://archive.apache.org/dist/iceberg/apache-iceberg-${ICEBERG_VERSION}/apache-iceberg-${ICEBERG_VERSION}.tar.gz.sha512 \
 && sha512sum -c apache-iceberg-${ICEBERG_VERSION}.tar.gz.sha512 \
 && tar xzf apache-iceberg-${ICEBERG_VERSION}.tar.gz --strip-components=1
RUN ./gradlew --no-daemon -x test -x integrationTest :iceberg-kafka-connect:iceberg-kafka-connect-runtime:distZip
RUN mkdir /plugin && cd /plugin && jar xf /src/kafka-connect/kafka-connect-runtime/build/distributions/iceberg-kafka-connect-runtime-*.zip

FROM apache/kafka:4.1.0
LABEL org.opencontainers.image.source="https://github.com/mvtap/health-queryable-system"
COPY --from=build /plugin /opt/kafka/plugins
