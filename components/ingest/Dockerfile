# Kafka Connect worker with the Apache Iceberg sink connector.
# Apache publishes no ready-made connector package (only thin jars on Maven Central), so stage 1 builds the
# connector distribution from the signed release tarball. First build takes several minutes, then it is cached.
FROM eclipse-temurin:21-jdk AS build
ARG ICEBERG_VERSION=1.12.0
WORKDIR /src
RUN curl -fsSLO https://dist.apache.org/repos/dist/release/iceberg/apache-iceberg-${ICEBERG_VERSION}/apache-iceberg-${ICEBERG_VERSION}.tar.gz \
 && curl -fsSLO https://dist.apache.org/repos/dist/release/iceberg/apache-iceberg-${ICEBERG_VERSION}/apache-iceberg-${ICEBERG_VERSION}.tar.gz.sha512 \
 && sha512sum -c apache-iceberg-${ICEBERG_VERSION}.tar.gz.sha512 \
 && tar xzf apache-iceberg-${ICEBERG_VERSION}.tar.gz --strip-components=1
RUN ./gradlew --no-daemon -x test -x integrationTest :iceberg-kafka-connect:iceberg-kafka-connect-runtime:distZip
RUN mkdir /plugin && cd /plugin && jar xf /src/kafka-connect/kafka-connect-runtime/build/distributions/iceberg-kafka-connect-runtime-*.zip

FROM apache/kafka:4.1.0
COPY --from=build /plugin /opt/kafka/plugins
