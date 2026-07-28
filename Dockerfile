
# Dockerfile — HSBC IoT Telemetry Aggregation & Regional Alert Pipeline
#
# Multi-stage build:
#   Stage 1 (builder) : Maven 3.9 + JDK 21  → compiles both fat JARs
#   Stage 2 (runtime) : JRE 21 + Kafka 3.7   → runs Kafka + JARs
#
# All software (Java, Maven, Kafka) is installed inside the image.
# No host dependencies needed beyond Docker itself.

# Stage 1 — Build: compile producer and processor JARs with Maven
FROM maven:3.9-eclipse-temurin-21 AS builder

LABEL stage="builder"
LABEL description="HSBC Telemetry Pipeline — build stage"

WORKDIR /build

# Copy and build producer module first (layer-cached independently)
COPY producer/pom.xml            /build/producer/pom.xml
COPY producer/src                /build/producer/src
RUN cd /build/producer && \
    mvn clean test -q && \
    mvn package -q -DskipTests && \
    echo "[Build] producer-1.0.jar OK: $(du -sh target/producer-1.0.jar | cut -f1)"

# Copy and build processor module
COPY processor/pom.xml           /build/processor/pom.xml
COPY processor/src               /build/processor/src
RUN cd /build/processor && \
    mvn clean test -q && \
    mvn package -q -DskipTests && \
    echo "[Build] processor-1.0.jar OK: $(du -sh target/processor-1.0.jar | cut -f1)"

# Stage 2 — Runtime: Kafka 3.7 + JRE 21 + compiled JARs + pipeline scripts
FROM eclipse-temurin:21-jre-jammy AS runtime

LABEL maintainer="HSBC Telemetry Team"
LABEL description="HSBC IoT Telemetry Aggregation & Regional Alert Pipeline"
LABEL kafka.version="3.7.0"
LABEL java.version="21"

# Install only what the scripts need: wget (Kafka download), bc (timing math),
# netcat-openbsd (port-readiness probe)
RUN apt-get update && \
    apt-get install -y --no-install-recommends wget bc netcat-openbsd && \
    rm -rf /var/lib/apt/lists/*

#Install Apache Kafka 3.7.0 in KRaft mode (no ZooKeeper) 
# Using the Apache archive mirror (stable, always available)
ENV KAFKA_VERSION=3.7.0
ENV SCALA_VERSION=2.13
ENV KAFKA_HOME=/opt/kafka

RUN wget -q \
      "https://archive.apache.org/dist/kafka/${KAFKA_VERSION}/kafka_${SCALA_VERSION}-${KAFKA_VERSION}.tgz" \
      -O /tmp/kafka.tgz && \
    tar -xzf /tmp/kafka.tgz -C /opt && \
    mv "/opt/kafka_${SCALA_VERSION}-${KAFKA_VERSION}" "${KAFKA_HOME}" && \
    rm /tmp/kafka.tgz && \
    echo "[Docker] Kafka ${KAFKA_VERSION} installed at ${KAFKA_HOME}"

ENV PATH="${KAFKA_HOME}/bin:${PATH}"

# Kafka log directory (data lives here at runtime)
RUN mkdir -p /tmp/kafka-logs /app /scripts

# Kafka KRaft server configuration 
COPY config/server.properties /etc/kafka/server.properties

# Compiled application JARs
COPY --from=builder /build/producer/target/producer-1.0.jar  /app/producer.jar
COPY --from=builder /build/processor/target/processor-1.0.jar /app/processor.jar

# Pipeline scripts
COPY scripts/ /scripts/
RUN chmod +x /scripts/*.sh
# JVM memory budgets (2 GB total container limit)
#
# Component          | Heap   | Off-heap est | Total
# Kafka broker       | 700 MB |  ~150 MB     | ~850 MB
# TelemetryProducer  | 512 MB |   ~80 MB     | ~592 MB  (runs while Kafka is up)
# TelemetryProcessor | 512 MB |  ~100 MB     | ~612 MB  (runs while Kafka is up)
# OS / Docker        |  —     |  ~200 MB     | ~200 MB
# Producer phase max : 850 + 592 + 200 = 1642 MB ✓
# Processor phase max: 850 + 612 + 200 = 1662 MB ✓  (both well within 2 GB)
#
# GC Strategy:
#   - Producer uses ParallelGC for maximum batch production throughput
#   - Processor uses G1GC with MaxGCPauseMillis=20 for low-pause streaming
#   - Broker uses G1GC for stable metadata/segment management under 700MB heap
ENV KAFKA_HEAP_OPTS="-Xms700m -Xmx700m \
    -XX:+UseG1GC \
    -XX:MaxGCPauseMillis=20 \
    -XX:G1HeapRegionSize=4m \
    -XX:+ParallelRefProcEnabled"

ENV PRODUCER_JVM_OPTS="-Xms512m -Xmx512m \
    -XX:+UseParallelGC \
    -XX:+DisableExplicitGC"

ENV PROCESSOR_JVM_OPTS="-Xms512m -Xmx512m \
    -XX:+UseG1GC \
    -XX:MaxGCPauseMillis=20 \
    -XX:+ParallelRefProcEnabled \
    -XX:+DisableExplicitGC \
    -XX:SoftRefLRUPolicyMSPerMB=0"


# Total records to produce (override with -e TOTAL_RECORDS=N for demo runs)
ENV TOTAL_RECORDS=50000000

# Kafka bootstrap address (internal within the container)
ENV KAFKA_BOOTSTRAP_SERVERS=localhost:9092

# Force Java to treat the container as 4 logical CPUs.
# This is important because cgroupv2 quotas are enforced by the kernel,
# but /proc/cpuinfo and nproc may still expose the host CPU count.
ENV JAVA_TOOL_OPTIONS="-XX:ActiveProcessorCount=4"

# Health check: verify Kafka is accepting connections
HEALTHCHECK --interval=15s --timeout=5s --start-period=90s --retries=5 \
    CMD kafka-topics.sh --list --bootstrap-server localhost:9092 > /dev/null 2>&1 || exit 1

ENTRYPOINT ["/scripts/run-pipeline.sh"]
