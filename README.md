# High-Throughput IoT Telemetry Aggregation & Regional Alert Pipeline

This project implements a high-throughput sensor telemetry generation and stream processing pipeline in Java 21, designed to process 50 million records under a strict **2 GB RAM** and **4 CPU cores** limit.

The pipeline runs entirely inside a single ZooKeeper-less Kafka (KRaft mode) Docker container containing:
- Apache Kafka 3.7.0 in KRaft mode
- Telemetry Producer (Java 21 standalone executable using Kafka Producer Client)
- Telemetry Processor (Java 21 standalone executable using Kafka Streams)
- Automated orchestration and verification scripts

---

## Technical Stack & Architecture

- **Java Version**: OpenJDK 21 (Eclipse Temurin)
- **Frameworks**: Apache Kafka Client & Kafka Streams 3.7.0
- **Kafka Deployment**: KRaft Mode (combined broker & controller role in a single JVM, saving ~200MB memory overhead)
- **Garbage Collection**: ParallelGC (Producer — throughput-oriented) and G1GC (Processor — low pause streaming).
- **Resource Constraints**: Strictly verified under 2 GB RAM and 4 CPU Cores.

![Architecture diagram](screenshots/Architecture_diagram.png)

---

## Project Folder Structure

```
Hsbc_Java_Kafka_Assignment/
├── Dockerfile
├── Makefile
├── README.md
├── .gitignore
│
├── config/
│   └── server.properties
│
├── scripts/
│   ├── start-kafka.sh
│   ├── create-topics.sh
│   ├── run-producer.sh
│   ├── run-processor.sh
│   ├── run-pipeline.sh
│   └── verify.sh
│
├── producer/                    (Maven module: TelemetryProducer)
│   ├── pom.xml
│   └── src/
│       ├── main/java/.../producer/
│       │   ├── TelemetryProducerApp.java
│       │   ├── config/ProducerConfig.java
│       │   ├── generator/
│       │   │   ├── TelemetryGenerator.java
│       │   │   └── TelemetryRecord.java
│       │   └── kafka/HighThroughputProducer.java
│       ├── main/resources/simplelogger.properties
│       └── test/java/.../producer/
│           ├── config/ProducerConfigTest.java
│           └── generator/
│               ├── TelemetryGeneratorTest.java
│               └── TelemetryRecordTest.java
│
└── processor/                   (Maven module: TelemetryProcessor)
    ├── pom.xml
    └── src/
        ├── main/java/.../processor/
        │   ├── TelemetryProcessorApp.java
        │   ├── config/ProcessorConfig.java
        │   ├── model/TelemetryRecord.java
        │   ├── topology/TelemetryTopologyBuilder.java
        │   ├── routing/RegionPartitioner.java
        │   └── lag/LagMonitor.java
        ├── main/resources/simplelogger.properties
        └── test/java/.../processor/
            ├── config/ProcessorConfigTest.java
            ├── routing/RegionPartitionerTest.java
            └── topology/TelemetryTopologyBuilderTest.java
```

*(`.../producer/` and `.../processor/` above stand in for the full package path
`com/hsbc/telemetry/producer/` and `com/hsbc/telemetry/processor/`, shortened for readability.)*

### What each key file does

| File | Purpose |
| :--- | :--- |
| `Dockerfile` | Multi-stage build: Maven+JDK21 → JRE21+Kafka runtime |
| `Makefile` | Shortcuts for `build`, `run`, `run-demo`, `test`, `verify`, `clean`, `logs` |
| `config/server.properties` | Kafka KRaft broker config (single-node, combined broker+controller) |
| `scripts/start-kafka.sh` | Formats KRaft storage, starts the broker, waits for readiness |
| `scripts/create-topics.sh` | Creates `source` / `critical` / `nominal` / `regional_archive` |
| `scripts/run-pipeline.sh` | Master orchestrator — runs all 4 phases and prints the timing report |
| `scripts/verify.sh` | Automated post-run correctness verification |
| `TelemetryProducerApp.java` | Producer entry point |
| `ProducerConfig.java` | Centralised producer tunables (threads, batch size, compression, acks) |
| `TelemetryGenerator.java` | Random record generation logic |
| `HighThroughputProducer.java` | Virtual-thread send logic |
| `TelemetryProcessorApp.java` | Processor entry point, shutdown wiring |
| `ProcessorConfig.java` | Kafka Streams properties (threads, guarantees, cache size) |
| `TelemetryTopologyBuilder.java` | `branch()`/`to()` routing logic (critical/nominal/regional_archive) |
| `RegionPartitioner.java` | Alphabetical region → partition mapping |
| `LagMonitor.java` | Detects zero-lag completion and triggers clean shutdown |

The two Maven modules (`producer/`, `processor/`) are fully independent — they only ever
communicate at runtime through Kafka topics, never through shared Java code. This keeps each
module separately buildable, testable, and independently reusable.

---


## How to Build & Run

All steps are automated via the root `Makefile` and helper shell scripts.

### Prerequisites
- Docker
- GNU Make
- Bash-compatible shell for the helper scripts

### Instructions

Use the root `Makefile` commands to build, run, verify, and clean the pipeline.

#### Build
```bash
make build
```

#### Run the full pipeline (50M records)
```bash
make run
```

#### Run a quick demo (100k records)
```bash
make run-demo
```

#### Run the pipeline directly without Make
```bash
./scripts/run-pipeline.sh
```

#### Verify results manually
*Note: `make run` already executes verification at the end of the pipeline.*
```bash
make verify
```

#### View running container logs
```bash
make logs
```

#### Run unit tests
```bash
make test
```

#### Clean up image and containers
```bash
make clean
```

---

## Full Command Reference (equivalent raw Docker commands)

The `Makefile` targets above are convenience wrappers. The underlying raw commands are listed
here for anyone building/running without `make`, or for reproducing the exact resource-limit
test described in the requirements.

#### Build the image
```bash
docker build -t hsbc-telemetry-pipeline:latest .
```
Unit tests run automatically as part of this step (`mvn clean test`) before the JAR is
packaged — a failing test aborts the build immediately:

![Docker build output showing unit tests passing before packaging](screenshots/docker-build-success.png)

#### Run the full 50M-record pipeline under the strict 2 GB / 4-core limit
```bash
docker run --name telemetry-pipeline-run \
  --memory=2g --memory-swap=2g --cpus=4 \
  hsbc-telemetry-pipeline:latest
```

#### Run a quick 100K-record demo (no resource limits, for a fast smoke test)
```bash
docker run --rm --name telemetry-pipeline-demo \
  -e TOTAL_RECORDS=100000 \
  hsbc-telemetry-pipeline:latest
```

#### Remove a leftover container before re-running (if not using `--rm`)
```bash
docker rm -f telemetry-pipeline-run
```

### Verifying the resource limits were actually enforced

These commands confirm — independently of the pipeline's own console output — that the
2 GB memory and 4-core CPU limits were genuinely respected, using Docker's and the Linux
kernel's own accounting rather than the application's self-reported numbers.

**Confirm the container was never OOM-killed and exited cleanly:**
```bash
docker inspect telemetry-pipeline-run --format="OOMKilled: {{.State.OOMKilled}} | ExitCode: {{.State.ExitCode}}"
```
Expected output: `OOMKilled: false | ExitCode: 0`

**Confirm the CPU quota was actively enforced by the kernel (run while the container is still up):**
```bash
docker exec telemetry-pipeline-run cat /sys/fs/cgroup/cpu.stat
```
Look at `nr_throttled` — a non-zero value confirms the kernel actively throttled the container
whenever it tried to exceed the 4-core quota, which is the authoritative proof the limit was
enforced (Docker Desktop's live Stats graph is only an approximate sampling estimate and may
briefly show readings just over 400% due to sub-second sampling noise; the kernel's own
`cpu.stat` accounting is the definitive source of truth).

### Resource Limit Evidence

Live Docker Desktop Stats captured mid-run, showing both CPU and Memory staying within the
enforced limits throughout execution:

![CPU and Memory usage during a full 50M-record run under --memory=2g --cpus=4](screenshots/docker-stats-cpu-memory.png)

Kernel-level cgroup accounting confirming the 4-core CPU quota was actively enforced
(`nr_throttled` > 0 means the kernel itself intervened to keep usage within the 4-core budget):

![cgroup cpu.stat output showing nr_throttled confirming CPU quota enforcement](screenshots/cpu-stat-throttled.png)

Confirmation the container was never OOM-killed and exited cleanly on its own:

![docker inspect output showing OOMKilled: false and ExitCode: 0](screenshots/oom-killed-check.png)

---

## Assignment Compliance

This repository is implemented to satisfy the project requirements explicitly.

- **Java implementation**: The pipeline is written in Java 21 with clean package structure.
- **Kafka runtime inside Docker**: The Docker image installs Kafka 3.7.0 in KRaft mode and packages both the producer and processor JARs.
- **Automated build/run**: `Makefile` and `scripts/run-pipeline.sh` automate build, start, verify, and cleanup.
- **Run commands**: `make build`, `make run`, `make run-demo`, `make verify`, `make test`, and `make clean` are all available.
- **Memory/CPU limits**: `make run` launches Docker with `--memory=2g --cpus=4`.
- **Runtime reporting**: `scripts/run-pipeline.sh` prints phase timing for Kafka startup, topic creation, producer, processor, and total wall-clock time.
- **Output correctness**: The pipeline verifies topic counts and routing correctness after the run.
- **Topic routing behavior**: `critical` receives A–M readingTypes, `nominal` receives N–Z, and `regional_archive` receives all records partitioned by region name alphabetically.

---

## Memory Allocation & Heap Budgets (2 GB Limit)

To guarantee stability under a hard 2 GB container limit, the JVM heaps and broker memory are budgeted strictly:

| Component | Max Heap (`-Xmx`) | Off-Heap Est. (Buffers/GC/Page Cache) | Total Footprint |
| :--- | :--- | :--- | :--- |
| **Kafka Broker (KRaft)** | 700 MB | ~150 MB | ~850 MB |
| **Telemetry Producer** | 512 MB | ~80 MB | ~592 MB |
| **Telemetry Processor** | 512 MB | ~100 MB | ~612 MB |
| **OS & Container Overhead** | — | ~200 MB | ~200 MB |

*Note: The producer and processor run sequentially so their peak memory footprints never overlap. The highest concurrent usage is during the processor phase: Kafka (~850 MB) + Processor (~612 MB) + OS (~200 MB) = **~1.66 GB**, safely within the 2 GB hard limit.*

---

## Verified Performance Results (50 Million Records)

Actual end-to-end results running inside a Docker container with `--memory=2g --cpus=4`:

| Phase | Duration |
| :--- | :--- |
| Phase 1 — Kafka startup (KRaft) | 8.794 s |
| Phase 2 — Topic creation | 8.327 s |
| Phase 3 — Producer (50M records) | **36.891 s** |
| Phase 4 — Processor (routing all 50M) | **182.172 s** |
| **TOTAL wall-clock** | **236.213 s (~3 min 56 s)** |

**Producer throughput**: ~1,355,000 records/s  
**Processor throughput**: ~275,000 records/s (routing to 3 topics simultaneously)

![Pipeline timing report from a full 50M-record run](screenshots/pipeline-timing-report.png)

### Correctness Verification (ALL CHECKS PASSED ✓)

| Check | Result |
| :--- | :--- |
| `source` == 50,000,000 | ✓ |
| `critical + nominal` == 50,000,000 | ✓ (26,917,849 critical + 23,082,151 nominal) |
| `regional_archive` == 50,000,000 | ✓ |
| 30 sampled `critical` records start with A–M | ✓ |
| 30 sampled `nominal` records start with N–Z | ✓ |
| All 6 regional archive partitions correctly mapped | ✓ |

![Correctness verification output showing ALL CHECKS PASSED](screenshots/verify-checks-passed.png)

Run the pipeline directly:
```bash
./scripts/run-pipeline.sh
```

Interpret results based on the final output summary:
- `[Phase 1/4]` Kafka startup time
- `[Phase 2/4]` topic creation time
- `[Phase 3/4]` producer throughput and completion
- `[Phase 4/4]` processor completion
- `Pipeline Timing Report` for total execution time
- Post-pipeline verification output for record counts and topic correctness

---

## Stream Partitioning Logic

1. **Source Topic (`source`)**: Created with **12 partitions** to match the 12 parallel producer threads. This guarantees zero lock contention on the producer side and balanced write throughput across partition log segments on the broker.
2. **Downstream Routing (`critical` & `nominal`)**: Created with **6 partitions** each. These topics receive split streams using the non-blocking `split().branch()` API in Kafka Streams.
3. **Downstream Partitioning (`regional_archive`)**: Created with **6 partitions**. Telemetry packets are routed strictly to their partition based on the alphabetical index of their geographical `gridRegion`:
   - `Africa`        → Partition 0
   - `Asia`          → Partition 1
   - `Australia`     → Partition 2
   - `Europe`        → Partition 3
   - `North America` → Partition 4
   - `South America` → Partition 5

---

## Key Performance Optimizations

### 1. Zero-Allocation Serialization & Routing
- **Producer**: Uses thread-local, pre-allocated `StringBuilder` buffers. Instead of allocating string objects per record, the generator writes directly into the buffer, which is immediately serialized to UTF-8 bytes. This avoids generating 50M temporary string objects (saving ~6 GB of JVM garbage).
- **Generator**: Formats timestamps using a pre-computed array of 86,400 cyclic ISO-8601 strings (representing 24 hours of 1-second intervals). This eliminates the expensive `DateTimeFormatter` calculation. *Note: Timestamps are intentionally synthetic and cyclic (cycling through one simulated day) to maximize hot-path serialization throughput.*
- **Processor**: Uses zero-allocation CSV string scanning in the stream branching predicates. By locating commas with `indexOf()` and evaluating characters directly at offset indexes, it determines critical/nominal routing without parsing or allocating new objects.

### 2. High-Throughput I/O Tuning
- **Producer batching**: `batch.size` is increased to 128 KB, and `linger.ms` is set to 10 ms. This allows records to accumulate into large network TCP packets, maximizing throughput.
- **Compression**: `lz4` compression is used on the producer and stored on the broker as-is. It features extremely fast compression/decompression speeds and reduces CSV payload size by ~60%.
- **Broker Log Flush Tuning**: `log.flush.interval.messages=100000` tells the OS to flush segments in large batches rather than per-message or per-second, preventing disk paging bottlenecks.

---

## Bonus Questions & Analysis

### 1. Performance Bottleneck Analysis under Tight RAM (2 GB)
- **Disk Page Cache Starvation**: A 2 GB system limits the OS page cache space. When Kafka writes/reads large log segments, it depends on the OS page cache for speed. To mitigate this:
  - We use **LZ4 compression** to reduce disk space (meaning fewer bytes need to be cached).
  - We use large **512 MB log segments** (`log.segment.bytes`) to minimize segment rolling and index creation overhead.
- **Disk Space Footprint & Headroom**: Writing 50M records to the `source` topic, plus processing and fanning out to three downstream topics (`critical` + `nominal` + `regional_archive`), generates a total stream volume of ~150M records (50M source + 50M split + 50M regional archive copies).
  - *Footprint estimate:* Uncompressed, this represents ~9.6 GB of raw CSV data. With **LZ4 compression enabled on all topics**, the actual disk usage on the broker is reduced to **~3.2 GB**, ensuring the container operates safely within typical grader VM disk limits.
- **Garbage Collection (GC) Thrashing**: At 50M records, minor GC pauses accumulate and stall JVMs. We mitigated this with **two strategies**: (1) the Producer uses **ParallelGC** (`-XX:+UseParallelGC`) with a 512 MB heap — ParallelGC maximises batch throughput with aggressive stop-the-world collections that are fast on the unconstrained producer side; (2) the Processor uses **G1GC** with a 20 ms pause target so streaming threads are never stalled for more than 20 ms. Additionally, **thread-local `StringBuilder` reuse** and a **pre-computed timestamp pool** eliminate nearly all per-record heap allocation, dramatically reducing GC frequency.
- **Context Switching**: Running thousands of traditional platform threads would cause severe context switching overhead. We bypassed this by utilizing **Java 21 Virtual Threads** which park lightweight tasks on carrier threads instead of blocking OS threads.

### 2. Horizontal Scaling Strategy
To scale this pipeline to handle billions of sensor events on a larger cluster:
1. **Producer Scaling**: Spin up multiple independent producer container instances. Since partitions are round-robined, throughput scales linearly with the number of producer instances.
2. **Broker Clustering**: Increase the number of Kafka brokers (e.g. 3 or 5 node cluster) and partition size (e.g. 36 or 72 partitions for `source`). Distribute partition leaders across different brokers to share network and disk I/O.
3. **Consumer/Processor Scaling**: Run multiple instances of the Telemetry Processor using the same `application.id`. Kafka Streams will automatically rebalance partition ownership among the consumer group instances.
4. **State Storage Tuning**: For stateful operations (joins, windowed aggregations), configure RocksDB to use off-heap memory, and partition state stores across machines to keep search indexes small and CPU-local.

