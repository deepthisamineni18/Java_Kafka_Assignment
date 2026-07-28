
# HSBC IoT Telemetry Aggregation & Regional Alert Pipeline
# Makefile — build, run, verify, and clean the Docker-based pipeline

IMAGE_NAME   := hsbc-telemetry-pipeline
IMAGE_TAG    := latest
CONTAINER    := telemetry-pipeline-run

.PHONY: build run run-demo verify shell clean logs help test

## build    — Compile Java source and package into a Docker image
build:
	@echo ">>> Building Docker image [$(IMAGE_NAME):$(IMAGE_TAG)] ..."
	@echo "    (This downloads Kafka + Maven and compiles both JARs — may take 3-5 min)"
	docker build -t $(IMAGE_NAME):$(IMAGE_TAG) .
	@echo ">>> Build complete."

## run      — Run the full pipeline (50M records) with 2 GB RAM / 4 CPU limits
#             The container starts Kafka, produces, processes, verifies, then exits.
run: build
	@echo ">>> Launching pipeline with --memory=2g --cpus=4 ..."
	docker run --rm \
	  --name $(CONTAINER) \
	  --memory=2g \
	  --memory-swap=2g \
	  --cpus=4 \
	  $(IMAGE_NAME):$(IMAGE_TAG)

## run-demo — Quick smoke-test with 100 000 records (fast, no resource limits)
run-demo: build
	@echo ">>> Launching DEMO pipeline (100 000 records) ..."
	docker run --rm \
	  --name $(CONTAINER)-demo \
	  -e TOTAL_RECORDS=100000 \
	  $(IMAGE_NAME):$(IMAGE_TAG)

## verify   — Run correctness checker manually (only if container is active)
#             Note: verification already runs automatically at the end of 'make run'.
verify:
	docker exec $(CONTAINER) /scripts/verify.sh

## test     — Run unit tests for both producer and processor modules
test:
	@echo ">>> Running unit tests..."
	mvn -f producer/pom.xml test
	mvn -f processor/pom.xml test

## shell    — Open an interactive bash shell inside the running container
shell:
	docker exec -it $(CONTAINER) /bin/bash

## logs     — Tail the running container's stdout/stderr
logs:
	docker logs -f $(CONTAINER)

## clean    — Remove the Docker image and any leftover containers
clean:
	-docker rm -f $(CONTAINER) 2>/dev/null || true
	-docker rm -f $(CONTAINER)-demo 2>/dev/null || true
	-docker rmi $(IMAGE_NAME):$(IMAGE_TAG) 2>/dev/null || true
	@echo ">>> Cleaned up."

## help     — Show this help
help:
	@grep -E '^##' Makefile | sed 's/^## //'
