#!/usr/bin/env bash
# Copyright 2023-2026 Wolveflake LLC
# SPDX-License-Identifier: Apache-2.0

# Benchmark this checkout of WKS against a throwaway Kafka container.
# Arguments are passed to the benchmark, for example: scripts/bench/run.sh --repeat=3
set -euo pipefail
cd -- "$(dirname -- "${BASH_SOURCE[0]}")/../.."

image=${KAFKA_IMAGE:-apache/kafka:4.1.0}
port=${KAFKA_PORT:-19092}
name="wks-bench-kafka-$$"

bazel build -c opt //go/wks/server:server //go/bench:bench
bin=$(bazel info -c opt bazel-bin)

trap 'docker rm -f "$name" >/dev/null 2>&1 || true' EXIT
docker run -d --name "$name" -p "127.0.0.1:$port:$port" \
  -e KAFKA_NODE_ID=1 \
  -e KAFKA_PROCESS_ROLES=broker,controller \
  -e KAFKA_LISTENERS="PLAINTEXT://:$port,CONTROLLER://:9093" \
  -e KAFKA_ADVERTISED_LISTENERS="PLAINTEXT://127.0.0.1:$port" \
  -e KAFKA_LISTENER_SECURITY_PROTOCOL_MAP=CONTROLLER:PLAINTEXT,PLAINTEXT:PLAINTEXT \
  -e KAFKA_CONTROLLER_LISTENER_NAMES=CONTROLLER \
  -e KAFKA_CONTROLLER_QUORUM_VOTERS=1@localhost:9093 \
  -e KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR=1 \
  -e KAFKA_GROUP_INITIAL_REBALANCE_DELAY_MS=0 \
  "$image" >/dev/null

for ((attempt = 0; ; attempt++)); do
  docker exec "$name" /opt/kafka/bin/kafka-topics.sh --bootstrap-server "127.0.0.1:$port" --list >/dev/null 2>&1 && break
  if ((attempt == 30)); then
    echo "Kafka did not start; see: docker logs $name" >&2
    trap - EXIT
    exit 1
  fi
  sleep 1
done

"$bin/go/wks/server/server_/server" --version >&2
"$bin/go/bench/bench_/bench" --wks="$bin/go/wks/server/server_/server" --bootstrap="127.0.0.1:$port" "$@"
