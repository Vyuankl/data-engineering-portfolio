#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
runtime="$PWD/.runtime/kafka"
config="$runtime/server.properties"
port="${KAFKA_PORT:-19092}"
controller="${KAFKA_CONTROLLER_PORT:-19093}"
if [[ ! -d "$runtime/lib" ]]; then
  printf '%s\n' 'Run scripts/bootstrap.sh first.' >&2
  exit 1
fi
cat > "$config" <<EOF
process.roles=broker,controller
node.id=1
controller.quorum.voters=1@127.0.0.1:$controller
listeners=PLAINTEXT://127.0.0.1:$port,CONTROLLER://127.0.0.1:$controller
advertised.listeners=PLAINTEXT://127.0.0.1:$port
controller.listener.names=CONTROLLER
listener.security.protocol.map=PLAINTEXT:PLAINTEXT,CONTROLLER:PLAINTEXT
log.dirs=$runtime/data
num.partitions=1
offsets.topic.replication.factor=1
transaction.state.log.replication.factor=1
transaction.state.log.min.isr=1
group.initial.rebalance.delay.ms=0
auto.create.topics.enable=false
EOF
classpath="$runtime/lib/*"
if [[ ! -f "$runtime/data/meta.properties" ]]; then
  cluster_id="$(java -cp "$classpath" kafka.tools.StorageTool random-uuid)"
  java -cp "$classpath" kafka.tools.StorageTool format --cluster-id "$cluster_id" --config "$config"
fi
exec java -Xms256m -Xmx512m -cp "$classpath" kafka.Kafka "$config"
