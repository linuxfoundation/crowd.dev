#!/usr/bin/env bash
# Single-node KRaft broker. Listener layout matches scaffold.yaml for host clients:
# 9092 and 9093 both reachable on 127.0.0.1, controller on 9094.
source "$(dirname "$0")/_common.sh"

dir="$STATE_DIR/kafka"
props="$RUN_DIR/kafka.properties"
mkdir -p "$dir"

cat >"$props" <<PROPS
process.roles=broker,controller
node.id=0
controller.quorum.voters=0@127.0.0.1:9094
controller.listener.names=CONTROLLER
listeners=PLAINTEXT://127.0.0.1:9092,PLAINTEXT_HOST://127.0.0.1:9093,CONTROLLER://127.0.0.1:9094
advertised.listeners=PLAINTEXT://127.0.0.1:9092,PLAINTEXT_HOST://127.0.0.1:9093
listener.security.protocol.map=PLAINTEXT:PLAINTEXT,PLAINTEXT_HOST:PLAINTEXT,CONTROLLER:PLAINTEXT
inter.broker.listener.name=PLAINTEXT
log.dirs=$dir/data
num.partitions=1
offsets.topic.replication.factor=1
transaction.state.log.replication.factor=1
transaction.state.log.min.isr=1
group.initial.rebalance.delay.ms=0
auto.create.topics.enable=true
PROPS

export KAFKA_HEAP_OPTS="${KAFKA_HEAP_OPTS:--Xms256m -Xmx512m}"
export LOG_DIR="$dir/logs"

if [[ ! -f "$dir/data/meta.properties" ]]; then
  say "formatting KRaft storage"
  kafka-storage.sh format -t "$(kafka-storage.sh random-uuid)" -c "$props"
fi

exec kafka-server-start.sh "$props"
