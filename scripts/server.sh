#!/usr/bin/env bash
# A single small amd64 app. Only the aggregate health endpoint is public.
set -euo pipefail
umask 077
cd "$(dirname "$0")/.."
export PAPERLANE_HOME="${PAPERLANE_HOME:-/data/paperlane}"
export PAPERLANE_PROJECT="${PAPERLANE_PROJECT:-paperlane-orders-jpr}"
root="$PAPERLANE_HOME"
export AIRFLOW_HOME="$root/airflow" RETAIL_DIR="$root/warehouse"
export PYTHONPATH="$PWD:$root/client-2.2.15"
export AIRFLOW__CORE__DAGS_FOLDER="$PWD/dags"
export AIRFLOW__CORE__LOAD_EXAMPLES=false AIRFLOW__CORE__PARALLELISM=1
export AIRFLOW__CORE__DAGS_ARE_PAUSED_AT_CREATION=false
export AIRFLOW__DAG_PROCESSOR__PARSING_PROCESSES=1
export AIRFLOW__API__HOST=127.0.0.1 AIRFLOW__API__WORKERS=1
export AIRFLOW__CORE__EXECUTION_API_SERVER_URL=http://127.0.0.1:8080/execution/
export AIRFLOW__API_AUTH__JWT_SECRET="$(python -c 'import secrets; print(secrets.token_hex(32))')"
export KAFKA_BOOTSTRAP=127.0.0.1:9092
export KAFKA_HEAP_OPTS="-Xms128m -Xmx256m -XX:ActiveProcessorCount=2"
export JAVA_HOME="$root/java-21.0.13.1" LOG_DIR="$root/broker-logs"
export KAFKA_HOME="$root/kafka-4.3.0"
mkdir -p "$AIRFLOW_HOME" "$RETAIL_DIR" "$LOG_DIR"
cat > "$root/server.properties" <<EOF
node.id=1
process.roles=broker,controller
listeners=PLAINTEXT://127.0.0.1:9092,CONTROLLER://127.0.0.1:9093
advertised.listeners=PLAINTEXT://127.0.0.1:9092
controller.listener.names=CONTROLLER
listener.security.protocol.map=PLAINTEXT:PLAINTEXT,CONTROLLER:PLAINTEXT
controller.quorum.voters=1@127.0.0.1:9093
offsets.topic.replication.factor=1
offsets.topic.num.partitions=3
transaction.state.log.replication.factor=1
transaction.state.log.min.isr=1
auto.create.topics.enable=false
log.dirs=$root/broker
log.retention.hours=168
log.segment.bytes=16777216
log.retention.bytes=268435456
EOF
exec python -u scripts/server.py
