#!/usr/bin/env bash
# Runs the whole pipeline on one machine in Docker: HDFS (the manifests' images), Kafka,
# Schema Registry, Cassandra, the three stream jobs and the dashboard. For testing without the
# cluster.
#
#   tools/local_stack.sh up                         start the services, create topics
#   tools/local_stack.sh batch <raw dir>            copy races to HDFS, standardize, curate, train v1
#   tools/local_stack.sh jobs                       start stream jobs 0, 1 and 2
#   tools/local_stack.sh dashboard                  the dashboard on http://localhost:8000
#   tools/local_stack.sh replay <race dir> [speed]  emulator | ingest (speed 0 = as fast as possible)
#   tools/local_stack.sh logs                       micro-batch timings of the stream jobs
#   tools/local_stack.sh down                       remove everything this script started
#
# Differences from the cluster: one replica of everything, and spark.locality.wait=0, because
# Spark's local mode never retries tasks that wait for an HDFS block on another host.
set -euo pipefail
cd "$(dirname "$0")/.."
NET=f1pit-local
P=f1pit-local
HADOOP_ENV=$(mktemp)
trap 'rm -f "$HADOOP_ENV"' EXIT
sed -n 's/^  \(\(CORE\|HDFS\)_CONF_[^:]*\): "\(.*\)"$/\1=\3/p' ../../services/hdfs/configmap.yaml > "$HADOOP_ENV"
echo "HDFS_CONF_dfs_replication=1" >> "$HADOOP_ENV"

wait_for() { for _ in $(seq 1 90); do if eval "$1" >/dev/null 2>&1; then return 0; fi; sleep 2; done; echo "timed out: $1" >&2; return 1; }

spark() {  # spark() <container name|--rm> <module> args...
  local name=$1 module=$2; shift 2
  local run=(docker run --network "$NET" -e HADOOP_USER_NAME=root -e HOME=/tmp -w /tmp)
  if [ "$name" = --rm ]; then run+=(--rm); else run+=(-d --name "$P-$name"); fi
  "${run[@]}" -v "$PWD/f1pit:/opt/f1pit/f1pit:ro" f1pit:dev /opt/spark/bin/spark-submit \
    --master 'local[6]' --driver-memory 4g --conf spark.locality.wait=0 \
    --conf spark.hadoop.dfs.replication=1 "/opt/f1pit/f1pit/$module" "$@"
}

case "${1:-}" in
up)
  docker build -q -t f1pit:dev . >/dev/null
  docker build -q -f Dockerfile.source -t f1pit-source:dev . >/dev/null
  docker build -q -t f1pit-dashboard:dev ../dashboard >/dev/null
  docker network inspect "$NET" >/dev/null 2>&1 || docker network create "$NET" >/dev/null
  docker run -d --name $P-namenode --network $NET --network-alias namenode --env-file "$HADOOP_ENV" \
    -e CLUSTER_NAME=local bde2020/hadoop-namenode:2.0.0-hadoop3.2.1-java8 >/dev/null
  docker run -d --name $P-datanode --network $NET --network-alias datanode --env-file "$HADOOP_ENV" \
    -e SERVICE_PRECONDITION=namenode:9870 bde2020/hadoop-datanode:2.0.0-hadoop3.2.1-java8 >/dev/null
  docker run -d --name $P-kafka --network $NET --network-alias kafka \
    -e KAFKA_NODE_ID=1 -e KAFKA_PROCESS_ROLES=broker,controller \
    -e KAFKA_LISTENERS=PLAINTEXT://:9092,CONTROLLER://:9093 -e KAFKA_ADVERTISED_LISTENERS=PLAINTEXT://kafka:9092 \
    -e KAFKA_CONTROLLER_LISTENER_NAMES=CONTROLLER -e KAFKA_LISTENER_SECURITY_PROTOCOL_MAP=CONTROLLER:PLAINTEXT,PLAINTEXT:PLAINTEXT \
    -e KAFKA_CONTROLLER_QUORUM_VOTERS=1@kafka:9093 -e KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR=1 \
    -e KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR=1 -e KAFKA_TRANSACTION_STATE_LOG_MIN_ISR=1 \
    -e KAFKA_AUTO_CREATE_TOPICS_ENABLE=false apache/kafka:3.8.1 >/dev/null
  wait_for "docker exec $P-kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:9092 --list"
  docker run --rm --network $NET f1pit-source:dev python -m f1pit.topics --bootstrap kafka:9092 --replication 1
  docker run -d --name $P-registry --network $NET --network-alias registry -e SCHEMA_REGISTRY_HOST_NAME=registry \
    -e SCHEMA_REGISTRY_KAFKASTORE_BOOTSTRAP_SERVERS=PLAINTEXT://kafka:9092 confluentinc/cp-schema-registry:7.7.1 >/dev/null
  docker run -d --name $P-cassandra --network $NET --network-alias cassandra \
    -e MAX_HEAP_SIZE=1G -e HEAP_NEWSIZE=200M cassandra:4.1.7 >/dev/null
  wait_for "docker exec $P-namenode hdfs dfsadmin -report | grep 'Live datanodes (1)'"
  wait_for "docker exec $P-cassandra cqlsh -e 'describe keyspaces'"
  # one node here, so replication factor 1 instead of 3
  sed "s/'replication_factor': 3/'replication_factor': 1/" cassandra/schema.cql | docker exec -i $P-cassandra cqlsh
  wait_for "docker exec $P-registry curl -sf http://localhost:8081/subjects"
  docker exec $P-namenode bash -c 'hdfs dfs -mkdir -p /lake /checkpoints && hdfs dfs -chmod 777 /lake /checkpoints'
  echo "up"
  ;;
batch)
  raw=$(realpath "${2:?raw dir, laid out as <year>/<event>/[r/]meta.json}")
  docker cp -q "$raw" $P-namenode:/tmp/races
  docker exec $P-namenode bash -c 'hdfs dfs -rm -r -f -skipTrash /races; hdfs dfs -put /tmp/races /races && rm -rf /tmp/races'
  layout=$(cd "$raw" && if ls -d */*/r >/dev/null 2>&1; then echo '*/*/r'; else echo '*/*'; fi)
  spark --rm batch/standardize.py --raw hdfs://namenode:9000/races --lake hdfs://namenode:9000/lake --layout "$layout"
  spark --rm batch/curate.py --lake hdfs://namenode:9000/lake
  spark --rm batch/train.py --lake hdfs://namenode:9000/lake --version v1
  ;;
jobs)
  common=(--bootstrap kafka:9092 --registry http://registry:8081)
  spark job0 stream/job0_standardize.py "${common[@]}" --checkpoint hdfs://namenode:9000/checkpoints/job0 >/dev/null
  spark job1 stream/job1_telemetry.py "${common[@]}" --checkpoint hdfs://namenode:9000/checkpoints/job1 >/dev/null
  spark job2 stream/job2_recommend.py "${common[@]}" --checkpoint hdfs://namenode:9000/checkpoints/job2 \
    --shuffle-partitions 2 --model hdfs://namenode:9000/lake/models/v1 --cassandra cassandra >/dev/null
  echo "started; see: $0 logs"
  ;;
dashboard)
  docker rm -f $P-dashboard >/dev/null 2>&1 || true
  docker run -d --name $P-dashboard --network $NET -p 127.0.0.1:8000:8000 f1pit-dashboard:dev >/dev/null
  echo "http://localhost:8000"
  ;;
replay)
  race=$(realpath "${2:?race dir with meta.json}")
  docker run --rm --network $NET -v "$race:/race:ro" f1pit-source:dev sh -c \
    "python -m f1pit.emulator /race --speed ${3:-10} --from-race-start | python -m f1pit.ingest --bootstrap kafka:9092"
  ;;
logs)
  for job in job0 job1 job2; do echo "== $job"; docker logs $P-$job 2>&1 | grep -E "^$job batch|Error|Exception" | tail -5; done
  ;;
down)
  docker ps -aq --filter "name=^$P-" | xargs -r docker rm -f >/dev/null
  docker network rm $NET >/dev/null 2>&1 || true
  echo "down"
  ;;
*)
  sed -n '2,14p' "$0"; exit 1 ;;
esac
