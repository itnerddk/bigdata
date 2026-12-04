#!/usr/bin/env bash
# Deploys the pipeline to the course cluster (namespace from your kubeconfig), in order. Each
# step waits until it is done, and every step is safe to run again.
#
#   services/deploy.sh registry   image registry + pull secret (services/registry)
#   services/deploy.sh images     build f1pit, f1pit-source, hdfs-ingest, dashboard and push them
#   services/deploy.sh data       Kafka + topics, Schema Registry, Cassandra + schema
#   services/deploy.sh races      copy the races into HDFS /races (timing only)
#   services/deploy.sh train      standardize, curate, train model v1 (prints the report)
#   services/deploy.sh stream     stream jobs 0-2
#   services/deploy.sh all        all of the above
set -euo pipefail
cd "$(dirname "$0")/.."
TAG=0.1.0

rerun_job() {  # rerun_job <job name> <apply args...>: replaces a finished Job, waits for it
  local job=$1; shift
  kubectl delete job "$job" --ignore-not-found >/dev/null
  kubectl apply "$@"
  kubectl wait --for=condition=complete "job/$job" --timeout="${TIMEOUT:-1800s}"
}

step() {
  case $1 in
  registry)
    services/registry/setup.sh ;;
  images)
    docker build -q -t "f1pit:$TAG" jobs/f1pit >/dev/null
    docker build -q -f jobs/f1pit/Dockerfile.source -t "f1pit-source:$TAG" jobs/f1pit >/dev/null
    docker build -q -t "hdfs-ingest:$TAG" jobs/hdfs-ingest >/dev/null
    docker build -q -t "dashboard:$TAG" jobs/dashboard >/dev/null
    services/registry/push.sh "f1pit:$TAG" "f1pit-source:$TAG" "hdfs-ingest:$TAG" "dashboard:$TAG" ;;
  data)
    kubectl apply -f services/kafka/kafka.yaml -f services/kafka/schema-registry.yaml \
      -f services/cassandra/cassandra.yaml
    kubectl scale statefulset/kafka --replicas=3
    kubectl scale deploy/schema-registry --replicas=1
    kubectl rollout status statefulset/kafka --timeout=600s
    rerun_job kafka-topics -f services/kafka/topics-job.yaml
    kubectl rollout status deploy/schema-registry --timeout=300s
    kubectl rollout status statefulset/cassandra --timeout=1200s  # nodes join one at a time
    kubectl create configmap cassandra-schema --from-file=jobs/f1pit/cassandra/schema.cql \
      --dry-run=client -o yaml | kubectl apply -f -
    rerun_job cassandra-schema -f services/cassandra/schema-job.yaml ;;
  races)
    rerun_job hdfs-ingest -f jobs/hdfs-ingest/spec.yaml ;;
  train)
    kubectl delete job f1-batch --ignore-not-found >/dev/null
    kubectl apply -k services/spark-jobs/batch
    until kubectl get pod -l job-name=f1-batch -o name | grep -q .; do sleep 2; done
    kubectl wait --for=condition=ready pod -l job-name=f1-batch --timeout=600s >/dev/null
    # follows the log until the driver exits
    kubectl logs -f job/f1-batch | grep -E "^(REPORT|standardize|curate|train)|Exception|Error" || true
    until [ -n "$(kubectl get job f1-batch -o jsonpath='{.status.succeeded}{.status.failed}')" ]; do
      sleep 2
    done
    kubectl logs job/f1-batch | sed -n '/^REPORT/,$p'
    [ "$(kubectl get job f1-batch -o jsonpath='{.status.succeeded}')" = 1 ] ;;
  stream)
    kubectl apply -k services/spark-jobs
    for job in f1-job0 f1-job1 f1-job2; do kubectl rollout status "deploy/$job" --timeout=600s; done ;;
  all)
    for s in registry images data races train stream; do echo "== $s"; step $s; done ;;
  *)
    sed -n '2,13p' "$0"; exit 1 ;;
  esac
}

step "${1:-help}"
