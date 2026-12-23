#!/usr/bin/env bash
# Replays one race into the cluster's f1.ingest (services/replay/replay.yaml).
#
#   services/replay/replay.sh <race session folder> [speed]
#   services/replay/replay.sh "jobs/f1pit/.data/raw/2024/são_paulo_grand_prix/r" 10
#
# The folder needs car_data/ and pos_data/ (tools/fetch_races.py --telemetry). It is copied into
# the pod, because the races in HDFS were copied without telemetry. Speed 0 = as fast as possible.
set -euo pipefail
[ $# -ge 1 ] || { sed -n '2,8p' "$0"; exit 1; }
race=$(cd "$1" && pwd)  # absolute, before the cd below
speed=${2:-10}
[ -d "$race/car_data" ] && [ -d "$race/pos_data" ] || { echo "$race has no telemetry" >&2; exit 1; }
cd "$(dirname "$0")"

kubectl delete job f1-replay --ignore-not-found >/dev/null
sed "s/value: \"10\"  # replay.sh sets it/value: \"$speed\"/" replay.yaml | kubectl apply -f - >/dev/null
kubectl wait --for=condition=ready pod -l job-name=f1-replay --timeout=300s >/dev/null
pod=$(kubectl get pod -l job-name=f1-replay -o jsonpath='{.items[0].metadata.name}')

echo "copying $race into $pod"
kubectl cp "$race" "$pod:/race/r"
kubectl exec "$pod" -- touch /race/READY
echo "replaying at ${speed}x"
kubectl logs -f "$pod"
