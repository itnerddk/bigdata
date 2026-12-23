#!/usr/bin/env bash
# Pushes local images to the cluster registry through a port-forward.
#
#   services/registry/push.sh f1pit:0.1.0 [more images...]
#
# Each image must exist locally under that name. In pods it is then localhost:32500/<name>.
set -euo pipefail
[ $# -gt 0 ] || { sed -n '2,6p' "$0"; exit 1; }
LOCAL_PORT=5055

config=$(kubectl get secret registry-pull -o jsonpath='{.data.\.dockerconfigjson}' | base64 -d)
user=$(python3 -c 'import json,sys; a=json.loads(sys.argv[1])["auths"]; print(next(iter(a.values()))["username"])' "$config")
password=$(python3 -c 'import json,sys; a=json.loads(sys.argv[1])["auths"]; print(next(iter(a.values()))["password"])' "$config")

kubectl port-forward svc/registry "$LOCAL_PORT:5000" >/dev/null &
forward=$!
trap 'kill $forward 2>/dev/null' EXIT
for _ in $(seq 1 30); do curl -s -o /dev/null "http://localhost:$LOCAL_PORT/v2/" && break; sleep 1; done

echo "$password" | docker login "localhost:$LOCAL_PORT" -u "$user" --password-stdin >/dev/null 2>&1
for image in "$@"; do
  docker tag "$image" "localhost:$LOCAL_PORT/$image"
  docker push -q "localhost:$LOCAL_PORT/$image"
  docker rmi "localhost:$LOCAL_PORT/$image" >/dev/null
  echo "pushed localhost:32500/$image"
done
docker logout "localhost:$LOCAL_PORT" >/dev/null
