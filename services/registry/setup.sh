#!/usr/bin/env bash
# Creates the registry's password and the two Secrets that hold it, then the registry itself.
#   registry-htpasswd  the registry's user file (bcrypt hash)
#   registry-pull      the pull secret pods use (type kubernetes.io/dockerconfigjson)
# Running it again keeps the existing password. The password is only stored in the cluster;
# push.sh reads it from there.
set -euo pipefail
cd "$(dirname "$0")"
USER_NAME=f1pit
SERVER=localhost:32500

if kubectl get secret registry-pull >/dev/null 2>&1; then
  echo "secrets exist, keeping the password"
else
  password=$(openssl rand -base64 30 | tr -d '/+=' | cut -c1-32)
  kubectl create secret generic registry-htpasswd \
    --from-literal=htpasswd="$(htpasswd -Bbn "$USER_NAME" "$password")"
  kubectl create secret docker-registry registry-pull \
    --docker-server="$SERVER" --docker-username="$USER_NAME" --docker-password="$password"
fi
kubectl apply -f registry.yaml
kubectl rollout status deploy/registry --timeout=180s
