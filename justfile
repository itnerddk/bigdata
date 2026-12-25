context:
    kubectl config use-context minikube

minikube-kubeconfig:
    mkdir -p .kube
    kubectl --context=minikube config view --minify --flatten > .kube/minikube-config

dashboard-deploy: minikube-kubeconfig
    docker build -f services/dashboard/frontend.Dockerfile -t dashboard-frontend:local .
    docker build -f services/dashboard/backend.Dockerfile -t dashboard-backend:local .
    minikube image load dashboard-frontend:local dashboard-backend:local
    KUBECONFIG="$PWD/.kube/minikube-config" kubectl apply -f services/dashboard/kubernetes.yaml
    KUBECONFIG="$PWD/.kube/minikube-config" kubectl rollout restart deployment/dashboard-backend deployment/dashboard-frontend
    KUBECONFIG="$PWD/.kube/minikube-config" kubectl rollout status deployment/dashboard-backend deployment/dashboard-frontend --timeout=180s
    minikube service dashboard-frontend --url

apply:
    kubectl apply --recursive -f services/

[working-directory: "services/frontend"]
frontend-dev:
    npm run dev

[working-directory: "services/backend"]
backend-run:
    uv run uvicorn backend.server:app --reload --host 0.0.0.0 --port 8000
