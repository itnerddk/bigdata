context:
    kubectl config use-context bd-gr-01-context

apply:
    kubectl apply --recursive -f services/

[working-directory: "services/frontend"]
frontend-dev:
    npm run dev

[working-directory: "services/backend"]
backend-run:
    uv run uvicorn backend.server:app --reload --host 0.0.0.0 --port 8000
