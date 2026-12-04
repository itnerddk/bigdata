context:
    kubectl config use-context bd-gr-01-context

apply:
    kubectl apply --recursive -f services/
