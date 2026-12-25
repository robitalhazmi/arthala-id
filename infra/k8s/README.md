# Arthala ID — Kubernetes (Helm & k3s) Showcase (`infra/k8s/`)

Enterprise Kubernetes packaging for **Arthala ID** (*by Robit Al Hazmi*), deploying the exact same non-root Python 3.12 containers (`apps/api/Dockerfile` & `apps/worker/Dockerfile`) running live on Coolify — upgraded with Kubernetes autoscaling, namespace quotas, and disruption budgets.

## Architectural Highlights

| Resource | Configuration | Engineering Rationale |
|---|---|---|
| **Namespace Security & Quotas** | `ResourceQuota` (`2 CPU / 1536Mi` req, `4 CPU / 3072Mi` lim, `12 pods`) + `LimitRange` + `restricted` Pod Security Standard | Prevents noisy-neighbor OOMs in multi-tenant k3s/EKS clusters. |
| **`arthala-api` Deployment + HPA + PDB** | UID `10001`, `--workers 1`, `256Mi–450Mi` RAM, HPA `1 → 5` pods (`70% CPU` / `80% RAM`), `PodDisruptionBudget` (`minAvailable: 1`), Traefik TLS Ingress | Loads LightGBM+SHAP once per pod; zero-downtime rolling updates (`maxUnavailable: 0`). |
| **`arthala-worker` Deployment + HPA** | UID `10001`, `96Mi–250Mi` RAM, HPA `1 → 2` pods (`75% CPU` / `80% RAM`), `:9101/metrics` probes | `maxReplicas: 2` matches our 2-partition Kafka topics so no consumer pod ever sits idle. |

## Deploy with Helm

```bash
# 1. Create the runtime secret out-of-band (never commit secrets to Git)
kubectl create namespace arthala-id
kubectl -n arthala-id create secret generic arthala-prod-secrets \
  --from-env-file=.env.prod

# 2. Lint, render, and install via Helm v3
helm lint infra/k8s/helm/arthala-id
helm template arthala infra/k8s/helm/arthala-id -n arthala-id
helm upgrade --install arthala infra/k8s/helm/arthala-id -n arthala-id
```

## Deploy with k3s / Kustomize

```bash
kubectl apply -k infra/k8s/k3s/
kubectl -n arthala-id get deploy,hpa,pdb,resourcequota
```
