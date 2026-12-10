#!/usr/bin/env bash
# Lightweight Onyxia Bronze ingestion runner:
# 1. Tries running the ultra-light 128Mi Kubernetes Job (k8s/ingest-job.yaml).
# 2. If the namespace ResourceQuota (e.g., 2000Mi fully used by vscode-pyspark)
#    prevents scheduling a second pod within 60s, logs the exact K8s quota reason
#    and automatically falls back to low-memory in-pod Python S3 upload (<40 MiB RAM).
set -euo pipefail

export LAB_BUCKET_NAME="${KUBERNETES_NAMESPACE}"
export AWS_DEFAULT_REGION="${AWS_DEFAULT_REGION:-us-east-1}"

# Resolve S3 endpoint URL from env vars OR ~/.aws/config [default]
if [[ -n "${S3_ENDPOINT_URL:-}" ]]; then
  ENDPOINT="$S3_ENDPOINT_URL"
elif [[ -n "${AWS_ENDPOINT_URL:-}" ]]; then
  ENDPOINT="$AWS_ENDPOINT_URL"
elif [[ -n "${AWS_S3_ENDPOINT:-}" ]]; then
  ENDPOINT="https://${AWS_S3_ENDPOINT#https://}"
else
  ENDPOINT="$(aws configure get endpoint_url --profile default 2>/dev/null || echo "https://s3.seaweedfs.adm.adaltas.cloud")"
fi
export S3_ENDPOINT_URL="$ENDPOINT"
export AWS_ENDPOINT_URL="$ENDPOINT"

echo "NS=${KUBERNETES_NAMESPACE} | Endpoint=${S3_ENDPOINT_URL} | UTC=$(date -u '+%Y-%m-%d %H:%M:%S')"

cleanup_k8s() {
  kubectl delete job f1-ingest-bronze --ignore-not-found >/dev/null 2>&1 || true
  kubectl delete secret f1-s3-credentials --ignore-not-found >/dev/null 2>&1 || true
  kubectl delete configmap f1-ingest-script f1-s3-config --ignore-not-found >/dev/null 2>&1 || true
}

cleanup_k8s

# Prepare Secret from AWS_* env vars first, or fallback to AWS CLI default profile
rm -f /tmp/f1_s3.env
if [[ -n "${AWS_ACCESS_KEY_ID:-}" && -n "${AWS_SECRET_ACCESS_KEY:-}" ]]; then
  {
    printf 'AWS_ACCESS_KEY_ID=%s\n' "${AWS_ACCESS_KEY_ID}"
    printf 'AWS_SECRET_ACCESS_KEY=%s\n' "${AWS_SECRET_ACCESS_KEY}"
    if [[ -n "${AWS_SESSION_TOKEN:-}" ]]; then
      printf 'AWS_SESSION_TOKEN=%s\n' "${AWS_SESSION_TOKEN}"
    fi
  } > /tmp/f1_s3.env
else
  aws configure export-credentials --profile default --format env-no-export \
    | grep -E '^AWS_(ACCESS_KEY_ID|SECRET_ACCESS_KEY|SESSION_TOKEN)=' > /tmp/f1_s3.env
fi

kubectl create configmap f1-ingest-script \
  --from-file=download_and_verify.py=src/ingest/download_and_verify.py
kubectl create configmap f1-s3-config \
  --from-literal=AWS_ENDPOINT_URL="${S3_ENDPOINT_URL}" \
  --from-literal=AWS_DEFAULT_REGION="${AWS_DEFAULT_REGION}" \
  --from-literal=LAB_BUCKET_NAME="${LAB_BUCKET_NAME}"
kubectl create secret generic f1-s3-credentials --from-env-file=/tmp/f1_s3.env
rm -f /tmp/f1_s3.env

kubectl apply -f k8s/ingest-job.yaml

if kubectl wait --for=condition=complete job/f1-ingest-bronze --timeout=75s; then
  echo "--- K8s Job (ingest-bronze) logs ---"
  kubectl logs job/f1-ingest-bronze
  cleanup_k8s
else
  echo "[WARN] K8s Job did not complete within 75s (likely namespace ResourceQuota limit)."
  kubectl get pods -l job-name=f1-ingest-bronze -o wide || true
  kubectl describe pod -l job-name=f1-ingest-bronze | tail -n 15 || true
  kubectl get resourcequota || true
  cleanup_k8s
  echo ""
  echo "[FALLBACK] Running low-memory in-pod Bronze download & S3 upload (<40 MiB RAM)..."
  uv run python src/ingest/download_and_verify.py --out-dir data/raw
  uv run python src/ingest/upload_s3.py --mode s3 --raw-dir data/raw
fi

echo "DONE | NS=${KUBERNETES_NAMESPACE} | UTC=$(date -u '+%Y-%m-%d %H:%M:%S')"
