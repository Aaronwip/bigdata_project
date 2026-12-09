#!/usr/bin/env bash
# Helper to execute k8s/ingest-job.yaml inside Onyxia (vscode-pyspark terminal)
# and print evidence-ready logs with Onyxia namespace + UTC timestamp.
set -euo pipefail

export LAB_BUCKET_NAME="${KUBERNETES_NAMESPACE}"
export S3_ENDPOINT_URL="$(aws configure get endpoint_url --profile default || echo "https://${AWS_S3_ENDPOINT}")"
export AWS_DEFAULT_REGION="$(aws configure get region --profile default || echo "us-east-1")"

echo "NS=${KUBERNETES_NAMESPACE} | UTC=$(date -u '+%Y-%m-%d %H:%M:%S')"

# Clean up any previous run for idempotency
kubectl delete job f1-ingest-bronze --ignore-not-found
kubectl delete configmap f1-ingest-script f1-s3-config --ignore-not-found
kubectl delete secret f1-s3-credentials --ignore-not-found

# 1. Mount only the Python downloader script (<8 KB, well below 1 MiB ConfigMap limit)
kubectl create configmap f1-ingest-script \
  --from-file=download_and_verify.py=src/ingest/download_and_verify.py

# 2. Non-sensitive S3 endpoint & bucket configuration
kubectl create configmap f1-s3-config \
  --from-literal=AWS_ENDPOINT_URL="${S3_ENDPOINT_URL}" \
  --from-literal=AWS_DEFAULT_REGION="${AWS_DEFAULT_REGION}" \
  --from-literal=LAB_BUCKET_NAME="${LAB_BUCKET_NAME}"

# 3. Temporary STS credentials in a Kubernetes Secret (never printed or committed)
aws configure export-credentials --profile default --format env-no-export \
  | grep -E '^AWS_(ACCESS_KEY_ID|SECRET_ACCESS_KEY|SESSION_TOKEN)=' > /tmp/f1_s3.env
kubectl create secret generic f1-s3-credentials --from-env-file=/tmp/f1_s3.env
rm -f /tmp/f1_s3.env

# 4. Run the Job and stream both initContainer and main container logs
kubectl apply -f k8s/ingest-job.yaml
kubectl wait --for=condition=complete job/f1-ingest-bronze --timeout=180s

echo "--- InitContainer (download-and-verify) logs ---"
kubectl logs job/f1-ingest-bronze -c download-and-verify
echo "--- Main container (upload-to-s3) logs ---"
kubectl logs job/f1-ingest-bronze -c upload-to-s3

# 5. Cleanup temporary K8s Secret & ConfigMaps (S3 objects remain in Bronze)
kubectl delete secret f1-s3-credentials
kubectl delete configmap f1-ingest-script f1-s3-config
echo "DONE | NS=${KUBERNETES_NAMESPACE} | UTC=$(date -u '+%Y-%m-%d %H:%M:%S')"
