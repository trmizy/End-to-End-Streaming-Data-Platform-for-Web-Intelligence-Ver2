#!/bin/bash
# =============================================================
# 03-label-nodes.sh
# Chạy trên control node sau khi worker3 đã Ready
# Gắn label cho 3 worker để chạy MinIO
# Control node không chạy MinIO
# =============================================================

set -e

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
if [ -f "$SCRIPT_DIR/config.env" ]; then
  source "$SCRIPT_DIR/config.env"
fi

CONTROL_NAME_VALUE="${CONTROL_NAME:-control1}"
WORKER1_NAME_VALUE="${WORKER1_NAME:-worker1}"
WORKER2_NAME_VALUE="${WORKER2_NAME:-worker2}"
WORKER3_NAME_VALUE="${WORKER3_NAME:-worker3}"

LABEL_KEY="${MINIO_LABEL_KEY:-bigdata/minio}"
LABEL_VALUE="${MINIO_LABEL_VALUE:-true}"

export KUBECONFIG=/etc/rancher/k3s/k3s.yaml

echo "======================================================"
echo "  GẮN LABEL CHO MÔ HÌNH 1 CONTROL + 3 WORKER"
echo "======================================================"

echo ""
echo "===== [1/4] Kiểm tra node ====="
kubectl get nodes -o wide

echo ""
echo "===== [2/4] Gỡ label MinIO khỏi control nếu có ====="
kubectl label node "${CONTROL_NAME_VALUE}" "${LABEL_KEY}-" >/dev/null 2>&1 || true
echo "✓ Control node không mang label MinIO."

echo ""
echo "===== [3/4] Gắn label MinIO cho 3 worker ====="
kubectl label node "${WORKER1_NAME_VALUE}" "${LABEL_KEY}=${LABEL_VALUE}" --overwrite
kubectl label node "${WORKER2_NAME_VALUE}" "${LABEL_KEY}=${LABEL_VALUE}" --overwrite
kubectl label node "${WORKER3_NAME_VALUE}" "${LABEL_KEY}=${LABEL_VALUE}" --overwrite

echo ""
echo "===== [4/4] Kiểm tra lại label ====="
kubectl get nodes --show-labels | grep -E "NAME|${CONTROL_NAME_VALUE}|${WORKER1_NAME_VALUE}|${WORKER2_NAME_VALUE}|${WORKER3_NAME_VALUE}"

echo ""
echo "======================================================"
echo "  HOÀN TẤT LABEL"
echo "======================================================"
