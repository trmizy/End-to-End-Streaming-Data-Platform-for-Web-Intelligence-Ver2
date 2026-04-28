#!/bin/bash
# =============================================================
# 03-label-nodes.sh
# Chạy trên control node sau khi các node đều Ready
# Dùng:
#   sudo bash 03-label-nodes.sh
# hoặc:
#   sudo bash 03-label-nodes.sh <CONTROL_NAME> <WORKER_NAME>
# =============================================================

set -e

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
if [ -f "$SCRIPT_DIR/config.env" ]; then
  source "$SCRIPT_DIR/config.env"
fi

CONTROL_NAME_VALUE="${1:-${CONTROL_NAME:-control1}}"
WORKER_NAME_VALUE="${2:-${WORKER_NAME:-worker1}}"
LABEL_KEY="${MINIO_LABEL_KEY:-bigdata/minio}"
LABEL_VALUE="${MINIO_LABEL_VALUE:-true}"

export KUBECONFIG=/etc/rancher/k3s/k3s.yaml

echo "======================================================"
echo "  GẮN LABEL CHO NODE"
echo "======================================================"

echo ""
echo "===== [1/3] Kiểm tra node ====="
kubectl get nodes -o wide

echo ""
echo "===== [2/3] Gắn label ====="
kubectl label node "${CONTROL_NAME_VALUE}" "${LABEL_KEY}=${LABEL_VALUE}" --overwrite
kubectl label node "${WORKER_NAME_VALUE}" "${LABEL_KEY}=${LABEL_VALUE}" --overwrite

echo ""
echo "===== [3/3] Kiểm tra lại label ====="
kubectl get nodes --show-labels | grep -E "NAME|${CONTROL_NAME_VALUE}|${WORKER_NAME_VALUE}"

echo ""
echo "======================================================"
echo "  HOÀN TẤT LABEL"
echo "======================================================"
