#!/bin/bash
# =============================================================
# 03-label-nodes.sh
# Chạy trên control node sau khi 2 node đều Ready
# Gắn label cho MinIO và cho phép MinIO chạy trên control-plane
# =============================================================

set -e

export KUBECONFIG=/etc/rancher/k3s/k3s.yaml

echo "======================================================"
echo "  GẮN LABEL CHO 2 NODE"
echo "======================================================"

echo ""
echo "===== [1/3] Kiểm tra node ====="
kubectl get nodes -o wide

echo ""
echo "===== [2/3] Gắn label ====="
kubectl label node control1 bigdata/minio=true --overwrite
kubectl label node worker1 bigdata/minio=true --overwrite

echo ""
echo "===== [3/3] Kiểm tra lại label ====="
kubectl get nodes --show-labels | grep -E "NAME|control1|worker1"

echo ""
echo "======================================================"
echo "  HOÀN TẤT LABEL"
echo "  Tiếp theo: kubectl apply -f minio-2node.yaml"
echo "======================================================"
