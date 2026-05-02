#!/bin/bash
# =============================================================
# 03-label-nodes.sh
# Chạy trên control1 sau khi tất cả nodes đã join
# =============================================================

set -e

echo "===== Label nodes ====="
kubectl label node control1 spark-role=driver  --overwrite
kubectl label node worker1  spark-role=worker  --overwrite
kubectl label node worker2  spark-role=worker  --overwrite
kubectl label node worker3  spark-role=worker  --overwrite

echo ""
echo "===== Kết quả ====="
kubectl get nodes -o wide
kubectl get nodes --show-labels | grep spark-role
