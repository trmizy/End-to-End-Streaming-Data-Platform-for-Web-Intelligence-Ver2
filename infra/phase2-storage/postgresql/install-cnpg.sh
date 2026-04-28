#!/bin/bash
# =============================================================
# install-cnpg.sh
# Cài CloudNativePG operator - chạy 1 lần từ Máy 1
# CloudNativePG quản lý PostgreSQL HA (Primary + Replica tự động failover)
# =============================================================

set -e

CNPG_VERSION="1.23.3"

echo "======================================================"
echo "  CÀI CLOUDNATIVEPG OPERATOR v${CNPG_VERSION}"
echo "======================================================"

echo ""
echo "===== [1/2] Apply operator manifest ====="
kubectl apply -f \
  "https://raw.githubusercontent.com/cloudnative-pg/cloudnative-pg/release-1.23/releases/cnpg-${CNPG_VERSION}.yaml"

echo ""
echo "===== [2/2] Chờ operator Running ====="
kubectl rollout status deployment/cnpg-controller-manager \
  -n cnpg-system \
  --timeout=120s

echo ""
echo "✓ CloudNativePG operator đã sẵn sàng."
kubectl get pods -n cnpg-system
echo "======================================================"
