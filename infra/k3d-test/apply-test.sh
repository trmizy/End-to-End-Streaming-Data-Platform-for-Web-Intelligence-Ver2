#!/bin/bash
# =============================================================
# apply-test.sh - Deploy toàn bộ hạ tầng lên k3d cluster
# Chạy SAU khi setup-k3d.sh đã xong
# Cách dùng: bash apply-test.sh
# =============================================================
set -e

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
ROOT_DIR="$(cd "$SCRIPT_DIR/../.." && pwd)"

wait_pods() {
  local label=$1 count=$2
  echo "  Chờ $count pod(s) [$label] Running..."
  for i in $(seq 1 60); do
    READY=$(kubectl get pods -n bigdata -l "$label" --no-headers 2>/dev/null \
      | grep -c "Running" || true)
    [ "$READY" -ge "$count" ] && { echo "  ✓ $READY/$count Running"; return 0; }
    echo "    ($i/60) $READY/$count Running..."
    sleep 5
  done
  echo "  ✗ Timeout. Kiểm tra: kubectl get pods -n bigdata"
  return 1
}

echo "======================================================"
echo "  DEPLOY HẠ TẦNG - K3D TEST ENVIRONMENT"
echo "======================================================"

echo ""
echo "--- [1/6] Namespace + Credentials ---"
kubectl apply -f "$ROOT_DIR/infra/phase2-storage/00-namespace.yaml"
echo "✓ Namespace 'bigdata' và Secret đã tạo."

echo ""
echo "--- [2/6] Spark RBAC ---"
kubectl apply -f "$ROOT_DIR/infra/phase3-spark/rbac/spark-rbac.yaml"
echo "✓ Spark ServiceAccount và RBAC đã tạo."

echo ""
echo "--- [3/6] MinIO (test config - 256Mi/pod) ---"
kubectl apply -f "$SCRIPT_DIR/minio-test.yaml"
wait_pods "app=minio" 3
echo "✓ MinIO 3/3 pods Running"

echo ""
echo "--- [4/6] Redpanda (test config - 512Mi/pod) ---"
kubectl apply -f "$SCRIPT_DIR/redpanda-test.yaml"
wait_pods "app=redpanda" 3
echo "✓ Redpanda 3/3 brokers Running"

echo ""
echo "--- [5/6] Tạo topic crawler_data ---"
kubectl apply -f "$ROOT_DIR/infra/phase2-storage/redpanda/create-topic-job.yaml"
echo "  Chờ Job tạo topic..."
kubectl wait --for=condition=complete job/create-crawler-topic \
  -n bigdata --timeout=120s 2>/dev/null && echo "✓ Topic 'crawler_data' đã tạo." \
  || echo "⚠ Job chưa xong, kiểm tra: kubectl logs -n bigdata job/create-crawler-topic"

echo ""
echo "--- [6/6] PostgreSQL (test config - 256Mi) ---"
kubectl apply -f "$SCRIPT_DIR/postgresql-test.yaml"
wait_pods "app=postgresql" 1
echo "✓ PostgreSQL Running"

echo ""
echo "--- Tạo schema PostgreSQL ---"
kubectl apply -f "$ROOT_DIR/infra/phase4-pipeline/spark-job/init-db-job.yaml"
kubectl wait --for=condition=complete job/init-postgres-schema \
  -n bigdata --timeout=60s 2>/dev/null && echo "✓ Schema crawler_data đã tạo." \
  || echo "⚠ Schema job chưa xong."

echo ""
echo "======================================================"
echo "  TỔNG KẾT"
echo ""
kubectl get pods -n bigdata -o wide
echo ""
echo "  Truy cập UI (mở trình duyệt):"
echo "  MinIO Console:    http://localhost:30901"
echo "  MinIO API:        http://localhost:30900"
echo "  Redpanda Console: http://localhost:30800"
echo "  PostgreSQL port:  localhost:30432"
echo ""
echo "  Xem logs:"
echo "  kubectl logs -n bigdata -l app=redpanda -f"
echo "  kubectl logs -n bigdata -l app=minio -f"
echo ""
echo "  Dọn dẹp khi xong:"
echo "  k3d cluster delete bigdata-test"
echo "======================================================"
