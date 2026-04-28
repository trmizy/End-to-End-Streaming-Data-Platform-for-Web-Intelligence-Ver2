#!/bin/bash
# =============================================================
# apply-all.sh  -  Chạy từ Máy 1
# Triển khai toàn bộ Giai đoạn 2 theo đúng thứ tự
# =============================================================

set -e

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"

wait_for_pods() {
  local label=$1
  local count=$2
  local ns="bigdata"
  echo "  Chờ $count pod(s) với label '$label' Running..."
  for i in {1..60}; do
    READY=$(kubectl get pods -n $ns -l "$label" --no-headers 2>/dev/null \
      | grep -c "Running" || true)
    if [ "$READY" -ge "$count" ]; then
      echo "  ✓ $READY/$count pod(s) Running"
      return 0
    fi
    echo "    ($i/60) Hiện có $READY/$count Running..."
    sleep 10
  done
  echo "  ✗ Timeout chờ pods. Kiểm tra: kubectl get pods -n bigdata"
  return 1
}

echo "======================================================"
echo "  TRIỂN KHAI GIAI ĐOẠN 2 - STORAGE & MESSAGE QUEUE"
echo "======================================================"

echo ""
echo "--- [1/5] Namespace và Credentials ---"
kubectl apply -f "$SCRIPT_DIR/00-namespace.yaml"
echo "✓ Namespace 'bigdata' và Secret đã tạo."

echo ""
echo "--- [2/5] MinIO Distributed ---"
kubectl apply -f "$SCRIPT_DIR/minio/minio.yaml"
wait_for_pods "app=minio" 4
echo "✓ MinIO: 4/4 pods Running"
echo "  Console UI: http://<any-node-ip>:30901"

echo ""
echo "--- [3/5] Redpanda Cluster ---"
kubectl apply -f "$SCRIPT_DIR/redpanda/redpanda.yaml"
wait_for_pods "app=redpanda" 3
echo "✓ Redpanda: 3/3 brokers Running"

echo ""
echo "--- [4/5] Tạo topic crawler_data ---"
kubectl apply -f "$SCRIPT_DIR/redpanda/create-topic-job.yaml"
echo "  Chờ Job tạo topic hoàn tất..."
kubectl wait --for=condition=complete \
  job/create-crawler-topic \
  -n bigdata \
  --timeout=120s
echo "✓ Topic 'crawler_data' đã tạo (3 partitions, replication 3)"
echo "  Console UI: http://<any-node-ip>:30800"

echo ""
echo "--- [5/5] PostgreSQL HA (CloudNativePG) ---"
bash "$SCRIPT_DIR/postgresql/install-cnpg.sh"
kubectl apply -f "$SCRIPT_DIR/postgresql/postgresql.yaml"
echo "  Chờ PostgreSQL cluster khởi động (Primary + Replica)..."
for i in {1..60}; do
  READY=$(kubectl get cluster postgresql -n bigdata \
    -o jsonpath='{.status.readyInstances}' 2>/dev/null || echo "0")
  if [ "$READY" -ge "1" ]; then
    echo "  ✓ PostgreSQL Primary Ready (${READY}/2 instances)"
    break
  fi
  echo "    ($i/60) Chờ PostgreSQL cluster..."
  sleep 10
done
echo "  Kết nối từ Máy 5: <any-node-ip>:30432"

echo ""
echo "======================================================"
echo "  TỔNG KẾT GIAI ĐOẠN 2"
echo ""
kubectl get pods -n bigdata -o wide
echo ""
echo "  Ports truy cập từ bên ngoài:"
echo "  MinIO Console:    http://<node-ip>:30901  (admin/Bigdata@MinIO2025)"
echo "  MinIO API:        http://<node-ip>:30900"
echo "  Redpanda Console: http://<node-ip>:30800"
echo "  PostgreSQL:       <node-ip>:30432         (bigdata/Bigdata@PG2025)"
echo ""
echo "  → Tiếp theo: bash ../phase3-spark/spark-operator/install-spark-operator.sh"
echo "======================================================"
