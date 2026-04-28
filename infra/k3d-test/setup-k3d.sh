#!/bin/bash
# =============================================================
# setup-k3d.sh - Tạo cluster k3d giả lập 4 máy cho môi trường test
# Yêu cầu: Docker Desktop đang chạy
# Cách dùng: bash setup-k3d.sh
# =============================================================
set -e

CLUSTER_NAME="bigdata-test"

echo "======================================================"
echo "  SETUP K3D CLUSTER - TEST ENVIRONMENT"
echo "======================================================"

# --- Kiểm tra Docker ---
echo ""
echo "===== [1/4] Kiểm tra môi trường ====="
if ! docker info &>/dev/null; then
  echo "✗ Docker chưa chạy. Hãy mở Docker Desktop trước."
  exit 1
fi
echo "✓ Docker đang chạy."

if ! command -v k3d &>/dev/null; then
  echo "✗ k3d chưa cài. Chạy: winget install k3d  (hoặc xem hd ở dưới)"
  exit 1
fi
echo "✓ k3d: $(k3d version | head -1)"

if ! command -v kubectl &>/dev/null; then
  echo "✗ kubectl chưa có (thường đi kèm Docker Desktop)."
  exit 1
fi
echo "✓ kubectl: $(kubectl version --client --short 2>/dev/null)"

# --- Xóa cluster cũ nếu có ---
echo ""
echo "===== [2/4] Tạo cluster k3d (1 server + 3 agents) ====="
if k3d cluster list | grep -q "$CLUSTER_NAME"; then
  echo "Cluster '$CLUSTER_NAME' đã tồn tại. Xóa và tạo lại..."
  k3d cluster delete "$CLUSTER_NAME"
fi

k3d cluster create "$CLUSTER_NAME" \
  --agents 3 \
  --k3s-arg "--disable=traefik@server:0" \
  -p "30900:30900@loadbalancer" \
  -p "30901:30901@loadbalancer" \
  -p "30800:30800@loadbalancer" \
  -p "30432:30432@loadbalancer"

echo "✓ Cluster đã tạo."

# --- Gắn labels giả lập 4 máy vật lý ---
echo ""
echo "===== [3/4] Gắn labels giả lập kiến trúc 4 máy ====="

# Chờ nodes Ready
echo "Chờ tất cả nodes Ready..."
kubectl wait --for=condition=Ready nodes --all --timeout=60s

# server-0 = master1: etcd + MinIO + Redpanda (KHÔNG Executor)
kubectl label node k3d-${CLUSTER_NAME}-server-0 \
  bigdata/minio=true bigdata/redpanda=true \
  node-role=control-plane --overwrite

# agent-0 = master2: MinIO + Redpanda + Executor
kubectl label node k3d-${CLUSTER_NAME}-agent-0 \
  bigdata/minio=true bigdata/redpanda=true \
  bigdata/spark-executor=true \
  node-role=control-plane --overwrite

# agent-1 = master3: MinIO + Redpanda + Executor
kubectl label node k3d-${CLUSTER_NAME}-agent-1 \
  bigdata/minio=true bigdata/redpanda=true \
  bigdata/spark-executor=true \
  node-role=control-plane --overwrite

# agent-2 = worker1: PostgreSQL + Driver + Crawler + Executor
kubectl label node k3d-${CLUSTER_NAME}-agent-2 \
  bigdata/postgresql=true bigdata/crawler=true \
  bigdata/spark-driver=true bigdata/spark-executor=true \
  node-role=worker --overwrite

echo "✓ Labels đã gắn."

echo ""
echo "===== [4/4] Kết quả ====="
kubectl get nodes --show-labels | grep -E "NAME|k3d"

echo ""
echo "======================================================"
echo "  CLUSTER SẴN SÀNG"
echo "  → Tiếp theo: bash apply-test.sh"
echo "======================================================"
