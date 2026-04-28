#!/bin/bash
# =============================================================
# install-spark-operator.sh
# Cài spark-operator qua Helm (chạy từ Máy 1)
# spark-operator giúp quản lý SparkApplication như K8s resource
# =============================================================

set -e

echo "======================================================"
echo "  CÀI SPARK OPERATOR - Giai đoạn 3"
echo "======================================================"

echo ""
echo "===== [1/4] Kiểm tra Helm ====="
if ! command -v helm &>/dev/null; then
  echo "Helm chưa có, đang cài..."
  curl https://raw.githubusercontent.com/helm/helm/main/scripts/get-helm-3 | bash
fi
echo "✓ Helm: $(helm version --short)"

echo ""
echo "===== [2/4] Thêm Helm repo spark-operator ====="
helm repo add spark-operator https://kubeflow.github.io/spark-operator
helm repo update
echo "✓ Repo đã thêm."

echo ""
echo "===== [3/4] Cài spark-operator vào namespace bigdata ====="
helm install spark-operator spark-operator/spark-operator \
  --namespace bigdata \
  --create-namespace \
  --set webhook.enable=true \
  --set sparkJobNamespace=bigdata \
  --set controller.workers=2 \
  --set resources.requests.memory="256Mi" \
  --set resources.requests.cpu="100m" \
  --set resources.limits.memory="512Mi" \
  --set resources.limits.cpu="500m" \
  --wait --timeout=120s

echo ""
echo "===== [4/4] Tạo thư mục checkpoint trên MinIO ====="
echo "Chờ MinIO sẵn sàng để tạo bucket và thư mục checkpoint..."

# Dùng MinIO Client (mc) qua pod tạm để tạo bucket
kubectl run minio-setup --rm -i --restart=Never \
  --namespace bigdata \
  --image=minio/mc:latest \
  -- sh -c "
    mc alias set myminio http://minio.bigdata.svc.cluster.local:9000 minioadmin Bigdata@MinIO2025
    mc mb --ignore-existing myminio/spark-data
    mc mb --ignore-existing myminio/spark-checkpoints
    echo 'Đã tạo buckets: spark-data, spark-checkpoints'
  " 2>/dev/null || echo "Lưu ý: MinIO chưa sẵn sàng, tạo bucket sau khi MinIO healthy."

echo ""
kubectl get pods -n bigdata | grep spark-operator
echo ""
echo "======================================================"
echo "  SPARK OPERATOR HOÀN TẤT"
echo "  → Tiếp theo: Giai đoạn 4 - Viết Crawler và SparkApplication"
echo "======================================================"
