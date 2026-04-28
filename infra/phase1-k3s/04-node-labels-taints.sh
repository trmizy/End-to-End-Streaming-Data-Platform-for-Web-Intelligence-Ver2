#!/bin/bash
# =============================================================
# 04-node-labels-taints.sh
# Chạy TỪ MÁY 1 sau khi toàn bộ 4 node đã Ready
# Gắn nhãn và taint để phân vùng workload theo kiến trúc đề xuất:
#   Máy 1: control-plane + etcd + MinIO + Redpanda + PostgreSQL Replica
#   Máy 2,3: control-plane + MinIO + Redpanda + Spark Executor
#   Máy 4: worker + MinIO + Spark Driver + PostgreSQL Primary + Crawler + Spark Executor
# =============================================================

set -e

echo "===== Kiểm tra cluster trước khi gắn nhãn ====="
kubectl get nodes -o wide
echo ""

# Chờ tất cả node Ready
echo "Kiểm tra tất cả node Ready..."
for NODE in master1 master2 master3 worker1; do
  for i in {1..20}; do
    STATUS=$(kubectl get node "$NODE" --no-headers 2>/dev/null | awk '{print $2}')
    if [ "$STATUS" == "Ready" ]; then
      echo "  ✓ $NODE: Ready"
      break
    fi
    if [ $i -eq 20 ]; then
      echo "  ✗ $NODE chưa Ready sau 100 giây. Kiểm tra lại."
      exit 1
    fi
    sleep 5
  done
done

echo ""
echo "===== [1/4] Gắn nhãn vai trò cho tất cả node ====="

# Labels vai trò chung
kubectl label node master1 node-role=control-plane --overwrite
kubectl label node master2 node-role=control-plane --overwrite
kubectl label node master3 node-role=control-plane --overwrite
kubectl label node worker1 node-role=worker --overwrite

echo "✓ Labels vai trò đã gắn."

echo ""
echo "===== [2/4] Gắn nhãn cho workload cụ thể ====="

# Labels cho MinIO (chạy trên TẤT CẢ 4 máy - 4 nodes × 2 drives = 8 drives)
kubectl label node master1 bigdata/minio=true --overwrite
kubectl label node master2 bigdata/minio=true --overwrite
kubectl label node master3 bigdata/minio=true --overwrite
kubectl label node worker1 bigdata/minio=true --overwrite

# Labels cho Redpanda (chạy trên Máy 1,2,3)
kubectl label node master1 bigdata/redpanda=true --overwrite
kubectl label node master2 bigdata/redpanda=true --overwrite
kubectl label node master3 bigdata/redpanda=true --overwrite

# Labels cho Spark Executor (chỉ Máy 2,3,4 - KHÔNG gắn cho Máy 1)
kubectl label node master2 bigdata/spark-executor=true --overwrite
kubectl label node master3 bigdata/spark-executor=true --overwrite
kubectl label node worker1 bigdata/spark-executor=true --overwrite

# Labels cho Spark Driver (chỉ Máy 4)
kubectl label node worker1 bigdata/spark-driver=true --overwrite

# Labels cho PostgreSQL (Primary: Máy 4, Replica: Máy 1)
kubectl label node worker1 bigdata/postgresql=true --overwrite
kubectl label node master1 bigdata/postgresql=true --overwrite

# Labels cho Crawler (chỉ Máy 4)
kubectl label node worker1 bigdata/crawler=true --overwrite

echo "✓ Labels workload đã gắn."

echo ""
echo "===== [3/4] Thêm Taint cho Máy 1 (bảo vệ etcd) ====="
# Taint này ngăn Spark Executor bị schedule lên Máy 1
# Chỉ Pod nào có toleration mới được chạy trên Máy 1
kubectl taint node master1 bigdata/etcd-only=true:NoSchedule --overwrite

echo "✓ Taint 'bigdata/etcd-only=true:NoSchedule' đã thêm vào master1."
echo "  → Spark Executor sẽ KHÔNG bao giờ chạy trên Máy 1."

echo ""
echo "===== [4/4] Cho phép schedule workload lên Control Plane ====="
# K3s mặc định không taint control-plane, nhưng đảm bảo MinIO/Redpanda
# có thể chạy trên Máy 1,2,3 (đã được handle bằng label selector)
echo "✓ Control plane nodes sẵn sàng nhận workload có label phù hợp."

echo ""
echo "======================================================"
echo "Tổng kết phân vùng:"
kubectl get nodes --show-labels | grep -E "NAME|master|worker"
echo ""
echo "Labels chi tiết:"
for NODE in master1 master2 master3 worker1; do
  echo ""
  echo "--- $NODE ---"
  kubectl get node "$NODE" -o jsonpath='{.metadata.labels}' | tr ',' '\n' | grep bigdata
done
echo ""
echo "======================================================"
echo "✓ Giai đoạn 1 hoàn tất! Tiếp theo: Giai đoạn 2 (Storage & Message Queue)."
echo "======================================================"
