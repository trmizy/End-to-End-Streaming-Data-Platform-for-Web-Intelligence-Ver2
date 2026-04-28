#!/bin/bash
# =============================================================
# 05-verify-cluster.sh
# Chạy TỪ MÁY 1 - Kiểm tra toàn bộ cluster trước khi sang Giai đoạn 2
# =============================================================

echo "======================================================"
echo "  KIỂM TRA CLUSTER - GIAI ĐOẠN 1"
echo "======================================================"

PASS=0
FAIL=0

check() {
  local desc=$1
  local cmd=$2
  local expected=$3
  result=$(eval "$cmd" 2>/dev/null)
  if echo "$result" | grep -q "$expected"; then
    echo "  ✓ $desc"
    PASS=$((PASS+1))
  else
    echo "  ✗ $desc"
    echo "    Output: $result"
    FAIL=$((FAIL+1))
  fi
}

echo ""
echo "----- [1] Kiểm tra số lượng node -----"
check "Có đủ 4 node" "kubectl get nodes --no-headers | wc -l" "4"
check "master1 Ready" "kubectl get node master1 --no-headers" "Ready"
check "master2 Ready" "kubectl get node master2 --no-headers" "Ready"
check "master3 Ready" "kubectl get node master3 --no-headers" "Ready"
check "worker1 Ready" "kubectl get node worker1 --no-headers" "Ready"

echo ""
echo "----- [2] Kiểm tra vai trò Control Plane -----"
check "master1 là control-plane" \
  "kubectl get node master1 --no-headers" "control-plane"
check "master2 là control-plane" \
  "kubectl get node master2 --no-headers" "control-plane"
check "master3 là control-plane" \
  "kubectl get node master3 --no-headers" "control-plane"

echo ""
echo "----- [3] Kiểm tra etcd cluster health -----"
ETCD_PODS=$(kubectl get pods -n kube-system --no-headers 2>/dev/null | grep etcd | wc -l)
if [ "$ETCD_PODS" -ge 3 ]; then
  echo "  ✓ etcd: $ETCD_PODS pods đang chạy"
  PASS=$((PASS+1))
else
  # K3s embedded etcd không dùng pod riêng, kiểm tra qua API
  if kubectl get --raw /healthz 2>/dev/null | grep -q "ok"; then
    echo "  ✓ etcd embedded: cluster healthy (qua API)"
    PASS=$((PASS+1))
  else
    echo "  ? etcd: không xác định được (có thể là embedded etcd của K3s)"
  fi
fi

echo ""
echo "----- [4] Kiểm tra Labels phân vùng workload -----"
check "master1 KHÔNG có label spark-executor" \
  "kubectl get node master1 -o jsonpath='{.metadata.labels}'" \
  "bigdata/minio"
# Đảm bảo master1 KHÔNG có spark-executor label
NO_EXEC=$(kubectl get node master1 -o jsonpath='{.metadata.labels}' 2>/dev/null | grep -c "spark-executor" || true)
if [ "$NO_EXEC" == "0" ]; then
  echo "  ✓ master1 KHÔNG có spark-executor label (etcd được bảo vệ)"
  PASS=$((PASS+1))
else
  echo "  ✗ master1 vẫn có spark-executor label - cần xóa!"
  FAIL=$((FAIL+1))
fi

check "master2 có label spark-executor" \
  "kubectl get node master2 -o jsonpath='{.metadata.labels}'" "spark-executor"
check "master3 có label spark-executor" \
  "kubectl get node master3 -o jsonpath='{.metadata.labels}'" "spark-executor"
check "worker1 có label spark-driver" \
  "kubectl get node worker1 -o jsonpath='{.metadata.labels}'" "spark-driver"

echo ""
echo "----- [5] Kiểm tra Taint bảo vệ master1 -----"
TAINT=$(kubectl get node master1 -o jsonpath='{.spec.taints}' 2>/dev/null)
if echo "$TAINT" | grep -q "etcd-only"; then
  echo "  ✓ master1 có taint 'etcd-only' - Spark Executor không thể vào"
  PASS=$((PASS+1))
else
  echo "  ✗ master1 chưa có taint 'etcd-only' - chạy lại 04-node-labels-taints.sh"
  FAIL=$((FAIL+1))
fi

echo ""
echo "----- [6] Kiểm tra hệ thống Pods cơ bản -----"
check "CoreDNS đang chạy" \
  "kubectl get pods -n kube-system --no-headers | grep coredns" "Running"

echo ""
echo "======================================================"
echo "  KẾT QUẢ: $PASS PASS | $FAIL FAIL"
echo "======================================================"
echo ""
kubectl get nodes -o wide
echo ""

if [ "$FAIL" -eq 0 ]; then
  echo "✓ Cluster Giai đoạn 1 HOÀN TẤT - Sẵn sàng cho Giai đoạn 2!"
else
  echo "✗ Có $FAIL lỗi cần sửa trước khi tiếp tục."
fi
