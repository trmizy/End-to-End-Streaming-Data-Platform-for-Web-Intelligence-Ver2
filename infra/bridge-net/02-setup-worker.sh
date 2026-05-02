#!/bin/bash
# =============================================================
# 02-setup-worker.sh  — Bridge Network (KHÔNG dùng Tailscale)
# Chạy trên worker1 / worker2 / worker3
# Dùng: sudo bash 02-setup-worker.sh <worker-name>
# VD:   sudo bash 02-setup-worker.sh worker1
#       sudo bash 02-setup-worker.sh worker2
#       sudo bash 02-setup-worker.sh worker3
# =============================================================

set -e

BRIDGE_IFACE="enp0s3"
CONTROL_IP="192.168.137.10"
K3S_TOKEN="BigdataCluster@2026"
NODE_NAME="${1:-}"

if [ -z "$NODE_NAME" ]; then
  echo "Cách dùng: sudo bash 02-setup-worker.sh <worker-name>"
  echo "VD: sudo bash 02-setup-worker.sh worker1"
  exit 1
fi

# Lấy IP từ bridge interface
WORKER_IP=$(ip -4 addr show "$BRIDGE_IFACE" | grep -oP '(?<=inet\s)\d+(\.\d+){3}')

if [ -z "$WORKER_IP" ]; then
  echo "✗ Không tìm thấy IP trên interface $BRIDGE_IFACE"
  exit 1
fi

echo "======================================================"
echo "  CÀI K3s AGENT (Bridge Network)"
echo "  Node:      $NODE_NAME"
echo "  Interface: $BRIDGE_IFACE"
echo "  Worker IP: $WORKER_IP"
echo "  Control:   $CONTROL_IP:6443"
echo "======================================================"

echo ""
echo "===== [1/3] Kiểm tra kết nối tới control node ====="
HTTP_CODE=$(curl -sk --max-time 8 -o /dev/null -w "%{http_code}" "https://${CONTROL_IP}:6443/readyz")
if [ "$HTTP_CODE" = "200" ] || [ "$HTTP_CODE" = "401" ]; then
  echo "✓ Kết nối tới control node OK (HTTP $HTTP_CODE)."
else
  echo "✗ Không kết nối được tới https://${CONTROL_IP}:6443 (HTTP $HTTP_CODE)"
  echo "  Kiểm tra: control1 đã cài K3s xong chưa?"
  echo "  Test: ping ${CONTROL_IP}"
  exit 1
fi

echo ""
echo "===== [2/3] Cài K3s agent ====="
curl -sfL https://get.k3s.io | \
  K3S_URL="https://${CONTROL_IP}:6443" \
  K3S_TOKEN="${K3S_TOKEN}" \
  sh -s - agent \
    --node-name "${NODE_NAME}" \
    --node-ip "${WORKER_IP}" \
    --flannel-iface "${BRIDGE_IFACE}"

echo ""
echo "===== [3/3] Hoàn tất ====="
echo "✓ ${NODE_NAME} (${WORKER_IP}) đã join cluster."
echo "  Kiểm tra trên control1: kubectl get nodes -o wide"
echo "======================================================"
