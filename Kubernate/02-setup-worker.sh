#!/bin/bash
# =============================================================
# 02-setup-worker.sh
# Chạy trên máy worker
# Dùng:
#   sudo bash 02-setup-worker.sh <CONTROL_TS_IP> <WORKER_TS_IP> <K3S_TOKEN>
# Ví dụ:
#   sudo bash 02-setup-worker.sh 100.100.100.10 100.100.100.11 BigdataCluster@2026
# =============================================================

set -e

CONTROL_IP="$1"
WORKER_IP="$2"
K3S_TOKEN_VALUE="$3"
NODE_NAME="worker1"

if [ -z "$CONTROL_IP" ] || [ -z "$WORKER_IP" ] || [ -z "$K3S_TOKEN_VALUE" ]; then
  echo "Cách dùng: sudo bash 02-setup-worker.sh <CONTROL_TS_IP> <WORKER_TS_IP> <K3S_TOKEN>"
  exit 1
fi

echo "======================================================"
echo "  CÀI K3s AGENT TRÊN WORKER NODE"
echo "======================================================"

echo ""
echo "===== [1/4] Kiểm tra Tailscale ====="
if ! tailscale status >/dev/null 2>&1; then
  echo "✗ Tailscale chưa sẵn sàng. Chạy lại 00-pre-setup.sh trước."
  exit 1
fi
ACTUAL_IP=$(tailscale ip -4)
echo "✓ Tailscale IP hiện tại: $ACTUAL_IP"

if [ "$ACTUAL_IP" != "$WORKER_IP" ]; then
  echo "⚠ Cảnh báo: IP thực tế khác IP bạn truyền vào."
  echo "  Dùng IP thực tế: $ACTUAL_IP"
  WORKER_IP="$ACTUAL_IP"
fi

echo ""
echo "===== [2/4] Kiểm tra kết nối tới K3s server ====="
if curl -sk --max-time 8 "https://${CONTROL_IP}:6443/readyz" | grep -q "ok"; then
  echo "✓ Kết nối tới control node OK."
else
  echo "✗ Không kết nối được tới https://${CONTROL_IP}:6443"
  echo "  Hãy kiểm tra:"
  echo "  - control node đã cài xong K3s chưa"
  echo "  - cả 2 máy đã cùng tailnet chưa"
  echo "  - thử tailscale ping ${CONTROL_IP}"
  exit 1
fi

echo ""
echo "===== [3/4] Cài K3s agent ====="
curl -sfL https://get.k3s.io |   K3S_URL="https://${CONTROL_IP}:6443"   K3S_TOKEN="${K3S_TOKEN_VALUE}" sh -s - agent     --node-name "${NODE_NAME}"     --node-ip "${WORKER_IP}"     --flannel-iface tailscale0

echo ""
echo "===== [4/4] Hoàn tất ====="
echo "✓ Worker đã cài xong. Hãy quay lại control node để kiểm tra:"
echo "  kubectl get nodes -o wide"
echo "======================================================"
