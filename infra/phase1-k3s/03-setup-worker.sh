#!/bin/bash
# =============================================================
# 03-setup-worker.sh
# Chỉ chạy trên MÁY 4 - Cài K3s Agent (Worker node)
# Yêu cầu: 00-pre-setup.sh và Tailscale đã chạy xong trên máy này
# Cách dùng: sudo bash 03-setup-worker.sh
# =============================================================

set -e

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
source "$SCRIPT_DIR/config.env"

echo "======================================================"
echo "  SETUP WORKER (Máy 4) - K3s Agent"
echo "======================================================"

echo ""
echo "===== [1/3] Kiểm tra Tailscale ====="
if ! tailscale status &>/dev/null; then
  echo "✗ Tailscale chưa kết nối. Chạy 'tailscale up' trước."
  exit 1
fi
ACTUAL_IP=$(tailscale ip -4)
echo "✓ Tailscale IP hiện tại: $ACTUAL_IP"

if [ "$ACTUAL_IP" != "$WORKER_IP" ]; then
  echo ""
  echo "  CẢNH BÁO: IP Tailscale ($ACTUAL_IP) khác với WORKER_IP trong config.env ($WORKER_IP)"
  read -p "  Tiếp tục với IP thực tế ($ACTUAL_IP)? [y/N]: " confirm
  if [[ "$confirm" != "y" && "$confirm" != "Y" ]]; then
    echo "  → Hãy cập nhật WORKER_IP trong config.env rồi chạy lại."
    exit 1
  fi
  WORKER_IP="$ACTUAL_IP"
fi

echo ""
echo "===== [2/3] Kiểm tra kết nối tới cluster ====="
if curl -sk --max-time 8 "https://${MASTER1_IP}:6443/readyz" | grep -q "ok"; then
  echo "✓ Kết nối tới cluster OK."
else
  echo "✗ Không thể kết nối tới Master 1 (${MASTER1_IP}:6443)."
  echo "  Kiểm tra:"
  echo "  1. Cả 3 Master đã cài xong chưa?"
  echo "  2. Máy 4 đã vào mạng Tailscale chưa? (tailscale status)"
  exit 1
fi

echo ""
echo "===== [3/3] Cài đặt K3s Agent ====="

INSTALL_FLAGS="agent \
  --node-name ${WORKER_NAME} \
  --node-ip ${WORKER_IP} \
  --flannel-iface tailscale0"

if [ -n "$K3S_VERSION" ]; then
  export INSTALL_K3S_VERSION="$K3S_VERSION"
fi

curl -sfL https://get.k3s.io | \
  K3S_URL="https://${MASTER1_IP}:6443" \
  K3S_TOKEN="${K3S_TOKEN}" \
  sh -s - $INSTALL_FLAGS

echo ""
sleep 5
echo "✓ K3s Agent đã cài xong."
echo ""
echo "======================================================"
echo "  WORKER (MÁY 4) HOÀN TẤT"
echo "  → Tiếp theo: chạy 04-node-labels-taints.sh TỪ MÁY 1"
echo "======================================================"
