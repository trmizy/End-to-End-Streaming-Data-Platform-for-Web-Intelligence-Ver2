#!/bin/bash
# =============================================================
# 02-setup-master2-3.sh
# Chạy trên MÁY 2 hoặc MÁY 3 - Join vào etcd cluster của Máy 1
# Yêu cầu: 00-pre-setup.sh và Tailscale đã chạy xong trên máy này
# Cách dùng: sudo bash 02-setup-master2-3.sh <2|3>
# Ví dụ Máy 2: sudo bash 02-setup-master2-3.sh 2
# Ví dụ Máy 3: sudo bash 02-setup-master2-3.sh 3
# =============================================================

set -e

NODE_NUM=$1
if [[ "$NODE_NUM" != "2" && "$NODE_NUM" != "3" ]]; then
  echo "Cách dùng: sudo bash 02-setup-master2-3.sh <2|3>"
  exit 1
fi

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
source "$SCRIPT_DIR/config.env"

if [ "$NODE_NUM" == "2" ]; then
  THIS_IP="$MASTER2_IP"
  THIS_NAME="$MASTER2_NAME"
else
  THIS_IP="$MASTER3_IP"
  THIS_NAME="$MASTER3_NAME"
fi

echo "======================================================"
echo "  SETUP MASTER $NODE_NUM - Join etcd cluster"
echo "======================================================"

echo ""
echo "===== [1/4] Kiểm tra Tailscale ====="
if ! tailscale status &>/dev/null; then
  echo "✗ Tailscale chưa kết nối. Chạy 'tailscale up' trước."
  exit 1
fi
ACTUAL_IP=$(tailscale ip -4)
echo "✓ Tailscale IP hiện tại: $ACTUAL_IP"

if [ "$ACTUAL_IP" != "$THIS_IP" ]; then
  echo ""
  echo "  CẢNH BÁO: IP Tailscale ($ACTUAL_IP) khác với MASTER${NODE_NUM}_IP trong config.env ($THIS_IP)"
  read -p "  Tiếp tục với IP thực tế ($ACTUAL_IP)? [y/N]: " confirm
  if [[ "$confirm" != "y" && "$confirm" != "Y" ]]; then
    echo "  → Hãy cập nhật MASTER${NODE_NUM}_IP trong config.env rồi chạy lại."
    exit 1
  fi
  THIS_IP="$ACTUAL_IP"
fi

echo ""
echo "===== [2/4] Kiểm tra kết nối tới Master 1 ($MASTER1_IP) ====="
if curl -sk --max-time 8 "https://${MASTER1_IP}:6443/readyz" | grep -q "ok"; then
  echo "✓ Kết nối tới Master 1 OK."
else
  echo "✗ Không thể kết nối tới Master 1 (${MASTER1_IP}:6443)."
  echo "  Kiểm tra:"
  echo "  1. Máy 1 đã chạy 01-setup-master1.sh xong chưa?"
  echo "  2. Cả 2 máy đã kết nối cùng mạng Tailscale chưa? (tailscale status)"
  exit 1
fi

echo ""
echo "===== [3/4] Cài đặt K3s Server - Join etcd cluster ====="

INSTALL_FLAGS="server \
  --server https://${MASTER1_IP}:6443 \
  --node-name ${THIS_NAME} \
  --advertise-address ${THIS_IP} \
  --node-ip ${THIS_IP} \
  --flannel-iface tailscale0 \
  --tls-san ${THIS_IP} \
  --tls-san ${THIS_NAME} \
  --disable traefik \
  --disable servicelb \
  --write-kubeconfig-mode 644"

if [ -n "$K3S_VERSION" ]; then
  export INSTALL_K3S_VERSION="$K3S_VERSION"
fi

curl -sfL https://get.k3s.io | K3S_TOKEN="${K3S_TOKEN}" sh -s - $INSTALL_FLAGS

echo ""
echo "===== [4/4] Chờ node join cluster ====="
sleep 10

for i in {1..24}; do
  STATUS=$(kubectl get node "$THIS_NAME" --no-headers 2>/dev/null | awk '{print $2}')
  if [ "$STATUS" == "Ready" ]; then
    echo "✓ Node $THIS_NAME đã Ready!"
    break
  fi
  echo "  Chờ... ($i/24)"
  sleep 5
done

echo ""
kubectl get nodes -o wide
echo ""
echo "======================================================"
echo "  MASTER $NODE_NUM HOÀN TẤT"
if [ "$NODE_NUM" == "2" ]; then
  echo "  → Tiếp theo: chạy script này trên Máy 3 với tham số '3'"
else
  echo "  → Tiếp theo: chạy 03-setup-worker.sh trên Máy 4"
fi
echo "======================================================"
