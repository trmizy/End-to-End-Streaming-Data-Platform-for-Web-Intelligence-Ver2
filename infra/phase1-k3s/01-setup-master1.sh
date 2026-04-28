#!/bin/bash
# =============================================================
# 01-setup-master1.sh
# Chỉ chạy trên MÁY 1 - Khởi tạo K3s HA cluster với embedded etcd
# Yêu cầu: 00-pre-setup.sh và Tailscale đã chạy xong trên máy này
# Cách dùng: sudo bash 01-setup-master1.sh
# =============================================================

set -e

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
source "$SCRIPT_DIR/config.env"

echo "======================================================"
echo "  SETUP MASTER 1 - K3s HA cluster-init (etcd)"
echo "======================================================"

# Kiểm tra Tailscale đang chạy
echo ""
echo "===== [1/4] Kiểm tra Tailscale ====="
if ! tailscale status &>/dev/null; then
  echo "✗ Tailscale chưa kết nối. Chạy 'tailscale up' trước."
  exit 1
fi
ACTUAL_IP=$(tailscale ip -4)
echo "✓ Tailscale IP hiện tại: $ACTUAL_IP"

if [ "$ACTUAL_IP" != "$MASTER1_IP" ]; then
  echo ""
  echo "  CẢNH BÁO: IP Tailscale ($ACTUAL_IP) khác với MASTER1_IP trong config.env ($MASTER1_IP)"
  read -p "  Tiếp tục với IP thực tế ($ACTUAL_IP)? [y/N]: " confirm
  if [[ "$confirm" != "y" && "$confirm" != "Y" ]]; then
    echo "  → Hãy cập nhật MASTER1_IP trong config.env rồi chạy lại."
    exit 1
  fi
  MASTER1_IP="$ACTUAL_IP"
fi

echo ""
echo "===== [2/4] Cài đặt K3s Server với --cluster-init ====="

INSTALL_FLAGS="server \
  --cluster-init \
  --node-name ${MASTER1_NAME} \
  --advertise-address ${MASTER1_IP} \
  --node-ip ${MASTER1_IP} \
  --flannel-iface tailscale0 \
  --tls-san ${MASTER1_IP} \
  --tls-san ${MASTER1_NAME} \
  --disable traefik \
  --disable servicelb \
  --write-kubeconfig-mode 644"

if [ -n "$K3S_VERSION" ]; then
  export INSTALL_K3S_VERSION="$K3S_VERSION"
fi

curl -sfL https://get.k3s.io | K3S_TOKEN="${K3S_TOKEN}" sh -s - $INSTALL_FLAGS

echo ""
echo "===== [3/4] Chờ K3s khởi động ====="
sleep 15

for i in {1..30}; do
  STATUS=$(kubectl get node "$MASTER1_NAME" --no-headers 2>/dev/null | awk '{print $2}')
  if [ "$STATUS" == "Ready" ]; then
    echo "✓ Node $MASTER1_NAME đã Ready!"
    break
  fi
  echo "  Chờ... ($i/30)"
  sleep 5
done

echo ""
echo "===== [4/4] Lưu thông tin cluster ====="
TOKEN=$(cat /var/lib/rancher/k3s/server/node-token)
echo "$TOKEN" > "$SCRIPT_DIR/cluster-token.txt"

# Copy kubeconfig ra ngoài cho dễ dùng
mkdir -p ~/.kube
cp /etc/rancher/k3s/k3s.yaml ~/.kube/config
sed -i "s/127.0.0.1/${MASTER1_IP}/g" ~/.kube/config

echo ""
kubectl get nodes -o wide
echo ""
echo "======================================================"
echo "  MASTER 1 HOÀN TẤT"
echo "  Token đã lưu: $SCRIPT_DIR/cluster-token.txt"
echo "  → Tiếp theo: chạy 02-setup-master2-3.sh trên Máy 2 và Máy 3"
echo "======================================================"
