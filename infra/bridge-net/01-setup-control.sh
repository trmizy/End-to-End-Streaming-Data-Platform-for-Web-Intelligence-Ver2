#!/bin/bash
# =============================================================
# 01-setup-control.sh  — Bridge Network (KHÔNG dùng Tailscale)
# Chạy trên control1
# Dùng: sudo bash 01-setup-control.sh
# =============================================================

set -e

BRIDGE_IFACE="enp0s3"
NODE_NAME="control1"
K3S_TOKEN="BigdataCluster@2026"

# Lấy IP từ bridge interface
CONTROL_IP=$(ip -4 addr show "$BRIDGE_IFACE" | grep -oP '(?<=inet\s)\d+(\.\d+){3}')

if [ -z "$CONTROL_IP" ]; then
  echo "✗ Không tìm thấy IP trên interface $BRIDGE_IFACE"
  echo "  Kiểm tra lại: ip a | grep $BRIDGE_IFACE"
  exit 1
fi

echo "======================================================"
echo "  CÀI K3s SERVER (Bridge Network)"
echo "  Node:      $NODE_NAME"
echo "  Interface: $BRIDGE_IFACE"
echo "  IP:        $CONTROL_IP"
echo "======================================================"

echo ""
echo "===== [1/4] Cài K3s server ====="
curl -sfL https://get.k3s.io | \
  INSTALL_K3S_EXEC="server \
    --node-name ${NODE_NAME} \
    --node-ip ${CONTROL_IP} \
    --advertise-address ${CONTROL_IP} \
    --tls-san ${CONTROL_IP} \
    --tls-san ${NODE_NAME} \
    --flannel-iface ${BRIDGE_IFACE} \
    --write-kubeconfig-mode 644 \
    --disable traefik" \
  K3S_TOKEN="${K3S_TOKEN}" sh -

echo ""
echo "===== [2/4] Chờ node Ready ====="
export KUBECONFIG=/etc/rancher/k3s/k3s.yaml
for i in {1..30}; do
  STATUS=$(kubectl get node "${NODE_NAME}" --no-headers 2>/dev/null | awk '{print $2}')
  if [ "$STATUS" = "Ready" ]; then
    echo "✓ Node ${NODE_NAME} đã Ready."
    break
  fi
  echo "  Chờ... ($i/30)"
  sleep 5
done

echo ""
echo "===== [3/4] Xuất kubeconfig ====="
mkdir -p ~/.kube
cp /etc/rancher/k3s/k3s.yaml ~/.kube/config
sed -i "s/127.0.0.1/${CONTROL_IP}/g" ~/.kube/config
echo "✓ kubeconfig đã update: server = https://${CONTROL_IP}:6443"

echo ""
echo "===== [4/4] Kết quả ====="
kubectl get nodes -o wide

echo ""
echo "======================================================"
echo "  HOÀN TẤT CONTROL NODE"
echo "  Token để join worker: ${K3S_TOKEN}"
echo "  Control IP: ${CONTROL_IP}"
echo "======================================================"
