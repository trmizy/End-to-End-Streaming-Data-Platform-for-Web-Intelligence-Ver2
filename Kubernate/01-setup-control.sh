#!/bin/bash
# =============================================================
# 01-setup-control.sh
# Chạy trên máy control-plane
# Dùng:
#   sudo bash 01-setup-control.sh <CONTROL_TS_IP> <K3S_TOKEN>
# Ví dụ:
#   sudo bash 01-setup-control.sh 100.100.100.10 BigdataCluster@2026
# =============================================================

set -e

CONTROL_IP="$1"
K3S_TOKEN_VALUE="$2"
NODE_NAME="control1"

if [ -z "$CONTROL_IP" ] || [ -z "$K3S_TOKEN_VALUE" ]; then
  echo "Cách dùng: sudo bash 01-setup-control.sh <CONTROL_TS_IP> <K3S_TOKEN>"
  exit 1
fi

echo "======================================================"
echo "  CÀI K3s SERVER TRÊN CONTROL NODE"
echo "======================================================"

echo ""
echo "===== [1/4] Kiểm tra Tailscale ====="
if ! tailscale status >/dev/null 2>&1; then
  echo "✗ Tailscale chưa sẵn sàng. Chạy lại 00-pre-setup.sh trước."
  exit 1
fi
ACTUAL_IP=$(tailscale ip -4)
echo "✓ Tailscale IP hiện tại: $ACTUAL_IP"

if [ "$ACTUAL_IP" != "$CONTROL_IP" ]; then
  echo "⚠ Cảnh báo: IP thực tế khác IP bạn truyền vào."
  echo "  Dùng IP thực tế: $ACTUAL_IP"
  CONTROL_IP="$ACTUAL_IP"
fi

echo ""
echo "===== [2/4] Cài K3s server ====="
curl -sfL https://get.k3s.io |   INSTALL_K3S_EXEC="server     --node-name ${NODE_NAME}     --node-ip ${CONTROL_IP}     --advertise-address ${CONTROL_IP}     --tls-san ${CONTROL_IP}     --tls-san ${NODE_NAME}     --flannel-iface tailscale0     --write-kubeconfig-mode 644     --disable traefik"   K3S_TOKEN="${K3S_TOKEN_VALUE}" sh -

echo ""
echo "===== [3/4] Chờ node Ready ====="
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
echo "===== [4/4] Xuất kubeconfig dùng từ control ====="
mkdir -p ~/.kube
cp /etc/rancher/k3s/k3s.yaml ~/.kube/config
sed -i "s/127.0.0.1/${CONTROL_IP}/g" ~/.kube/config

echo ""
kubectl get nodes -o wide

echo ""
echo "======================================================"
echo "  HOÀN TẤT K3s SERVER"
echo "  Dùng token này để join worker:"
echo "  ${K3S_TOKEN_VALUE}"
echo "======================================================"
