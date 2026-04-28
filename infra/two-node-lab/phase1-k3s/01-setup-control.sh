#!/bin/bash
# =============================================================
# 01-setup-control.sh
# Chạy trên máy control-plane
# Dùng:
#   sudo bash 01-setup-control.sh
# hoặc:
#   sudo bash 01-setup-control.sh <CONTROL_NAME> <CONTROL_TS_IP> <K3S_TOKEN>
# =============================================================

set -e

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
if [ -f "$SCRIPT_DIR/config.env" ]; then
  source "$SCRIPT_DIR/config.env"
fi

NODE_NAME="${1:-${CONTROL_NAME:-control1}}"
CONTROL_IP_INPUT="${2:-${CONTROL_IP:-}}"
K3S_TOKEN_VALUE="${3:-${K3S_TOKEN:-}}"

if [ -z "$NODE_NAME" ] || [ -z "$CONTROL_IP_INPUT" ] || [ -z "$K3S_TOKEN_VALUE" ]; then
  echo "Thiếu thông tin cấu hình."
  echo "Dùng 1: sudo bash 01-setup-control.sh"
  echo "Dùng 2: sudo bash 01-setup-control.sh <CONTROL_NAME> <CONTROL_TS_IP> <K3S_TOKEN>"
  echo "Hoặc cấu hình config.env cùng thư mục."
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

CONTROL_IP="$CONTROL_IP_INPUT"
if [ "$ACTUAL_IP" != "$CONTROL_IP_INPUT" ]; then
  echo "⚠ IP thực tế khác IP cấu hình. Dùng IP thực tế: $ACTUAL_IP"
  CONTROL_IP="$ACTUAL_IP"
fi

echo ""
echo "===== [2/4] Cài K3s server ====="
if [ -n "${K3S_VERSION:-}" ]; then
  export INSTALL_K3S_VERSION="$K3S_VERSION"
fi

curl -sfL https://get.k3s.io | INSTALL_K3S_EXEC="server --node-name ${NODE_NAME} --node-ip ${CONTROL_IP} --advertise-address ${CONTROL_IP} --tls-san ${CONTROL_IP} --tls-san ${NODE_NAME} --flannel-iface tailscale0 --write-kubeconfig-mode 644 --disable traefik" K3S_TOKEN="${K3S_TOKEN_VALUE}" sh -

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
echo "  NODE_NAME: ${NODE_NAME}"
echo "  CONTROL_IP: ${CONTROL_IP}"
echo "======================================================"
