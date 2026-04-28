#!/bin/bash
# =============================================================
# 02-setup-worker.sh
# Chạy trên worker node
# Dùng:
#   sudo bash 02-setup-worker.sh
# hoặc:
#   sudo bash 02-setup-worker.sh <CONTROL_TS_IP> <WORKER_NAME> <WORKER_TS_IP> <K3S_TOKEN>
# =============================================================

set -e

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
if [ -f "$SCRIPT_DIR/config.env" ]; then
  source "$SCRIPT_DIR/config.env"
fi

CONTROL_TS_IP="${1:-${CONTROL_IP:-}}"
WORKER_NAME_VALUE="${2:-${WORKER_NAME:-worker1}}"
WORKER_TS_IP="${3:-${WORKER_IP:-}}"
K3S_TOKEN_VALUE="${4:-${K3S_TOKEN:-}}"

if [ -z "$CONTROL_TS_IP" ] || [ -z "$WORKER_NAME_VALUE" ] || [ -z "$WORKER_TS_IP" ] || [ -z "$K3S_TOKEN_VALUE" ]; then
  echo "Thiếu thông tin cấu hình."
  echo "Dùng 1: sudo bash 02-setup-worker.sh"
  echo "Dùng 2: sudo bash 02-setup-worker.sh <CONTROL_TS_IP> <WORKER_NAME> <WORKER_TS_IP> <K3S_TOKEN>"
  echo "Hoặc cấu hình config.env cùng thư mục."
  exit 1
fi

echo "======================================================"
echo "  CÀI K3s AGENT TRÊN WORKER NODE"
echo "======================================================"

echo ""
echo "===== [1/4] Kiểm tra Tailscale ====="
if ! tailscale status >/dev/null 2>&1; then
  echo "✗ Tailscale chưa kết nối. Hãy chạy:"
  echo "  sudo tailscale up --hostname=${WORKER_NAME_VALUE} --accept-routes"
  exit 1
fi

ACTUAL_IP=$(tailscale ip -4 2>/dev/null || true)
echo "✓ Tailscale IP hiện tại: $ACTUAL_IP"

if [ "$ACTUAL_IP" != "$WORKER_TS_IP" ]; then
  echo "⚠ IP Tailscale hiện tại khác cấu hình."
  echo "  Expected: $WORKER_TS_IP"
  echo "  Actual:   $ACTUAL_IP"
  echo "  Sẽ dùng IP thực tế: $ACTUAL_IP"
  WORKER_TS_IP="$ACTUAL_IP"
fi

echo ""
echo "===== [2/4] Kiểm tra kết nối tới K3s server ====="
HTTP_CODE=$(curl -sk -o /dev/null -w "%{http_code}" "https://${CONTROL_TS_IP}:6443/readyz" || true)

if [ "$HTTP_CODE" = "200" ] || [ "$HTTP_CODE" = "401" ]; then
  echo "✓ Kết nối tới K3s server OK (HTTP $HTTP_CODE)."
else
  echo "✗ Không kết nối được tới https://${CONTROL_TS_IP}:6443"
  echo "  HTTP code nhận được: ${HTTP_CODE:-none}"
  echo "  Hãy kiểm tra:"
  echo "  - control node đã cài xong K3s chưa"
  echo "  - cả 2 máy đã cùng tailnet chưa"
  echo "  - thử tailscale ping ${CONTROL_TS_IP}"
  echo "  - thử curl -k https://${CONTROL_TS_IP}:6443/readyz"
  exit 1
fi

echo ""
echo "===== [3/4] Cài K3s agent ====="
if [ -n "${K3S_VERSION:-}" ]; then
  export INSTALL_K3S_VERSION="$K3S_VERSION"
fi

curl -sfL https://get.k3s.io | K3S_URL="https://${CONTROL_TS_IP}:6443" K3S_TOKEN="${K3S_TOKEN_VALUE}" sh -s - agent --node-name "${WORKER_NAME_VALUE}" --node-ip "${WORKER_TS_IP}" --flannel-iface tailscale0

echo ""
echo "===== [4/4] Kiểm tra service ====="
sleep 5
systemctl status k3s-agent --no-pager || true

echo ""
echo "======================================================"
echo "  HOÀN TẤT K3s AGENT"
echo "  WORKER_NAME: ${WORKER_NAME_VALUE}"
echo "  WORKER_IP: ${WORKER_TS_IP}"
echo "======================================================"
