#!/bin/bash
# =============================================================
# 00-pre-setup.sh
# Chạy trên CẢ 2 máy Ubuntu trước khi cài K3s
# Dùng: sudo bash 00-pre-setup.sh <hostname>
# Ví dụ: sudo bash 00-pre-setup.sh control1
#        sudo bash 00-pre-setup.sh worker1
# =============================================================

set -e

HOSTNAME_NEW="$1"

if [ -z "$HOSTNAME_NEW" ]; then
  echo "Cách dùng: sudo bash 00-pre-setup.sh <hostname>"
  exit 1
fi

echo "======================================================"
echo "  PRE-SETUP: $HOSTNAME_NEW"
echo "======================================================"

echo ""
echo "===== [1/7] Cập nhật hệ thống và cài gói cần thiết ====="
apt-get update -y
apt-get install -y curl wget git net-tools ca-certificates apt-transport-https

echo ""
echo "===== [2/7] Tắt swap (bắt buộc cho Kubernetes/K3s) ====="
swapoff -a
sed -i '/\sswap\s/d' /etc/fstab
echo "✓ Swap đã tắt."

echo ""
echo "===== [3/7] Đặt hostname ====="
hostnamectl set-hostname "$HOSTNAME_NEW"
grep -qxF "127.0.0.1 $HOSTNAME_NEW" /etc/hosts || echo "127.0.0.1 $HOSTNAME_NEW" >> /etc/hosts
echo "✓ Hostname: $HOSTNAME_NEW"

echo ""
echo "===== [4/7] Bật kernel modules cho container network ====="
modprobe overlay
modprobe br_netfilter

cat > /etc/modules-load.d/k3s.conf << 'EOF'
overlay
br_netfilter
EOF

cat > /etc/sysctl.d/k3s.conf << 'EOF'
net.bridge.bridge-nf-call-iptables  = 1
net.bridge.bridge-nf-call-ip6tables = 1
net.ipv4.ip_forward                 = 1
EOF

sysctl --system > /dev/null
echo "✓ Kernel modules và sysctl đã cấu hình."

echo ""
echo "===== [5/7] Cài Tailscale ====="
if command -v tailscale >/dev/null 2>&1; then
  echo "Tailscale đã có sẵn. Bỏ qua."
else
  curl -fsSL https://tailscale.com/install.sh | sh
  echo "✓ Đã cài Tailscale."
fi

echo ""
echo "===== [6/7] Kết nối máy vào tailnet ====="
echo "Sắp chạy 'tailscale up'. Hãy mở URL xác thực nếu được yêu cầu."
tailscale up --accept-routes --hostname="$HOSTNAME_NEW"

echo ""
echo "===== [7/7] Hiển thị thông tin kiểm tra ====="
sleep 2
TAILSCALE_IP=$(tailscale ip -4 2>/dev/null || echo "Chưa lấy được")
echo "✓ Tailscale IPv4: $TAILSCALE_IP"

echo ""
echo "======================================================"
echo "  HOÀN TẤT PRE-SETUP CHO $HOSTNAME_NEW"
echo "  Hãy ghi lại IP Tailscale này để dùng ở bước join cluster."
echo "======================================================"
