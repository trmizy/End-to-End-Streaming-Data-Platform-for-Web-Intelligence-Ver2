#!/bin/bash
# =============================================================
# 00-pre-setup.sh
# Chạy trên TẤT CẢ các máy (Máy 1, 2, 3, 4) trước khi cài K3s
# Cách dùng: sudo bash 00-pre-setup.sh <hostname>
# Ví dụ:     sudo bash 00-pre-setup.sh master1
# =============================================================

set -e

HOSTNAME_NEW=$1

if [ -z "$HOSTNAME_NEW" ]; then
  echo "Cách dùng: sudo bash 00-pre-setup.sh <hostname>"
  echo "Ví dụ:     sudo bash 00-pre-setup.sh master1"
  exit 1
fi

echo "======================================================"
echo "  PRE-SETUP: $HOSTNAME_NEW"
echo "======================================================"

echo ""
echo "===== [1/6] Cài các gói cần thiết ====="
apt-get update -y
apt-get install -y curl wget git net-tools

echo ""
echo "===== [2/6] Tắt Swap (bắt buộc cho K3s) ====="
swapoff -a
sed -i '/\sswap\s/d' /etc/fstab
echo "✓ Swap đã tắt."

echo ""
echo "===== [3/6] Đặt Hostname: $HOSTNAME_NEW ====="
hostnamectl set-hostname "$HOSTNAME_NEW"
# Chỉ thêm nếu chưa có
grep -qxF "127.0.0.1 $HOSTNAME_NEW" /etc/hosts || echo "127.0.0.1 $HOSTNAME_NEW" >> /etc/hosts
echo "✓ Hostname đã đặt."

echo ""
echo "===== [4/6] Bật kernel modules cho K3s ====="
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
echo "✓ Kernel modules đã bật."

echo ""
echo "===== [5/6] Cài đặt Tailscale ====="
if command -v tailscale &>/dev/null; then
  echo "Tailscale đã được cài. Bỏ qua."
else
  curl -fsSL https://tailscale.com/install.sh | sh
  echo "✓ Tailscale đã cài xong."
fi

echo ""
echo "===== [6/6] Kết nối Tailscale ====="
echo ">>> Sắp mở Tailscale. Một URL sẽ hiện ra."
echo ">>> Mở URL đó trên trình duyệt để xác thực máy này vào mạng Tailscale."
echo ""
read -p "Nhấn Enter để tiếp tục..." _

tailscale up --accept-routes --hostname="$HOSTNAME_NEW"

echo ""
echo "Đang lấy Tailscale IP..."
sleep 3
TAILSCALE_IP=$(tailscale ip -4 2>/dev/null || echo "Chưa lấy được")

echo ""
echo "======================================================"
echo "  PRE-SETUP HOÀN TẤT: $HOSTNAME_NEW"
echo ""
echo "  ★ TAILSCALE IP CỦA MÁY NÀY: $TAILSCALE_IP"
echo ""
echo "  → Ghi lại IP này để điền vào config.env trên Máy 1."
echo "======================================================"
