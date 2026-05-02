#!/bin/bash
# =============================================================
# 00-uninstall.sh
# Chạy trên TẤT CẢ nodes TRƯỚC KHI reinstall
# Control node: sudo bash 00-uninstall.sh control
# Worker node:  sudo bash 00-uninstall.sh worker
# =============================================================

set -e

ROLE="${1:-}"

if [ -z "$ROLE" ]; then
  echo "Cách dùng: sudo bash 00-uninstall.sh [control|worker]"
  exit 1
fi

if [ "$ROLE" = "control" ]; then
  if [ -f /usr/local/bin/k3s-uninstall.sh ]; then
    echo ">>> Uninstall K3s server..."
    /usr/local/bin/k3s-uninstall.sh
    echo "✓ K3s server đã gỡ xong."
  else
    echo "K3s server chưa cài hoặc đã gỡ rồi."
  fi
elif [ "$ROLE" = "worker" ]; then
  if [ -f /usr/local/bin/k3s-agent-uninstall.sh ]; then
    echo ">>> Uninstall K3s agent..."
    /usr/local/bin/k3s-agent-uninstall.sh
    echo "✓ K3s agent đã gỡ xong."
  else
    echo "K3s agent chưa cài hoặc đã gỡ rồi."
  fi
else
  echo "Role không hợp lệ. Dùng: control hoặc worker"
  exit 1
fi

echo ""
echo "======================================================"
echo "  UNINSTALL HOÀN TẤT"
echo "  Có thể reinstall bằng 01-setup-control.sh / 02-setup-worker.sh"
echo "======================================================"
