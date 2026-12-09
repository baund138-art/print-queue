#!/usr/bin/env bash
# Встановлення ретранслятора камери Elegoo Centauri Carbon для черги 3D-друку.
# Для Debian 12 / Ubuntu (наприклад, LXC-контейнер на Proxmox). Запускати від root.
#   curl -fsSL https://raw.githubusercontent.com/baund138-art/print-queue/main/printcam/install.sh | bash
# Якщо принтер не знаходиться сам, вкажи IP:
#   curl -fsSL .../install.sh | PRINTER_IP=192.168.2.50 bash
set -euo pipefail

REPO="https://raw.githubusercontent.com/baund138-art/print-queue/main/printcam"
PRINTER_IP="${PRINTER_IP:-}"

[ "$(id -u)" = 0 ] || { echo "Запусти від root"; exit 1; }

echo "==> Встановлюю Python і залежності"
apt-get update -qq
apt-get install -y -qq python3 python3-aiohttp curl ca-certificates >/dev/null

echo "==> Встановлюю ретранслятор у /opt/printcam"
mkdir -p /opt/printcam
curl -fsSL "$REPO/printcam.py" -o /opt/printcam/printcam.py
id printcam >/dev/null 2>&1 || useradd --system --no-create-home --shell /usr/sbin/nologin printcam

cat > /etc/systemd/system/printcam.service <<EOF
[Unit]
Description=Камера Centauri Carbon для черги 3D-друку
After=network-online.target
Wants=network-online.target

[Service]
User=printcam
Environment=PRINTER_IP=$PRINTER_IP
ExecStart=/usr/bin/python3 -I /opt/printcam/printcam.py
Restart=always
RestartSec=5
NoNewPrivileges=yes
ProtectSystem=strict
ProtectHome=yes
PrivateTmp=yes

[Install]
WantedBy=multi-user.target
EOF
systemctl daemon-reload
systemctl enable --now printcam

echo "==> Встановлюю Tailscale"
command -v tailscale >/dev/null || curl -fsSL https://tailscale.com/install.sh | sh
if [ ! -e /dev/net/tun ]; then
  # У LXC без /dev/net/tun Tailscale працює в режимі userspace, для Funnel цього достатньо.
  sed -i 's/^FLAGS=.*/FLAGS="--tun=userspace-networking"/' /etc/default/tailscaled
  systemctl restart tailscaled
fi

echo
echo "==> Зараз Tailscale дасть посилання для входу: відкрий його й увійди своїм акаунтом."
tailscale up --hostname=printcam

echo "==> Відкриваю камеру в інтернет через Tailscale Funnel"
echo "    (якщо попросить увімкнути Funnel, відкрий посилання й погодься)"
tailscale funnel --bg 8090

echo
tailscale funnel status
echo
echo "Готово. Скопіюй адресу https://printcam....ts.net з рядка вище"
echo "і встав її в адмінці черги: Налаштування → Камера принтера."
echo "Журнал ретранслятора: journalctl -u printcam -f"
