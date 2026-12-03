#!/bin/bash
# ============================================
# ОПТИМИЗАЦИЯ СИСТЕМЫ ДЛЯ MEGA_HARVESTER_BOT
# Intel Core i9-9900K, 64GB RAM, NVMe SSD
# ============================================

set -e

echo "=========================================="
echo "🔧 НАСТРОЙКА СИСТЕМЫ ДЛЯ БОТА"
echo "=========================================="

if [ "$EUID" -ne 0 ]; then 
    echo "❌ Запустите скрипт с sudo: sudo ./setup_system.sh"
    exit 1
fi

# ============================================
# 1. ОПТИМИЗАЦИЯ СЕТИ
# ============================================
echo ""
echo "🌐 Настройка сетевых параметров..."

cat >> /etc/sysctl.conf << 'EOF'

# ============================================
# ОПТИМИЗАЦИЯ СЕТИ ДЛЯ HIGH-LOAD БОТА
# ============================================

# Увеличение буферов
net.core.rmem_max = 134217728
net.core.wmem_max = 134217728
net.ipv4.tcp_rmem = 4096 87380 134217728
net.ipv4.tcp_wmem = 4096 65536 134217728

# Алгоритмы управления потоком
net.ipv4.tcp_congestion_control = bbr
net.core.default_qdisc = fq

# Оптимизация TCP
net.ipv4.tcp_notsent_lowat = 16384
net.ipv4.tcp_slow_start_after_idle = 0
net.ipv4.tcp_mtu_probing = 1
net.ipv4.tcp_fastopen = 3

# Увеличение очередей
net.core.somaxconn = 8192
net.ipv4.tcp_max_syn_backlog = 16384
net.ipv4.tcp_max_tw_buckets = 2000000

# Диапазон портов
net.ipv4.ip_local_port_range = 1024 65000

# Уменьшение таймаутов
net.ipv4.tcp_fin_timeout = 15
net.ipv4.tcp_keepalive_time = 300
net.ipv4.tcp_keepalive_intvl = 60
net.ipv4.tcp_keepalive_probes = 5

EOF

sysctl -p

# ============================================
# 2. ОПТИМИЗАЦИЯ ЛИМИТОВ
# ============================================
echo ""
echo "📊 Настройка системных лимитов..."

cat >> /etc/security/limits.conf << 'EOF'

# ============================================
# ЛИМИТЫ ДЛЯ POSTGRESQL И БОТА
# ============================================
postgres soft nofile 65536
postgres hard nofile 65536
postgres soft nproc 65536
postgres hard nproc 65536

* soft nofile 65536
* hard nofile 65536
* soft nproc 65536
* hard nproc 65536

EOF

# ============================================
# 3. НАСТРОЙКА SWAP
# ============================================
echo ""
echo "💾 Настройка swap..."

cat >> /etc/sysctl.conf << 'EOF'

# Уменьшаем использование swap
vm.swappiness = 10
vm.vfs_cache_pressure = 50
vm.dirty_background_ratio = 5
vm.dirty_ratio = 10
vm.dirty_expire_centisecs = 500
vm.dirty_writeback_centisecs = 250

EOF

sysctl -p

# ============================================
# 4. НАСТРОЙКА SYSTEMD ДЛЯ БОТА
# ============================================
echo ""
echo "⚙️ Настройка systemd для бота..."

sudo mkdir -p /etc/systemd/system/mega_harvester_bot.service.d/

cat > /etc/systemd/system/mega_harvester_bot.service.d/override.conf << 'EOF'
[Service]
# Увеличиваем лимиты
LimitNOFILE=65536
LimitNPROC=65536

# Приоритет процесса
Nice=-10

# CPU привязка к ядрам
CPUAffinity=0-15

# Политика OOM
OOMScoreAdjust=-500

# Увеличение времени запуска
TimeoutStartSec=120
TimeoutStopSec=60

# Перезапуск при падении
Restart=on-failure
RestartSec=10

# Watchdog
WatchdogSec=300
WatchdogSignal=SIGKILL

EOF

# ============================================
# 5. ПЕРЕЗАПУСК СЛУЖБ
# ============================================
echo ""
echo "🔄 Перезапуск служб..."

systemctl daemon-reload
systemctl restart postgresql
systemctl restart mega_harvester_bot.service

# ============================================
# 6. ПРОВЕРКА
# ============================================
echo ""
echo "=========================================="
echo "✅ НАСТРОЙКА ЗАВЕРШЕНА!"
echo "=========================================="
echo ""
echo "📊 Проверка PostgreSQL:"
sudo -u postgres psql -c "SHOW shared_buffers;"
sudo -u postgres psql -c "SHOW max_parallel_workers;"
sudo -u postgres psql -c "SHOW work_mem;"

echo ""
echo "🌐 Проверка сетевых настроек:"
sysctl net.ipv4.tcp_congestion_control
sysctl net.core.somaxconn

echo ""
echo "📊 Статус бота:"
systemctl status mega_harvester_bot.service --no-pager

echo ""
echo "=========================================="
echo "✅ ГОТОВО!"
echo "=========================================="
