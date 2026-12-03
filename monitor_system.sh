#!/bin/bash
# Мониторинг системы

echo "=========================================="
echo "📊 МОНИТОРИНГ СИСТЕМЫ"
echo "Время: $(date '+%Y-%m-%d %H:%M:%S')"
echo "=========================================="
echo ""

echo "📊 CPU:"
mpstat 1 1 | grep -A 5 "%user"

echo ""
echo "💾 ПАМЯТЬ:"
free -h

echo ""
echo "💿 ДИСК:"
df -h /

echo ""
echo "🐘 PostgreSQL (версия 16):"
sudo -u postgres psql -c "SELECT version();"
sudo -u postgres psql -c "SELECT count(*) FROM pg_stat_activity;"

echo ""
echo "📊 СТАТИСТИКА БАЗЫ faces_db:"
sudo -u postgres psql -d faces_db -c "SELECT COUNT(*) FROM faces;"
sudo -u postgres psql -d faces_db -c "SELECT pg_size_pretty(pg_total_relation_size('faces'));"

echo ""
echo "🤖 СТАТУС БОТА:"
sudo systemctl status mega_harvester_bot.service --no-pager | grep -E "Active|Tasks|Memory|CPU"

echo ""
echo "=========================================="

