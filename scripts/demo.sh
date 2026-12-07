#!/usr/bin/env bash
# Демонстрация сценариев из задания. Использование: C=http://IP:8080 TOKEN=secret ./demo.sh
C=${C:-http://localhost:8080}
TOKEN=${TOKEN:-secret}
pj() { python3 -m json.tool; }
step() { echo; echo "=== $1"; }
wait_enter() { read -rp ">>> $1 (Enter)"; }

step "1. Старт из состояния по умолчанию"
curl -s $C/status | pj

step "2. Увеличение: 2 -> 4"
curl -s -XPOST $C/scale -H "X-Token: $TOKEN" -d '{"replicas":4}'; sleep 6
curl -s $C/status | pj

step "3. Уменьшение: 4 -> 2"
curl -s -XPOST $C/scale -H "X-Token: $TOKEN" -d '{"replicas":2}'; sleep 6
curl -s $C/status | pj

step "4. Балансировка (смотрите X-Replica)"
for i in 1 2 3 4; do curl -si $C/app/work | grep -i '^x-replica'; done

step "5. Падение реплики"
curl -s $C/app/crash; echo; sleep 3
curl -s $C/status | pj; sleep 4
curl -s $C/status | pj

step "6. Остановка хоста с агентом"
wait_enter "Остановите агент (Ctrl+C) или выключите ВМ"
sleep 8; curl -s $C/status | pj

step "7. Ввод новой ноды"
wait_enter "Запустите агент на новой ВМ"
read -rp "Адрес новой ноды (ip:9000): " NEW
curl -s -XPOST $C/hosts -H "X-Token: $TOKEN" -d "{\"addr\":\"$NEW\"}"; sleep 4
curl -s -XPOST $C/scale -H "X-Token: $TOKEN" -d '{"replicas":6}'; sleep 8
curl -s $C/status | pj
