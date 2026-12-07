#!/usr/bin/env bash
# Нагрузка для демонстрации автоскейлинга (контроллер с AUTOSCALE=1).
# C=http://IP:8080 DUR=60 PAR=10 ./load.sh
C=${C:-http://localhost:8080}; DUR=${DUR:-60}; PAR=${PAR:-10}
end=$((SECONDS + DUR))
worker() { while [ $SECONDS -lt $end ]; do curl -s -o /dev/null "$C/app/work"; done; }
for _ in $(seq "$PAR"); do worker & done
wait
echo "done"
