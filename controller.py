#!/usr/bin/env python3
"""Сервис-контроллер (СК): reconciler + service discovery + proxy/балансировщик + автоскейлер.

Запуск:
  HOSTS=10.0.0.2:9000,10.0.0.3:9000 TOKEN=secret DESIRED=2 python3 controller.py

API:
  GET  /status                    карта состояния кластера (КСК)
  POST /scale  {"replicas": N}    изменить желаемое число реплик
  POST /hosts  {"addr": "ip:9000"} ввести новый хост
  ANY  /app/...                   проксирование на реплики СПП (round-robin)
"""
import json
import os
import threading
import time
import urllib.error
import urllib.request
import uuid
from collections import deque
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

PORT = int(os.getenv("PORT", "8080"))
TOKEN = os.getenv("TOKEN", "")
INTERVAL = 2                                    # период цикла сверки, сек
AUTOSCALE = os.getenv("AUTOSCALE", "0") == "1"
UP_RPS = float(os.getenv("UP_RPS", "5"))        # rps на реплику -> добавить реплику
DOWN_RPS = float(os.getenv("DOWN_RPS", "1"))    # rps на реплику -> убрать реплику
MIN_R, MAX_R = int(os.getenv("MIN", "1")), int(os.getenv("MAX", "10"))
# Конфигурация запуска СПП хранится только у контроллера (здесь файл; можно заменить на S3).
PAYLOAD = open(os.getenv("PAYLOAD_FILE", "payload.py")).read()

LOCK = threading.RLock()
HOSTS = {}       # "ip:9000" -> {alive, fails, next_port}
REPLICAS = {}    # id -> {id, host, port, url, state, started, fails}
EVENTS = deque(maxlen=100)
REQS = deque()   # метки времени запросов через прокси
STATE = {"desired": int(os.getenv("DESIRED", "2")), "rr": 0, "last_scale": 0.0}


def log(msg):
    EVENTS.append({"t": time.strftime("%H:%M:%S"), "msg": msg})
    print(time.strftime("%H:%M:%S"), msg, flush=True)


def call(method, url, body=None, timeout=2):
    data = json.dumps(body).encode() if body is not None else None
    req = urllib.request.Request(url, data=data, method=method,
                                 headers={"Content-Type": "application/json", "X-Token": TOKEN})
    with urllib.request.urlopen(req, timeout=timeout) as r:
        raw = r.read()
        return json.loads(raw) if raw else {}


def host_ip(addr):
    return addr.split(":")[0]


def add_host(addr):
    if ":" not in addr:
        addr += ":9000"
    with LOCK:
        if addr in HOSTS:
            return addr
        HOSTS[addr] = {"alive": False, "fails": 0, "next_port": 8001}
    log(f"host {addr} added")
    return addr


def set_state(r, state, why=""):
    with LOCK:
        r["state"] = state
    log(f"replica {r['id']} @ {r['host']} -> {state} {why}".strip())


def safe_stop(r):
    try:
        call("DELETE", f"http://{r['host']}/replicas/{r['id']}")
    except Exception:
        pass


def start_replica(addr):
    h = HOSTS[addr]
    rid, port = uuid.uuid4().hex[:8], h["next_port"]
    h["next_port"] += 1
    spec = {"id": rid, "port": port, "filename": "payload.py", "code": PAYLOAD,
            "env": {"PORT": str(port)}}
    try:
        call("POST", f"http://{addr}/replicas", spec, timeout=5)
    except Exception as e:
        log(f"start on {addr} failed: {e!r}")
        return False
    with LOCK:
        REPLICAS[rid] = {"id": rid, "host": addr, "port": port,
                         "url": f"http://{host_ip(addr)}:{port}",
                         "state": "starting", "started": time.time(), "fails": 0}
    log(f"replica {rid} started on {addr}:{port}")
    return True


def live_list():
    with LOCK:
        return [r for r in REPLICAS.values() if r["state"] in ("starting", "running")]


def autoscale(live):
    now = time.time()
    while REQS and REQS[0] < now - 10:
        REQS.popleft()
    if not AUTOSCALE or now - STATE["last_scale"] < 15:
        return
    per = len(REQS) / 10 / max(1, len(live))
    d = STATE["desired"]
    if per > UP_RPS and d < MAX_R:
        d += 1
    elif per < DOWN_RPS and d > MIN_R:
        d -= 1
    if d != STATE["desired"]:
        log(f"autoscale: {per:.1f} rps/replica, desired {STATE['desired']} -> {d}")
        STATE["desired"], STATE["last_scale"] = d, now


def reconcile():
    # 1. опрос агентов (service discovery + мониторинг хостов)
    with LOCK:
        hosts = list(HOSTS.items())
    views = {}
    for addr, h in hosts:
        try:
            views[addr] = {r["id"]: r for r in call("GET", f"http://{addr}/replicas")}
            if not h["alive"]:
                log(f"host {addr} UP")
            h["alive"], h["fails"] = True, 0
        except Exception:
            h["fails"] += 1
            if h["alive"] and h["fails"] >= 2:
                h["alive"] = False
                log(f"host {addr} DOWN")

    # 2. подхват уже работающих реплик, неизвестных контроллеру
    for addr, v in views.items():
        for rid, a in v.items():
            if a["state"] == "running" and rid not in REPLICAS:
                with LOCK:
                    REPLICAS[rid] = {"id": rid, "host": addr, "port": a["port"],
                                     "url": f"http://{host_ip(addr)}:{a['port']}",
                                     "state": "starting", "fails": 0,
                                     "started": time.time() - a["uptime_sec"]}
                    HOSTS[addr]["next_port"] = max(HOSTS[addr]["next_port"], a["port"] + 1)
                log(f"replica {rid} discovered on {addr}")

    # 3. мониторинг реплик
    with LOCK:
        reps = list(REPLICAS.values())
    for r in reps:
        if r["state"] in ("stopped", "unhealthy", "lost"):  # одну итерацию видны в /status
            with LOCK:
                REPLICAS.pop(r["id"], None)
            continue
        if not HOSTS[r["host"]]["alive"]:
            set_state(r, "lost", "(host down)")
            continue
        if r["host"] not in views:
            continue  # хост не ответил в этом цикле, состояние неизвестно
        a = views[r["host"]].get(r["id"])
        if a is None or a["state"] != "running":
            set_state(r, "stopped", "(process exited)")
            safe_stop(r)
            continue
        try:
            call("GET", f"{r['url']}/health", timeout=1)
            r["fails"] = 0
            if r["state"] == "starting":
                set_state(r, "running")
        except Exception:
            r["fails"] += 1
            if r["fails"] >= 3 and (r["state"] == "running" or time.time() - r["started"] > 15):
                set_state(r, "unhealthy", "(health check failed)")
                safe_stop(r)

    # 4. автоскейлинг и приведение к желаемому состоянию
    live = live_list()
    autoscale(live)
    desired = STATE["desired"]
    with LOCK:
        alive = [a for a, h in HOSTS.items() if h["alive"]]
    if not alive:
        return

    def load(a):
        return sum(1 for r in live if r["host"] == a)

    if len(live) < desired:
        while len(live) < desired:
            if not start_replica(min(alive, key=load)):
                break
            live = live_list()
    elif len(live) > desired:
        while len(live) > desired:
            a = max(alive, key=load)
            victim = max((r for r in live if r["host"] == a), key=lambda r: r["started"])
            safe_stop(victim)
            set_state(victim, "stopped", "(scale down)")
            live = live_list()
    else:
        loads = {a: load(a) for a in alive}
        lo, hi = min(loads, key=loads.get), max(loads, key=loads.get)
        if loads[hi] - loads[lo] >= 2:  # ребалансировка: сначала старт на лёгком хосте,
            log(f"rebalance: {hi} -> {lo}")  # на след. итерации лишняя реплика снимется с тяжёлого
            start_replica(lo)


def loop():
    while True:
        try:
            reconcile()
        except Exception as e:
            log(f"reconcile error: {e!r}")
        time.sleep(INTERVAL)


def status():
    now = time.time()
    with LOCK:
        reps = [{"id": r["id"], "host": r["host"], "port": r["port"], "state": r["state"],
                 "uptime_sec": int(now - r["started"]) if r["state"] in ("starting", "running") else 0}
                for r in REPLICAS.values()]
        hosts = [{"addr": a, "alive": h["alive"],
                  "replicas": sum(1 for r in REPLICAS.values()
                                  if r["host"] == a and r["state"] in ("starting", "running"))}
                 for a, h in HOSTS.items()]
        return {"desired": STATE["desired"],
                "running": sum(1 for r in REPLICAS.values() if r["state"] == "running"),
                "rps_10s": round(len(REQS) / 10, 2), "autoscale": AUTOSCALE,
                "hosts": hosts, "replicas": reps, "events": list(EVENTS)[-15:]}


class Handler(BaseHTTPRequestHandler):
    def log_message(self, *a):
        pass

    def reply(self, code, obj):
        body = json.dumps(obj, ensure_ascii=False).encode()
        self.send_response(code)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def body(self):
        n = int(self.headers.get("Content-Length", 0))
        return json.loads(self.rfile.read(n)) if n else {}

    def proxy(self):
        REQS.append(time.time())
        with LOCK:
            cands = [r for r in REPLICAS.values() if r["state"] == "running"]
            STATE["rr"] += 1
            k = STATE["rr"]
        if not cands:
            return self.reply(503, {"error": "no running replicas"})
        n = int(self.headers.get("Content-Length", 0))
        data = self.rfile.read(n) if n else None
        path = self.path[4:] or "/"
        for i in range(len(cands)):  # round-robin с переходом на следующую при ошибке
            r = cands[(k + i) % len(cands)]
            req = urllib.request.Request(r["url"] + path, data=data, method=self.command)
            try:
                with urllib.request.urlopen(req, timeout=10) as resp:
                    code, out = resp.status, resp.read()
            except urllib.error.HTTPError as e:
                code, out = e.code, e.read()
            except Exception:
                continue
            self.send_response(code)
            self.send_header("Content-Type", "application/json")
            self.send_header("X-Replica", r["id"])
            self.send_header("Content-Length", str(len(out)))
            self.end_headers()
            self.wfile.write(out)
            return
        self.reply(502, {"error": "all replicas failed"})

    def admin_ok(self):
        if TOKEN and self.headers.get("X-Token") != TOKEN:
            self.reply(401, {"error": "unauthorized"})
            return False
        return True

    def route(self):
        p = self.path.split("?")[0]
        if p == "/app" or p.startswith("/app/"):
            return self.proxy()
        if p == "/status" and self.command == "GET":
            return self.reply(200, status())
        if p == "/scale" and self.command == "POST":
            if not self.admin_ok():
                return
            try:
                n = int(self.body()["replicas"])
                assert 0 <= n <= 100
            except Exception:
                return self.reply(400, {"error": 'expected {"replicas": 0..100}'})
            STATE["desired"] = n
            log(f"scale request: desired = {n}")
            return self.reply(200, {"desired": n})
        if p == "/hosts" and self.command == "POST":
            if not self.admin_ok():
                return
            addr = add_host(self.body().get("addr", ""))
            return self.reply(200, {"host": addr})
        self.reply(404, {"error": "not found"})

    do_GET = do_POST = do_PUT = do_DELETE = route


if __name__ == "__main__":
    for a in filter(None, (x.strip() for x in os.getenv("HOSTS", "").split(","))):
        add_host(a)
    threading.Thread(target=loop, daemon=True).start()
    print(f"controller listening on :{PORT}")
    ThreadingHTTPServer(("0.0.0.0", PORT), Handler).serve_forever()
