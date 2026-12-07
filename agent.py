#!/usr/bin/env python3
"""Сервис-агент (СА). Запуск: TOKEN=secret python3 agent.py [порт=9000]

API:
  GET    /health
  GET    /replicas          -> список локальных реплик
  POST   /replicas          -> {"id","port","filename","code","env"} запустить реплику
  DELETE /replicas/<id>     -> остановить реплику
Конфигурация запуска (код, env, порт) приходит в запросе, на диске агента ничего не хранится.
"""
import json
import os
import shutil
import signal
import subprocess
import sys
import tempfile
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

TOKEN = os.getenv("TOKEN", "")
PORT = int(sys.argv[1]) if len(sys.argv) > 1 else 9000
REPLICAS = {}  # id -> {proc, port, started, dir}
LOCK = threading.Lock()


def view(rid, r):
    alive = r["proc"].poll() is None
    return {"id": rid, "port": r["port"], "pid": r["proc"].pid,
            "state": "running" if alive else "exited",
            "uptime_sec": int(time.time() - r["started"])}


def start(spec):
    rid = spec["id"]
    d = tempfile.mkdtemp(prefix=f"replica-{rid}-")
    path = os.path.join(d, spec.get("filename", "payload.py"))
    with open(path, "w") as f:
        f.write(spec["code"])
    env = dict(os.environ, **spec.get("env", {}), REPLICA_ID=rid)
    proc = subprocess.Popen([sys.executable, path], cwd=d, env=env,
                            stdout=open(os.path.join(d, "out.log"), "ab"),
                            stderr=subprocess.STDOUT)
    with LOCK:
        REPLICAS[rid] = {"proc": proc, "port": spec["port"],
                         "started": time.time(), "dir": d}


def stop(rid):
    with LOCK:
        r = REPLICAS.pop(rid, None)
    if not r:
        return False
    p = r["proc"]
    if p.poll() is None:
        p.terminate()
        try:
            p.wait(3)
        except subprocess.TimeoutExpired:
            p.kill()
    shutil.rmtree(r["dir"], ignore_errors=True)
    return True


class Handler(BaseHTTPRequestHandler):
    def log_message(self, *a):
        pass

    def send(self, code, obj):
        body = json.dumps(obj).encode()
        self.send_response(code)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def authed(self):
        if TOKEN and self.headers.get("X-Token") != TOKEN:
            self.send(401, {"error": "unauthorized"})
            return False
        return True

    def do_GET(self):
        if not self.authed():
            return
        if self.path == "/health":
            self.send(200, {"ok": True})
        elif self.path == "/replicas":
            with LOCK:
                items = list(REPLICAS.items())
            self.send(200, [view(k, v) for k, v in items])
        else:
            self.send(404, {})

    def do_POST(self):
        if not self.authed():
            return
        if self.path != "/replicas":
            return self.send(404, {})
        spec = json.loads(self.rfile.read(int(self.headers.get("Content-Length", 0))))
        try:
            start(spec)
        except Exception as e:
            return self.send(500, {"error": str(e)})
        self.send(201, {"id": spec["id"]})

    def do_DELETE(self):
        if not self.authed():
            return
        if self.path.startswith("/replicas/"):
            ok = stop(self.path.rsplit("/", 1)[-1])
            self.send(200 if ok else 404, {})
        else:
            self.send(404, {})


def shutdown(*_):
    for rid in list(REPLICAS):
        stop(rid)
    os._exit(0)


if __name__ == "__main__":
    signal.signal(signal.SIGTERM, shutdown)
    signal.signal(signal.SIGINT, shutdown)
    print(f"agent listening on :{PORT}")
    ThreadingHTTPServer(("0.0.0.0", PORT), Handler).serve_forever()
