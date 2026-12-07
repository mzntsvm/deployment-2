#!/usr/bin/env python3
"""Сервис полезной нагрузки (СПП). Порт и id реплики приходят через env от агента."""
import json
import os
import random
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

PORT = int(os.getenv("PORT", "8001"))
RID = os.getenv("REPLICA_ID", str(os.getpid()))
START = time.time()
served = 0


class Handler(BaseHTTPRequestHandler):
    def log_message(self, *a):
        pass

    def handle_any(self):
        global served
        if self.path == "/health":
            out = {"ok": True}
        elif self.path == "/crash":  # для демонстрации падения реплики
            out = {"crashing": RID}
            threading.Timer(0.2, lambda: os._exit(1)).start()
        else:
            time.sleep(random.uniform(0.05, 0.15))  # имитация работы
            served += 1
            out = {"replica": RID, "pid": os.getpid(), "served": served,
                   "uptime_sec": int(time.time() - START)}
        body = json.dumps(out).encode()
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    do_GET = do_POST = handle_any


if __name__ == "__main__":
    ThreadingHTTPServer(("0.0.0.0", PORT), Handler).serve_forever()
