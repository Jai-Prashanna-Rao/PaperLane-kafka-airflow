"""Supervise Paperlane's private processes on one small app server."""
import json
import os
import signal
import socket
import sqlite3
import subprocess
import sys
import threading
import time
from http.server import BaseHTTPRequestHandler, HTTPServer
from pathlib import Path

ROOT = Path(os.environ["PAPERLANE_HOME"])
BIN = Path(os.environ["KAFKA_HOME"]) / "bin"
CONFIG = str(ROOT / "server.properties")
CHILDREN = {}
state = "starting"


def port_ready(port):
    try:
        with socket.create_connection(("127.0.0.1", port), timeout=1):
            return True
    except OSError:
        return False


class Status(BaseHTTPRequestHandler):
    def log_message(self, *args):
        pass

    def do_GET(self):
        if self.path not in ("/", "/health"):
            return self.send_error(404)
        result = {"service": "Paperlane", "state": state}
        if state == "running":
            result.update(kafka=port_ready(9092), airflow_api=port_ready(8080))
            csv = ROOT / "warehouse/daily_sales.csv"
            if csv.exists():
                result["report_age_seconds"] = max(0, int(time.time() - csv.stat().st_mtime))
                with sqlite3.connect((csv.parent / "orders.db").as_uri() + "?mode=ro", uri=True) as db:
                    result["orders"] = db.execute("SELECT count(*) FROM silver").fetchone()[0]
        data = json.dumps(result).encode()
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.send_header("Cache-Control", "no-store")
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)


def start(name, args):
    print("Starting", name)
    CHILDREN[name] = subprocess.Popen(args, start_new_session=True)


def supervise():
    global state
    subprocess.run(["bash", "scripts/server-deps.sh"], check=True)
    config = ["--config", CONFIG]
    if not (ROOT / "broker/meta.properties").exists():
        tool = str(BIN / "kafka-storage.sh")
        cluster = subprocess.check_output([tool, "random-uuid"], text=True).strip()
        subprocess.run([tool, "format", "--cluster-id", cluster, *config], check=True)
    subprocess.run(["airflow", "db", "migrate"], check=True)
    commands = {
        "broker": [str(BIN / "kafka-server-start.sh"), CONFIG],
        "execution": ["airflow", "api-server", "--apps", "execution", "-H", "127.0.0.1", "-w", "1"],
        "parser": ["airflow", "dag-processor"],
        "scheduler": ["airflow", "scheduler"],
        "firebase": [sys.executable, "-m", "retail.firebase_import"],
        "register": [sys.executable, "-m", "retail.register"],
    }
    start("broker", commands["broker"])
    for _ in range(120):
        if port_ready(9092):
            break
        if CHILDREN["broker"].poll() is not None:
            raise RuntimeError("Broker failed to start")
        time.sleep(1)
    else:
        raise RuntimeError("Broker startup timed out")
    for name, cmd in list(commands.items())[1:]:
        start(name, cmd)
    state = "running"
    cleanup = 0
    while True:
        time.sleep(10)
        for name, child in list(CHILDREN.items()):
            if child.poll() is not None:
                print(name, "exited", child.returncode)
                start(name, commands[name])
        if time.time() > cleanup:
            for path in (ROOT / "airflow/logs").rglob("*.log*"):
                if path.is_file() and path.stat().st_mtime < time.time() - 7 * 86400:
                    path.unlink(missing_ok=True)
            cleanup = time.time() + 86400


def stop(*_):
    raise SystemExit(0)


if __name__ == "__main__":
    signal.signal(signal.SIGTERM, stop)
    server = HTTPServer(("0.0.0.0", int(os.getenv("PORT", "8095"))), Status)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    try:
        supervise()
    finally:
        for proc in reversed(list(CHILDREN.values())):
            if proc.poll() is None:
                proc.terminate()
        for proc in CHILDREN.values():
            try:
                proc.wait(timeout=8)
            except subprocess.TimeoutExpired:
                proc.kill()
