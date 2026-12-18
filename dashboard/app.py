#!/usr/bin/env python3
"""
Dashboard Gráfico en Tiempo Real — Pipeline Distribuido Binance Spot (MongoDB CP + HDFS + Hive 4)
Servidor ligero basado únicamente en la librería estándar de Python + pymongo + python-dotenv + certifi.
No consume RAM adicional en Docker (~25 MB en host) y permite visualizar y controlar el proyecto en vivo.

Uso:
    .venv/bin/python dashboard/app.py
    Abrir en navegador: http://localhost:8050
"""

from __future__ import annotations

import argparse
import collections
import csv
import json
import mimetypes
import os
import shutil
import signal
import subprocess
import sys
import threading
import time
import urllib.parse
import webbrowser
from datetime import datetime, timezone
from http import HTTPStatus
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any

from dotenv import load_dotenv
from pymongo import MongoClient
from pymongo.errors import OperationFailure, PyMongoError

try:
    import certifi

    DEFAULT_CA_BUNDLE = certifi.where()
except ImportError:
    DEFAULT_CA_BUNDLE = ""

DASHBOARD_DIR = Path(__file__).resolve().parent
ROOT_DIR = DASHBOARD_DIR.parent
STATIC_DIR = DASHBOARD_DIR / "static"
CHARTS_DIR = ROOT_DIR / "docs" / "charts"
METRICS_DIR = ROOT_DIR / "ingestion" / "metrics"
RESULTS_DIR = ROOT_DIR / "analytics" / "results"

IS_WINDOWS = os.name == "nt"


def find_bash() -> str | None:
    """Devuelve el bash a usar para los scripts .sh.

    En macOS/Linux es el bash del sistema. En Windows se busca Git Bash (incluido en
    Git for Windows); se evita C:\\Windows\\System32\\bash.exe porque ese es WSL, que no
    ve la misma ruta del repositorio ni necesariamente el mismo Docker.
    """
    if not IS_WINDOWS:
        return shutil.which("bash") or "bash"
    candidates = []
    git = shutil.which("git")
    if git:
        git_root = Path(git).resolve().parent.parent  # ...\Git\cmd\git.exe -> ...\Git
        candidates += [git_root / "bin" / "bash.exe", git_root / "usr" / "bin" / "bash.exe"]
    for env_var in ("ProgramFiles", "ProgramW6432", "ProgramFiles(x86)", "LOCALAPPDATA"):
        base = os.environ.get(env_var)
        if base:
            candidates += [Path(base) / "Git" / "bin" / "bash.exe", Path(base) / "Programs" / "Git" / "bin" / "bash.exe"]
    on_path = shutil.which("bash")
    if on_path and "system32" not in on_path.lower():
        candidates.append(Path(on_path))
    for c in candidates:
        if c.is_file():
            return str(c)
    return None


BASH_MISSING_MSG = (
    "No se encontró Git Bash. En Windows, instala Git for Windows (https://git-scm.com/download/win) "
    "para poder ejecutar los scripts .sh desde el dashboard."
)

load_dotenv(ROOT_DIR / ".env")

COINS = ["BTCUSDT", "ETHUSDT", "BNBUSDT", "SOLUSDT", "XRPUSDT"]

EXPECTED_CONTAINERS = [
    # MongoDB Sharded Cluster (10)
    {"name": "infrastructure-mongos-1", "short": "mongos", "layer": "mongodb", "group": "Router"},
    {"name": "infrastructure-cfg1-1", "short": "cfg1", "layer": "mongodb", "group": "cfgRS"},
    {"name": "infrastructure-cfg2-1", "short": "cfg2", "layer": "mongodb", "group": "cfgRS"},
    {"name": "infrastructure-cfg3-1", "short": "cfg3", "layer": "mongodb", "group": "cfgRS"},
    {"name": "infrastructure-s1a-1", "short": "s1a", "layer": "mongodb", "group": "shard1RS"},
    {"name": "infrastructure-s1b-1", "short": "s1b", "layer": "mongodb", "group": "shard1RS"},
    {"name": "infrastructure-s1c-1", "short": "s1c", "layer": "mongodb", "group": "shard1RS"},
    {"name": "infrastructure-s2a-1", "short": "s2a", "layer": "mongodb", "group": "shard2RS"},
    {"name": "infrastructure-s2b-1", "short": "s2b", "layer": "mongodb", "group": "shard2RS"},
    {"name": "infrastructure-s2c-1", "short": "s2c", "layer": "mongodb", "group": "shard2RS"},
    # Hadoop HDFS (3)
    {"name": "proyecto-hdfs-namenode", "short": "namenode", "layer": "hdfs", "group": "HDFS Master"},
    {"name": "proyecto-hdfs-datanode-1", "short": "datanode-1", "layer": "hdfs", "group": "HDFS Storage"},
    {"name": "proyecto-hdfs-datanode-2", "short": "datanode-2", "layer": "hdfs", "group": "HDFS Storage"},
    # Apache Hive 4 OLAP (3)
    {"name": "proyecto-hive-metastore-db", "short": "postgres-db", "layer": "hive", "group": "Catalog DB"},
    {"name": "proyecto-hive-metastore", "short": "metastore", "layer": "hive", "group": "Thrift :9083"},
    {"name": "proyecto-hive-server2", "short": "hiveserver2", "layer": "hive", "group": "JDBC :10000"},
]


class ProcessManager:
    """Gestiona procesos en vivo (consumidor WebSocket y tareas de pipeline/demo) y captura sus logs."""

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self.consumer_proc: subprocess.Popen[str] | None = None
        self.consumer_logs: collections.deque[str] = collections.deque(maxlen=120)
        self.task_proc: subprocess.Popen[str] | None = None
        self.task_name: str = ""
        self.task_logs: collections.deque[str] = collections.deque(maxlen=220)
        self.task_exit_code: int | None = None

    def _log_consumer(self, line: str) -> None:
        ts = datetime.now().strftime("%H:%M:%S")
        self.consumer_logs.append(f"[{ts}] {line.rstrip()}")

    def _log_task(self, line: str) -> None:
        ts = datetime.now().strftime("%H:%M:%S")
        self.task_logs.append(f"[{ts}] {line.rstrip()}")

    def is_consumer_running_managed(self) -> bool:
        with self._lock:
            return self.consumer_proc is not None and self.consumer_proc.poll() is None

    def get_external_consumer_pids(self) -> list[int]:
        managed_pid = self.consumer_proc.pid if self.consumer_proc and self.consumer_proc.poll() is None else -1
        if IS_WINDOWS:
            # Windows no tiene pgrep: se consulta la línea de comandos de los procesos vía CIM.
            cmd = [
                "powershell", "-NoProfile", "-Command",
                "Get-CimInstance Win32_Process -Filter \"Name LIKE 'python%'\" "
                "| Where-Object { $_.CommandLine -like '*ingestion?consumer.py*' } "
                "| Select-Object -ExpandProperty ProcessId",
            ]
            timeout = 5
        else:
            cmd = ["pgrep", "-f", "ingestion/consumer.py"]
            timeout = 1.5
        try:
            res = subprocess.run(
                cmd,
                capture_output=True,
                text=True,
                timeout=timeout,
                check=False,
            )
            pids = []
            for tok in res.stdout.splitlines():
                tok = tok.strip()
                if tok.isdigit():
                    pid = int(tok)
                    if pid != managed_pid and pid != os.getpid():
                        pids.append(pid)
            if not IS_WINDOWS and pids:
                # pgrep -f también encuentra cualquier proceso cuyo comando mencione el archivo
                # (un editor, `tail -f`, una terminal). Solo se aceptan procesos de Python,
                # para no enviarle Ctrl+C a otro programa al pulsar "Detener".
                ps = subprocess.run(
                    ["ps", "-o", "pid=,comm=", "-p", ",".join(map(str, pids))],
                    capture_output=True, text=True, timeout=1.5, check=False,
                )
                pids = [
                    int(parts[0]) for parts in (l.split(None, 1) for l in ps.stdout.splitlines())
                    if len(parts) == 2 and parts[0].isdigit() and "python" in parts[1].lower()
                ]
            return pids
        except Exception:
            return []

    def start_consumer(self) -> tuple[bool, str]:
        if self.is_consumer_running_managed():
            return False, "El consumidor ya está corriendo desde el dashboard."
        ext = self.get_external_consumer_pids()
        if ext:
            return False, f"El consumidor ya está corriendo en otra terminal (PID {ext[0]})."

        env = os.environ.copy()
        if DEFAULT_CA_BUNDLE and not env.get("SSL_CERT_FILE"):
            env["SSL_CERT_FILE"] = DEFAULT_CA_BUNDLE
        env["PYTHONUNBUFFERED"] = "1"

        with self._lock:
            self.consumer_logs.clear()
            self._log_consumer("Iniciando ingestion/consumer.py conectado a wss://stream.binance.com:9443 ...")
            proc = subprocess.Popen(
                [sys.executable, "-u", str(ROOT_DIR / "ingestion" / "consumer.py")],
                cwd=str(ROOT_DIR),
                env=env,
                stdout=subprocess.PIPE,
                stderr=subprocess.STDOUT,
                text=True,
                bufsize=1,
                # En Windows, un grupo de procesos propio permite enviarle CTRL_BREAK_EVENT al detenerlo.
                creationflags=subprocess.CREATE_NEW_PROCESS_GROUP if IS_WINDOWS else 0,
            )
            self.consumer_proc = proc

        def _reader() -> None:
            assert proc.stdout is not None
            for line in proc.stdout:
                self._log_consumer(line)
            rc = proc.wait()
            self._log_consumer(f"Consumidor finalizado (código {rc}).")

        threading.Thread(target=_reader, daemon=True).start()
        return True, f"Consumidor iniciado (PID {proc.pid})."

    def stop_consumer(self) -> tuple[bool, str]:
        with self._lock:
            proc = self.consumer_proc
        if proc is not None and proc.poll() is None:
            # SIGINT (Ctrl+C) en macOS/Linux; en Windows SIGINT no se puede enviar a otro proceso,
            # así que se usa CTRL_BREAK_EVENT, que consumer.py trata igual que Ctrl+C.
            stop_signal = signal.CTRL_BREAK_EVENT if IS_WINDOWS else signal.SIGINT
            self._log_consumer("Enviando señal de cierre para vaciar buffers pendientes en MongoDB y cerrar limpio...")
            try:
                proc.send_signal(stop_signal)
                proc.wait(timeout=6)
            except subprocess.TimeoutExpired:
                proc.terminate()
                return True, "El consumidor no respondió a tiempo y se forzó su cierre (pueden perderse los últimos lotes)."
            return True, "Consumidor detenido limpiamente (buffers guardados)."

        ext = self.get_external_consumer_pids()
        if ext and IS_WINDOWS:
            # Forzar el cierre (TerminateProcess) perdería los buffers pendientes.
            return False, (
                f"El consumidor corre en otra terminal (PID {ext[0]}). "
                "Detenlo con Ctrl+C en esa ventana para que guarde los lotes pendientes."
            )
        if ext:
            try:
                os.kill(ext[0], signal.SIGINT)
                return True, f"Señal SIGINT enviada al consumidor externo (PID {ext[0]})."
            except OSError as exc:
                return False, f"No se pudo detener el consumidor externo: {exc}"
        return False, "El consumidor no está en ejecución."

    def is_task_running(self) -> bool:
        with self._lock:
            return self.task_proc is not None and self.task_proc.poll() is None

    def start_background_task(self, name: str, cmd: list[str]) -> tuple[bool, str]:
        if self.is_task_running():
            return False, f"Ya hay una tarea en ejecución: {self.task_name}"

        with self._lock:
            self.task_name = name
            self.task_exit_code = None
            self.task_logs.clear()
            self._log_task(f"=== Iniciando tarea: {name} ===")
            self._log_task("$ " + " ".join(cmd))
            env = os.environ.copy()
            # Evita que Git Bash (Windows) convierta rutas como /tmp/x en C:/.../tmp/x
            # al pasarlas a docker exec. No tiene efecto en macOS/Linux.
            env["MSYS_NO_PATHCONV"] = "1"
            env["PYTHONUNBUFFERED"] = "1"
            proc = subprocess.Popen(
                cmd,
                cwd=str(ROOT_DIR),
                env=env,
                stdout=subprocess.PIPE,
                stderr=subprocess.STDOUT,
                text=True,
                bufsize=1,
            )
            self.task_proc = proc

        def _reader() -> None:
            assert proc.stdout is not None
            for line in proc.stdout:
                self._log_task(line)
            rc = proc.wait()
            with self._lock:
                self.task_exit_code = rc
            self._log_task(f"=== Tarea finalizada ({name}) con código {rc} ===")

        threading.Thread(target=_reader, daemon=True).start()
        return True, f"Tarea iniciada: {name}"


PROC_MGR = ProcessManager()

# Clientes Mongo reutilizables con timeouts cortos para nunca bloquear la UI
_MONGO_LOCK = threading.Lock()
_ANALYST_CLIENT: MongoClient[Any] | None = None
_ADMIN_CLIENT: MongoClient[Any] | None = None


def _build_mongo_uri(user_var: str, pass_var: str, default_user: str) -> str:
    user = urllib.parse.quote_plus(os.environ.get(user_var, default_user))
    pwd = urllib.parse.quote_plus(os.environ.get(pass_var, ""))
    return f"mongodb://{user}:{pwd}@localhost:27017/?authSource=admin"


def get_analyst_client() -> MongoClient[Any]:
    global _ANALYST_CLIENT
    with _MONGO_LOCK:
        if _ANALYST_CLIENT is None:
            uri = _build_mongo_uri("ANALYST_USER", "ANALYST_PASS", "analyst")
            _ANALYST_CLIENT = MongoClient(
                uri,
                serverSelectionTimeoutMS=700,
                connectTimeoutMS=700,
                socketTimeoutMS=1200,
            )
        return _ANALYST_CLIENT


def get_admin_client() -> MongoClient[Any]:
    global _ADMIN_CLIENT
    with _MONGO_LOCK:
        if _ADMIN_CLIENT is None:
            uri = _build_mongo_uri("ADMIN_USER", "ADMIN_PASS", "admin")
            _ADMIN_CLIENT = MongoClient(
                uri,
                serverSelectionTimeoutMS=700,
                connectTimeoutMS=700,
                socketTimeoutMS=1200,
            )
        return _ADMIN_CLIENT


def serialize_doc(doc: dict[str, Any]) -> dict[str, Any]:
    out: dict[str, Any] = {}
    for k, v in doc.items():
        if k == "_id":
            out[k] = str(v)
        elif isinstance(v, datetime):
            out[k] = v.astimezone(timezone.utc).isoformat()
        else:
            out[k] = v
    return out


def get_docker_topology() -> dict[str, Any]:
    try:
        res = subprocess.run(
            ["docker", "ps", "-a", "--format", "{{.Names}}\t{{.State}}\t{{.Status}}"],
            capture_output=True,
            text=True,
            timeout=2.5,
            check=False,
        )
        if res.returncode != 0:
            return {"docker_running": False, "containers": [], "running_count": 0, "total_expected": 16}
    except Exception:
        return {"docker_running": False, "containers": [], "running_count": 0, "total_expected": 16}

    raw_map: dict[str, tuple[str, str]] = {}
    for line in res.stdout.splitlines():
        parts = line.split("\t")
        if len(parts) >= 3:
            raw_map[parts[0].strip()] = (parts[1].strip(), parts[2].strip())

    # Consultar roles PRIMARY / SECONDARY desde mongos si está activo
    rs_roles: dict[str, str] = {}
    mongos_running = raw_map.get("infrastructure-mongos-1", ("", ""))[0] == "running"
    if mongos_running:
        try:
            stats = get_admin_client().admin.command("connPoolStats")
            rsets = stats.get("replicaSets", {})
            for rs_name in ("cfgRS", "shard1RS", "shard2RS"):
                hosts = rsets.get(rs_name, {}).get("hosts", [])
                for h in hosts:
                    host_short = str(h.get("addr", "")).split(":")[0]
                    if not h.get("ok", False):
                        rs_roles[host_short] = "DOWN"
                    elif h.get("ismaster") or h.get("isWritablePrimary"):
                        rs_roles[host_short] = "PRIMARY"
                    elif h.get("secondary"):
                        rs_roles[host_short] = "SECONDARY"
        except Exception:
            pass

    containers = []
    running_count = 0
    for item in EXPECTED_CONTAINERS:
        state, status_text = raw_map.get(item["name"], ("missing", "No creado"))
        is_up = state == "running"
        if is_up:
            running_count += 1
        role = rs_roles.get(item["short"], "")
        if not is_up and item["group"] in ("cfgRS", "shard1RS", "shard2RS"):
            role = "DOWN"
        containers.append(
            {
                **item,
                "state": state,
                "status_text": status_text,
                "running": is_up,
                "role": role,
            }
        )

    # Detectar si shard1RS está en plena elección Raft (nodos arriba pero sin PRIMARY reportado aún)
    for rs_group in ("shard1RS", "shard2RS"):
        group_nodes = [c for c in containers if c["group"] == rs_group]
        up_nodes = [c for c in group_nodes if c["running"]]
        has_primary = any(c["role"] == "PRIMARY" for c in up_nodes)
        if up_nodes and not has_primary and mongos_running:
            for c in up_nodes:
                if not c["role"] or c["role"] == "SECONDARY":
                    c["role"] = "ELECTING..."

    return {
        "docker_running": True,
        "containers": containers,
        "running_count": running_count,
        "total_expected": len(EXPECTED_CONTAINERS),
    }


def get_latest_ingestion_metrics() -> dict[str, Any]:
    if not METRICS_DIR.exists():
        return {"has_metrics": False}
    files = sorted(METRICS_DIR.glob("ingestion_metrics_*.csv"))
    if not files:
        return {"has_metrics": False}

    latest_file = files[-1]
    rows: list[dict[str, Any]] = []
    try:
        with latest_file.open("r", encoding="utf-8", newline="") as f:
            for r in csv.DictReader(f):
                rows.append(
                    {
                        "timestamp_utc": r.get("timestamp_utc", ""),
                        "elapsed_seconds": float(r.get("elapsed_seconds") or 0),
                        "received": int(float(r.get("received") or 0)),
                        "saved": int(float(r.get("saved") or 0)),
                        "duplicates": int(float(r.get("duplicates") or 0)),
                        "pending": int(float(r.get("pending") or 0)),
                        "disconnects": int(float(r.get("disconnects") or 0)),
                    }
                )
    except Exception:
        return {"has_metrics": False}

    if not rows:
        return {"has_metrics": False, "file": latest_file.name}

    last = rows[-1]
    avg_rate = round(last["received"] / last["elapsed_seconds"], 1) if last["elapsed_seconds"] > 0 else 0.0
    instant_rate = avg_rate
    if len(rows) >= 2:
        dt = rows[-1]["elapsed_seconds"] - rows[-2]["elapsed_seconds"]
        dr = rows[-1]["received"] - rows[-2]["received"]
        if dt > 0:
            instant_rate = round(dr / dt, 1)

    # Serie de tasas por intervalo para sparkline
    history = []
    tail = rows[-25:]
    for idx, item in enumerate(tail):
        if idx == 0:
            rate = round(item["received"] / item["elapsed_seconds"], 1) if item["elapsed_seconds"] > 0 else 0.0
        else:
            dt = item["elapsed_seconds"] - tail[idx - 1]["elapsed_seconds"]
            dr = item["received"] - tail[idx - 1]["received"]
            rate = round(dr / dt, 1) if dt > 0 else 0.0
        history.append(
            {
                "elapsed": item["elapsed_seconds"],
                "received": item["received"],
                "saved": item["saved"],
                "rate": max(rate, 0.0),
            }
        )

    consistent = last["received"] == (last["saved"] + last["duplicates"] + last["pending"])
    return {
        "has_metrics": True,
        "file": latest_file.name,
        "latest": last,
        "avg_eps": avg_rate,
        "instant_eps": instant_rate,
        "zero_loss_verified": consistent,
        "history": history,
    }


def get_mongo_live_snapshot(mongos_running: bool, chart_symbol: str = "BTCUSDT") -> dict[str, Any]:
    if chart_symbol not in COINS:
        chart_symbol = "BTCUSDT"
    if not mongos_running:
        return {
            "connected": False,
            "trades_count": 0,
            "book_count": 0,
            "tickers": [],
            "recent_trades": [],
            "chart_symbol": chart_symbol,
            "price_series": [],
        }

    try:
        client = get_analyst_client()
        db = client["binance"]
        trades_col = db["trades"]
        book_col = db["book"]

        trades_count = trades_col.estimated_document_count()
        book_count = book_col.estimated_document_count()

        tickers = []
        for sym in COINS:
            t0 = time.perf_counter()
            latest_trade = trades_col.find_one({"s": sym}, sort=[("T", -1)])
            query_ms = round((time.perf_counter() - t0) * 1000.0, 2)
            latest_book = book_col.find_one({"s": sym}, sort=[("ingested_at", -1)])  # usa el índice de la shard key {s, ingested_at}

            bid = float(latest_book["b"]) if latest_book and "b" in latest_book else None
            ask = float(latest_book["a"]) if latest_book and "a" in latest_book else None
            spread_bps = None
            if bid and ask and bid > 0:
                mid = (ask + bid) / 2.0
                spread_bps = round(((ask - bid) / mid) * 10000.0, 4)

            tickers.append(
                {
                    "symbol": sym,
                    "price": latest_trade.get("p") if latest_trade else None,
                    "qty": latest_trade.get("q") if latest_trade else None,
                    "agg_trade_id": latest_trade.get("a") if latest_trade else None,
                    "trade_time_ms": latest_trade.get("T") if latest_trade else None,
                    "is_buyer_maker": latest_trade.get("m") if latest_trade else None,
                    "best_bid": latest_book.get("b") if latest_book else None,
                    "best_ask": latest_book.get("a") if latest_book else None,
                    "spread_bps": spread_bps,
                    "query_ms": query_ms,
                }
            )

        # Una consulta por par usa el índice {s: 1, T: -1} (lee 18 documentos por par);
        # un find({}) ordenado por T sin filtrar por s recorría toda la colección.
        recent_docs = []
        for sym in COINS:
            recent_docs.extend(trades_col.find({"s": sym}, sort=[("T", -1)], limit=18))
        recent_docs.sort(key=lambda d: d.get("T", 0), reverse=True)
        recent_trades = [serialize_doc(d) for d in recent_docs[:18]]

        # Últimos 40 trades del par seleccionado usando índice {s: 1, T: -1} para gráfica en vivo
        series_cursor = trades_col.find(
            {"s": chart_symbol},
            {"_id": 0, "p": 1, "q": 1, "T": 1, "m": 1, "a": 1},
            sort=[("T", -1)],
            limit=40,
        )
        price_series = [
            {
                "t": int(d.get("T", 0)),
                "p": float(d.get("p", 0)),
                "q": float(d.get("q", 0)),
                "m": bool(d.get("m", False)),
                "a": d.get("a"),
            }
            for d in reversed(list(series_cursor))
            if d.get("p") is not None
        ]

        return {
            "connected": True,
            "trades_count": trades_count,
            "book_count": book_count,
            "total_events": trades_count + book_count,
            "tickers": tickers,
            "recent_trades": recent_trades,
            "chart_symbol": chart_symbol,
            "price_series": price_series,
        }
    except Exception as exc:
        return {
            "connected": False,
            "error": str(exc),
            "trades_count": 0,
            "book_count": 0,
            "tickers": [],
            "recent_trades": [],
            "chart_symbol": chart_symbol,
            "price_series": [],
        }


def load_csv_rows(path: Path, delimiter: str = ",") -> list[dict[str, str]]:
    if not path.exists():
        return []
    try:
        with path.open("r", encoding="utf-8", newline="") as f:
            rows = list(csv.DictReader(f, delimiter=delimiter))
        cleaned = []
        for row in rows:
            norm = {(k.split(".")[-1] if k else ""): (v or "").strip() for k, v in row.items() if k}
            if any(norm.values()):
                cleaned.append(norm)
        return cleaned
    except Exception:
        return []


def get_analytics_payload() -> dict[str, Any]:
    lineage_rows = load_csv_rows(RESULTS_DIR / "q7_data_lineage_sample.tsv", delimiter="\t")
    if not lineage_rows:
        lineage_rows = load_csv_rows(RESULTS_DIR / "q7_data_lineage_sample.csv")

    charts = [
        p.name
        for p in sorted(CHARTS_DIR.glob("*.png"))
        if p.is_file()
    ]

    return {
        "metadata": load_csv_rows(ROOT_DIR / "analytics" / "data" / "token_metadata.csv"),
        "q1_suspicious_minutes": load_csv_rows(RESULTS_DIR / "q1_top_suspicious_minutes.csv"),
        "q2_repeated_sizes": load_csv_rows(RESULTS_DIR / "q2_most_repeated_sizes.csv"),
        "q3_zero_price_impact": load_csv_rows(RESULTS_DIR / "q3_high_volume_zero_price_change.csv"),
        "q4_hourly_anomalies": load_csv_rows(RESULTS_DIR / "q4_hourly_anomalies.csv"),
        "q5_volume_quality": load_csv_rows(RESULTS_DIR / "q5_volume_quality_ranking.csv"),
        "q6_spread_vs_anomalies": load_csv_rows(RESULTS_DIR / "q6_spread_vs_anomalies.csv"),
        "q7_lineage": lineage_rows[0] if lineage_rows else {},
        "charts": charts,
    }


def run_rbac_live_check() -> dict[str, Any]:
    """Ejecuta en vivo las 4 pruebas de mínimo privilegio contra mongos."""
    checks: list[dict[str, Any]] = []

    # 1. analyst lee trades (DEBE FUNCIONAR)
    try:
        doc = get_analyst_client()["binance"]["trades"].find_one({}, {"_id": 0, "s": 1, "a": 1, "p": 1})
        checks.append(
            {
                "test": "1. Usuario 'analyst' lee binance.trades",
                "expected": "PERMITIDO",
                "passed": True,
                "detail": f"Lectura exitosa: {json.dumps(doc)}" if doc else "Lectura permitida (colección vacía).",
            }
        )
    except PyMongoError as exc:
        checks.append(
            {
                "test": "1. Usuario 'analyst' lee binance.trades",
                "expected": "PERMITIDO",
                "passed": False,
                "detail": str(exc),
            }
        )

    # 2. analyst intenta insertar (DEBE FALLAR con not authorized)
    try:
        get_analyst_client()["binance"]["trades"].insert_one({"hack_attempt": True})
        checks.append(
            {
                "test": "2. Usuario 'analyst' intenta INSERT en binance.trades",
                "expected": "BLOQUEADO",
                "passed": False,
                "detail": "Error: la inserción fue permitida inesperadamente.",
            }
        )
    except OperationFailure as exc:
        checks.append(
            {
                "test": "2. Usuario 'analyst' intenta INSERT en binance.trades",
                "expected": "BLOQUEADO",
                "passed": True,
                "detail": f"Bloqueado por RBAC (código {exc.code}): {exc.details.get('errmsg', str(exc)) if exc.details else str(exc)}",
            }
        )
    except PyMongoError as exc:
        checks.append({"test": "2. Usuario 'analyst' intenta INSERT", "expected": "BLOQUEADO", "passed": False, "detail": str(exc)})

    # 3. ingestor intenta leer (DEBE FALLAR con not authorized)
    ingest_uri = _build_mongo_uri("INGEST_USER", "INGEST_PASS", "ingestor")
    ingest_client: MongoClient[Any] = MongoClient(ingest_uri, serverSelectionTimeoutMS=1000)
    try:
        ingest_client["binance"]["trades"].find_one()
        checks.append(
            {
                "test": "3. Usuario 'ingestor' (insertOnly) intenta READ",
                "expected": "BLOQUEADO",
                "passed": False,
                "detail": "Error: la lectura fue permitida inesperadamente.",
            }
        )
    except OperationFailure as exc:
        checks.append(
            {
                "test": "3. Usuario 'ingestor' (insertOnly) intenta READ",
                "expected": "BLOQUEADO",
                "passed": True,
                "detail": f"Bloqueado por RBAC (código {exc.code}): {exc.details.get('errmsg', str(exc)) if exc.details else str(exc)}",
            }
        )
    except PyMongoError as exc:
        checks.append({"test": "3. Usuario 'ingestor' intenta READ", "expected": "BLOQUEADO", "passed": False, "detail": str(exc)})
    finally:
        ingest_client.close()

    # 4. Cliente anónimo sin credenciales intenta leer (DEBE FALLAR)
    anon_client: MongoClient[Any] = MongoClient("mongodb://localhost:27017/", serverSelectionTimeoutMS=1000)
    try:
        anon_client["binance"]["trades"].find_one()
        checks.append(
            {
                "test": "4. Conexión sin credenciales intenta READ",
                "expected": "BLOQUEADO",
                "passed": False,
                "detail": "Error: conexión anónima permitida.",
            }
        )
    except OperationFailure as exc:
        checks.append(
            {
                "test": "4. Conexión sin credenciales intenta READ",
                "expected": "BLOQUEADO",
                "passed": True,
                "detail": f"Bloqueado por autenticación (código {exc.code}): {exc.details.get('errmsg', str(exc)) if exc.details else str(exc)}",
            }
        )
    except PyMongoError as exc:
        checks.append({"test": "4. Conexión sin credenciales", "expected": "BLOQUEADO", "passed": False, "detail": str(exc)})
    finally:
        anon_client.close()

    all_passed = all(c["passed"] for c in checks)
    return {"ok": all_passed, "checks": checks}


def trigger_failover_action(step: str) -> tuple[bool, str]:
    topo = get_docker_topology()
    if not topo.get("docker_running"):
        return False, "Docker Desktop no está activo."

    s1_nodes = [c for c in topo["containers"] if c["group"] == "shard1RS"]
    if step == "stop_primary":
        primary = next((c for c in s1_nodes if c["role"] == "PRIMARY" and c["running"]), None)
        if primary is None:
            running_nodes = [c for c in s1_nodes if c["running"]]
            if len(running_nodes) < 3:
                return False, "Ya hay un nodo detenido en shard1RS. Usa 'Restaurar Nodo' primero."
            primary = running_nodes[0]
        target = primary["name"]
        ok, msg = PROC_MGR.start_background_task(
            f"Failover CP: detener primario {target}",
            ["docker", "stop", target],
        )
        return ok, f"Deteniendo {target} ({primary['short']}). Observa en el mapa cómo shard1RS elige nuevo PRIMARY automáticamente."

    if step == "restore_nodes":
        stopped = [c["name"] for c in s1_nodes if not c["running"]]
        if not stopped:
            return True, "Los 3 nodos de shard1RS (s1a, s1b, s1c) ya están activos."
        ok, msg = PROC_MGR.start_background_task(
            f"Recuperación shard1RS: iniciar {', '.join(stopped)}",
            ["docker", "start", *stopped],
        )
        return ok, f"Reiniciando {', '.join(stopped)} para que se reincorpore como SECONDARY."

    return False, f"Acción de failover desconocida: {step}"


class DashboardHandler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def log_message(self, fmt: str, *args: Any) -> None:
        # Silenciar polling frecuente para mantener limpia la terminal
        if self.path.startswith("/api/status") or self.path.startswith("/api/logs"):
            return
        super().log_message(fmt, *args)

    def _send_json(self, payload: dict[str, Any], status: int = HTTPStatus.OK) -> None:
        body = json.dumps(payload, ensure_ascii=False).encode("utf-8")
        self.send_response(status)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(body)))
        self.send_header("Cache-Control", "no-store")
        self.end_headers()
        self.wfile.write(body)

    def _send_file(self, file_path: Path) -> None:
        if not file_path.exists() or not file_path.is_file():
            self.send_error(HTTPStatus.NOT_FOUND, "Archivo no encontrado")
            return
        ctype, _ = mimetypes.guess_type(str(file_path))
        data = file_path.read_bytes()
        self.send_response(HTTPStatus.OK)
        self.send_header("Content-Type", ctype or "application/octet-stream")
        self.send_header("Content-Length", str(len(data)))
        self.send_header("Cache-Control", "no-cache")
        self.end_headers()
        self.wfile.write(data)

    def _read_json_body(self) -> dict[str, Any]:
        length = int(self.headers.get("Content-Length", "0") or "0")
        if length <= 0:
            return {}
        raw = self.rfile.read(length)
        try:
            return json.loads(raw.decode("utf-8"))
        except Exception:
            return {}

    def do_GET(self) -> None:
        parsed = urllib.parse.urlparse(self.path)
        route = parsed.path

        if route in ("/", "/index.html"):
            self._send_file(STATIC_DIR / "index.html")
            return

        if route.startswith("/charts/"):
            chart_name = Path(urllib.parse.unquote(route.removeprefix("/charts/"))).name
            self._send_file(CHARTS_DIR / chart_name)
            return

        if route == "/api/status":
            qs = urllib.parse.parse_qs(parsed.query)
            chart_symbol = qs.get("symbol", ["BTCUSDT"])[0].upper()
            topo = get_docker_topology()
            mongos_up = any(
                c["name"] == "infrastructure-mongos-1" and c["running"]
                for c in topo.get("containers", [])
            )
            managed_running = PROC_MGR.is_consumer_running_managed()
            ext_pids = PROC_MGR.get_external_consumer_pids()
            self._send_json(
                {
                    "server_time_utc": datetime.now(timezone.utc).isoformat(),
                    "topology": topo,
                    "consumer": {
                        "running": managed_running or bool(ext_pids),
                        "mode": "dashboard" if managed_running else ("external" if ext_pids else "stopped"),
                        "pid": (
                            PROC_MGR.consumer_proc.pid
                            if managed_running and PROC_MGR.consumer_proc
                            else (ext_pids[0] if ext_pids else None)
                        ),
                    },
                    "metrics": get_latest_ingestion_metrics(),
                    "mongodb": get_mongo_live_snapshot(mongos_up, chart_symbol=chart_symbol),
                    "task": {
                        "running": PROC_MGR.is_task_running(),
                        "name": PROC_MGR.task_name,
                        "exit_code": PROC_MGR.task_exit_code,
                    },
                }
            )
            return

        if route == "/api/analytics":
            self._send_json(get_analytics_payload())
            return

        if route == "/api/logs":
            self._send_json(
                {
                    "consumer_logs": list(PROC_MGR.consumer_logs),
                    "task_name": PROC_MGR.task_name,
                    "task_running": PROC_MGR.is_task_running(),
                    "task_exit_code": PROC_MGR.task_exit_code,
                    "task_logs": list(PROC_MGR.task_logs),
                }
            )
            return

        self.send_error(HTTPStatus.NOT_FOUND, "Ruta no encontrada")

    def do_POST(self) -> None:
        parsed = urllib.parse.urlparse(self.path)
        route = parsed.path
        body = self._read_json_body()

        if route == "/api/consumer/start":
            ok, msg = PROC_MGR.start_consumer()
            self._send_json({"ok": ok, "message": msg})
            return

        if route == "/api/consumer/stop":
            ok, msg = PROC_MGR.stop_consumer()
            self._send_json({"ok": ok, "message": msg})
            return

        if route == "/api/action/rbac-test":
            self._send_json(run_rbac_live_check())
            return

        if route == "/api/action/failover":
            step = str(body.get("step", "stop_primary"))
            ok, msg = trigger_failover_action(step)
            self._send_json({"ok": ok, "message": msg})
            return

        if route in ("/api/action/demo-exam", "/api/action/run-pipeline"):
            bash = find_bash()
            if bash is None:
                self._send_json({"ok": False, "message": BASH_MISSING_MSG})
                return
            if route == "/api/action/demo-exam":
                name = "Demo Rápida Examen (analytics/demo_exam.sh)"
                cmd = [bash, str(ROOT_DIR / "analytics" / "demo_exam.sh")]
            else:
                name = "Pipeline Analítico Completo (MongoDB → HDFS → Hive Parquet + Validación 4/4)"
                cmd = [bash, str(ROOT_DIR / "analytics" / "run_pipeline.sh"), "--validate"]
            ok, msg = PROC_MGR.start_background_task(name, cmd)
            self._send_json({"ok": ok, "message": msg})
            return

        if route == "/api/action/start-stacks":
            # Se ejecuta con Python en vez de bash para que funcione igual en Windows, macOS y Linux.
            script = (
                "import subprocess, sys\n"
                "for f in ('infrastructure/docker-compose.yml', 'hadoop/docker-compose.yml', "
                "'analytics/docker-compose.hive.yml'):\n"
                "    print('$ docker compose -f ' + f + ' up -d', flush=True)\n"
                "    rc = subprocess.call(['docker', 'compose', '-f', f, 'up', '-d'])\n"
                "    if rc != 0:\n"
                "        sys.exit(rc)\n"
            )
            ok, msg = PROC_MGR.start_background_task(
                "Arranque de los 16 contenedores (MongoDB + HDFS + Hive)",
                [sys.executable, "-c", script],
            )
            self._send_json({"ok": ok, "message": msg})
            return

        self.send_error(HTTPStatus.NOT_FOUND, "Acción no encontrada")


def main() -> None:
    parser = argparse.ArgumentParser(description="Dashboard en vivo del pipeline Binance NoSQL + Hive")
    parser.add_argument("--host", default="127.0.0.1", help="Host de escucha (default: 127.0.0.1)")
    parser.add_argument("--port", type=int, default=int(os.environ.get("PORT", "8050")), help="Puerto HTTP (default: 8050)")
    parser.add_argument("--open", action="store_true", help="Abrir automáticamente en el navegador")
    args = parser.parse_args()

    server = ThreadingHTTPServer((args.host, args.port), DashboardHandler)
    url = f"http://{args.host}:{args.port}"
    print("==========================================================")
    print(" Dashboard en Vivo — Detección de Wash Trading (NoSQL+OLAP)")
    print(f" URL local: {url}")
    print(" Presiona Ctrl+C para cerrar el servidor.")
    print("==========================================================")

    if args.open:
        threading.Timer(0.6, lambda: webbrowser.open(url)).start()

    try:
        server.serve_forever()
    except KeyboardInterrupt:
        print("\nCerrando dashboard...")
        if PROC_MGR.is_consumer_running_managed():
            PROC_MGR.stop_consumer()
        server.server_close()


if __name__ == "__main__":
    main()
