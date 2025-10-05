import os
import sys
import subprocess
import signal
import time
import socket
import urllib.request
import urllib.error
import pathlib

PY = sys.executable
PORT = os.environ.get("PORT", "8000")

# Текущая папка .venv — корень всего
PROJECT_ROOT = pathlib.Path(__file__).resolve().parent

# Команда запуска API (БЕЗ --reload; фиксируем хост)
SERVER_CMD    = [PY, "-m", "uvicorn", "server:app", "--host", "127.0.0.1", "--port", PORT]
# Ваш сборщик
COLLECTOR_CMD = [PY, "telemetry_and_voise.py"]

# (необязательно) EEG-коллектор — будет запущен, если файл существует
EEG_COLLECTOR = PROJECT_ROOT / "eeg_collector.py"
EEG_CMD       = [PY, "eeg_collector.py"]

API_ORIGIN = f"http://127.0.0.1:{PORT}"
READY_URL_PRIMARY  = f"{API_ORIGIN}/api/sessions/last"
READY_URL_FALLBACK = f"{API_ORIGIN}/"

READY_TIMEOUT_SEC = 120
READY_POLL_INTERVAL_SEC = 1.0

procs = []

# --- ПРОКСИ OFF для urllib ---
_proxyless_opener = urllib.request.build_opener(urllib.request.ProxyHandler({}))
def http_get_no_proxy(url: str, timeout: float = 3.5):
    req = urllib.request.Request(url, headers={"Connection":"close"})
    return _proxyless_opener.open(req, timeout=timeout)

def start(cmd, name, extra_env=None):
    print(f"[start] {name}: {' '.join(cmd)}")
    env = os.environ.copy()
    if extra_env:
        env.update(extra_env)
    # ВАЖНО: cwd — .venv, чтобы server.py видел web/, logs/ и одну и ту же БД
    return subprocess.Popen(cmd, cwd=str(PROJECT_ROOT), env=env)

def stop_all():
    for p in procs:
        try:
            if p.poll() is None:
                p.terminate()
        except Exception:
            pass
    t0 = time.time()
    while any(p.poll() is None for p in procs) and time.time() - t0 < 5:
        time.sleep(0.2)
    for p in procs:
        try:
            if p.poll() is None:
                p.kill()
        except Exception:
            pass

def _tcp_ready(host="127.0.0.1", port=8000, timeout=1.5) -> bool:
    try:
        with socket.create_connection((host, int(port)), timeout=timeout):
            return True
    except Exception:
        return False

def _try_ready_http(url: str, timeout: float = 3.5) -> bool:
    try:
        with http_get_no_proxy(url, timeout=timeout) as resp:
            body = resp.read().decode("utf-8", errors="replace")
            if resp.status == 200:
                print(f"[ok] ready via {url}")
                return True
            else:
                print(f"[wait] {url} -> {resp.status} | {body}")
                return False
    except urllib.error.HTTPError as e:
        try:
            body = e.read().decode("utf-8", errors="replace")
        except Exception:
            body = ""
        print(f"[wait] {url} -> HTTP {e.code} | {body}")
        return False
    except Exception as e:
        print(f"[wait] {url} error: {e.__class__.__name__}: {e}")
        return False

def wait_api_ready():
    print("[wait] api readiness...")
    t0 = time.time()
    while time.time() - t0 < READY_TIMEOUT_SEC:
        # Шаг 1: TCP-порт слушается?
        if not _tcp_ready("127.0.0.1", PORT):
            time.sleep(READY_POLL_INTERVAL_SEC)
            continue
        # Шаг 2: HTTP без прокси
        if _try_ready_http(READY_URL_PRIMARY):
            return True
        if _try_ready_http(READY_URL_FALLBACK):
            return True
        time.sleep(READY_POLL_INTERVAL_SEC)
    print(f"[warn] api not ready after {READY_TIMEOUT_SEC}s")
    return False

def handle_sig(sig, frame):
    print(f"\n[stop] signal {sig}, shutting down...")
    stop_all()
    sys.exit(0)

if __name__ == "__main__":
    # На всякий случай выключим прокси и на уровне окружения
    os.environ.pop("HTTP_PROXY", None)
    os.environ.pop("HTTPS_PROXY", None)
    os.environ["NO_PROXY"] = "127.0.0.1,localhost"

    # Пусть дочерние процессы явно знают путь к БД
    extra_env = {"ETS2_DB": str(PROJECT_ROOT / "ets2_analytics.sqlite")}

    signal.signal(signal.SIGINT, handle_sig)
    if hasattr(signal, "SIGTERM"):
        signal.signal(signal.SIGTERM, handle_sig)

    # 1) API
    api_proc = start(SERVER_CMD, "api", extra_env)
    procs.append(api_proc)

    # 2) readiness
    if not wait_api_ready():
        print("[err] api did not become ready — stopping.")
        stop_all()
        sys.exit(1)

    # 3) коллектор телеметрии/голоса
    collector_proc = start(COLLECTOR_CMD, "collector", extra_env)
    procs.append(collector_proc)

    # 4) (опционально) EEG, если файл присутствует
    if EEG_COLLECTOR.exists():
        eeg_proc = start(EEG_CMD, "eeg", extra_env)
        procs.append(eeg_proc)

    # 5) мониторим
    try:
        while True:
            if any(p.poll() is not None for p in procs):
                print("[warn] one of processes exited; stopping the rest...")
                break
            time.sleep(0.5)
    finally:
        stop_all()
