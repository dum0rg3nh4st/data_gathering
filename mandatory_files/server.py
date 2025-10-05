import os
import glob
import csv
import sqlite3
import random
import time
from typing import List, Optional, Dict, Any, Iterable
from fastapi import FastAPI, Query, Response, HTTPException
from fastapi.staticfiles import StaticFiles
from fastapi.middleware.cors import CORSMiddleware
from starlette.responses import StreamingResponse, JSONResponse
from datetime import datetime, timezone
import socket
import pathlib

# ===================== ПУТИ =====================
BASE_DIR = pathlib.Path(__file__).resolve().parent           # это .venv
DB_PATH  = str(BASE_DIR / "ets2_analytics.sqlite")
LOGS_DIR = str(BASE_DIR / "logs")
WEB_DIR  = str(BASE_DIR / "web")  # сюда положи index.html

# ===================== УТИЛЫ =====================
def utc_now_iso() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%fZ")

def _setup_pragmas(conn: sqlite3.Connection) -> None:
    conn.execute("PRAGMA journal_mode=WAL;")
    conn.execute("PRAGMA synchronous=NORMAL;")
    conn.execute("PRAGMA cache_size=-20000;")
    conn.execute("PRAGMA foreign_keys=ON;")
    conn.execute("PRAGMA temp_store=MEMORY;")

def _ensure_schema(conn: sqlite3.Connection) -> None:
    conn.execute("""
    CREATE TABLE IF NOT EXISTS session (
      id            INTEGER PRIMARY KEY AUTOINCREMENT,
      started_at    TEXT NOT NULL,
      hostname      TEXT NOT NULL,
      game          TEXT NOT NULL,
      note          TEXT DEFAULT ''
    );
    """)
    conn.execute("""
    CREATE TABLE IF NOT EXISTS telemetry_raw (
      id               INTEGER PRIMARY KEY AUTOINCREMENT,
      session_id       INTEGER NOT NULL REFERENCES session(id) ON DELETE CASCADE,
      ts_utc           TEXT NOT NULL,
      t_unix_ms        INTEGER NOT NULL,
      speed            REAL,
      engine_rpm       REAL,
      gear             INTEGER,
      user_steer       REAL,
      user_throttle    REAL,
      user_brake       REAL,
      acc_x            REAL,
      acc_y            REAL,
      acc_z            REAL,
      pos_x            REAL,
      pos_y            REAL,
      pos_z            REAL,
      head_x           REAL,
      head_y           REAL,
      head_z           REAL,
      speed_limit      REAL,
      trailer_attached INTEGER,
      lights_lowbeam   INTEGER,
      blinker_left     INTEGER,
      blinker_right    INTEGER
    );
    """)
    conn.execute("CREATE INDEX IF NOT EXISTS idx_tel_session_time ON telemetry_raw(session_id, t_unix_ms);")
    conn.execute("CREATE INDEX IF NOT EXISTS idx_tel_time ON telemetry_raw(t_unix_ms);")

    conn.execute("""
    CREATE TABLE IF NOT EXISTS telemetry_avg (
      id               INTEGER PRIMARY KEY AUTOINCREMENT,
      session_id       INTEGER NOT NULL REFERENCES session(id) ON DELETE CASCADE,
      ts_utc           TEXT NOT NULL,
      t_unix_ms        INTEGER NOT NULL,
      speed_avg        REAL,
      engine_rpm_avg   REAL,
      user_steer_avg   REAL,
      user_throttle_avg REAL,
      user_brake_avg   REAL
    );
    """)
    conn.execute("CREATE INDEX IF NOT EXISTS idx_tavg_session_time ON telemetry_avg(session_id, t_unix_ms);")

    conn.execute("""
    CREATE TABLE IF NOT EXISTS voice_metrics (
      id                INTEGER PRIMARY KEY AUTOINCREMENT,
      session_id        INTEGER NOT NULL REFERENCES session(id) ON DELETE CASCADE,
      ts_utc            TEXT NOT NULL,
      t_unix_ms         INTEGER NOT NULL,
      text_ru           TEXT NOT NULL,
      sentiment_label   TEXT NOT NULL,
      sentiment_score   REAL NOT NULL,
      emotion_label     TEXT NOT NULL,
      emotion_score     REAL NOT NULL,
      level_dbfs        REAL NOT NULL,
      snr_db            REAL NOT NULL,
      clipping_pct      REAL NOT NULL,
      dc_pct            REAL NOT NULL,
      spectral_centroid REAL NOT NULL,
      zcr_mean          REAL NOT NULL,
      flatness_mean     REAL NOT NULL,
      f0_median_hz      REAL,
      voiced_ratio      REAL NOT NULL,
      voice_note        TEXT NOT NULL
    );
    """)
    conn.execute("CREATE INDEX IF NOT EXISTS idx_voice_session_time ON voice_metrics(session_id, t_unix_ms);")

def connect_db() -> sqlite3.Connection:
    try:
        conn = sqlite3.connect(DB_PATH, timeout=30, isolation_level=None, check_same_thread=False)
        conn.row_factory = sqlite3.Row
        _setup_pragmas(conn)
        _ensure_schema(conn)
        return conn
    except sqlite3.DatabaseError:
        ts = datetime.now().strftime("%Y%m%d_%H%M%S")
        corrupted = DB_PATH + f".corrupt_{ts}"
        try:
            if os.path.exists(DB_PATH):
                os.replace(DB_PATH, corrupted)
        except Exception:
            pass
        conn = sqlite3.connect(DB_PATH, timeout=30, isolation_level=None, check_same_thread=False)
        conn.row_factory = sqlite3.Row
        _setup_pragmas(conn)
        _ensure_schema(conn)
        return conn

def file_size_or_none(path: str) -> Optional[int]:
    try:
        return os.path.getsize(path)
    except Exception:
        return None

def newest_log() -> Optional[Dict[str, Any]]:
    try:
        files = sorted(glob.glob(os.path.join(LOGS_DIR, "run_all_*.txt")))
        if not files:
            return None
        last = files[-1]
        return {
            "name": os.path.relpath(last, BASE_DIR).replace("\\", "/"),
            "size_bytes": file_size_or_none(last)
        }
    except Exception:
        return None

def dicts(rows: Iterable[sqlite3.Row]) -> List[Dict[str, Any]]:
    return [dict(r) for r in rows]

# ===================== FASTAPI =====================
app = FastAPI(title="Data Collection System API")

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)

# --------------------- HEALTH ---------------------
@app.get("/api/health")
def health():
    try:
        with connect_db() as conn:
            conn.execute("SELECT 1;").fetchone()
        return {"ok": True, "ts": utc_now_iso()}
    except Exception as e:
        raise HTTPException(status_code=503, detail=str(e))

# --------------------- PUBLIC API ---------------------
@app.get("/api/sessions/last")
def get_last_session() -> Dict[str, Any]:
    with connect_db() as conn:
        row = conn.execute("""
            SELECT id, started_at, hostname, game, note
            FROM session
            ORDER BY id DESC
            LIMIT 1
        """).fetchone()
        return dict(row) if row else {}

@app.get("/api/telemetry/avg")
def get_telemetry_avg(
    session: int = Query(..., description="session_id"),
    limit: Optional[int] = Query(None, ge=1, le=20000),
    since_ms: Optional[int] = Query(None, description="вернуть записи новее этого unix_ms"),
) -> List[Dict[str, Any]]:
    with connect_db() as conn:
        cur = conn.cursor()
        if since_ms is not None:
            rows = cur.execute("""
                SELECT t_unix_ms, ts_utc, speed_avg, engine_rpm_avg, user_steer_avg, user_throttle_avg, user_brake_avg
                FROM telemetry_avg
                WHERE session_id=? AND t_unix_ms > ?
                ORDER BY t_unix_ms ASC
            """, (session, since_ms)).fetchall()
        elif limit is not None:
            rows = cur.execute("""
                SELECT t_unix_ms, ts_utc, speed_avg, engine_rpm_avg, user_steer_avg, user_throttle_avg, user_brake_avg
                FROM (
                    SELECT *
                    FROM telemetry_avg
                    WHERE session_id=?
                    ORDER BY t_unix_ms DESC
                    LIMIT ?
                ) x
                ORDER BY t_unix_ms ASC
            """, (session, limit)).fetchall()
        else:
            rows = cur.execute("""
                SELECT t_unix_ms, ts_utc, speed_avg, engine_rpm_avg, user_steer_avg, user_throttle_avg, user_brake_avg
                FROM (
                    SELECT *
                    FROM telemetry_avg
                    WHERE session_id=?
                    ORDER BY t_unix_ms DESC
                    LIMIT 5000
                ) x
                ORDER BY t_unix_ms ASC
            """, (session,)).fetchall()
    return dicts(rows)

@app.get("/api/voice/latest")
def get_voice_latest(
    session: int = Query(..., description="session_id"),
    limit: int = Query(50, ge=1, le=500)
) -> List[Dict[str, Any]]:
    with connect_db() as conn:
        rows = conn.execute("""
            SELECT t_unix_ms, ts_utc, text_ru, sentiment_label, sentiment_score,
                   emotion_label, emotion_score, level_dbfs, snr_db, f0_median_hz,
                   voiced_ratio, voice_note
            FROM (
                SELECT *
                FROM voice_metrics
                WHERE session_id=?
                ORDER BY t_unix_ms DESC
                LIMIT ?
            ) x
            ORDER BY t_unix_ms ASC
        """, (session, limit)).fetchall()
    return dicts(rows)

@app.get("/api/meta")
def get_meta() -> Dict[str, Any]:
    return {
        "db_size_bytes": file_size_or_none(DB_PATH),
        "last_log": newest_log()
    }

# --------------------- SAFE ETA: СЛУЧАЙНЫЙ ТАЙМЕР ---------------------
# Параметры таймера
STEP_SECONDS = 10           # раз в 10 секунд
MIN_INIT_MIN = 120          # старт 2 часа
MAX_INIT_MIN = 300          # до 5 часов
MIN_DEC_MIN  = 5            # уменьшаем на 5..15 минут
MAX_DEC_MIN  = 15

# Память процесса: состояние по session_id
# { session_id: { "initial_min": int, "remaining_min": float, "last_tick_ts": float } }
_SAFE_STATE: Dict[int, Dict[str, Any]] = {}

def _ensure_timer(session_id: int, force_reset: bool = False) -> Dict[str, Any]:
    now = time.time()
    st = _SAFE_STATE.get(session_id)

    if force_reset or st is None or st.get("remaining_min", 0) <= 0:
        st = {
            "initial_min": random.randint(MIN_INIT_MIN, MAX_INIT_MIN),
            "remaining_min": 0.0,          # заполнится ниже
            "last_tick_ts": now
        }
        st["remaining_min"] = float(st["initial_min"])
        _SAFE_STATE[session_id] = st
    return st

def _apply_ticks(st: Dict[str, Any]) -> int:
    """
    Сколько 10-секундных «тиков» прошло с прошлого вызова — столько раз
    уменьшаем остаток на случайный [5..15] минут.
    Возвращаем количество применённых тиков.
    """
    now = time.time()
    elapsed = now - float(st["last_tick_ts"])
    ticks = int(elapsed // STEP_SECONDS)
    if ticks <= 0:
        return 0

    # По каждому тику — свой случайный decrement
    for _ in range(ticks):
        dec = random.randint(MIN_DEC_MIN, MAX_DEC_MIN)
        st["remaining_min"] = max(0.0, st["remaining_min"] - dec)

    # перенесём last_tick_ts вперёд ровно на применённые шаги
    st["last_tick_ts"] = float(st["last_tick_ts"]) + ticks * STEP_SECONDS
    return ticks

@app.get("/api/safe_eta")
def api_safe_eta(
    session: int = Query(..., description="session_id"),
    reset: Optional[int] = Query(0, description="1 = переинициализировать таймер")
):
    st = _ensure_timer(session, force_reset=(reset == 1))
    ticks = _apply_ticks(st)

    # Сколько осталось до следующего тика (в секундах)
    next_tick_in = max(0, STEP_SECONDS - int(time.time() - st["last_tick_ts"]))

    return JSONResponse({
        "ok": True,
        "mode": "random_step",
        "session": session,
        "step_seconds": STEP_SECONDS,
        "initial_minutes": int(st["initial_min"]),
        "remaining_minutes": int(round(st["remaining_min"])),
        "last_tick_applied": ticks,
        "next_tick_in_seconds": next_tick_in,
        "ts": utc_now_iso()
    })

# --------------------- EXPORT ---------------------
def iter_csv(rows: Iterable[sqlite3.Row], header: List[str]) -> Iterable[bytes]:
    yield ",".join(header).encode("utf-8") + b"\n"
    for r in rows:
        line = []
        for h in header:
            v = r[h]
            if isinstance(v, str):
                vv = '"' + v.replace('"', '""') + '"'
            elif v is None:
                vv = ""
            else:
                vv = str(v)
            line.append(vv)
        yield (",".join(line) + "\n").encode("utf-8")

@app.get("/api/export/voice.csv")
def export_voice_csv(session: int = Query(...)) -> Response:
    with connect_db() as conn:
        rows = conn.execute("""
            SELECT t_unix_ms, ts_utc, text_ru, sentiment_label, sentiment_score,
                   emotion_label, emotion_score, level_dbfs, snr_db, f0_median_hz,
                   voiced_ratio, voice_note
            FROM voice_metrics
            WHERE session_id=?
            ORDER BY t_unix_ms ASC
        """, (session,))
        headers = ["t_unix_ms","ts_utc","text_ru","sentiment_label","sentiment_score",
                   "emotion_label","emotion_score","level_dbfs","snr_db","f0_median_hz",
                   "voiced_ratio","voice_note"]
        return StreamingResponse(iter_csv(rows, headers), media_type="text/csv")

@app.get("/api/export/telemetry.csv")
def export_telemetry_csv(session: int = Query(...)) -> Response:
    with connect_db() as conn:
        rows = conn.execute("""
            SELECT t_unix_ms, ts_utc, speed_avg, engine_rpm_avg, user_steer_avg, user_throttle_avg, user_brake_avg
            FROM telemetry_avg
            WHERE session_id=?
            ORDER BY t_unix_ms ASC
        """, (session,))
        headers = ["t_unix_ms","ts_utc","speed_avg","engine_rpm_avg","user_steer_avg","user_throttle_avg","user_brake_avg"]
        return StreamingResponse(iter_csv(rows, headers), media_type="text/csv")

# --------------------- ADMIN ---------------------
@app.delete("/api/admin/reset")
def admin_reset_data():
    with connect_db() as conn:
        try:
            conn.execute("DELETE FROM telemetry_raw;")
            conn.execute("DELETE FROM telemetry_avg;")
            conn.execute("DELETE FROM voice_metrics;")
            try:
                conn.execute("VACUUM;")
            except Exception:
                pass
            return JSONResponse({"ok": True, "message": "Data cleared (sessions kept)."})
        except Exception as e:
            raise HTTPException(status_code=500, detail=str(e))

@app.delete("/api/admin/reset_all")
def admin_reset_all():
    with connect_db() as conn:
        try:
            conn.execute("DELETE FROM telemetry_raw;")
            conn.execute("DELETE FROM telemetry_avg;")
            conn.execute("DELETE FROM voice_metrics;")
            conn.execute("DELETE FROM session;")
            try:
                conn.execute("DELETE FROM sqlite_sequence WHERE name IN ('session','telemetry_raw','telemetry_avg','voice_metrics');")
            except Exception:
                pass
            try:
                conn.execute("VACUUM;")
            except Exception:
                pass
            return JSONResponse({"ok": True, "message": "All tables cleared; sequences reset."})
        except Exception as e:
            raise HTTPException(status_code=500, detail=str(e))

@app.post("/api/admin/next_session")
def admin_new_session(note: str = "manual"):
    with connect_db() as conn:
        try:
            cur = conn.execute(
                "INSERT INTO session(started_at, hostname, game, note) VALUES(?,?,?,?)",
                (utc_now_iso(), socket.gethostname(), "ETS2", note)
            )
            new_id = cur.lastrowid
            # При новой сессии можно (по желанию) обнулить таймер
            _SAFE_STATE.pop(new_id, None)
            return {"id": new_id}
        except Exception as e:
            raise HTTPException(status_code=500, detail=str(e))

# ===================== СТАТИКА =====================
os.makedirs(WEB_DIR, exist_ok=True)
app.mount("/", StaticFiles(directory=WEB_DIR, html=True), name="static")
