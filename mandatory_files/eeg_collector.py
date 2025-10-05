# eeg_collector.py
import os, sqlite3, time, threading, queue, argparse
from datetime import datetime, timezone
from statistics import mean, pstdev

from neurosdk.scanner import Scanner
from neurosdk.scanner import SensorFamily
from neurosdk.sensor import Sensor, SensorCommand

DB_PATH = os.environ.get("ETS2_DB", "ets2_analytics.sqlite")

def utc_ms() -> int:
    return int(datetime.now(timezone.utc).timestamp()*1000)

def connect_db():
    conn = sqlite3.connect(DB_PATH, timeout=30, isolation_level=None, check_same_thread=False)
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA journal_mode=WAL;")
    conn.execute("PRAGMA synchronous=NORMAL;")
    # Схема
    conn.execute("""
    CREATE TABLE IF NOT EXISTS eeg_raw(
      id INTEGER PRIMARY KEY AUTOINCREMENT,
      session_id INTEGER NOT NULL,
      t_unix_ms INTEGER NOT NULL,
      pack INTEGER,
      O1 REAL, O2 REAL, T3 REAL, T4 REAL
    );""")
    conn.execute("CREATE INDEX IF NOT EXISTS idx_eeg_raw_session_time ON eeg_raw(session_id, t_unix_ms);")

    conn.execute("""
    CREATE TABLE IF NOT EXISTS eeg_agg(
      id INTEGER PRIMARY KEY AUTOINCREMENT,
      session_id INTEGER NOT NULL,
      t_unix_ms INTEGER NOT NULL,    -- метка конца секунды
      O1_mean REAL, O1_std REAL, O1_n INTEGER,
      O2_mean REAL, O2_std REAL, O2_n INTEGER,
      T3_mean REAL, T3_std REAL, T3_n INTEGER,
      T4_mean REAL, T4_std REAL, T4_n INTEGER
    );""")
    conn.execute("CREATE INDEX IF NOT EXISTS idx_eeg_agg_session_time ON eeg_agg(session_id, t_unix_ms);")
    return conn

def get_or_create_session(conn, force_id=None):
    if force_id:
        return int(force_id)
    r = conn.execute("SELECT id FROM session ORDER BY id DESC LIMIT 1").fetchone()
    if r: return int(r["id"])
    # Если сессий нет — создадим новую
    conn.execute("INSERT INTO session(started_at, hostname, game, note) VALUES(datetime('now'), 'localhost', 'ETS2', 'EEG auto')")
    return int(conn.execute("SELECT last_insert_rowid()").fetchone()[0])

def pick_first_sensor():
    fams = [SensorFamily.BrainBit, SensorFamily.BrainBitBlack, SensorFamily.BrainBitFlex,
            SensorFamily.HeadBand, SensorFamily.Headphones]
    sc = Scanner(fams)
    sc.scan(6.0)
    lst = sc.sensors()
    if not lst:
        raise RuntimeError("EEG sensor not found")
    return lst[0]

def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--session", type=int, default=None, help="session_id")
    args = ap.parse_args()

    conn = connect_db()
    session_id = get_or_create_session(conn, args.session)

    data_q = queue.Queue(maxsize=5000)
    stop_evt = threading.Event()

    # писатель сырых
    def raw_writer():
        cur = conn.cursor()
        while not stop_evt.is_set():
            item = data_q.get()
            if item is None: break
            t_ms, pack, O1, O2, T3, T4 = item
            cur.execute("INSERT INTO eeg_raw(session_id,t_unix_ms,pack,O1,O2,T3,T4) VALUES(?,?,?,?,?,?,?)",
                        (session_id, t_ms, pack, O1, O2, T3, T4))
        conn.commit()

    # ресемплинг в 1с
    sec_buf = {"O1":[], "O2":[], "T3":[], "T4":[]}
    last_sec = int(time.time())

    def flush_agg(cur, sec_ts):
        def ms(vals):
            if not vals: return (None,None,0)
            m = mean(vals)
            s = pstdev(vals) if len(vals) > 1 else 0.0
            return (m, s, len(vals))
        o1m,o1s,o1n = ms(sec_buf["O1"])
        o2m,o2s,o2n = ms(sec_buf["O2"])
        t3m,t3s,t3n = ms(sec_buf["T3"])
        t4m,t4s,t4n = ms(sec_buf["T4"])
        if sum([o1n,o2n,t3n,t4n]) == 0:
            return
        cur.execute("""
          INSERT INTO eeg_agg(session_id,t_unix_ms,
            O1_mean,O1_std,O1_n, O2_mean,O2_std,O2_n,
            T3_mean,T3_std,T3_n, T4_mean,T4_std,T4_n)
          VALUES(?,?,?,?, ?,?,?, ?,?,?, ?,?,?, ?)""",
          (session_id, sec_ts*1000,
           o1m,o1s,o1n, o2m,o2s,o2n, t3m,t3s,t3n, t4m,t4s,t4n))
        # очистить буфер
        for k in sec_buf: sec_buf[k].clear()

    def on_signal(sensor_obj, packets):
        nonlocal last_sec
        now_s = int(time.time())
        cur = conn.cursor()
        if now_s != last_sec:
            flush_agg(cur, last_sec)
            last_sec = now_s
        for p in packets:
            t_ms = utc_ms()
            tup = (t_ms, getattr(p, "PackNum", None), p.O1, p.O2, p.T3, p.T4)
            try:
                data_q.put_nowait(tup)
            except queue.Full:
                # дроп, но агрегация всё равно идёт
                pass
            sec_buf["O1"].append(p.O1); sec_buf["O2"].append(p.O2)
            sec_buf["T3"].append(p.T3); sec_buf["T4"].append(p.T4)

    sensor: Sensor = pick_first_sensor()
    sensor.connect()
    sensor.set_callback_signal(on_signal)
    sensor.exec_command(SensorCommand.StartSignal)

    t_writer = threading.Thread(target=raw_writer, daemon=True); t_writer.start()
    print(f"EEG collector started, session={session_id}")
    try:
        while True:
            time.sleep(0.2)
    except KeyboardInterrupt:
        pass
    finally:
        sensor.exec_command(SensorCommand.StopSignal)
        sensor.remove_callback_signal(on_signal)
        sensor.disconnect()
        # финальный слив
        stop_evt.set(); data_q.put(None); t_writer.join()
        # допишем остаточную секунду
        cur = conn.cursor(); flush_agg(cur, int(time.time())); conn.commit()
        print("EEG collector stopped.")

if __name__ == "__main__":
    main()
