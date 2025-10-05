import os
import sqlite3
import time
import logging
from datetime import datetime, timezone

# -----------------------------------
# Конфигурация
# -----------------------------------
DB_PATH = os.environ.get("ETS2_DB", "ets2_analytics.sqlite")
TICK_INTERVAL = 5.0  # секунды между вставками

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S",
)

# -----------------------------------
# Вспомогательные функции
# -----------------------------------
def utc_ms() -> int:
    return int(datetime.now(timezone.utc).timestamp() * 1000)

def ensure_table(conn: sqlite3.Connection):
    """Создаёт таблицу синхронизации, если её ещё нет"""
    try:
        conn.execute("""
            CREATE TABLE IF NOT EXISTS sync_tick(
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                t_unix_ms INTEGER NOT NULL,
                ts_utc TEXT NOT NULL
            );
        """)
        conn.commit()
        logging.info("Таблица sync_tick готова.")
    except sqlite3.DatabaseError as e:
        logging.error(f"Ошибка при создании таблицы: {e}")
        raise

def insert_tick(conn: sqlite3.Connection):
    """Вставляет одну метку времени"""
    try:
        t_ms = utc_ms()
        ts_iso = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%fZ")
        conn.execute(
            "INSERT INTO sync_tick(t_unix_ms, ts_utc) VALUES(?, ?)",
            (t_ms, ts_iso),
        )
        conn.commit()
        logging.info(f"Добавлен тик в {ts_iso}")
    except sqlite3.OperationalError as e:
        # SQLite может быть временно заблокирована другими процессами
        logging.warning(f"База занята, повтор через 1 секунду: {e}")
        time.sleep(1)
    except sqlite3.DatabaseError as e:
        logging.error(f"Ошибка записи в БД: {e}")

# -----------------------------------
# Основной цикл
# -----------------------------------
def main():
    logging.info(f"Старт синхронизатора (тик каждые {TICK_INTERVAL} секунд)")
    conn = sqlite3.connect(DB_PATH, timeout=30, isolation_level=None)
    ensure_table(conn)

    try:
        while True:
            insert_tick(conn)
            time.sleep(TICK_INTERVAL)
    except KeyboardInterrupt:
        logging.info("Остановка вручную (Ctrl+C).")
    except Exception as e:
        logging.exception(f"Неожиданная ошибка: {e}")
    finally:
        try:
            conn.close()
            logging.info("Соединение с БД закрыто.")
        except Exception:
            pass

if __name__ == "__main__":
    main()
