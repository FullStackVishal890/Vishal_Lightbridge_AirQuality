"""Local SQLite persistence and deduplicated cloud MySQL synchronization."""

from datetime import datetime, timedelta, timezone
import os
import sqlite3
from typing import Any, Callable, Dict, List, Optional, Sequence, Tuple

import mysql.connector

from config_loader import ConfigError, load_config
from logger_setup import RateLimitedLogger, get_logger

PROJECT_DIR = os.path.dirname(os.path.abspath(__file__))
DEFAULT_SQLITE_PATH = os.path.join(PROJECT_DIR, "data", "lightbridge_air_quality.db")

local_table = "local_lightbridge_air_quality"
cloud_table = "lightbridge_air_quality"

_logger = get_logger("database")
_rate_logger = RateLimitedLogger(cooldown_seconds=300.0)

IST_TZ = timezone(timedelta(hours=5, minutes=30))
DEFAULT_TIME_ZONE = "+05:30"

_cached_cloud_params: Optional[Dict[str, Any]] = None


def now_ist_str() -> str:
    """Return current IST timestamp formatted as YYYY-MM-DD HH:MM:SS."""
    return datetime.now(IST_TZ).strftime("%Y-%m-%d %H:%M:%S")


def _format_dttm(val: Any) -> str:
    """Normalize MySQL DATETIME/string values to 'YYYY-MM-DD HH:MM:SS'."""
    if hasattr(val, "strftime"):
        return val.strftime("%Y-%m-%d %H:%M:%S")
    return str(val).strip()


def get_sqlite_path(config_path: Optional[str] = None) -> str:
    """Resolve local SQLite database path from config.json or default."""
    try:
        cfg = load_config(config_path)
        rel_or_abs = cfg.get("sqlite", {}).get("path")
        if rel_or_abs:
            return (
                rel_or_abs
                if os.path.isabs(rel_or_abs)
                else os.path.join(PROJECT_DIR, rel_or_abs)
            )
    except ConfigError:
        pass
    return DEFAULT_SQLITE_PATH


def get_cloud_conn_params(config_path: Optional[str] = None) -> Dict[str, Any]:
    """Load cloud MySQL connection parameters from config.json."""
    global _cached_cloud_params
    if _cached_cloud_params is not None and config_path is None:
        return _cached_cloud_params
    cfg = load_config(config_path)
    params = dict(cfg["database"])
    params.setdefault("connection_timeout", 10)
    if config_path is None:
        _cached_cloud_params = params
    return params


def _connect_sqlite(sqlite_path: str = DEFAULT_SQLITE_PATH) -> sqlite3.Connection:
    """Open SQLite connection with WAL mode and ensure schema exists."""
    os.makedirs(os.path.dirname(sqlite_path), exist_ok=True)
    conn = sqlite3.connect(sqlite_path, timeout=30.0)
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA journal_mode=WAL;")
    conn.execute("PRAGMA synchronous=NORMAL;")
    conn.execute(
        f"""
        CREATE TABLE IF NOT EXISTS {local_table} (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            loc TEXT NOT NULL,
            dttm TEXT NOT NULL,
            dt TEXT NOT NULL,
            tm TEXT NOT NULL,
            temp REAL,
            rh REAL,
            co2 REAL,
            pm25 REAL,
            pm10 REAL,
            tvoc REAL,
            synced INTEGER NOT NULL DEFAULT 0
        );
        """
    )
    conn.execute(
        f"CREATE INDEX IF NOT EXISTS idx_{local_table}_synced ON {local_table} (synced, id);"
    )
    conn.commit()
    return conn


def insert_record(
    data: Dict[str, Any],
    sqlite_path: str = DEFAULT_SQLITE_PATH,
) -> Optional[int]:
    """Save a single air quality reading to local SQLite first (synced=0).

    Missing or failed sensor values are stored as SQL NULL (None).
    Returns the inserted SQLite row id, or None on error.
    """
    conn: Optional[sqlite3.Connection] = None
    try:
        conn = _connect_sqlite(sqlite_path)
        timestamp = data.get("dttm") or now_ist_str()
        dt, tm = timestamp.split(" ")
        params = data.get("parameters") or {}

        val = (
            data["aq_name"],
            timestamp,
            dt,
            tm,
            params.get("temp"),
            params.get("rh"),
            params.get("co2"),
            params.get("pm25"),
            params.get("pm10"),
            params.get("tvoc"),
        )
        cur = conn.execute(
            f"""
            INSERT INTO {local_table}
                (loc, dttm, dt, tm, temp, rh, co2, pm25, pm10, tvoc, synced)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 0)
            """,
            val,
        )
        conn.commit()
        return cur.lastrowid
    except (sqlite3.Error, KeyError, ValueError, TypeError) as exc:
        _rate_logger.error(
            _logger, "sqlite_insert", f"Failed to insert reading into SQLite: {exc}"
        )
        return None
    finally:
        if conn is not None:
            conn.close()


def get_pending_count(sqlite_path: str = DEFAULT_SQLITE_PATH) -> int:
    """Return number of unsynced rows waiting in local SQLite."""
    conn: Optional[sqlite3.Connection] = None
    try:
        conn = _connect_sqlite(sqlite_path)
        row = conn.execute(
            f"SELECT COUNT(*) AS cnt FROM {local_table} WHERE synced = 0"
        ).fetchone()
        return int(row["cnt"]) if row else 0
    except sqlite3.Error as exc:
        _rate_logger.error(
            _logger, "sqlite_count", f"Failed to count pending SQLite rows: {exc}"
        )
        return 0
    finally:
        if conn is not None:
            conn.close()


def sync_pending_to_cloud(
    cloud_conn_params: Optional[Dict[str, Any]] = None,
    sqlite_path: str = DEFAULT_SQLITE_PATH,
    batch_size: int = 500,
    heartbeat_cb: Optional[Callable[[], None]] = None,
) -> Tuple[int, int]:
    """Upload all unsynced SQLite rows to cloud MySQL, oldest first, without duplicates.

    Loops in batches until all pending rows are uploaded.
    Marks rows synced=1 in SQLite ONLY after cloud_conn.commit() succeeds.
    Returns (inserted_count, already_present_count).
    """
    sqlite_conn: Optional[sqlite3.Connection] = None
    cloud_conn = None
    cloud_cursor = None
    total_inserted = 0
    total_skipped = 0

    try:
        if cloud_conn_params is None:
            cloud_conn_params = get_cloud_conn_params()

        sqlite_conn = _connect_sqlite(sqlite_path)
        pending_count_row = sqlite_conn.execute(
            f"SELECT COUNT(*) AS cnt FROM {local_table} WHERE synced = 0"
        ).fetchone()
        if not pending_count_row or int(pending_count_row["cnt"]) == 0:
            return (0, 0)

        cloud_conn = mysql.connector.connect(**cloud_conn_params)
        cloud_cursor = cloud_conn.cursor()
        try:
            cloud_cursor.execute(f"SET time_zone = '{DEFAULT_TIME_ZONE}'")
        except mysql.connector.Error:
            pass

        while True:
            pending_rows = sqlite_conn.execute(
                f"""
                SELECT id, loc, dttm, dt, tm, temp, rh, co2, pm25, pm10, tvoc
                FROM {local_table}
                WHERE synced = 0
                ORDER BY dttm ASC, id ASC
                LIMIT ?
                """,
                (batch_size,),
            ).fetchall()

            if not pending_rows:
                break

            min_dttm = min(r["dttm"] for r in pending_rows)
            max_dttm = max(r["dttm"] for r in pending_rows)

            # Check existing (loc, dttm) in cloud DB so retries never create duplicates.
            cloud_cursor.execute(
                f"SELECT loc, dttm FROM {cloud_table} WHERE dttm >= %s AND dttm <= %s",
                (min_dttm, max_dttm),
            )
            existing_keys = {
                (str(row[0]), _format_dttm(row[1])) for row in cloud_cursor.fetchall()
            }

            to_insert: List[Tuple[Any, ...]] = []
            all_ids: List[int] = []
            skipped_count = 0

            for r in pending_rows:
                all_ids.append(int(r["id"]))
                key = (str(r["loc"]), _format_dttm(r["dttm"]))
                if key in existing_keys:
                    skipped_count += 1
                    continue
                existing_keys.add(key)
                to_insert.append(
                    (
                        r["loc"],
                        r["dttm"],
                        r["dt"],
                        r["tm"],
                        r["temp"],
                        r["rh"],
                        r["co2"],
                        r["pm25"],
                        r["pm10"],
                        r["tvoc"],
                    )
                )

            inserted_count = 0
            if to_insert:
                sql_insert = (
                    f"INSERT INTO {cloud_table} "
                    "(loc, dttm, dt, tm, temp, rh, co2, pm25, pm10, tvoc) "
                    "VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s)"
                )
                cloud_cursor.executemany(sql_insert, to_insert)
                cloud_conn.commit()
                inserted_count = len(to_insert)

            # Mark rows as synced ONLY after cloud commit has succeeded.
            placeholders = ",".join("?" for _ in all_ids)
            sqlite_conn.execute(
                f"UPDATE {local_table} SET synced = 1 WHERE id IN ({placeholders})",
                all_ids,
            )
            sqlite_conn.commit()

            total_inserted += inserted_count
            total_skipped += skipped_count

            if heartbeat_cb is not None:
                heartbeat_cb()

        _rate_logger.clear(
            _logger,
            "cloud_sync",
            recovery_message="Cloud database sync recovered.",
        )
        if total_inserted > 0 or total_skipped > 0:
            _logger.info(
                f"Cloud sync complete: {total_inserted} inserted, {total_skipped} deduplicated."
            )
        return (total_inserted, total_skipped)

    except (mysql.connector.Error, sqlite3.Error, ConfigError, OSError) as exc:
        _rate_logger.error(
            _logger,
            "cloud_sync",
            f"Cloud database sync failed (pending rows preserved in SQLite): {exc}",
        )
        return (0, 0)
    finally:
        if cloud_cursor is not None:
            try:
                cloud_cursor.close()
            except Exception:
                pass
        if cloud_conn is not None:
            try:
                cloud_conn.close()
            except Exception:
                pass
        if sqlite_conn is not None:
            try:
                sqlite_conn.close()
            except Exception:
                pass


def transfer_and_delete_data(
    local_conn_params: Optional[Dict[str, Any]] = None,
    cloud_conn_params: Optional[Dict[str, Any]] = None,
    local_table_name: str = local_table,
    cloud_table_name: str = cloud_table,
) -> Tuple[int, int]:
    """Compatibility wrapper that delegates to sync_pending_to_cloud()."""
    return sync_pending_to_cloud(cloud_conn_params=cloud_conn_params)


def migrate_from_local_mysql(
    mysql_params: Dict[str, Any],
    sqlite_path: str = DEFAULT_SQLITE_PATH,
) -> Tuple[int, int]:
    """Safely copy unsent rows from the legacy local MySQL table into local SQLite.

    Does NOT delete rows from MySQL; skips rows already in SQLite by (loc, dttm).
    Returns (migrated_count, skipped_count).
    """
    mysql_conn = None
    mysql_cursor = None
    sqlite_conn: Optional[sqlite3.Connection] = None

    try:
        mysql_conn = mysql.connector.connect(**mysql_params)
        mysql_cursor = mysql_conn.cursor()
        mysql_cursor.execute(
            f"SELECT loc, dttm, dt, tm, temp, rh, co2, pm25, pm10, tvoc FROM {local_table}"
        )
        rows: Sequence[Tuple[Any, ...]] = mysql_cursor.fetchall()

        sqlite_conn = _connect_sqlite(sqlite_path)
        existing = {
            (str(r["loc"]), str(r["dttm"]))
            for r in sqlite_conn.execute(f"SELECT loc, dttm FROM {local_table}").fetchall()
        }

        migrated = 0
        skipped = 0
        for row in rows:
            loc = str(row[0])
            dttm = str(row[1])
            dt = str(row[2])
            tm = str(row[3])
            if (loc, dttm) in existing:
                skipped += 1
                continue
            existing.add((loc, dttm))
            sqlite_conn.execute(
                f"""
                INSERT INTO {local_table}
                    (loc, dttm, dt, tm, temp, rh, co2, pm25, pm10, tvoc, synced)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 0)
                """,
                (loc, dttm, dt, tm, row[4], row[5], row[6], row[7], row[8], row[9]),
            )
            migrated += 1

        sqlite_conn.commit()
        _logger.info(
            f"Legacy local MySQL migration complete: {migrated} migrated, {skipped} skipped."
        )
        return (migrated, skipped)
    except (mysql.connector.Error, sqlite3.Error, OSError) as exc:
        _logger.error(f"Legacy local MySQL migration failed: {exc}")
        raise
    finally:
        if mysql_cursor is not None:
            try:
                mysql_cursor.close()
            except Exception:
                pass
        if mysql_conn is not None:
            try:
                mysql_conn.close()
            except Exception:
                pass
        if sqlite_conn is not None:
            try:
                sqlite_conn.close()
            except Exception:
                pass
