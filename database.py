"""Local SQLite persistence and deduplicated cloud MySQL synchronization."""

from datetime import datetime, timedelta, timezone
import os
import sqlite3
import threading
import time
from typing import Any, Callable, Dict, List, Optional, Sequence, Set, Tuple

import mysql.connector

from config_loader import ConfigError, load_config
from logger_setup import RateLimitedLogger, get_logger

PROJECT_DIR = os.path.dirname(os.path.abspath(__file__))
DEFAULT_SQLITE_PATH = os.path.join(PROJECT_DIR, "data", "lightbridge_air_quality.db")

local_table = "local_lightbridge_air_quality"
local_alerts_table = "local_lightbridge_air_quality_alert"
cloud_table = "lightbridge_air_quality"
cloud_alerts_table = "lightbridge_alerts"

_logger = get_logger("database")
_rate_logger = RateLimitedLogger()

IST_TZ = timezone(timedelta(hours=5, minutes=30))
DEFAULT_TIME_ZONE = "+05:30"
BACKLOG_WARNING_THRESHOLD = 1000
DEFAULT_ALERT_THRESHOLDS: Dict[str, float] = {
    "temp": 30.0,
    "co2": 1000.0,
    "pm25": 35.0,
    "pm10": 50.0,
    "tvoc": 1.0,
}

_cached_cloud_params: Optional[Dict[str, Any]] = None
_schema_lock = threading.Lock()
_initialized_paths: Set[str] = set()
_last_pending_count: Optional[int] = None
_cloud_index_checked: Set[str] = set()


def now_ist_str() -> str:
    """Return current IST timestamp formatted as YYYY-MM-DD HH:MM:SS."""
    return datetime.now(IST_TZ).strftime("%Y-%m-%d %H:%M:%S")


def _format_dttm(val: Any) -> str:
    """Normalize MySQL DATETIME/string values to 'YYYY-MM-DD HH:MM:SS'."""
    if hasattr(val, "strftime"):
        return val.strftime("%Y-%m-%d %H:%M:%S")
    return str(val).strip()


def normalize_dttm(raw_dttm: Any) -> Tuple[str, str, str]:
    """Parse and normalize a timestamp into (dttm, dt, tm) in 'YYYY-MM-DD HH:MM:SS'.

    Never raises or drops a reading on malformed input; falls back to now_ist_str().
    """
    parsed: Optional[datetime] = None
    if isinstance(raw_dttm, datetime):
        parsed = raw_dttm
    elif raw_dttm is not None and str(raw_dttm).strip():
        text = " ".join(str(raw_dttm).strip().split())
        try:
            parsed = datetime.fromisoformat(text)
        except ValueError:
            for fmt in (
                "%Y-%m-%d %H:%M:%S",
                "%Y-%m-%d %H:%M",
                "%Y/%m/%d %H:%M:%S",
                "%d-%m-%Y %H:%M:%S",
            ):
                try:
                    parsed = datetime.strptime(text, fmt)
                    break
                except ValueError:
                    continue
        if parsed is None:
            _rate_logger.error(
                _logger,
                "bad_timestamp",
                f"Unparseable timestamp {raw_dttm!r}; using current IST time instead.",
            )

    if parsed is None:
        normalized = now_ist_str()
    else:
        if parsed.tzinfo is not None:
            parsed = parsed.astimezone(IST_TZ)
        normalized = parsed.strftime("%Y-%m-%d %H:%M:%S")

    dt, tm = normalized.split(" ", 1)
    return normalized, dt, tm


def _coerce_sensor_value(val: Any) -> Optional[float]:
    """Convert a sensor value to float or None if missing/invalid."""
    if val is None or isinstance(val, bool):
        return None
    try:
        return float(val)
    except (TypeError, ValueError):
        return None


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
        return dict(_cached_cloud_params)
    cfg = load_config(config_path)
    params = dict(cfg["database"])
    params.pop("table", None)
    params.pop("alerts_table", None)
    params.setdefault("connection_timeout", 10)
    if config_path is None:
        _cached_cloud_params = dict(params)
    return params


def get_cloud_table_name(config_path: Optional[str] = None) -> str:
    """Resolve cloud MySQL readings table name from config.json."""
    try:
        cfg = load_config(config_path)
        db_cfg = cfg.get("database", {})
        aws_cfg = cfg.get("aws_sync_database", {})
        table_name = db_cfg.get("table") or aws_cfg.get("table")
        if table_name and str(table_name).strip():
            return str(table_name).strip()
    except ConfigError:
        pass
    return cloud_table


def get_cloud_alerts_table_name(config_path: Optional[str] = None) -> str:
    """Resolve cloud MySQL alerts table name from config.json."""
    try:
        cfg = load_config(config_path)
        db_cfg = cfg.get("database", {})
        aws_cfg = cfg.get("aws_sync_database", {})
        table_name = db_cfg.get("alerts_table") or aws_cfg.get("alerts_table")
        if table_name and str(table_name).strip():
            return str(table_name).strip()
    except ConfigError:
        pass
    return cloud_alerts_table


def get_alert_thresholds(config_path: Optional[str] = None) -> Dict[str, float]:
    """Load alert thresholds from config.json, falling back to defaults."""
    thresholds = dict(DEFAULT_ALERT_THRESHOLDS)
    try:
        cfg = load_config(config_path)
        custom = cfg.get("alerts", {}).get("thresholds", {})
        if isinstance(custom, dict):
            for k, v in custom.items():
                val = _coerce_sensor_value(v)
                if val is not None:
                    thresholds[str(k)] = val
    except ConfigError:
        pass
    return thresholds


def _connect_sqlite(sqlite_path: str = DEFAULT_SQLITE_PATH) -> sqlite3.Connection:
    """Open SQLite connection with WAL mode and create schema once per DB path."""
    abs_path = os.path.abspath(sqlite_path)
    parent = os.path.dirname(abs_path)
    if parent:
        os.makedirs(parent, exist_ok=True)
    db_exists = os.path.isfile(abs_path)
    conn = sqlite3.connect(abs_path, timeout=30.0)
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA synchronous=NORMAL;")

    with _schema_lock:
        if not db_exists or abs_path not in _initialized_paths:
            conn.execute("PRAGMA journal_mode=WAL;")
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
            conn.execute(
                f"""
                CREATE TABLE IF NOT EXISTS {local_alerts_table} (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    loc TEXT NOT NULL,
                    dttm TEXT NOT NULL,
                    param_name TEXT NOT NULL,
                    param_value REAL,
                    threshold_value REAL,
                    alert_type TEXT NOT NULL,
                    message TEXT,
                    synced INTEGER NOT NULL DEFAULT 0
                );
                """
            )
            conn.execute(
                f"CREATE INDEX IF NOT EXISTS idx_{local_alerts_table}_synced ON {local_alerts_table} (synced, id);"
            )
            conn.commit()
            _initialized_paths.add(abs_path)

    return conn


def _prepare_sqlite_row(data: Dict[str, Any]) -> Optional[Tuple[Any, ...]]:
    """Validate and normalize a single reading dict into a SQLite parameter tuple."""
    if not isinstance(data, dict):
        return None
    raw_loc = data.get("aq_name")
    if raw_loc is None or not str(raw_loc).strip():
        _rate_logger.error(
            _logger,
            "sqlite_bad_record",
            "Skipping reading with missing or empty 'aq_name'.",
        )
        return None
    loc = str(raw_loc).strip()
    dttm, dt, tm = normalize_dttm(data.get("dttm"))
    params = data.get("parameters") if isinstance(data.get("parameters"), dict) else {}
    return (
        loc,
        dttm,
        dt,
        tm,
        _coerce_sensor_value(params.get("temp")),
        _coerce_sensor_value(params.get("rh")),
        _coerce_sensor_value(params.get("co2")),
        _coerce_sensor_value(params.get("pm25")),
        _coerce_sensor_value(params.get("pm10")),
        _coerce_sensor_value(params.get("tvoc")),
    )


def insert_records(
    records: Sequence[Dict[str, Any]],
    sqlite_path: str = DEFAULT_SQLITE_PATH,
) -> Optional[int]:
    """Save a batch of readings to local SQLite in one connection and one transaction.

    One bad record is logged and skipped without failing the rest of the batch.
    Returns:
        int >= 0: number of rows inserted (0 means nothing valid to save).
        None: SQLite write failed.
    """
    rows: List[Tuple[Any, ...]] = []
    for rec in records:
        prepared = _prepare_sqlite_row(rec)
        if prepared is not None:
            rows.append(prepared)

    if not rows:
        return 0

    conn: Optional[sqlite3.Connection] = None
    try:
        conn = _connect_sqlite(sqlite_path)
        conn.executemany(
            f"""
            INSERT INTO {local_table}
                (loc, dttm, dt, tm, temp, rh, co2, pm25, pm10, tvoc, synced)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 0)
            """,
            rows,
        )
        conn.commit()
        return len(rows)
    except sqlite3.Error as exc:
        if conn is not None:
            try:
                conn.rollback()
            except sqlite3.Error:
                pass
        _rate_logger.error(
            _logger, "sqlite_insert", f"Failed to batch-insert readings into SQLite: {exc}"
        )
        return None
    finally:
        if conn is not None:
            conn.close()


def insert_record(
    data: Dict[str, Any],
    sqlite_path: str = DEFAULT_SQLITE_PATH,
) -> Optional[int]:
    """Save a single air quality reading to local SQLite first (synced=0).

    Missing or failed sensor values are stored as SQL NULL (None).
    Returns the inserted SQLite row id, or None on error.
    """
    prepared = _prepare_sqlite_row(data)
    if prepared is None:
        return None
    conn: Optional[sqlite3.Connection] = None
    try:
        conn = _connect_sqlite(sqlite_path)
        cur = conn.execute(
            f"""
            INSERT INTO {local_table}
                (loc, dttm, dt, tm, temp, rh, co2, pm25, pm10, tvoc, synced)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 0)
            """,
            prepared,
        )
        conn.commit()
        return cur.lastrowid
    except sqlite3.Error as exc:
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


def _delete_sqlite_ids(sqlite_conn: sqlite3.Connection, row_ids: Sequence[int]) -> None:
    """Delete exact SQLite row IDs in chunks within SQLite's parameter limit."""
    if not row_ids:
        return
    for i in range(0, len(row_ids), 450):
        chunk = list(row_ids[i : i + 450])
        placeholders = ",".join("?" for _ in chunk)
        sqlite_conn.execute(
            f"DELETE FROM {local_table} WHERE id IN ({placeholders})",
            chunk,
        )
    sqlite_conn.commit()


def _extract_sensors(row: Any) -> Tuple[Optional[float], ...]:
    """Extract the 6 sensor values (temp, rh, co2, pm25, pm10, tvoc) as normalized floats/None."""
    if isinstance(row, sqlite3.Row) or isinstance(row, dict):
        return tuple(
            _coerce_sensor_value(row[col])
            for col in ("temp", "rh", "co2", "pm25", "pm10", "tvoc")
        )
    # Tuple from MySQL SELECT loc, dttm, temp, rh, co2, pm25, pm10, tvoc
    return tuple(_coerce_sensor_value(val) for val in row[2:8])


def _sensor_values_match(
    a: Tuple[Optional[float], ...],
    b: Tuple[Optional[float], ...],
    tol: float = 1e-4,
) -> bool:
    """Return True if all 6 sensor values match (NULL-safe, with float tolerance)."""
    for va, vb in zip(a, b):
        if va is None and vb is None:
            continue
        if va is None or vb is None:
            return False
        if abs(va - vb) > tol:
            return False
    return True


def _is_mysql_record_error(exc: Exception) -> bool:
    """Return True ONLY for record-level data/integrity errors; transient/commit errors retry."""
    if isinstance(exc, (mysql.connector.DataError, mysql.connector.IntegrityError)):
        return True
    errno = getattr(exc, "errno", None)
    return errno in (1048, 1062, 1264, 1292, 1366, 1406)


def _isolate_invalid_sqlite_ids(sqlite_conn: sqlite3.Connection, row_ids: Sequence[int]) -> None:
    """Quarantine invalid SQLite rows (synced = -1) so they cannot block valid batches."""
    if not row_ids:
        return
    for i in range(0, len(row_ids), 450):
        chunk = list(row_ids[i : i + 450])
        placeholders = ",".join("?" for _ in chunk)
        sqlite_conn.execute(
            f"UPDATE {local_table} SET synced = -1 WHERE id IN ({placeholders})",
            chunk,
        )
    sqlite_conn.commit()


def _requeue_sqlite_ids(sqlite_conn: sqlite3.Connection, row_ids: Sequence[int]) -> None:
    """Requeue unconfirmed synced=1 SQLite rows back to synced=0 so they are uploaded."""
    if not row_ids:
        return
    for i in range(0, len(row_ids), 450):
        chunk = list(row_ids[i : i + 450])
        placeholders = ",".join("?" for _ in chunk)
        sqlite_conn.execute(
            f"UPDATE {local_table} SET synced = 0 WHERE id IN ({placeholders})",
            chunk,
        )
    sqlite_conn.commit()


def _cleanup_legacy_synced_rows(
    sqlite_conn: sqlite3.Connection,
    cloud_cursor: Any,
    batch_size: int,
    heartbeat_cb: Optional[Callable[[], None]] = None,
    cloud_table_name: Optional[str] = None,
) -> int:
    """Delete old synced=1 rows ONLY after confirming (loc, dttm, 6 sensors) in cloud MySQL.

    Unconfirmed synced=1 rows are never deleted; they are requeued to synced=0.
    """
    target_table = cloud_table_name or get_cloud_table_name()
    cleaned = 0
    last_id = 0
    while True:
        synced_rows = sqlite_conn.execute(
            f"""
            SELECT id, loc, dttm, temp, rh, co2, pm25, pm10, tvoc
            FROM {local_table}
            WHERE synced = 1 AND id > ?
            ORDER BY id ASC
            LIMIT ?
            """,
            (last_id, batch_size),
        ).fetchall()

        if not synced_rows:
            break

        last_id = int(synced_rows[-1]["id"])
        min_dttm = min(r["dttm"] for r in synced_rows)
        max_dttm = max(r["dttm"] for r in synced_rows)

        cloud_cursor.execute(
            f"SELECT loc, dttm, temp, rh, co2, pm25, pm10, tvoc "
            f"FROM {target_table} WHERE dttm >= %s AND dttm <= %s",
            (min_dttm, max_dttm),
        )
        existing_by_key: Dict[Tuple[str, str], List[Tuple[Optional[float], ...]]] = {}
        for row in cloud_cursor.fetchall():
            key = (str(row[0]), _format_dttm(row[1]))
            existing_by_key.setdefault(key, []).append(_extract_sensors(row))

        confirmed_ids: List[int] = []
        unconfirmed_ids: List[int] = []
        for r in synced_rows:
            key = (str(r["loc"]), _format_dttm(r["dttm"]))
            local_sensors = _extract_sensors(r)
            cloud_matches = existing_by_key.get(key, [])
            if any(_sensor_values_match(local_sensors, cs) for cs in cloud_matches):
                confirmed_ids.append(int(r["id"]))
            else:
                unconfirmed_ids.append(int(r["id"]))

        if confirmed_ids:
            _delete_sqlite_ids(sqlite_conn, confirmed_ids)
            cleaned += len(confirmed_ids)

        if unconfirmed_ids:
            _requeue_sqlite_ids(sqlite_conn, unconfirmed_ids)
            _rate_logger.error(
                _logger,
                "legacy_synced_missing",
                f"Requeued {len(unconfirmed_ids)} unconfirmed synced=1 SQLite row(s) to synced=0; never deleting unconfirmed rows.",
            )

        if heartbeat_cb is not None:
            heartbeat_cb()

    return cleaned


def ensure_cloud_index(
    cloud_cursor: Any,
    cloud_conn: Any,
    table_name: Optional[str] = None,
) -> bool:
    """Verify composite index on (loc, dttm) exists on cloud MySQL; create it if missing."""
    global _cloud_index_checked
    if not isinstance(_cloud_index_checked, set):
        _cloud_index_checked = set()
    target_table = table_name or get_cloud_table_name()
    if target_table in _cloud_index_checked:
        return True
    try:
        cloud_cursor.execute(f"SHOW INDEX FROM {target_table}")
        rows = cloud_cursor.fetchall()
        indexes: Dict[str, Dict[int, str]] = {}
        for row in rows:
            # MySQL SHOW INDEX columns: Table(0), Non_unique(1), Key_name(2), Seq_in_index(3), Column_name(4)
            key_name = str(row[2])
            seq = int(row[3])
            col_name = str(row[4]).lower()
            indexes.setdefault(key_name, {})[seq] = col_name

        has_composite = any(
            cols.get(1) == "loc" and cols.get(2) == "dttm"
            for cols in indexes.values()
        )
        if not has_composite:
            cloud_cursor.execute(
                f"CREATE INDEX idx_{target_table}_loc_dttm ON {target_table} (loc, dttm)"
            )
            cloud_conn.commit()
            _logger.debug(f"Created composite index idx_{target_table}_loc_dttm on {target_table} (loc, dttm).")
        _cloud_index_checked.add(target_table)
        return True
    except mysql.connector.Error as exc:
        _rate_logger.error(
            _logger,
            f"cloud_index:{target_table}",
            f"[ERROR]        Index check failed on {target_table}: {exc}",
        )
        return False


def _get_upload_interval_seconds(default: float = 1800.0) -> float:
    """Read intervals.upload_seconds from config.json, falling back to default."""
    try:
        val = load_config().get("intervals", {}).get("upload_seconds")
        if val is not None:
            return float(val)
    except Exception:
        pass
    return default


def _check_backlog_growth(pending_count: int) -> None:
    """Warn if unsynced SQLite rows are growing or exceed threshold; never delete them."""
    global _last_pending_count
    if pending_count >= BACKLOG_WARNING_THRESHOLD or (
        _last_pending_count is not None
        and pending_count > _last_pending_count
        and pending_count >= 100
    ):
        _logger.warning(
            f"SQLite unsynced backlog is growing ({pending_count} pending row(s)); "
            "keeping all unsynced rows until cloud sync succeeds."
        )
    _last_pending_count = pending_count


def sync_pending_to_cloud(
    cloud_conn_params: Optional[Dict[str, Any]] = None,
    sqlite_path: str = DEFAULT_SQLITE_PATH,
    batch_size: int = 500,
    max_batches: Optional[int] = 10,
    max_retries: int = 3,
    retry_delay: float = 2.0,
    heartbeat_cb: Optional[Callable[[], None]] = None,
    cloud_table_name: Optional[str] = None,
) -> Tuple[int, int]:
    """Upload unsynced SQLite rows to cloud MySQL, oldest first, with bounded batches and retries.

    Opens its own SQLite connection, deletes SQLite rows by exact row id ONLY after
    cloud_conn.commit() succeeds (or when confirmed already present in MySQL).
    Returns (inserted_count, already_present_count).
    """
    global _last_pending_count
    sqlite_conn: Optional[sqlite3.Connection] = None
    cloud_conn = None
    cloud_cursor = None
    total_sent = 0
    total_inserted = 0
    total_skipped = 0
    attempts = max(1, int(max_retries))
    target_table = cloud_table_name or get_cloud_table_name()
    db_name = (cloud_conn_params or {}).get("database")

    for attempt in range(1, attempts + 1):
        try:
            if cloud_conn_params is None:
                cloud_conn_params = get_cloud_conn_params()
            else:
                cloud_conn_params = dict(cloud_conn_params)
                cloud_conn_params.pop("table", None)
                cloud_conn_params.pop("alerts_table", None)
            db_name = cloud_conn_params.get("database", "lightbridge_db")

            sqlite_conn = _connect_sqlite(sqlite_path)
            pending_count_row = sqlite_conn.execute(
                f"SELECT COUNT(*) AS cnt FROM {local_table} WHERE synced = 0"
            ).fetchone()
            pending_count = int(pending_count_row["cnt"]) if pending_count_row else 0

            legacy_synced_row = sqlite_conn.execute(
                f"SELECT COUNT(*) AS cnt FROM {local_table} WHERE synced = 1"
            ).fetchone()
            legacy_synced_count = int(legacy_synced_row["cnt"]) if legacy_synced_row else 0

            if pending_count == 0 and legacy_synced_count == 0:
                _last_pending_count = 0
                now_dt = datetime.now(IST_TZ)
                upload_sec = _get_upload_interval_seconds()
                next_sync_dt = now_dt + timedelta(seconds=upload_sec)
                _logger.info(
                    f"[CLOUD UPLOAD] 0 sent, 0 inserted into {db_name}.{target_table} "
                    f"(duplicates skipped: 0). Pending: 0. Next: {next_sync_dt:%H:%M:%S}"
                )
                return (0, 0)

            _logger.debug(
                f"Starting cloud sync attempt {attempt}/{attempts}: {pending_count} pending row(s) in SQLite -> {db_name}.{target_table}."
            )

            cloud_conn = mysql.connector.connect(**cloud_conn_params)
            cloud_cursor = cloud_conn.cursor()
            try:
                cloud_cursor.execute(f"SET time_zone = '{DEFAULT_TIME_ZONE}'")
            except mysql.connector.Error:
                pass

            try:
                cloud_cursor.execute(
                    f"""
                    CREATE TABLE IF NOT EXISTS {target_table} (
                        id INT AUTO_INCREMENT PRIMARY KEY,
                        loc VARCHAR(255) NOT NULL,
                        dttm DATETIME NOT NULL,
                        dt DATE NOT NULL,
                        tm TIME NOT NULL,
                        temp DOUBLE NULL,
                        rh DOUBLE NULL,
                        co2 DOUBLE NULL,
                        pm25 DOUBLE NULL,
                        pm10 DOUBLE NULL,
                        tvoc DOUBLE NULL
                    )
                    """
                )
                cloud_conn.commit()
            except mysql.connector.Error:
                pass

            ensure_cloud_index(cloud_cursor, cloud_conn, table_name=target_table)

            if legacy_synced_count > 0:
                cleaned = _cleanup_legacy_synced_rows(
                    sqlite_conn,
                    cloud_cursor,
                    batch_size,
                    heartbeat_cb=heartbeat_cb,
                    cloud_table_name=target_table,
                )
                if cleaned > 0:
                    _logger.debug(f"Cleaned up {cleaned} confirmed legacy synced=1 SQLite row(s).")

            batches_processed = 0
            while max_batches is None or batches_processed < max_batches:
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

                batches_processed += 1
                total_sent += len(pending_rows)
                min_dttm = min(r["dttm"] for r in pending_rows)
                max_dttm = max(r["dttm"] for r in pending_rows)

                # Check existing (loc, dttm, 6 sensor values) in cloud DB.
                cloud_cursor.execute(
                    f"SELECT loc, dttm, temp, rh, co2, pm25, pm10, tvoc "
                    f"FROM {target_table} WHERE dttm >= %s AND dttm <= %s",
                    (min_dttm, max_dttm),
                )
                existing_by_key: Dict[Tuple[str, str], List[Tuple[Optional[float], ...]]] = {}
                for row in cloud_cursor.fetchall():
                    key = (str(row[0]), _format_dttm(row[1]))
                    existing_by_key.setdefault(key, []).append(_extract_sensors(row))

                to_insert: List[Tuple[Any, ...]] = []
                to_insert_ids: List[int] = []
                dedup_ids: List[int] = []
                skipped_count = 0

                for r in pending_rows:
                    row_id = int(r["id"])
                    key = (str(r["loc"]), _format_dttm(r["dttm"]))
                    local_sensors = _extract_sensors(r)
                    cloud_matches = existing_by_key.get(key, [])

                    if any(_sensor_values_match(local_sensors, cs) for cs in cloud_matches):
                        skipped_count += 1
                        dedup_ids.append(row_id)
                        continue

                    if cloud_matches:
                        _logger.warning(
                            f"Conflict detected for ({key[0]}, {key[1]}): cloud has existing record(s) "
                            "with different sensor values; keeping conflicting record without overwriting."
                        )

                    existing_by_key.setdefault(key, []).append(local_sensors)
                    to_insert_ids.append(row_id)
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
                succeeded_insert_ids: List[int] = []
                if to_insert:
                    sql_insert = (
                        f"INSERT INTO {target_table} "
                        "(loc, dttm, dt, tm, temp, rh, co2, pm25, pm10, tvoc) "
                        "VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s)"
                    )
                    try:
                        cloud_cursor.executemany(sql_insert, to_insert)
                        cloud_conn.commit()
                        inserted_count = len(to_insert)
                        succeeded_insert_ids = list(to_insert_ids)
                    except mysql.connector.Error as batch_exc:
                        if not _is_mysql_record_error(batch_exc):
                            raise
                        cloud_conn.rollback()
                        _logger.warning(
                            f"Batch insert failed with record-level error ({batch_exc}); "
                            "falling back to row-by-row insert to isolate invalid record(s)."
                        )
                        invalid_ids: List[int] = []
                        for row_id, row_tuple in zip(to_insert_ids, to_insert):
                            try:
                                cloud_cursor.execute(sql_insert, row_tuple)
                                cloud_conn.commit()
                                succeeded_insert_ids.append(row_id)
                                inserted_count += 1
                            except mysql.connector.Error as row_exc:
                                if not _is_mysql_record_error(row_exc):
                                    # Persist already-committed rows before retrying the rest.
                                    _delete_sqlite_ids(sqlite_conn, dedup_ids + succeeded_insert_ids)
                                    raise
                                cloud_conn.rollback()
                                invalid_ids.append(row_id)
                                _logger.error(
                                    f"[ERROR]        Isolating invalid reading id={row_id} "
                                    f"(loc={row_tuple[0]!r}, dttm={row_tuple[1]!r}): {row_exc}"
                                )
                        if invalid_ids:
                            _isolate_invalid_sqlite_ids(sqlite_conn, invalid_ids)

                # Delete SQLite rows by exact id ONLY after cloud commit has succeeded
                # (or when all 6 sensor values were confirmed already present in MySQL).
                _delete_sqlite_ids(sqlite_conn, dedup_ids + succeeded_insert_ids)

                total_inserted += inserted_count
                total_skipped += skipped_count

                if heartbeat_cb is not None:
                    heartbeat_cb()

            rem_after = sqlite_conn.execute(
                f"SELECT COUNT(*) AS cnt FROM {local_table} WHERE synced = 0"
            ).fetchone()
            remaining_pending = int(rem_after["cnt"]) if rem_after else 0
            _last_pending_count = remaining_pending
            _rate_logger.clear(
                _logger,
                "cloud_sync",
                recovery_message="Cloud database sync recovered.",
            )
            now_dt = datetime.now(IST_TZ)
            upload_sec = _get_upload_interval_seconds()
            next_sync_dt = now_dt + timedelta(seconds=upload_sec)
            _logger.info(
                f"[CLOUD UPLOAD] {total_sent} sent, {total_inserted} inserted into {db_name}.{target_table} "
                f"(duplicates skipped: {total_skipped}). Pending: {remaining_pending}. Next: {next_sync_dt:%H:%M:%S}"
            )
            return (total_inserted, total_skipped)

        except (mysql.connector.Error, sqlite3.Error, ConfigError, OSError) as exc:
            if cloud_conn is not None:
                try:
                    cloud_conn.rollback()
                except Exception:
                    pass
            remaining_pending: Optional[int] = None
            if sqlite_conn is not None:
                try:
                    rem = sqlite_conn.execute(
                        f"SELECT COUNT(*) AS cnt FROM {local_table} WHERE synced = 0"
                    ).fetchone()
                    if rem is not None:
                        remaining_pending = int(rem["cnt"])
                        _check_backlog_growth(remaining_pending)
                except sqlite3.Error:
                    pass
            pending_text = (
                f"{remaining_pending}" if remaining_pending is not None else "unknown"
            )
            now_dt = datetime.now(IST_TZ)
            target_label = f"{db_name}.{target_table}" if db_name else target_table
            if attempt < attempts and retry_delay > 0:
                wait_sec = retry_delay * attempt
                next_retry_dt = now_dt + timedelta(seconds=wait_sec)
                _logger.error(
                    f"[ERROR]        Cloud upload to {target_label} failed ({exc}). "
                    f"{pending_text} pending. Retrying in {wait_sec:.0f}s (at {next_retry_dt:%H:%M:%S})."
                )
                time.sleep(wait_sec)
            else:
                upload_sec = _get_upload_interval_seconds()
                next_sync_dt = now_dt + timedelta(seconds=upload_sec)
                _logger.error(
                    f"[ERROR]        Cloud upload to {target_label} failed ({exc}). "
                    f"{pending_text} pending in SQLite. Next upload: {next_sync_dt:%H:%M:%S}."
                )
        finally:
            if cloud_cursor is not None:
                try:
                    cloud_cursor.close()
                except Exception:
                    pass
                cloud_cursor = None
            if cloud_conn is not None:
                try:
                    cloud_conn.close()
                except Exception:
                    pass
                cloud_conn = None
            if sqlite_conn is not None:
                try:
                    sqlite_conn.close()
                except Exception:
                    pass
                sqlite_conn = None

    return (total_inserted, total_skipped)


def transfer_and_delete_data(
    local_conn_params: Optional[Dict[str, Any]] = None,
    cloud_conn_params: Optional[Dict[str, Any]] = None,
    local_table_name: str = local_table,
    cloud_table_name: Optional[str] = None,
) -> Tuple[int, int]:
    """Compatibility wrapper that delegates to sync_pending_to_cloud()."""
    return sync_pending_to_cloud(
        cloud_conn_params=cloud_conn_params,
        cloud_table_name=cloud_table_name,
    )


def evaluate_alerts(
    records: Sequence[Dict[str, Any]],
    thresholds: Optional[Dict[str, float]] = None,
) -> List[Dict[str, Any]]:
    """Evaluate collected reading records against thresholds and return alert dicts."""
    active_thresholds = thresholds if thresholds is not None else get_alert_thresholds()
    alerts: List[Dict[str, Any]] = []
    for rec in records:
        if not isinstance(rec, dict):
            continue
        raw_loc = rec.get("aq_name")
        if raw_loc is None or not str(raw_loc).strip():
            continue
        loc = str(raw_loc).strip()
        dttm, _, _ = normalize_dttm(rec.get("dttm"))
        params = rec.get("parameters") if isinstance(rec.get("parameters"), dict) else {}
        for param_name, limit in active_thresholds.items():
            val = _coerce_sensor_value(params.get(param_name))
            if val is None:
                alerts.append(
                    {
                        "loc": loc,
                        "dttm": dttm,
                        "param_name": str(param_name),
                        "param_value": None,
                        "threshold_value": float(limit),
                        "alert_type": "SENSOR_NULL",
                        "message": f"{loc}: {param_name} returned NULL (read failed)",
                    }
                )
            elif val > float(limit):
                alerts.append(
                    {
                        "loc": loc,
                        "dttm": dttm,
                        "param_name": str(param_name),
                        "param_value": val,
                        "threshold_value": float(limit),
                        "alert_type": "HIGH_THRESHOLD",
                        "message": f"{loc}: {param_name}={val} exceeded threshold {limit}",
                    }
                )
    return alerts


def insert_alerts(
    alerts: Sequence[Dict[str, Any]],
    sqlite_path: str = DEFAULT_SQLITE_PATH,
) -> Optional[int]:
    """Save a batch of alerts to local SQLite (synced=0). Returns count or None on error."""
    rows: List[Tuple[Any, ...]] = []
    for alert in alerts:
        if not isinstance(alert, dict):
            continue
        raw_loc = alert.get("loc")
        param_name = alert.get("param_name")
        alert_type = alert.get("alert_type")
        if not raw_loc or not param_name or not alert_type:
            continue
        dttm, _, _ = normalize_dttm(alert.get("dttm"))
        rows.append(
            (
                str(raw_loc).strip(),
                dttm,
                str(param_name).strip()[:32],
                _coerce_sensor_value(alert.get("param_value")),
                _coerce_sensor_value(alert.get("threshold_value")),
                str(alert_type).strip()[:64],
                str(alert.get("message") or "")[:512],
            )
        )

    if not rows:
        return 0

    conn: Optional[sqlite3.Connection] = None
    try:
        conn = _connect_sqlite(sqlite_path)
        conn.executemany(
            f"""
            INSERT INTO {local_alerts_table}
                (loc, dttm, param_name, param_value, threshold_value, alert_type, message, synced)
            VALUES (?, ?, ?, ?, ?, ?, ?, 0)
            """,
            rows,
        )
        conn.commit()
        return len(rows)
    except sqlite3.Error as exc:
        if conn is not None:
            try:
                conn.rollback()
            except sqlite3.Error:
                pass
        _rate_logger.error(
            _logger, "sqlite_alert_insert", f"[ERROR]        Failed to save alerts to SQLite: {exc}"
        )
        return None
    finally:
        if conn is not None:
            conn.close()


def get_pending_alerts_count(sqlite_path: str = DEFAULT_SQLITE_PATH) -> int:
    """Return number of unsynced alerts waiting in local SQLite."""
    conn: Optional[sqlite3.Connection] = None
    try:
        conn = _connect_sqlite(sqlite_path)
        row = conn.execute(
            f"SELECT COUNT(*) AS cnt FROM {local_alerts_table} WHERE synced = 0"
        ).fetchone()
        return int(row["cnt"]) if row else 0
    except sqlite3.Error:
        return 0
    finally:
        if conn is not None:
            conn.close()


def _delete_sqlite_alert_ids(sqlite_conn: sqlite3.Connection, row_ids: Sequence[int]) -> None:
    """Delete exact SQLite alert row IDs in chunks."""
    if not row_ids:
        return
    for i in range(0, len(row_ids), 450):
        chunk = list(row_ids[i : i + 450])
        placeholders = ",".join("?" for _ in chunk)
        sqlite_conn.execute(
            f"DELETE FROM {local_alerts_table} WHERE id IN ({placeholders})",
            chunk,
        )
    sqlite_conn.commit()


def _get_cloud_table_columns(cloud_cursor: Any, table_name: str) -> Set[str]:
    """Return lowercase column names for a cloud MySQL table, or empty set if unavailable."""
    try:
        cloud_cursor.execute(f"SHOW COLUMNS FROM {table_name}")
        rows = cloud_cursor.fetchall() or []
        return {str(row[0]).strip().lower() for row in rows if row and row[0]}
    except mysql.connector.Error:
        return set()


def sync_pending_alerts_to_cloud(
    cloud_conn_params: Optional[Dict[str, Any]] = None,
    sqlite_path: str = DEFAULT_SQLITE_PATH,
    batch_size: int = 500,
    max_batches: Optional[int] = 10,
    max_retries: int = 3,
    retry_delay: float = 2.0,
    heartbeat_cb: Optional[Callable[[], None]] = None,
    cloud_alerts_table_name: Optional[str] = None,
) -> Tuple[int, int]:
    """Upload unsynced SQLite alerts to cloud MySQL, deleting from SQLite only after commit.

    Returns (inserted_count, duplicate_skipped_count).
    """
    sqlite_conn: Optional[sqlite3.Connection] = None
    cloud_conn = None
    cloud_cursor = None
    total_sent = 0
    total_inserted = 0
    total_skipped = 0
    attempts = max(1, int(max_retries))
    target_table = cloud_alerts_table_name or get_cloud_alerts_table_name()
    db_name = (cloud_conn_params or {}).get("database")

    for attempt in range(1, attempts + 1):
        try:
            if cloud_conn_params is None:
                cloud_conn_params = get_cloud_conn_params()
            else:
                cloud_conn_params = dict(cloud_conn_params)
                cloud_conn_params.pop("table", None)
                cloud_conn_params.pop("alerts_table", None)
            db_name = cloud_conn_params.get("database", "lightbridge_db")

            sqlite_conn = _connect_sqlite(sqlite_path)
            pending_row = sqlite_conn.execute(
                f"SELECT COUNT(*) AS cnt FROM {local_alerts_table} WHERE synced = 0"
            ).fetchone()
            pending_count = int(pending_row["cnt"]) if pending_row else 0

            if pending_count == 0:
                _logger.info("[ALERT]        none")
                return (0, 0)

            cloud_conn = mysql.connector.connect(**cloud_conn_params)
            cloud_cursor = cloud_conn.cursor()
            try:
                cloud_cursor.execute(f"SET time_zone = '{DEFAULT_TIME_ZONE}'")
            except mysql.connector.Error:
                pass

            try:
                cloud_cursor.execute(
                    f"""
                    CREATE TABLE IF NOT EXISTS {target_table} (
                        id BIGINT UNSIGNED AUTO_INCREMENT PRIMARY KEY,
                        loc VARCHAR(255) NOT NULL,
                        dttm DATETIME NOT NULL,
                        param_name VARCHAR(32) NOT NULL,
                        param_value DOUBLE NULL,
                        threshold_value DOUBLE NULL,
                        alert_type VARCHAR(64) NOT NULL,
                        message VARCHAR(512) NULL,
                        created_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP
                    )
                    """
                )
                cloud_conn.commit()
            except mysql.connector.Error:
                pass

            table_cols = _get_cloud_table_columns(cloud_cursor, target_table)
            use_legacy_alert_schema = (
                bool(table_cols)
                and ("loc" not in table_cols or "dttm" not in table_cols)
                and "dt" in table_cols
                and "message" in table_cols
            )

            if not use_legacy_alert_schema:
                ensure_cloud_index(cloud_cursor, cloud_conn, table_name=target_table)

            batches_processed = 0
            while max_batches is None or batches_processed < max_batches:
                pending_rows = sqlite_conn.execute(
                    f"""
                    SELECT id, loc, dttm, param_name, param_value, threshold_value, alert_type, message
                    FROM {local_alerts_table}
                    WHERE synced = 0
                    ORDER BY dttm ASC, id ASC
                    LIMIT ?
                    """,
                    (batch_size,),
                ).fetchall()

                if not pending_rows:
                    break

                batches_processed += 1
                total_sent += len(pending_rows)
                min_dttm = min(r["dttm"] for r in pending_rows)
                max_dttm = max(r["dttm"] for r in pending_rows)

                to_insert: List[Tuple[Any, ...]] = []
                to_insert_ids: List[int] = []
                dedup_ids: List[int] = []
                skipped_count = 0

                if use_legacy_alert_schema:
                    cloud_cursor.execute(
                        f"SELECT dt, message FROM {target_table} WHERE dt >= %s AND dt <= %s",
                        (min_dttm, max_dttm),
                    )
                    existing_legacy_keys: Set[Tuple[str, str]] = {
                        (_format_dttm(row[0]), str(row[1] or ""))
                        for row in cloud_cursor.fetchall()
                    }
                    insert_cols = ["dt"]
                    if "type" in table_cols:
                        insert_cols.append("type")
                    insert_cols.append("message")
                    if "ack" in table_cols:
                        insert_cols.append("ack")

                    for r in pending_rows:
                        row_id = int(r["id"])
                        msg_text = str(r["message"] or "")
                        key = (_format_dttm(r["dttm"]), msg_text)
                        if key in existing_legacy_keys:
                            skipped_count += 1
                            dedup_ids.append(row_id)
                            continue
                        existing_legacy_keys.add(key)
                        to_insert_ids.append(row_id)
                        vals: List[Any] = [r["dttm"]]
                        if "type" in table_cols:
                            vals.append(2)
                        vals.append(msg_text)
                        if "ack" in table_cols:
                            vals.append(0)
                        to_insert.append(tuple(vals))

                    inserted_count = 0
                    succeeded_insert_ids: List[int] = []
                    if to_insert:
                        cols_sql = ", ".join(insert_cols)
                        placeholders_sql = ", ".join(["%s"] * len(insert_cols))
                        sql_insert = (
                            f"INSERT INTO {target_table} ({cols_sql}) "
                            f"VALUES ({placeholders_sql})"
                        )
                        cloud_cursor.executemany(sql_insert, to_insert)
                        cloud_conn.commit()
                        inserted_count = len(to_insert)
                        succeeded_insert_ids = list(to_insert_ids)
                else:
                    cloud_cursor.execute(
                        f"SELECT loc, dttm, param_name, alert_type "
                        f"FROM {target_table} WHERE dttm >= %s AND dttm <= %s",
                        (min_dttm, max_dttm),
                    )
                    existing_keys: Set[Tuple[str, str, str, str]] = {
                        (str(row[0]), _format_dttm(row[1]), str(row[2]), str(row[3]))
                        for row in cloud_cursor.fetchall()
                    }

                    for r in pending_rows:
                        row_id = int(r["id"])
                        key = (
                            str(r["loc"]),
                            _format_dttm(r["dttm"]),
                            str(r["param_name"]),
                            str(r["alert_type"]),
                        )
                        if key in existing_keys:
                            skipped_count += 1
                            dedup_ids.append(row_id)
                            continue
                        existing_keys.add(key)
                        to_insert_ids.append(row_id)
                        to_insert.append(
                            (
                                r["loc"],
                                r["dttm"],
                                r["param_name"],
                                r["param_value"],
                                r["threshold_value"],
                                r["alert_type"],
                                r["message"],
                            )
                        )

                    inserted_count = 0
                    succeeded_insert_ids = []
                    if to_insert:
                        sql_insert = (
                            f"INSERT INTO {target_table} "
                            "(loc, dttm, param_name, param_value, threshold_value, alert_type, message) "
                            "VALUES (%s, %s, %s, %s, %s, %s, %s)"
                        )
                        cloud_cursor.executemany(sql_insert, to_insert)
                        cloud_conn.commit()
                        inserted_count = len(to_insert)
                        succeeded_insert_ids = list(to_insert_ids)

                _delete_sqlite_alert_ids(sqlite_conn, dedup_ids + succeeded_insert_ids)
                total_inserted += inserted_count
                total_skipped += skipped_count

                if heartbeat_cb is not None:
                    heartbeat_cb()

            rem_after = sqlite_conn.execute(
                f"SELECT COUNT(*) AS cnt FROM {local_alerts_table} WHERE synced = 0"
            ).fetchone()
            remaining_pending = int(rem_after["cnt"]) if rem_after else 0
            now_dt = datetime.now(IST_TZ)
            upload_sec = _get_upload_interval_seconds()
            next_sync_dt = now_dt + timedelta(seconds=upload_sec)
            _logger.info(
                f"[ALERT]        {total_sent} sent, {total_inserted} inserted into {db_name}.{target_table} "
                f"(duplicates skipped: {total_skipped}). Pending: {remaining_pending}. Next: {next_sync_dt:%H:%M:%S}"
            )
            return (total_inserted, total_skipped)

        except (mysql.connector.Error, sqlite3.Error, ConfigError, OSError) as exc:
            if cloud_conn is not None:
                try:
                    cloud_conn.rollback()
                except Exception:
                    pass
            remaining_pending: Optional[int] = None
            if sqlite_conn is not None:
                try:
                    rem = sqlite_conn.execute(
                        f"SELECT COUNT(*) AS cnt FROM {local_alerts_table} WHERE synced = 0"
                    ).fetchone()
                    if rem is not None:
                        remaining_pending = int(rem["cnt"])
                except sqlite3.Error:
                    pass
            pending_text = (
                f"{remaining_pending}" if remaining_pending is not None else "unknown"
            )
            now_dt = datetime.now(IST_TZ)
            target_label = f"{db_name}.{target_table}" if db_name else target_table
            if attempt < attempts and retry_delay > 0:
                wait_sec = retry_delay * attempt
                next_retry_dt = now_dt + timedelta(seconds=wait_sec)
                _logger.error(
                    f"[ERROR]        Alert upload to {target_label} failed ({exc}). "
                    f"{pending_text} pending. Retrying in {wait_sec:.0f}s (at {next_retry_dt:%H:%M:%S})."
                )
                time.sleep(wait_sec)
            else:
                upload_sec = _get_upload_interval_seconds()
                next_sync_dt = now_dt + timedelta(seconds=upload_sec)
                _logger.error(
                    f"[ERROR]        Alert upload to {target_label} failed ({exc}). "
                    f"{pending_text} pending in SQLite. Next upload: {next_sync_dt:%H:%M:%S}."
                )
        finally:
            if cloud_cursor is not None:
                try:
                    cloud_cursor.close()
                except Exception:
                    pass
                cloud_cursor = None
            if cloud_conn is not None:
                try:
                    cloud_conn.close()
                except Exception:
                    pass
                cloud_conn = None
            if sqlite_conn is not None:
                try:
                    sqlite_conn.close()
                except Exception:
                    pass
                sqlite_conn = None

    return (total_inserted, total_skipped)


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
