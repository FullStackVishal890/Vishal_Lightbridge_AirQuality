"""Diagnostic script to verify PLC data arrival into a separate test table.

Does NOT touch the production 'lightbridge_air_quality' or
'local_lightbridge_air_quality' tables.
"""

import argparse
from datetime import datetime
import sqlite3
import sys
from typing import Any, Dict, List, Optional

import mysql.connector

import database as db
import gvl
import plc

TEST_TABLE = "test_lightbridge_air_quality"

CREATE_SQLITE_TEST_TABLE_SQL = f"""
CREATE TABLE IF NOT EXISTS {TEST_TABLE} (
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
    tvoc REAL
);
"""

CREATE_MYSQL_TEST_TABLE_SQL = f"""
CREATE TABLE IF NOT EXISTS {TEST_TABLE} (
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
);
"""


def collect_readings(use_mock: bool = False) -> List[Dict[str, Any]]:
    """Collect one round of readings from real PLCs or simulated mock data."""
    items: List[Dict[str, Any]] = []
    if use_mock:
        for device_type in gvl.parameter_list:
            for controller in device_type.get("controllers", []):
                for item in controller.get("items", []):
                    items.append(
                        {
                            "aq_id": item["id"],
                            "aq_name": item["name"],
                            "parameters": {
                                "temp": 24.5,
                                "rh": 48.0,
                                "co2": 450.0,
                                "pm25": 10.2,
                                "pm10": 15.8,
                                "tvoc": 0.25,
                            },
                        }
                    )
        return items

    for device_type in gvl.parameter_list:
        for controller in device_type.get("controllers", []):
            items.extend(plc.read_controller_items(controller, port=gvl.controller_port))
    return items


def write_to_sqlite_test_table(
    items: List[Dict[str, Any]],
    sqlite_path: Optional[str] = None,
) -> int:
    """Create test_lightbridge_air_quality in SQLite and insert readings."""
    target_path = sqlite_path or db.get_sqlite_path()
    conn = sqlite3.connect(target_path, timeout=30.0)
    try:
        conn.execute(CREATE_SQLITE_TEST_TABLE_SQL)
        ts = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
        dt, tm = ts.split(" ")
        rows = []
        for item in items:
            p = item.get("parameters") or {}
            rows.append(
                (
                    item["aq_name"],
                    ts,
                    dt,
                    tm,
                    p.get("temp"),
                    p.get("rh"),
                    p.get("co2"),
                    p.get("pm25"),
                    p.get("pm10"),
                    p.get("tvoc"),
                )
            )
        conn.executemany(
            f"""
            INSERT INTO {TEST_TABLE}
                (loc, dttm, dt, tm, temp, rh, co2, pm25, pm10, tvoc)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            rows,
        )
        conn.commit()
        return len(rows)
    finally:
        conn.close()


def write_to_cloud_test_table(
    items: List[Dict[str, Any]],
    cloud_conn_params: Optional[Dict[str, Any]] = None,
) -> int:
    """Create test_lightbridge_air_quality on cloud MySQL (if missing) and insert readings."""
    params = cloud_conn_params or db.get_cloud_conn_params()
    conn = None
    cur = None
    try:
        conn = mysql.connector.connect(**params)
        cur = conn.cursor()
        cur.execute(CREATE_MYSQL_TEST_TABLE_SQL)
        ts = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
        dt, tm = ts.split(" ")
        rows = []
        for item in items:
            p = item.get("parameters") or {}
            rows.append(
                (
                    item["aq_name"],
                    ts,
                    dt,
                    tm,
                    p.get("temp"),
                    p.get("rh"),
                    p.get("co2"),
                    p.get("pm25"),
                    p.get("pm10"),
                    p.get("tvoc"),
                )
            )
        cur.executemany(
            f"""
            INSERT INTO {TEST_TABLE}
                (loc, dttm, dt, tm, temp, rh, co2, pm25, pm10, tvoc)
            VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
            """,
            rows,
        )
        conn.commit()
        return len(rows)
    finally:
        if cur is not None:
            cur.close()
        if conn is not None:
            conn.close()


def print_readings_table(items: List[Dict[str, Any]]) -> None:
    """Print a compact status table of all collected items."""
    print(f"\nCollected {len(items)} item(s):")
    print(f"{'ID':<6} {'Location':<36} {'Temp':>7} {'RH':>7} {'CO2':>7} {'PM2.5':>7} {'PM10':>7} {'TVOC':>7}")
    print("-" * 92)
    for item in items:
        p = item.get("parameters") or {}
        fmt = lambda v: "NULL" if v is None else f"{v:.2f}"
        print(
            f"{item['aq_id']:<6} {item['aq_name']:<36} "
            f"{fmt(p.get('temp')):>7} {fmt(p.get('rh')):>7} {fmt(p.get('co2')):>7} "
            f"{fmt(p.get('pm25')):>7} {fmt(p.get('pm10')):>7} {fmt(p.get('tvoc')):>7}"
        )


def main() -> int:
    parser = argparse.ArgumentParser(
        description="Test PLC data arrival using a separate test_lightbridge_air_quality table."
    )
    parser.add_argument("--mock", action="store_true", help="Use simulated readings instead of live PLCs.")
    parser.add_argument(
        "--cloud",
        action="store_true",
        help="Also create/insert into test_lightbridge_air_quality on cloud MySQL.",
    )
    args = parser.parse_args()

    items = collect_readings(use_mock=args.mock)
    print_readings_table(items)

    if not items:
        print("\nNo items returned (all PLCs may be offline).")
        return 1

    sqlite_count = write_to_sqlite_test_table(items)
    print(f"\nSQLite '{TEST_TABLE}': inserted {sqlite_count} row(s) successfully.")

    if args.cloud:
        cloud_count = write_to_cloud_test_table(items)
        print(f"Cloud MySQL '{TEST_TABLE}': inserted {cloud_count} row(s) successfully.")

    return 0


if __name__ == "__main__":
    sys.exit(main())
