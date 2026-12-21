"""Diagnostic script to verify PLC data arrival and test alerts in separate test tables.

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
TEST_ALERTS_TABLE = "test_lightbridge_alerts"

DEFAULT_TEST_THRESHOLDS = {
    "temp": ("max", float(getattr(gvl, "fan_trigger_temperature", 30.0))),
    "co2": ("max", 1000.0),
    "pm25": ("max", 35.0),
    "pm10": ("max", 50.0),
    "tvoc": ("max", 1.0),
}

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

CREATE_SQLITE_ALERTS_TABLE_SQL = f"""
CREATE TABLE IF NOT EXISTS {TEST_ALERTS_TABLE} (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    loc TEXT NOT NULL,
    dttm TEXT NOT NULL,
    parameter_name TEXT NOT NULL,
    value REAL,
    threshold REAL,
    alert_type TEXT NOT NULL,
    message TEXT NOT NULL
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

CREATE_MYSQL_ALERTS_TABLE_SQL = f"""
CREATE TABLE IF NOT EXISTS {TEST_ALERTS_TABLE} (
    id INT AUTO_INCREMENT PRIMARY KEY,
    loc VARCHAR(255) NOT NULL,
    dttm DATETIME NOT NULL,
    parameter_name VARCHAR(64) NOT NULL,
    value DOUBLE NULL,
    threshold DOUBLE NULL,
    alert_type VARCHAR(64) NOT NULL,
    message VARCHAR(512) NOT NULL
);
"""


def collect_readings(use_mock: bool = False, simulate_alert: bool = False) -> List[Dict[str, Any]]:
    """Collect one round of readings from real PLCs or simulated mock data."""
    items: List[Dict[str, Any]] = []
    if use_mock:
        for device_type in gvl.parameter_list:
            for controller in device_type.get("controllers", []):
                for idx, item in enumerate(controller.get("items", [])):
                    temp_val = 33.5 if (simulate_alert and idx == 0) else 24.5
                    co2_val = 1250.0 if (simulate_alert and idx == 0) else 450.0
                    items.append(
                        {
                            "aq_id": item["id"],
                            "aq_name": item["name"],
                            "parameters": {
                                "temp": temp_val,
                                "rh": 48.0,
                                "co2": co2_val,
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


def evaluate_test_alerts(items: List[Dict[str, Any]], ts: Optional[str] = None) -> List[Dict[str, Any]]:
    """Evaluate readings against test thresholds and return alert dicts."""
    dttm = ts or datetime.now().strftime("%Y-%m-%d %H:%M:%S")
    alerts: List[Dict[str, Any]] = []
    for item in items:
        loc = item["aq_name"]
        params = item.get("parameters") or {}
        for param_name, (mode, limit) in DEFAULT_TEST_THRESHOLDS.items():
            val = params.get(param_name)
            if val is None:
                alerts.append(
                    {
                        "loc": loc,
                        "dttm": dttm,
                        "parameter_name": param_name,
                        "value": None,
                        "threshold": limit,
                        "alert_type": "SENSOR_NULL",
                        "message": f"{loc}: {param_name} returned NULL (read failed)",
                    }
                )
            elif mode == "max" and float(val) > limit:
                alerts.append(
                    {
                        "loc": loc,
                        "dttm": dttm,
                        "parameter_name": param_name,
                        "value": float(val),
                        "threshold": limit,
                        "alert_type": "HIGH_THRESHOLD",
                        "message": f"{loc}: {param_name}={val} exceeded test threshold {limit}",
                    }
                )
    return alerts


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


def write_alerts_to_sqlite(
    alerts: List[Dict[str, Any]],
    sqlite_path: Optional[str] = None,
) -> int:
    """Create test_lightbridge_alerts in SQLite and insert triggered alerts."""
    target_path = sqlite_path or db.get_sqlite_path()
    conn = sqlite3.connect(target_path, timeout=30.0)
    try:
        conn.execute(CREATE_SQLITE_ALERTS_TABLE_SQL)
        if not alerts:
            conn.commit()
            return 0
        rows = [
            (
                a["loc"],
                a["dttm"],
                a["parameter_name"],
                a["value"],
                a["threshold"],
                a["alert_type"],
                a["message"],
            )
            for a in alerts
        ]
        conn.executemany(
            f"""
            INSERT INTO {TEST_ALERTS_TABLE}
                (loc, dttm, parameter_name, value, threshold, alert_type, message)
            VALUES (?, ?, ?, ?, ?, ?, ?)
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


def write_alerts_to_cloud(
    alerts: List[Dict[str, Any]],
    cloud_conn_params: Optional[Dict[str, Any]] = None,
) -> int:
    """Create test_lightbridge_alerts on cloud MySQL (if missing) and insert alerts."""
    params = cloud_conn_params or db.get_cloud_conn_params()
    conn = None
    cur = None
    try:
        conn = mysql.connector.connect(**params)
        cur = conn.cursor()
        cur.execute(CREATE_MYSQL_ALERTS_TABLE_SQL)
        if not alerts:
            conn.commit()
            return 0
        rows = [
            (
                a["loc"],
                a["dttm"],
                a["parameter_name"],
                a["value"],
                a["threshold"],
                a["alert_type"],
                a["message"],
            )
            for a in alerts
        ]
        cur.executemany(
            f"""
            INSERT INTO {TEST_ALERTS_TABLE}
                (loc, dttm, parameter_name, value, threshold, alert_type, message)
            VALUES (%s, %s, %s, %s, %s, %s, %s)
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


def print_alerts_table(alerts: List[Dict[str, Any]]) -> None:
    """Print triggered test alerts."""
    print(f"\nTriggered {len(alerts)} test alert(s):")
    if not alerts:
        print("  (none)")
        return
    for a in alerts:
        print(f"  [{a['alert_type']}] {a['message']}")


def main() -> int:
    parser = argparse.ArgumentParser(
        description="Test PLC data arrival and alerts using separate test tables."
    )
    parser.add_argument("--mock", action="store_true", help="Use simulated readings instead of live PLCs.")
    parser.add_argument("--alerts", action="store_true", help="Evaluate and log test alerts into test_lightbridge_alerts.")
    parser.add_argument("--simulate-alert", action="store_true", help="With --mock, inject high temp/CO2 values to trigger test alerts.")
    parser.add_argument("--cloud", action="store_true", help="Also create/insert into test tables on cloud MySQL.")
    args = parser.parse_args()

    items = collect_readings(use_mock=args.mock, simulate_alert=args.simulate_alert)
    print_readings_table(items)

    if not items:
        print("\nNo items returned (all PLCs may be offline).")
        return 1

    sqlite_count = write_to_sqlite_test_table(items)
    print(f"\nSQLite '{TEST_TABLE}': inserted {sqlite_count} row(s) successfully.")

    if args.cloud:
        cloud_count = write_to_cloud_test_table(items)
        print(f"Cloud MySQL '{TEST_TABLE}': inserted {cloud_count} row(s) successfully.")

    if args.alerts:
        alerts = evaluate_test_alerts(items)
        print_alerts_table(alerts)
        sqlite_alert_count = write_alerts_to_sqlite(alerts)
        print(f"SQLite '{TEST_ALERTS_TABLE}': inserted {sqlite_alert_count} alert(s).")
        if args.cloud:
            cloud_alert_count = write_alerts_to_cloud(alerts)
            print(f"Cloud MySQL '{TEST_ALERTS_TABLE}': inserted {cloud_alert_count} alert(s).")

    return 0


if __name__ == "__main__":
    sys.exit(main())
