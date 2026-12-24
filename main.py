"""Main worker loop for Lightbridge Air Quality monitoring."""

from datetime import datetime
import json
import os
import signal
import sys
import threading
import time
from typing import Any, Dict, List, Optional, Tuple

from config_loader import ConfigError
from instance_lock import SingleInstanceLock
from logger_setup import RateLimitedLogger, get_logger

import database as db
import gvl
import mqtt_service as mqtt
import plc

PROJECT_DIR = os.path.dirname(os.path.abspath(__file__))
HEARTBEAT_FILE = os.path.join(PROJECT_DIR, "data", "heartbeat.txt")

_intervals = gvl.config.get("intervals", {})
READ_INTERVAL_SECONDS = float(_intervals.get("reading_seconds", 600.0))        # 10-minute reading interval
CLOUD_SYNC_INTERVAL_SECONDS = float(_intervals.get("upload_seconds", 1800.0))  # 30-minute cloud upload interval
MQTT_RETRY_INTERVAL_SECONDS = float(_intervals.get("mqtt_retry_seconds", 30.0))
LOOP_SLEEP_SECONDS = float(_intervals.get("loop_sleep_seconds", 2.0))

_logger = get_logger("main")
_rate_logger = RateLimitedLogger()
_heartbeat_lock = threading.Lock()
_running = True


def _handle_signal(signum: int, frame: Any) -> None:
    """Handle SIGINT/SIGTERM for graceful shutdown."""
    global _running
    _logger.info(f"Received signal {signum}; shutting down...")
    _running = False


def write_heartbeat(heartbeat_path: str = HEARTBEAT_FILE) -> None:
    """Update heartbeat timestamp file so the supervisor can detect freezes."""
    try:
        with _heartbeat_lock:
            os.makedirs(os.path.dirname(heartbeat_path), exist_ok=True)
            tmp_path = f"{heartbeat_path}.tmp"
            with open(tmp_path, "w", encoding="utf-8") as fh:
                fh.write(f"{time.time():.3f}\n")
            os.replace(tmp_path, heartbeat_path)
    except OSError as exc:
        _rate_logger.error(_logger, "heartbeat", f"Failed to write heartbeat: {exc}")


def collect_device_type_readings(device_type: Dict[str, Any]) -> Dict[str, Any]:
    """Read all controllers for a given device_type in parallel and build the MQTT/DB payload."""
    controllers = device_type.get("controllers", [])
    items = plc.read_all_controllers(
        controllers,
        port=gvl.controller_port,
        heartbeat_cb=write_heartbeat,
    )
    mqtt_obj: Dict[str, Any] = {
        "device_type": device_type["device_type"],
        "items": items,
    }
    return {
        "device_type": device_type["device_type"],
        "data": mqtt_obj,
    }


def save_readings_locally(
    all_payloads: List[Dict[str, Any]],
    sqlite_path: str = db.DEFAULT_SQLITE_PATH,
) -> int:
    """Persist collected readings to local SQLite in a single batch transaction."""
    fallback_ts = db.now_ist_str()
    records: List[Dict[str, Any]] = []
    for payload in all_payloads:
        items = payload.get("data", {}).get("items", [])
        for meter in items:
            params = meter.get("parameters") or {}
            if not any(v is not None for v in params.values()):
                continue
            record = dict(meter)
            record["dttm"] = meter.get("dttm") or fallback_ts
            records.append(record)
    return db.insert_records(records, sqlite_path=sqlite_path)


def run_cycle(
    now: float,
    last_read_time: Optional[float],
    last_sync_time: float,
    last_mqtt_retry: float,
    read_interval: float = READ_INTERVAL_SECONDS,
    sync_interval: float = CLOUD_SYNC_INTERVAL_SECONDS,
    sqlite_path: str = db.DEFAULT_SQLITE_PATH,
    heartbeat_path: str = HEARTBEAT_FILE,
) -> tuple:
    """Execute one iteration of the main loop using elapsed-time scheduling.

    Returns updated (last_read_time, last_sync_time, last_mqtt_retry).
    """
    write_heartbeat(heartbeat_path)

    due_read = last_read_time is None or (now - last_read_time) >= read_interval
    due_mqtt = mqtt.send_data_event.is_set() or bool(gvl.sendMqttData)

    if due_read or due_mqtt:
        all_payloads: List[Tuple[Dict[str, Any], Dict[str, Any]]] = []
        for device_type in gvl.parameter_list:
            data_sendable = collect_device_type_readings(device_type)
            all_payloads.append((device_type, data_sendable))

        if due_read:
            saved = save_readings_locally(
                [p for _, p in all_payloads], sqlite_path=sqlite_path
            )
            _logger.info(f"Saved {saved} reading(s) to local SQLite.")
            last_read_time = now

        if due_mqtt:
            for device_type, data_sendable in all_payloads:
                topic = device_type["mqtt_topic"]
                if mqtt.publish(topic, json.dumps(data_sendable)):
                    _logger.info(f"Published on-demand MQTT payload to '{topic}'.")
                else:
                    _rate_logger.error(
                        _logger,
                        f"mqtt_pub:{topic}",
                        f"Failed to publish on-demand MQTT payload to '{topic}' (broker may be disconnected).",
                    )
            mqtt.send_data_event.clear()
            gvl.sendMqttData = False

    if (now - last_sync_time) >= sync_interval:
        db.sync_pending_to_cloud(
            sqlite_path=sqlite_path,
            heartbeat_cb=lambda: write_heartbeat(heartbeat_path),
        )
        last_sync_time = now

    if (now - last_mqtt_retry) >= MQTT_RETRY_INTERVAL_SECONDS:
        mqtt.ensure_connected()
        last_mqtt_retry = now

    write_heartbeat(heartbeat_path)
    return last_read_time, last_sync_time, last_mqtt_retry


def main() -> int:
    """Entry point for the Lightbridge Air Quality worker."""
    lock = SingleInstanceLock("LightbridgeAirQualityWorker")
    if not lock.acquire():
        _logger.error("Another instance of Lightbridge Air Quality worker is already running.")
        return 1

    signal.signal(signal.SIGINT, _handle_signal)
    signal.signal(signal.SIGTERM, _handle_signal)

    try:
        _logger.info("Starting Lightbridge Air Quality worker...")
        write_heartbeat()
        plc.check_controller_availability(heartbeat_cb=write_heartbeat)
        write_heartbeat()
        mqtt.connect()
        write_heartbeat()

        sqlite_path = db.get_sqlite_path()
        last_read_time: Optional[float] = None
        pending_on_startup = db.get_pending_count(sqlite_path=sqlite_path)
        last_sync_time = (
            time.monotonic() - CLOUD_SYNC_INTERVAL_SECONDS
            if pending_on_startup > 0
            else time.monotonic()
        )
        last_mqtt_retry = time.monotonic()

        while _running:
            try:
                now = time.monotonic()
                last_read_time, last_sync_time, last_mqtt_retry = run_cycle(
                    now,
                    last_read_time,
                    last_sync_time,
                    last_mqtt_retry,
                    sqlite_path=sqlite_path,
                )
            except Exception as exc:
                _rate_logger.error(
                    _logger, "main_loop", f"Unexpected error in main loop: {exc}"
                )
            mqtt.send_data_event.wait(timeout=LOOP_SLEEP_SECONDS)
    finally:
        mqtt.disconnect()
        lock.release()
        _logger.info("Lightbridge Air Quality worker stopped.")

    return 0


if __name__ == "__main__":
    try:
        sys.exit(main())
    except ConfigError as exc:
        _logger.critical(f"Configuration error: {exc}")
        sys.exit(2)
