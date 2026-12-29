"""Main worker loop for Lightbridge Air Quality monitoring."""

import argparse
from datetime import datetime, timedelta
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


def _format_next_time(base_dt: datetime, interval_seconds: float) -> str:
    """Return expected next update timestamp in IST formatted as HH:MM:SS."""
    return (base_dt + timedelta(seconds=interval_seconds)).strftime("%H:%M:%S")


def _format_minutes(seconds: float) -> str:
    """Format an interval in seconds as minutes (e.g. '10 min', '30 min')."""
    mins = seconds / 60.0
    if mins == int(mins):
        return f"{int(mins)} min"
    return f"{mins:.1f} min"


def write_heartbeat(heartbeat_path: str = HEARTBEAT_FILE) -> None:
    """Update heartbeat timestamp file so the supervisor can detect freezes."""
    try:
        with _heartbeat_lock:
            os.makedirs(os.path.dirname(heartbeat_path), exist_ok=True)
            tmp_path = f"{heartbeat_path}.tmp"
            with open(tmp_path, "w", encoding="utf-8") as fh:
                fh.write(f"{time.time():.3f}\n")
            last_exc: Optional[OSError] = None
            for attempt in range(5):
                try:
                    os.replace(tmp_path, heartbeat_path)
                    last_exc = None
                    break
                except OSError as exc:
                    last_exc = exc
                    if attempt < 4:
                        time.sleep(0.02)
            if last_exc is not None:
                raise last_exc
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


def build_local_records(all_payloads: List[Dict[str, Any]]) -> List[Dict[str, Any]]:
    """Extract valid reading dicts from collected device payloads for SQLite persistence."""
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
    return records


def save_readings_locally(
    all_payloads: List[Dict[str, Any]],
    sqlite_path: str = db.DEFAULT_SQLITE_PATH,
) -> Optional[int]:
    """Persist collected readings to local SQLite in a single batch transaction.

    Returns >= 0 on success (0 = nothing to save), or None if SQLite write failed.
    """
    records = build_local_records(all_payloads)
    return db.insert_records(records, sqlite_path=sqlite_path)


class CloudSyncWorker:
    """Single dedicated background worker for cloud MySQL synchronization."""

    def __init__(
        self,
        sqlite_path: str = db.DEFAULT_SQLITE_PATH,
        batch_size: int = 500,
        max_batches: int = 10,
        max_retries: int = 3,
        retry_delay: float = 2.0,
    ) -> None:
        self.sqlite_path = sqlite_path
        self.batch_size = batch_size
        self.max_batches = max_batches
        self.max_retries = max_retries
        self.retry_delay = retry_delay
        self._trigger_event = threading.Event()
        self._stop_event = threading.Event()
        self._thread: Optional[threading.Thread] = None
        self._lock = threading.Lock()

    def start(self) -> None:
        """Start the dedicated cloud sync worker thread if not already running."""
        with self._lock:
            if self._thread is not None and self._thread.is_alive():
                return
            self._stop_event.clear()
            self._thread = threading.Thread(
                target=self._run,
                name="cloud-sync-worker",
                daemon=True,
            )
            self._thread.start()

    def trigger(self) -> None:
        """Wake the sync worker to run a sync cycle without blocking the caller."""
        self.start()
        self._trigger_event.set()

    def stop(self, timeout: float = 5.0) -> None:
        """Signal the sync worker to stop and wait briefly for exit."""
        self._stop_event.set()
        self._trigger_event.set()
        with self._lock:
            t = self._thread
            self._thread = None
        if t is not None and t.is_alive():
            t.join(timeout=timeout)

    def _run(self) -> None:
        while not self._stop_event.is_set():
            triggered = self._trigger_event.wait(timeout=1.0)
            if self._stop_event.is_set():
                break
            if not triggered:
                continue
            self._trigger_event.clear()
            try:
                db.sync_pending_to_cloud(
                    sqlite_path=self.sqlite_path,
                    batch_size=self.batch_size,
                    max_batches=self.max_batches,
                    max_retries=self.max_retries,
                    retry_delay=self.retry_delay,
                )
                db.sync_pending_alerts_to_cloud(
                    sqlite_path=self.sqlite_path,
                    batch_size=self.batch_size,
                    max_batches=self.max_batches,
                    max_retries=self.max_retries,
                    retry_delay=self.retry_delay,
                )
            except Exception as exc:
                _rate_logger.error(
                    _logger, "cloud_sync_worker", f"[ERROR]        Cloud sync worker failed ({exc})."
                )


def run_cycle(
    now: float,
    last_read_time: Optional[float],
    last_sync_time: float,
    last_mqtt_retry: float,
    read_interval: float = READ_INTERVAL_SECONDS,
    sync_interval: float = CLOUD_SYNC_INTERVAL_SECONDS,
    sqlite_path: str = db.DEFAULT_SQLITE_PATH,
    heartbeat_path: str = HEARTBEAT_FILE,
    sync_worker: Optional[CloudSyncWorker] = None,
    pending_retry_records: Optional[List[Dict[str, Any]]] = None,
) -> tuple:
    """Execute one iteration of the main loop using elapsed-time scheduling.

    Returns updated (last_read_time, last_sync_time, last_mqtt_retry).
    """
    write_heartbeat(heartbeat_path)

    if pending_retry_records:
        retried = db.insert_records(pending_retry_records, sqlite_path=sqlite_path)
        if retried is not None:
            _logger.info(f"Retry succeeded: saved {retried} previously failed reading(s) to local SQLite.")
            pending_retry_records.clear()
        else:
            _rate_logger.error(
                _logger,
                "sqlite_retry",
                f"Retry failed: {len(pending_retry_records)} reading(s) still unsaved in memory (will be lost on restart if SQLite remains unavailable).",
            )

    due_read = last_read_time is None or (now - last_read_time) >= read_interval
    due_mqtt = mqtt.send_data_event.is_set() or bool(gvl.sendMqttData)

    if due_read or due_mqtt:
        all_payloads: List[Tuple[Dict[str, Any], Dict[str, Any]]] = []
        for device_type in gvl.parameter_list:
            data_sendable = collect_device_type_readings(device_type)
            all_payloads.append((device_type, data_sendable))

        if due_read:
            records = build_local_records([p for _, p in all_payloads])
            total_controllers = sum(
                len(dt.get("controllers", [])) for dt in gvl.parameter_list
            )
            received_dt = datetime.now(db.IST_TZ)
            next_read_str = _format_next_time(received_dt, read_interval)
            _logger.info(
                f"[PLC READ]     {len(records)} readings from {total_controllers} controllers. Next: {next_read_str}"
            )

            saved = db.insert_records(records, sqlite_path=sqlite_path)
            if saved is None:
                _logger.warning("[ERROR]        Initial SQLite write failed; retrying immediately.")
                saved = db.insert_records(records, sqlite_path=sqlite_path)

            if saved is not None:
                last_read_time = now
                _logger.info(
                    f"[LOCAL SAVE]   {saved} readings saved locally. Next: {next_read_str}"
                )
                alerts = db.evaluate_alerts(records)
                if alerts:
                    saved_alerts = db.insert_alerts(alerts, sqlite_path=sqlite_path)
                    if saved_alerts is not None:
                        _logger.info(
                            f"[ALERT]        {len(alerts)} alert(s) triggered, {saved_alerts} saved locally."
                        )
                    else:
                        _logger.error(
                            f"[ERROR]        {len(alerts)} alert(s) triggered but SQLite save failed."
                        )
                else:
                    _logger.info("[ALERT]        none")
            else:
                _rate_logger.error(
                    _logger,
                    "sqlite_save_failed",
                    f"[ERROR]        SQLite save failed for {len(records)} reading(s); buffering for retry in {int(LOOP_SLEEP_SECONDS)}s.",
                )
                if pending_retry_records is not None and records:
                    pending_retry_records.extend(records)
                    if len(pending_retry_records) > 500:
                        del pending_retry_records[:-500]

        if due_mqtt:
            for device_type, data_sendable in all_payloads:
                topic = device_type["mqtt_topic"]
                if mqtt.publish(topic, json.dumps(data_sendable)):
                    _logger.info(f"[MQTT]         Published on-demand data to '{topic}'.")
                else:
                    _rate_logger.error(
                        _logger,
                        f"mqtt_pub:{topic}",
                        f"[ERROR]        MQTT publish to '{topic}' failed (broker disconnected). Retrying on next request.",
                    )
            mqtt.send_data_event.clear()
            gvl.sendMqttData = False

    if (now - last_sync_time) >= sync_interval:
        if sync_worker is not None:
            sync_worker.trigger()
        else:
            db.sync_pending_to_cloud(
                sqlite_path=sqlite_path,
                max_batches=10,
                max_retries=3,
            )
            db.sync_pending_alerts_to_cloud(
                sqlite_path=sqlite_path,
                max_batches=10,
                max_retries=3,
            )
        last_sync_time = now

    if (now - last_mqtt_retry) >= MQTT_RETRY_INTERVAL_SECONDS:
        mqtt.ensure_connected()
        last_mqtt_retry = now

    write_heartbeat(heartbeat_path)
    return last_read_time, last_sync_time, last_mqtt_retry


def run_test_alert(sqlite_path: Optional[str] = None) -> int:
    """Safely inject one simulated alert into SQLite and upload to MySQL without touching any PLC."""
    target_sqlite = sqlite_path or db.get_sqlite_path()
    cloud_params = db.get_cloud_conn_params()
    alerts_table = db.get_cloud_alerts_table_name()
    thresholds = db.get_alert_thresholds()
    temp_limit = float(thresholds.get("temp", 30.0))
    simulated_record = {
        "aq_name": "TEST-SENSOR",
        "dttm": db.now_ist_str(),
        "parameters": {
            "temp": round(temp_limit + 5.0, 2),
            "rh": 45.0,
            "co2": 450.0,
            "pm25": 10.0,
            "pm10": 15.0,
            "tvoc": 0.2,
        },
    }
    alerts = db.evaluate_alerts([simulated_record], thresholds=thresholds)
    for a in alerts:
        a["message"] = f"TEST ALERT (no PLC write): {a['message']}"

    saved = db.insert_alerts(alerts, sqlite_path=target_sqlite)
    if saved is None:
        _logger.error("[ERROR]        Test alert SQLite save failed.")
        return 1
    _logger.info(
        f"[ALERT]        Test alert generated ({saved} saved locally) for {cloud_params.get('database')}.{alerts_table}."
    )
    db.sync_pending_alerts_to_cloud(sqlite_path=target_sqlite, max_retries=1)
    return 0


def main(argv: Optional[List[str]] = None) -> int:
    """Entry point for the Lightbridge Air Quality worker."""
    parser = argparse.ArgumentParser(description="Lightbridge Air Quality worker")
    parser.add_argument(
        "--test-alert",
        action="store_true",
        help="Safely create and upload one simulated alert without reading or writing any PLC.",
    )
    args = parser.parse_args(argv)
    if args.test_alert:
        return run_test_alert()

    lock = SingleInstanceLock("LightbridgeAirQualityWorker")
    if not lock.acquire():
        if lock.last_error not in (None, 0, 183):
            _logger.error(
                f"[ERROR]        Failed to acquire single-instance lock (Windows error {lock.last_error})."
            )
        else:
            pid_info = f" (PID={lock.owner_pid})" if lock.owner_pid else ""
            _logger.error(
                f"[ERROR]        Another worker instance is already running{pid_info}."
            )
        return 1

    signal.signal(signal.SIGINT, _handle_signal)
    signal.signal(signal.SIGTERM, _handle_signal)

    sync_worker: Optional[CloudSyncWorker] = None
    try:
        cloud_params = db.get_cloud_conn_params()
        readings_table = db.get_cloud_table_name()
        alerts_table = db.get_cloud_alerts_table_name()
        _logger.info(
            f"[STARTUP]      DB={cloud_params.get('host')} | database={cloud_params.get('database')} | "
            f"readings_table={readings_table} | alerts_table={alerts_table} | "
            f"read={_format_minutes(READ_INTERVAL_SECONDS)} | upload={_format_minutes(CLOUD_SYNC_INTERVAL_SECONDS)}"
        )
        write_heartbeat()
        plc.check_controller_availability(heartbeat_cb=write_heartbeat)
        write_heartbeat()
        mqtt.connect()
        write_heartbeat()

        sqlite_path = db.get_sqlite_path()
        sync_worker = CloudSyncWorker(sqlite_path=sqlite_path)
        sync_worker.start()

        last_read_time: Optional[float] = None
        last_sync_time = time.monotonic() - CLOUD_SYNC_INTERVAL_SECONDS
        last_mqtt_retry = time.monotonic()
        pending_retry_records: List[Dict[str, Any]] = []

        while _running:
            try:
                now = time.monotonic()
                last_read_time, last_sync_time, last_mqtt_retry = run_cycle(
                    now,
                    last_read_time,
                    last_sync_time,
                    last_mqtt_retry,
                    sqlite_path=sqlite_path,
                    sync_worker=sync_worker,
                    pending_retry_records=pending_retry_records,
                )
            except Exception as exc:
                _rate_logger.error(
                    _logger, "main_loop", f"[ERROR]        Main loop error ({exc}). Retrying in {int(LOOP_SLEEP_SECONDS)}s."
                )
            mqtt.send_data_event.wait(timeout=LOOP_SLEEP_SECONDS)
    finally:
        if sync_worker is not None:
            sync_worker.stop()
        mqtt.disconnect()
        lock.release()
        _logger.info("[SHUTDOWN]     Lightbridge Air Quality worker stopped.")

    return 0


if __name__ == "__main__":
    try:
        sys.exit(main())
    except ConfigError as exc:
        _logger.critical(f"Configuration error: {exc}")
        sys.exit(2)
