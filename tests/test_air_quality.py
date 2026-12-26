"""Mocked end-to-end tests for Lightbridge Air Quality."""

import json
import os
import sqlite3
import subprocess
import sys
import time
from unittest.mock import MagicMock, patch

import mysql.connector
import pytest

# Ensure project root is importable and provide a temporary valid config.json for module imports.
PROJECT_DIR = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
if PROJECT_DIR not in sys.path:
    sys.path.insert(0, PROJECT_DIR)


@pytest.fixture(scope="session", autouse=True)
def _ensure_test_config(tmp_path_factory):
    cfg_dir = tmp_path_factory.mktemp("cfg")
    cfg_path = cfg_dir / "config.json"
    cfg_path.write_text(
        json.dumps(
            {
                "database": {
                    "host": "mock-aws-host",
                    "user": "mock_user",
                    "password": "mock_db_password",
                    "database": "lightbridge_db",
                },
                "mqtt": {
                    "server_url": "mock-mqtt-host",
                    "port": 1883,
                    "user": "mock_mqtt_user",
                    "pass": "mock_mqtt_pass",
                    "use_tls": False,
                },
                "plc": {
                    "controller_port": 851,
                    "controllers": [
                        {"controller_name": "CRISIL-AQI-GROUND-FLOOR-CX", "controller_net_id": "10.0.0.1.1.1"},
                        {"controller_name": "GROUND-FLOOR-NON-CRISIL-CX", "controller_net_id": "10.0.0.2.1.1"},
                        {"controller_name": "2ND-FLOOR-AQI-CX", "controller_net_id": "10.0.0.3.1.1"},
                        {"controller_name": "3RD-FLOOR-AQI-PLC-CX", "controller_net_id": "10.0.0.4.1.1"},
                        {"controller_name": "10THFLR-CRISIL-PLC", "controller_net_id": "10.0.0.5.1.1"},
                    ],
                },
            }
        ),
        encoding="utf-8",
    )
    os.environ["LIGHTBRIDGE_CONFIG_PATH"] = str(cfg_path)
    yield
    os.environ.pop("LIGHTBRIDGE_CONFIG_PATH", None)


class FakeCloudDB:
    """In-memory fake MySQL cloud DB to verify commits, failures, and deduplication."""

    def __init__(self, fail_connect: bool = False, fail_commit: bool = False):
        self.fail_connect = fail_connect
        self.fail_commit = fail_commit
        self.rows = []  # committed rows: (loc, dttm, dt, tm, temp, rh, co2, pm25, pm10, tvoc)
        self._pending = []
        self.closed = False

    def connect(self, **kwargs):
        if self.fail_connect:
            raise mysql.connector.Error("Simulated internet down")
        self.closed = False
        return self

    def cursor(self):
        return FakeCloudCursor(self)

    def commit(self):
        if self.fail_commit:
            raise mysql.connector.Error("Simulated commit failure")
        self.rows.extend(self._pending)
        self._pending.clear()

    def rollback(self):
        self._pending.clear()

    def close(self):
        self.closed = True


class FakeCloudCursor:
    def __init__(self, db: FakeCloudDB):
        self.db = db
        self._results = []

    def execute(self, sql: str, params=()):
        upper = sql.strip().upper()
        if upper.startswith("SELECT LOC, DTTM, TEMP"):
            min_dttm, max_dttm = params
            self._results = [
                (r[0], r[1], r[4], r[5], r[6], r[7], r[8], r[9])
                for r in self.db.rows
                if min_dttm <= r[1] <= max_dttm
            ]
        elif upper.startswith("SELECT LOC, DTTM"):
            min_dttm, max_dttm = params
            self._results = [
                (r[0], r[1]) for r in self.db.rows if min_dttm <= r[1] <= max_dttm
            ]
        elif upper.startswith("INSERT"):
            self.db._pending.append(params)

    def executemany(self, sql: str, seq):
        self.db._pending.extend(list(seq))

    def fetchall(self):
        return list(self._results)

    def close(self):
        pass


# 1. Missing or invalid config.json
def test_missing_and_invalid_config(tmp_path):
    from config_loader import ConfigError, load_config

    missing = tmp_path / "does_not_exist.json"
    with pytest.raises(ConfigError, match="Missing configuration file"):
        load_config(str(missing))

    bad_json = tmp_path / "bad.json"
    bad_json.write_text("{not valid json", encoding="utf-8")
    with pytest.raises(ConfigError, match="Invalid JSON"):
        load_config(str(bad_json))

    incomplete = tmp_path / "incomplete.json"
    incomplete.write_text(json.dumps({"database": {"host": "x"}}), encoding="utf-8")
    with pytest.raises(ConfigError, match="missing 'database.user'"):
        load_config(str(incomplete))


# 2 & 3 & 4. One PLC offline, all PLCs offline, sensor read failure -> NULL, connections closed
def test_plc_one_offline_all_offline_and_sensor_failure():
    import gvl
    import plc

    first_net_id = gvl.parameter_list[0]["controllers"][0]["controller_net_id"]
    opened_conns = []
    closed_conns = []

    class MockAdsConn:
        def __init__(self, net_id, port):
            self.net_id = net_id
            self.port = port
            self.is_open = False

        def open(self):
            if self.net_id == first_net_id:
                raise RuntimeError("PLC 1 offline")
            self.is_open = True
            opened_conns.append(self.net_id)

        def read_by_name(self, var_name, data_type):
            if var_name == "GVL_AQI.controller_available":
                return True
            if var_name.endswith("_co2"):
                raise RuntimeError("CO2 sensor read timeout")
            return 25.5

        def close(self):
            if self.is_open:
                closed_conns.append(self.net_id)
                self.is_open = False

    with patch("plc.pyads.Connection", side_effect=MockAdsConn):
        avail = plc.check_controller_availability()
        assert avail[first_net_id] is False
        assert sum(1 for v in avail.values() if v) == 4
        assert len(opened_conns) == len(closed_conns)

        # Read all controllers: first fails, remaining 4 succeed, CO2 is None (NULL)
        all_items = []
        for ctrl in gvl.parameter_list[0]["controllers"]:
            all_items.extend(plc.read_controller_items(ctrl))
        assert len(all_items) == 16  # 17 total items minus 1 item on offline PLC 1
        assert all_items[0]["parameters"]["co2"] is None
        assert all_items[0]["parameters"]["temp"] == 25.5
        assert len(opened_conns) == len(closed_conns)

    # All PLCs offline
    def all_offline_factory(net_id, port):
        m = MagicMock()
        m.open.side_effect = RuntimeError("All offline")
        return m

    with patch("plc.pyads.Connection", side_effect=all_offline_factory):
        avail_all = plc.check_controller_availability()
        assert all(v is False for v in avail_all.values())


# 5 & 6. Internet down then restored + upload interrupted midway (no duplicates)
def test_sqlite_offline_buffer_and_deduplicated_cloud_sync(tmp_path):
    import database as db

    sqlite_file = str(tmp_path / "test_aq.db")
    reading_with_null = {
        "aq_name": "FLOOR 2 NON-CRISIL",
        "dttm": "2026-12-21 10:00:00",
        "parameters": {
            "temp": 23.4,
            "rh": 48.0,
            "co2": None,  # failed sensor -> NULL
            "pm25": 12.1,
            "pm10": 18.2,
            "tvoc": 0.3,
        },
    }
    row_id = db.insert_record(reading_with_null, sqlite_path=sqlite_file)
    assert row_id is not None
    assert db.get_pending_count(sqlite_path=sqlite_file) == 1

    # Verify NULL stored in SQLite
    conn = sqlite3.connect(sqlite_file)
    co2_val = conn.execute("SELECT co2 FROM local_lightbridge_air_quality").fetchone()[0]
    conn.close()
    assert co2_val is None

    # Internet down -> pending row stays synced=0
    offline_cloud = FakeCloudDB(fail_connect=True)
    with patch("database.mysql.connector.connect", side_effect=offline_cloud.connect):
        ins, skip = db.sync_pending_to_cloud(
            cloud_conn_params={"host": "x", "user": "u", "password": "p", "database": "d"},
            sqlite_path=sqlite_file,
        )
        assert (ins, skip) == (0, 0)
        assert db.get_pending_count(sqlite_path=sqlite_file) == 1

    # Simulate upload interrupted midway: cloud commit succeeded, but SQLite stayed synced=0
    online_cloud = FakeCloudDB()
    online_cloud.rows.append(
        ("FLOOR 2 NON-CRISIL", "2026-12-21 10:00:00", "2026-12-21", "10:00:00", 23.4, 48.0, None, 12.1, 18.2, 0.3)
    )
    # Add a second new reading
    db.insert_record(
        {
            "aq_name": "FLOOR 4 NON-CRISIL",
            "dttm": "2026-12-21 10:10:00",
            "parameters": {"temp": 24.0, "rh": 50.0, "co2": 450.0, "pm25": 10.0, "pm10": 15.0, "tvoc": 0.2},
        },
        sqlite_path=sqlite_file,
    )

    with patch("database.mysql.connector.connect", side_effect=online_cloud.connect):
        ins, skip = db.sync_pending_to_cloud(
            cloud_conn_params={"host": "x", "user": "u", "password": "p", "database": "d"},
            sqlite_path=sqlite_file,
        )
        assert ins == 1
        assert skip == 1  # first row deduplicated, not duplicated!
        assert len(online_cloud.rows) == 2
        assert db.get_pending_count(sqlite_path=sqlite_file) == 0


# 7 & 8. Elapsed-time scheduling (10m read, 30m cloud sync) + device_type iteration
def test_elapsed_time_scheduling_and_device_type_loop(tmp_path):
    import gvl
    import main

    sqlite_file = str(tmp_path / "sched.db")
    hb_file = str(tmp_path / "heartbeat.txt")

    with patch("main.plc.read_controller_items", return_value=[{"aq_id": "aq1", "aq_name": "LOC1", "dttm": "2026-12-23 11:00:00", "parameters": {"temp": 22.0, "rh": 40.0, "co2": 400.0, "pm25": 5.0, "pm10": 8.0, "tvoc": 0.1}}]), \
         patch("main.db.sync_pending_to_cloud") as mock_sync, \
         patch("main.mqtt.ensure_connected"):
        # t=0: initial read happens, cloud sync does NOT happen yet
        last_read, last_sync, last_mqtt = main.run_cycle(
            now=0.0,
            last_read_time=None,
            last_sync_time=0.0,
            last_mqtt_retry=0.0,
            sqlite_path=sqlite_file,
            heartbeat_path=hb_file,
        )
        assert last_read == 0.0
        assert mock_sync.call_count == 0
        assert os.path.isfile(hb_file)

        # t=425 (7 min): cloud sync must NOT trigger yet (30-min schedule)
        last_read, last_sync, last_mqtt = main.run_cycle(
            now=425.0,
            last_read_time=last_read,
            last_sync_time=last_sync,
            last_mqtt_retry=last_mqtt,
            sqlite_path=sqlite_file,
            heartbeat_path=hb_file,
        )
        assert mock_sync.call_count == 0
        assert last_read == 0.0

        # t=690 (> 10 min): read triggers
        last_read, last_sync, last_mqtt = main.run_cycle(
            now=690.0,
            last_read_time=last_read,
            last_sync_time=last_sync,
            last_mqtt_retry=last_mqtt,
            sqlite_path=sqlite_file,
            heartbeat_path=hb_file,
        )
        assert last_read == 690.0
        assert mock_sync.call_count == 0

        # t=1805 (> 30 min): cloud sync triggers
        last_read, last_sync, last_mqtt = main.run_cycle(
            now=1805.0,
            last_read_time=last_read,
            last_sync_time=last_sync,
            last_mqtt_retry=last_mqtt,
            sqlite_path=sqlite_file,
            heartbeat_path=hb_file,
        )
        assert mock_sync.call_count == 1

    # Verify collect_device_type_readings uses passed device_type, not parameter_list[0]
    custom_device = {
        "device_type": "customAirQuality",
        "controllers": [{"controller_net_id": "1.2.3.4.1.1", "items": []}],
    }
    with patch("main.plc.read_controller_items", return_value=[{"aq_id": "x", "aq_name": "Y", "parameters": {}}]):
        res = main.collect_device_type_readings(custom_device)
        assert res["device_type"] == "customAirQuality"
        assert res["data"]["device_type"] == "customAirQuality"
        assert len(res["data"]["items"]) == 1
    assert gvl.parameter_list[0]["device_type"] == "airQuality"


# 9. MQTT tls_set before connect, on_disconnect assigned, QoS 1, read-only subscriptions
def test_mqtt_tls_order_disconnect_and_readonly():
    import gvl
    import mqtt_service

    assert mqtt_service.mqttc.on_disconnect is mqtt_service.on_disconnect

    call_order = []
    with patch.object(mqtt_service.mqttc, "username_pw_set", side_effect=lambda *a, **kw: call_order.append("auth")), \
         patch.object(mqtt_service.mqttc, "tls_set", side_effect=lambda *a, **kw: call_order.append("tls")), \
         patch.object(mqtt_service.mqttc, "connect_async", side_effect=lambda *a, **kw: call_order.append("connect")), \
         patch.object(mqtt_service.mqttc, "loop_start", side_effect=lambda *a, **kw: call_order.append("loop")):
        mqtt_service._tls_configured = False
        gvl.mqtt_broker_details["use_tls"] = True
        try:
            assert mqtt_service.connect() is True
            assert call_order.index("tls") < call_order.index("connect")
        finally:
            gvl.mqtt_broker_details["use_tls"] = False

    # Write command topics are ignored in read-only mode
    mqtt_service.handle_message("octopus-fan-command", "{'mode': 1, 'command': 1}")
    mqtt_service.handle_message("quantumPeripheralLightsCommand", "group15On")

    # Whitespace-padded send-data payload sets gvl.sendMqttData
    gvl.sendMqttData = False
    mqtt_service.handle_message("lightbridgeAirQuality-ask", "  send-data\n")
    assert gvl.sendMqttData is True
    gvl.sendMqttData = False

    # on_connect subscribes only to read-only lightbridgeAirQuality-ask with QoS 1
    mock_client = MagicMock()
    mqtt_service.on_connect(mock_client, None, None, 0)
    subscribed = {c.args[0]: c.args[1] for c in mock_client.subscribe.call_args_list}
    assert subscribed == {"lightbridgeAirQuality-ask": 1}

    # publish uses QoS 1 when connected and skips when disconnected
    mqtt_service._is_connected = False
    assert mqtt_service.publish("lightbridgeAirQuality", "{}") is False
    mqtt_service._is_connected = True
    mock_info = MagicMock(rc=0)
    with patch.object(mqtt_service.mqttc, "publish", return_value=mock_info) as mock_pub:
        assert mqtt_service.publish("lightbridgeAirQuality", "{}") is True
        mock_pub.assert_called_once_with("lightbridgeAirQuality", "{}", qos=1)
    mqtt_service._is_connected = False


# 10. Logging: password redaction & rate limiting
def test_logging_redaction_and_rate_limit():
    from logger_setup import RateLimitedLogger, get_logger, redact_secrets

    assert "password=***" in redact_secrets("connect failed password=SuperSecret123 host=db")
    assert "SuperSecret123" not in redact_secrets("connect failed password=SuperSecret123 host=db")

    rl = RateLimitedLogger(cooldown_seconds=60.0)
    log = get_logger("test", controller="PLC1")
    assert rl.error(log, "k1", "same error", controller="PLC1") is True
    assert rl.error(log, "k1", "same error", controller="PLC1") is False
    rl.clear(log, "k1", controller="PLC1", recovery_message="recovered")


# 11. Single-instance lock
def test_single_instance_lock(tmp_path):
    from instance_lock import SingleInstanceLock

    pid_dir = str(tmp_path)
    lock_name = f"LightbridgeTestMutexUnique_{os.getpid()}"
    lock1 = SingleInstanceLock(lock_name, pid_dir=pid_dir)
    lock2 = SingleInstanceLock(lock_name, pid_dir=pid_dir)
    assert lock1.acquire() is True
    assert lock1.owner_pid == os.getpid()
    assert lock2.acquire() is False
    assert lock2.owner_pid == os.getpid()
    lock1.release()
    assert lock2.acquire() is True
    lock2.release()

    # Subprocess crash/kill test: killing holder releases OS mutex automatically
    proc_name = f"LightbridgeSubprocMutex_{os.getpid()}"
    hold_code = (
        "import sys, time; "
        f"from instance_lock import SingleInstanceLock; "
        f"l = SingleInstanceLock({proc_name!r}, pid_dir={pid_dir!r}); "
        "assert l.acquire(); print('LOCKED', flush=True); time.sleep(30)"
    )
    proc = subprocess.Popen(
        [sys.executable, "-c", hold_code],
        cwd=PROJECT_DIR,
        stdout=subprocess.PIPE,
        text=True,
    )
    try:
        line = proc.stdout.readline().strip()
        assert line == "LOCKED"
        contender = SingleInstanceLock(proc_name, pid_dir=pid_dir)
        assert contender.acquire() is False
        assert contender.owner_pid == proc.pid
        proc.kill()
        proc.wait(timeout=5)
        assert contender.acquire() is True
        contender.release()
    finally:
        if proc.poll() is None:
            proc.kill()
            proc.wait(timeout=5)


# 12 & 13. Supervisor crash recovery and freeze recovery
def test_supervisor_crash_and_freeze_recovery(tmp_path):
    from supervisor import WorkerSupervisor

    hb_file = tmp_path / "hb.txt"

    # Crash scenario: subprocess exits immediately with code 1
    crash_cmd = [sys.executable, "-c", "import sys; sys.exit(1)"]
    sup_crash = WorkerSupervisor(
        worker_cmd=crash_cmd,
        heartbeat_file=str(hb_file),
        heartbeat_timeout=5.0,
        poll_interval=0.1,
        restart_delay=0.05,
    )
    sup_crash.start_worker()
    sup_crash.process.wait(timeout=5)
    reason = sup_crash.check_once()
    assert reason == "crashed"
    assert sup_crash.restart_count == 1
    sup_crash.stop_worker()

    # Freeze scenario: subprocess sleeps forever without updating heartbeat
    freeze_cmd = [sys.executable, "-c", "import time; time.sleep(60)"]
    sup_freeze = WorkerSupervisor(
        worker_cmd=freeze_cmd,
        heartbeat_file=str(hb_file),
        heartbeat_timeout=0.3,
        poll_interval=0.1,
        restart_delay=0.05,
    )
    sup_freeze.start_worker()
    old_pid = sup_freeze.process.pid
    time.sleep(0.5)
    reason_freeze = sup_freeze.check_once()
    assert reason_freeze == "frozen"
    assert sup_freeze.restart_count == 1
    assert sup_freeze.process.pid != old_pid
    sup_freeze.stop_worker()


# 14. Legacy local MySQL -> SQLite safe migration
def test_legacy_mysql_to_sqlite_migration(tmp_path):
    import database as db

    sqlite_file = str(tmp_path / "migrated.db")
    mock_mysql_conn = MagicMock()
    mock_mysql_cursor = MagicMock()
    mock_mysql_conn.cursor.return_value = mock_mysql_cursor
    mock_mysql_cursor.fetchall.return_value = [
        ("FLOOR 2 NON-CRISIL", "2026-08-03 12:00:00", "2026-08-03", "12:00:00", 24.1, 45.0, 500.0, 10.0, 14.0, 0.2),
        ("FLOOR 2 NON-CRISIL", "2026-08-03 12:00:00", "2026-08-03", "12:00:00", 24.1, 45.0, 500.0, 10.0, 14.0, 0.2),
    ]

    with patch("database.mysql.connector.connect", return_value=mock_mysql_conn):
        migrated, skipped = db.migrate_from_local_mysql(
            {"host": "localhost", "user": "root", "password": "x", "database": "lightbridge_db"},
            sqlite_path=sqlite_file,
        )
        assert migrated == 1
        assert skipped == 1
        assert db.get_pending_count(sqlite_path=sqlite_file) == 1
        # Confirm DELETE was never issued on MySQL
        for call in mock_mysql_cursor.execute.call_args_list:
            assert "DELETE" not in str(call).upper()


# 15. Disabled modules: web_service.py does not pass verify=False
def test_web_service_uses_tls_verification():
    import web_service

    mock_resp = MagicMock()
    mock_resp.json.return_value = {"dataAvailable": False}
    with patch("web_service.requests.post", return_value=mock_resp) as mock_post:
        assert web_service.get_zone_data() is False
        _, kwargs = mock_post.call_args
        assert kwargs.get("verify") is not False
        assert kwargs.get("timeout") == 15


# 16. All-NULL sensor item is skipped; outage catch-up syncs all rows oldest-first with exact parity
def test_all_null_item_skipped_and_outage_catchup_parity(tmp_path):
    import database as db
    import gvl
    import plc

    # All parameters failing on a sensor item must NOT produce a fake/empty reading
    ctrl = gvl.parameter_list[0]["controllers"][0]

    class AllFailSensorConn:
        def __init__(self, net_id, port):
            pass

        def open(self):
            pass

        def read_by_name(self, var_name, data_type):
            raise RuntimeError("Sensor disconnected")

        def close(self):
            pass

    with patch("plc.pyads.Connection", side_effect=AllFailSensorConn):
        items = plc.read_controller_items(ctrl)
        assert items == []

    # Outage catch-up: 60 rows across 3 batches (batch_size=25), oldest-first, exact parity
    sqlite_file = str(tmp_path / "outage.db")
    for i in range(60):
        ts = f"2026-12-23 08:{i:02d}:00"
        db.insert_record(
            {
                "aq_name": f"LOC-{i % 5}",
                "dttm": ts,
                "parameters": {
                    "temp": 22.0 + i * 0.1,
                    "rh": 45.0,
                    "co2": 420.0 + i,
                    "pm25": 10.0,
                    "pm10": 15.0,
                    "tvoc": 0.2,
                },
            },
            sqlite_path=sqlite_file,
        )

    # Snapshot SQLite rows before sync, then verify clear-after-upload and exact parity
    conn = sqlite3.connect(sqlite_file)
    sqlite_rows_before = conn.execute(
        "SELECT loc, dttm, dt, tm, temp, rh, co2, pm25, pm10, tvoc "
        "FROM local_lightbridge_air_quality ORDER BY dttm ASC, id ASC"
    ).fetchall()
    conn.close()

    cloud = FakeCloudDB()
    hb_calls = []
    with patch("database.mysql.connector.connect", side_effect=cloud.connect):
        ins, skip = db.sync_pending_to_cloud(
            cloud_conn_params={"host": "x", "user": "u", "password": "p", "database": "d"},
            sqlite_path=sqlite_file,
            batch_size=25,
            heartbeat_cb=lambda: hb_calls.append(1),
        )
    assert ins == 60
    assert skip == 0
    assert len(hb_calls) == 3
    assert db.get_pending_count(sqlite_path=sqlite_file) == 0

    conn = sqlite3.connect(sqlite_file)
    sqlite_rows_after = conn.execute(
        "SELECT id FROM local_lightbridge_air_quality"
    ).fetchall()
    conn.close()
    assert len(sqlite_rows_after) == 0
    assert len(sqlite_rows_before) == len(cloud.rows) == 60
    assert sqlite_rows_before == cloud.rows


# 17. Clear-after-upload: >500 pending rows, failure before/after commit, legacy synced=1 cleanup
def test_clear_after_upload_batches_failures_and_legacy_synced(tmp_path):
    from datetime import datetime, timedelta
    import database as db

    sqlite_file = str(tmp_path / "clear_test.db")
    base_dt = datetime(2026, 12, 23, 0, 0, 0)

    # Insert 1250 rows (> 500 batch_size -> 3 batches: 500, 500, 250) in one batch
    records = []
    for i in range(1250):
        ts = (base_dt + timedelta(minutes=i)).strftime("%Y-%m-%d %H:%M:%S")
        records.append(
            {
                "aq_name": f"LOC-{i % 5}",
                "dttm": ts,
                "parameters": {"temp": 22.0, "rh": 45.0, "co2": 400.0 + i, "pm25": 10.0, "pm10": 15.0, "tvoc": 0.2},
            }
        )
    assert db.insert_records(records, sqlite_path=sqlite_file) == 1250

    # Failure BEFORE commit: fail_commit=True -> all 1250 rows preserved in SQLite
    fail_commit_cloud = FakeCloudDB(fail_commit=True)
    with patch("database.mysql.connector.connect", side_effect=fail_commit_cloud.connect):
        ins, skip = db.sync_pending_to_cloud(
            cloud_conn_params={"host": "x", "user": "u", "password": "p", "database": "d"},
            sqlite_path=sqlite_file,
            batch_size=500,
        )
    assert (ins, skip) == (0, 0)
    assert len(fail_commit_cloud.rows) == 0
    assert db.get_pending_count(sqlite_path=sqlite_file) == 1250

    # Failure AFTER commit (crash between MySQL commit and SQLite delete):
    # Simulate by raising sqlite3.Error inside _delete_sqlite_ids on first batch
    cloud = FakeCloudDB()
    with patch("database.mysql.connector.connect", side_effect=cloud.connect), \
         patch("database._delete_sqlite_ids", side_effect=sqlite3.Error("Simulated crash before SQLite delete")):
        ins, skip = db.sync_pending_to_cloud(
            cloud_conn_params={"host": "x", "user": "u", "password": "p", "database": "d"},
            sqlite_path=sqlite_file,
            batch_size=500,
        )
    assert len(cloud.rows) == 500  # First batch committed to MySQL
    assert db.get_pending_count(sqlite_path=sqlite_file) == 1250  # SQLite still has all 1250

    # Recovery sync: first 500 deduplicated (skipped) & deleted, remaining 750 inserted & deleted, NO duplicates
    with patch("database.mysql.connector.connect", side_effect=cloud.connect):
        ins, skip = db.sync_pending_to_cloud(
            cloud_conn_params={"host": "x", "user": "u", "password": "p", "database": "d"},
            sqlite_path=sqlite_file,
            batch_size=500,
        )
    assert ins == 750
    assert skip == 500
    assert len(cloud.rows) == 1250
    assert db.get_pending_count(sqlite_path=sqlite_file) == 0

    # Legacy synced=1 cleanup: only delete rows confirmed with matching 6 sensor values;
    # unconfirmed rows are requeued to synced=0 (and uploaded on next sync), never deleted blindly.
    conn = sqlite3.connect(sqlite_file)
    conn.execute(
        "INSERT INTO local_lightbridge_air_quality "
        "(loc, dttm, dt, tm, temp, rh, co2, pm25, pm10, tvoc, synced) "
        "VALUES ('LOC-0', '2026-12-23 00:00:00', '2026-12-23', '00:00:00', 22.0, 40.0, 400.0, 5.0, 8.0, 0.1, 1)"
    )
    conn.execute(
        "INSERT INTO local_lightbridge_air_quality "
        "(loc, dttm, dt, tm, temp, rh, co2, pm25, pm10, tvoc, synced) "
        "VALUES ('LOC-MISSING', '2026-12-23 00:00:00', '2026-12-23', '00:00:00', 22.0, 40.0, 400.0, 5.0, 8.0, 0.1, 1)"
    )
    conn.commit()
    conn.close()

    # If cloud is offline, unconfirmed synced=1 rows are NEVER deleted
    with patch("database.mysql.connector.connect", side_effect=FakeCloudDB(fail_connect=True).connect):
        db.sync_pending_to_cloud(
            cloud_conn_params={"host": "x", "user": "u", "password": "p", "database": "d"},
            sqlite_path=sqlite_file,
            batch_size=500,
            max_retries=1,
            retry_delay=0.0,
        )
    conn = sqlite3.connect(sqlite_file)
    remaining = conn.execute("SELECT loc FROM local_lightbridge_air_quality ORDER BY id").fetchall()
    conn.close()
    assert remaining == [("LOC-0",), ("LOC-MISSING",)]

    # When cloud is online: LOC-0 matches cloud and is deleted; LOC-MISSING is requeued, uploaded, then deleted
    with patch("database.mysql.connector.connect", side_effect=cloud.connect):
        db.sync_pending_to_cloud(
            cloud_conn_params={"host": "x", "user": "u", "password": "p", "database": "d"},
            sqlite_path=sqlite_file,
            batch_size=500,
        )
    conn = sqlite3.connect(sqlite_file)
    remaining_after = conn.execute("SELECT loc FROM local_lightbridge_air_quality").fetchall()
    conn.close()
    assert remaining_after == []
    assert any(r[0] == "LOC-MISSING" for r in cloud.rows)


# 18. Bad timestamps & bad record isolation in insert_records
def test_bad_timestamps_and_batch_record_isolation(tmp_path):
    import database as db

    sqlite_file = str(tmp_path / "ts_test.db")
    records = [
        {"aq_name": "", "dttm": "2026-12-24 10:00:00", "parameters": {"temp": 20.0}},  # bad record -> skipped
        {"aq_name": "LOC-ISO", "dttm": "2026-12-24T10:15:30", "parameters": {"temp": 21.5}},
        {"aq_name": "LOC-BADTS", "dttm": "not-a-timestamp", "parameters": {"temp": 22.5}},  # fallback to now_ist_str, NOT dropped
    ]
    inserted = db.insert_records(records, sqlite_path=sqlite_file)
    assert inserted == 2

    conn = sqlite3.connect(sqlite_file)
    rows = conn.execute("SELECT loc, dttm, dt, tm, temp FROM local_lightbridge_air_quality ORDER BY id ASC").fetchall()
    conn.close()
    assert rows[0] == ("LOC-ISO", "2026-12-24 10:15:30", "2026-12-24", "10:15:30", 21.5)
    assert rows[1][0] == "LOC-BADTS"
    assert len(rows[1][1]) == 19  # YYYY-MM-DD HH:MM:SS


# 19. PLC sum-read (read_list_by_name), per-symbol error rejection, fallback, and parallel polling
def test_plc_sum_read_fallback_and_parallel_polling():
    import gvl
    import plc

    ctrl = gvl.parameter_list[0]["controllers"][0]

    # Case A: read_list_by_name succeeds, but one symbol has an Exception/error string -> fallback to read_by_name
    class SumReadConn:
        def __init__(self, net_id, port):
            self.net_id = net_id

        def open(self):
            pass

        def read_list_by_name(self, names):
            res = {n: 24.0 for n in names}
            res["GVL_AQI.cr_gnd_co2"] = RuntimeError("ADS symbol error")
            return res

        def read_by_name(self, name, dtype):
            if name == "GVL_AQI.cr_gnd_co2":
                return 450.0
            return 24.0

        def close(self):
            pass

    with patch("plc.pyads.Connection", side_effect=SumReadConn):
        items = plc.read_controller_items(ctrl)
        assert len(items) == 1
        assert items[0]["parameters"]["temp"] == 24.0
        assert items[0]["parameters"]["co2"] == 450.0

    # Case B: read_list_by_name raises -> full fallback to read_by_name; error string rejected
    class SumReadFailConn:
        def __init__(self, net_id, port):
            pass

        def open(self):
            pass

        def read_list_by_name(self, names):
            raise RuntimeError("Sum read unsupported")

        def read_by_name(self, name, dtype):
            if name.endswith("_tvoc"):
                return "ERR_STRING"  # must NOT be stored as sensor value
            return 23.0

        def close(self):
            pass

    with patch("plc.pyads.Connection", side_effect=SumReadFailConn):
        items = plc.read_controller_items(ctrl)
        assert len(items) == 1
        assert items[0]["parameters"]["temp"] == 23.0
        assert items[0]["parameters"]["tvoc"] is None

    # Case C: parallel polling of 5 controllers is faster than sequential
    def slow_read(c, port=None):
        time.sleep(0.15)
        return [{"aq_id": c["items"][0]["id"], "aq_name": c["items"][0]["name"], "parameters": {"temp": 25.0}}]

    controllers = gvl.parameter_list[0]["controllers"]
    t0 = time.monotonic()
    with patch("plc.read_controller_items", side_effect=slow_read):
        all_items = plc.read_all_controllers(controllers)
    elapsed = time.monotonic() - t0
    assert len(all_items) == 5
    assert elapsed < 0.5  # 5 * 0.15s = 0.75s sequential; parallel finishes in ~0.15s


# 20. MQTT read-only mode ignores write topics & send-data sets threading.Event
def test_mqtt_readonly_and_send_data_event():
    import mqtt_service

    assert not hasattr(mqtt_service, "_command_queue")
    assert not hasattr(mqtt_service, "start_command_worker")

    # send-data sets threading.Event
    mqtt_service.send_data_event.clear()
    mqtt_service.handle_message("lightbridgeAirQuality-ask", "send-data")
    assert mqtt_service.send_data_event.is_set()
    mqtt_service.send_data_event.clear()


# 21. Supervisor crash-loop backoff (including exit code 2)
def test_supervisor_backoff(tmp_path):
    from supervisor import WorkerSupervisor

    sup = WorkerSupervisor(
        worker_cmd=[sys.executable, "-c", "import sys; sys.exit(2)"],
        heartbeat_file=str(tmp_path / "hb.txt"),
        restart_limit_seconds=120.0,
        restart_delay=1.0,
        max_backoff=16.0,
    )
    d1 = sup._compute_restart_delay(uptime=0.1, exit_code=2)
    d2 = sup._compute_restart_delay(uptime=0.1, exit_code=1)
    d3 = sup._compute_restart_delay(uptime=0.1, exit_code=1)
    assert d1 == 2.0
    assert d2 == 2.0
    assert d3 == 4.0

    d_reset = sup._compute_restart_delay(uptime=125.0, exit_code=1)
    assert d_reset == 1.0


# 22. MySQL (loc, dttm) index check/create & no 30-day blind deletion
def test_cloud_index_and_no_blind_cleanup():
    import database as db

    assert not hasattr(db, "cleanup_old_synced_rows")

    db._cloud_index_checked = False
    mock_conn = MagicMock()
    mock_cur = MagicMock()
    mock_cur.fetchall.return_value = [("lightbridge_air_quality", 0, "PRIMARY", 1, "id")]
    assert db.ensure_cloud_index(mock_cur, mock_conn) is True
    assert any("CREATE INDEX" in str(c) for c in mock_cur.execute.call_args_list)


# 23. Reject CHANGE_ME / REPLACE_ME placeholders at startup
def test_placeholder_config_rejected(tmp_path):
    from config_loader import ConfigError, load_config

    cfg_path = tmp_path / "placeholder_config.json"
    cfg_path.write_text(
        json.dumps(
            {
                "database": {
                    "host": "CHANGE_ME",
                    "user": "u",
                    "password": "p",
                    "database": "d",
                },
                "mqtt": {
                    "server_url": "REPLACE_ME",
                    "port": 1883,
                    "user": "u",
                    "pass": "p",
                },
            }
        ),
        encoding="utf-8",
    )
    with pytest.raises(ConfigError) as exc_info:
        load_config(str(cfg_path))
    msg = str(exc_info.value)
    assert "database.host" in msg
    assert "mqtt.server_url" in msg


# 24. Collection continues while cloud is down (non-blocking CloudSyncWorker)
def test_collection_continues_while_cloud_down(tmp_path):
    import threading
    import database as db
    import main

    sqlite_file = str(tmp_path / "nonblocking.db")
    hb_file = str(tmp_path / "hb.txt")

    sync_started = threading.Event()
    release_cloud = threading.Event()

    def slow_offline_sync(**kwargs):
        sync_started.set()
        release_cloud.wait(timeout=2.0)
        return (0, 0)

    worker = main.CloudSyncWorker(sqlite_path=sqlite_file, max_retries=1, retry_delay=0.0)
    try:
        with patch("main.db.sync_pending_to_cloud", side_effect=slow_offline_sync), \
             patch(
                 "main.plc.read_controller_items",
                 return_value=[
                     {
                         "aq_id": "aq1",
                         "aq_name": "LOC1",
                         "dttm": "2026-12-26 10:00:00",
                         "parameters": {"temp": 24.0, "rh": 45.0, "co2": 410.0, "pm25": 5.0, "pm10": 9.0, "tvoc": 0.1},
                     }
                 ],
             ), \
             patch("main.mqtt.ensure_connected"):
            t0 = time.monotonic()
            last_read, last_sync, last_mqtt = main.run_cycle(
                now=2000.0,
                last_read_time=None,
                last_sync_time=0.0,
                last_mqtt_retry=2000.0,
                sqlite_path=sqlite_file,
                heartbeat_path=hb_file,
                sync_worker=worker,
            )
            elapsed = time.monotonic() - t0
            assert elapsed < 0.5  # Collection did NOT block on cloud sync
            assert sync_started.wait(timeout=1.0)
            assert db.get_pending_count(sqlite_path=sqlite_file) == 5
    finally:
        release_cloud.set()
        worker.stop()


# 25. One unreachable/timed-out PLC stops quickly and does not stop healthy PLCs
def test_unreachable_plc_aborts_early_healthy_unaffected():
    import gvl
    import plc

    controllers = gvl.parameter_list[0]["controllers"]
    bad_net_id = controllers[-1]["controller_net_id"]  # 10THFLR-CRISIL-PLC (36 reads)
    bad_read_calls = {"count": 0}

    class MockAdsTimeout:
        def __init__(self, net_id, port):
            self.net_id = net_id

        def open(self):
            pass

        def read_list_by_name(self, names):
            if self.net_id == bad_net_id:
                raise RuntimeError("ADS sum-read failed")
            return {n: 25.0 for n in names}

        def read_by_name(self, name, dtype):
            if self.net_id == bad_net_id:
                bad_read_calls["count"] += 1
                raise TimeoutError("ADS timeout")
            return 25.0

        def close(self):
            pass

    with patch("plc.pyads.Connection", side_effect=MockAdsTimeout):
        items = plc.read_all_controllers(controllers)

    assert bad_read_calls["count"] == 2  # Aborted after 2 consecutive timeouts instead of 36
    assert len(items) == 11  # All 11 items from the 4 healthy controllers still collected


# 26. Failed SQLite write is not marked successful and is retried
def test_failed_sqlite_write_not_marked_success_and_retried(tmp_path):
    import database as db
    import main

    sqlite_file = str(tmp_path / "fail_write.db")
    hb_file = str(tmp_path / "hb.txt")
    retry_buffer = []

    sample_item = [
        {
            "aq_id": "aq1",
            "aq_name": "LOC1",
            "dttm": "2026-12-26 10:00:00",
            "parameters": {"temp": 24.0, "rh": 45.0, "co2": 410.0, "pm25": 5.0, "pm10": 9.0, "tvoc": 0.1},
        }
    ]

    with patch("main.plc.read_controller_items", return_value=sample_item), \
         patch("main.mqtt.ensure_connected"), \
         patch("main.db.insert_records", return_value=None):
        last_read, _, _ = main.run_cycle(
            now=100.0,
            last_read_time=None,
            last_sync_time=100.0,
            last_mqtt_retry=100.0,
            sqlite_path=sqlite_file,
            heartbeat_path=hb_file,
            pending_retry_records=retry_buffer,
        )
    assert last_read is None  # Must NOT update last_read_time on failure
    assert len(retry_buffer) == 5

    # Next tick: SQLite recovers and retry_buffer is flushed
    with patch("main.plc.read_controller_items", return_value=[]), \
         patch("main.mqtt.ensure_connected"):
        last_read2, _, _ = main.run_cycle(
            now=102.0,
            last_read_time=102.0,
            last_sync_time=102.0,
            last_mqtt_retry=102.0,
            sqlite_path=sqlite_file,
            heartbeat_path=hb_file,
            pending_retry_records=retry_buffer,
        )
    assert last_read2 == 102.0
    assert retry_buffer == []
    assert db.get_pending_count(sqlite_path=sqlite_file) == 5


# 27. Unconfirmed records & conflicting sensor values are never deleted or overwritten
def test_unconfirmed_and_conflicting_records_preserved(tmp_path):
    import database as db

    sqlite_file = str(tmp_path / "conflict.db")
    cloud = FakeCloudDB()
    # Cloud already has LOC1 at 10:00:00 with temp=22.0
    cloud.rows.append(
        ("LOC1", "2026-12-26 10:00:00", "2026-12-26", "10:00:00", 22.0, 40.0, 400.0, 5.0, 8.0, 0.1)
    )

    # Local has LOC1 at same timestamp with DIFFERENT temp=29.5 (conflict)
    db.insert_record(
        {
            "aq_name": "LOC1",
            "dttm": "2026-12-26 10:00:00",
            "parameters": {"temp": 29.5, "rh": 40.0, "co2": 400.0, "pm25": 5.0, "pm10": 8.0, "tvoc": 0.1},
        },
        sqlite_path=sqlite_file,
    )
    # Also insert an old unconfirmed synced=1 row
    conn = db._connect_sqlite(sqlite_file)
    conn.execute(
        "INSERT INTO local_lightbridge_air_quality "
        "(loc, dttm, dt, tm, temp, rh, co2, pm25, pm10, tvoc, synced) "
        "VALUES ('OLD-UNCONFIRMED', '2020-01-01 00:00:00', '2020-01-01', '00:00:00', 21.0, 50.0, 450.0, 4.0, 7.0, 0.2, 1)"
    )
    conn.commit()
    conn.close()

    with patch("database.mysql.connector.connect", side_effect=cloud.connect):
        ins, skip = db.sync_pending_to_cloud(
            cloud_conn_params={"host": "x", "user": "u", "password": "p", "database": "d"},
            sqlite_path=sqlite_file,
        )

    assert skip == 0
    assert ins == 2  # Both conflicting LOC1 and requeued OLD-UNCONFIRMED were inserted, neither overwritten
    assert len(cloud.rows) == 3
    assert db.get_pending_count(sqlite_path=sqlite_file) == 0


# 28. Bad record does not block valid records in the same batch
def test_bad_record_isolated_valid_uploaded(tmp_path):
    import database as db
    import mysql.connector

    sqlite_file = str(tmp_path / "bad_rec.db")
    db.insert_records(
        [
            {
                "aq_name": "VALID-1",
                "dttm": "2026-12-26 10:00:00",
                "parameters": {"temp": 22.0, "rh": 40.0, "co2": 400.0, "pm25": 5.0, "pm10": 8.0, "tvoc": 0.1},
            },
            {
                "aq_name": "BAD-ROW",
                "dttm": "2026-12-26 10:00:00",
                "parameters": {"temp": 9999999.0, "rh": 40.0, "co2": 400.0, "pm25": 5.0, "pm10": 8.0, "tvoc": 0.1},
            },
            {
                "aq_name": "VALID-2",
                "dttm": "2026-12-26 10:00:00",
                "parameters": {"temp": 23.0, "rh": 42.0, "co2": 410.0, "pm25": 6.0, "pm10": 9.0, "tvoc": 0.2},
            },
        ],
        sqlite_path=sqlite_file,
    )

    uploaded_rows = []
    pending_rows = []

    class BadRecordCursor:
        def __init__(self):
            self._results = []

        def execute(self, sql, params=()):
            upper = sql.strip().upper()
            if upper.startswith("SELECT LOC, DTTM"):
                self._results = []
            elif upper.startswith("INSERT"):
                if params[0] == "BAD-ROW":
                    raise mysql.connector.DataError("Out of range value for column 'temp'")
                pending_rows.append(params)

        def executemany(self, sql, seq):
            raise mysql.connector.DataError("Out of range value for column 'temp'")

        def fetchall(self):
            return list(self._results)

        def close(self):
            pass

    class BadRecordConn:
        def cursor(self):
            return BadRecordCursor()

        def commit(self):
            uploaded_rows.extend(pending_rows)
            pending_rows.clear()

        def rollback(self):
            pending_rows.clear()

        def close(self):
            pass

    with patch("database.mysql.connector.connect", return_value=BadRecordConn()):
        ins, skip = db.sync_pending_to_cloud(
            cloud_conn_params={"host": "x", "user": "u", "password": "p", "database": "d"},
            sqlite_path=sqlite_file,
            max_retries=1,
            retry_delay=0.0,
        )

    assert ins == 2
    assert [r[0] for r in uploaded_rows] == ["VALID-1", "VALID-2"]
    conn = sqlite3.connect(sqlite_file)
    remaining = conn.execute("SELECT loc, synced FROM local_lightbridge_air_quality").fetchall()
    conn.close()
    assert remaining == [("BAD-ROW", -1)]


# 24. Detailed timing logs and cloud table creation
def test_detailed_timing_logs_and_cloud_table_creation(tmp_path, caplog):
    import logging
    import database as db
    import main

    sqlite_file = str(tmp_path / "timing.db")
    hb_file = str(tmp_path / "heartbeat.txt")

    with caplog.at_level(logging.INFO, logger="lightbridge"), \
         patch("main.plc.read_controller_items", return_value=[{"aq_id": "aq1", "aq_name": "LOC1", "dttm": "2026-12-26 12:00:00", "parameters": {"temp": 22.0, "rh": 40.0, "co2": 400.0, "pm25": 5.0, "pm10": 8.0, "tvoc": 0.1}}]), \
         patch("main.db.sync_pending_to_cloud") as mock_sync, \
         patch("main.db.sync_pending_alerts_to_cloud") as mock_alert_sync, \
         patch("main.mqtt.ensure_connected"):
        last_read, last_sync, _ = main.run_cycle(
            now=1800.0,
            last_read_time=None,
            last_sync_time=0.0,
            last_mqtt_retry=1800.0,
            read_interval=600.0,
            sync_interval=1800.0,
            sqlite_path=sqlite_file,
            heartbeat_path=hb_file,
        )
        assert last_read == 1800.0
        assert last_sync == 1800.0
        assert mock_sync.call_count == 1
        assert mock_alert_sync.call_count == 1

    messages = [rec.getMessage() for rec in caplog.records]
    assert any("[PLC READ]" in m and "5 readings from 5 controllers. Next:" in m for m in messages)
    assert any("[LOCAL SAVE]" in m and "5 readings saved locally. Next:" in m for m in messages)
    assert any("[ALERT]" in m and "none" in m for m in messages)

    executed_sql = []

    class TableCheckCursor:
        def execute(self, sql, params=()):
            executed_sql.append(sql.strip().upper())
            if sql.strip().upper().startswith("SELECT LOC, DTTM"):
                self._results = []
            elif sql.strip().upper().startswith("SHOW INDEX"):
                self._results = [("t", 1, "idx", 1, "loc"), ("t", 1, "idx", 2, "dttm")]
            else:
                self._results = []

        def executemany(self, sql, seq):
            executed_sql.append(sql.strip().upper())

        def fetchall(self):
            return list(getattr(self, "_results", []))

        def close(self):
            pass

    class TableCheckConn:
        def cursor(self):
            return TableCheckCursor()

        def commit(self):
            pass

        def rollback(self):
            pass

        def close(self):
            pass

    with patch("database.mysql.connector.connect", return_value=TableCheckConn()):
        ins, skip = db.sync_pending_to_cloud(
            cloud_conn_params={"host": "x", "user": "u", "password": "p", "database": "d"},
            sqlite_path=sqlite_file,
            max_retries=1,
            retry_delay=0.0,
        )

    assert ins == 1
    assert skip == 4
    expected_table = db.get_cloud_table_name().upper()
    assert any(f"CREATE TABLE IF NOT EXISTS {expected_table}" in s for s in executed_sql)


# 25. Config-driven test tables and alerts SQLite -> MySQL retention & upload
def test_config_tables_and_alerts_end_to_end(tmp_path):
    import os
    import database as db
    import main

    real_cfg = os.path.join(os.path.dirname(db.__file__), "config.json")
    assert db.get_cloud_table_name(real_cfg) == "test_lightbridge_air_quality"
    assert db.get_cloud_alerts_table_name(real_cfg) == "test_lightbridge_air_quality_alert"
    conn_params = db.get_cloud_conn_params(real_cfg)
    assert "table" not in conn_params
    assert "alerts_table" not in conn_params

    sqlite_file = str(tmp_path / "alerts_test.db")
    records = [
        {
            "aq_name": "FLOOR 1 TEST",
            "dttm": "2026-12-26 13:30:00",
            "parameters": {"temp": 34.0, "rh": 45.0, "co2": 500.0, "pm25": 10.0, "pm10": 15.0, "tvoc": 0.2},
        }
    ]
    alerts = db.evaluate_alerts(records, thresholds={"temp": 30.0, "co2": 1000.0})
    assert len(alerts) == 1
    assert alerts[0]["param_name"] == "temp"
    assert alerts[0]["alert_type"] == "HIGH_THRESHOLD"
    assert db.insert_alerts(alerts, sqlite_path=sqlite_file) == 1
    assert db.get_pending_alerts_count(sqlite_path=sqlite_file) == 1

    # Simulate failed MySQL connection: alert must remain in SQLite
    with patch("database.mysql.connector.connect", side_effect=OSError("connection refused")):
        ins, skip = db.sync_pending_alerts_to_cloud(
            cloud_conn_params={"host": "bad", "user": "u", "password": "p", "database": "d"},
            sqlite_path=sqlite_file,
            max_retries=1,
            retry_delay=0.0,
        )
    assert (ins, skip) == (0, 0)
    assert db.get_pending_alerts_count(sqlite_path=sqlite_file) == 1

    # Now simulate MySQL recovery via --test-alert style or sync
    uploaded = []

    class AlertCursor:
        def execute(self, sql, params=()):
            self._sql = sql.strip().upper()
            if self._sql.startswith("SHOW INDEX"):
                self._res = [("t", 1, "idx", 1, "loc"), ("t", 1, "idx", 2, "dttm")]
            else:
                self._res = []

        def executemany(self, sql, seq):
            uploaded.extend(seq)

        def fetchall(self):
            return list(getattr(self, "_res", []))

        def close(self):
            pass

    class AlertConn:
        def cursor(self):
            return AlertCursor()

        def commit(self):
            pass

        def rollback(self):
            pass

        def close(self):
            pass

    with patch("database.mysql.connector.connect", return_value=AlertConn()):
        ins, skip = db.sync_pending_alerts_to_cloud(
            cloud_conn_params={"host": "ok", "user": "u", "password": "p", "database": "d"},
            sqlite_path=sqlite_file,
            max_retries=1,
            retry_delay=0.0,
        )
    assert (ins, skip) == (1, 0)
    assert len(uploaded) == 1
    assert db.get_pending_alerts_count(sqlite_path=sqlite_file) == 0

    # Verify --test-alert helper runs without touching PLC
    with patch("main.plc.read_controller_items", side_effect=AssertionError("PLC should not be touched")), \
         patch("database.mysql.connector.connect", return_value=AlertConn()):
        rc = main.run_test_alert(sqlite_path=sqlite_file)
    assert rc == 0


# 26. .env loading: special chars, system env priority, explicit bool/int, missing var error
def test_dotenv_loading_and_validation(tmp_path, monkeypatch):
    import config_loader

    env_file = tmp_path / ".env"
    env_file.write_text(
        "\n".join(
            [
                "DB_HOST=env-db-host",
                "DB_PORT=3307",
                "DB_USER=env_user",
                "DB_PASSWORD='Pass#123$word'",
                "DB_NAME=env_db",
                "MQTT_BROKER=env-mqtt-host",
                "MQTT_PORT=1883",
                "MQTT_USERNAME=env_mqtt_user",
                "MQTT_PASSWORD='Mqtt#Pass$1'",
                "MQTT_USE_TLS=false",
            ]
        ),
        encoding="utf-8",
    )
    cfg_file = tmp_path / "config.json"
    cfg_file.write_text(
        json.dumps({"database": {"table": "t_aq"}, "mqtt": {}}),
        encoding="utf-8",
    )

    env_keys = [
        "DB_HOST", "DB_PORT", "DB_USER", "DB_PASSWORD", "DB_NAME",
        "MQTT_BROKER", "MQTT_PORT", "MQTT_USERNAME", "MQTT_PASSWORD", "MQTT_USE_TLS",
        "LIGHTBRIDGE_CONFIG_PATH",
    ]
    for k in env_keys:
        monkeypatch.delenv(k, raising=False)

    # System env var takes priority over .env
    monkeypatch.setenv("DB_HOST", "system-override-host")
    monkeypatch.setattr(config_loader, "APP_DIR", str(tmp_path))
    monkeypatch.setattr(config_loader, "_env_loaded", False)

    loaded = config_loader.load_config(str(cfg_file))
    assert loaded["database"]["host"] == "system-override-host"
    assert loaded["database"]["port"] == 3307
    assert loaded["database"]["password"] == "Pass#123$word"
    assert loaded["mqtt"]["use_tls"] is False
    assert loaded["mqtt"]["port"] == 1883

    # Missing required env var raises ConfigError naming the var without secret values
    monkeypatch.delenv("DB_PASSWORD", raising=False)
    env_file.write_text(
        "\n".join(
            [
                "DB_HOST=env-db-host",
                "DB_USER=env_user",
                "DB_NAME=env_db",
                "MQTT_BROKER=env-mqtt-host",
                "MQTT_PORT=1883",
                "MQTT_USERNAME=env_mqtt_user",
                "MQTT_PASSWORD='Mqtt#Pass$1'",
            ]
        ),
        encoding="utf-8",
    )
    monkeypatch.setattr(config_loader, "_env_loaded", False)
    with pytest.raises(config_loader.ConfigError) as exc_info:
        config_loader.load_config(str(cfg_file))
    msg = str(exc_info.value)
    assert "DB_PASSWORD" in msg
    assert "Mqtt#Pass$1" not in msg


# 27. Supervisor stops safely on exit_code == 2 (ConfigError) instead of looping
def test_supervisor_stops_on_config_error():
    from supervisor import WorkerSupervisor

    sup = WorkerSupervisor(poll_interval=0.01, restart_delay=0.01)
    mock_proc = MagicMock()
    mock_proc.poll.return_value = 2
    sup.process = mock_proc
    sup.process_start_time = time.time()

    result = sup.check_once()
    assert result == "config_error"
    assert sup.running is False
    assert sup.restart_count == 0
