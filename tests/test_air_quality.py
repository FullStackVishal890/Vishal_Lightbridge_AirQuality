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

    def close(self):
        self.closed = True


class FakeCloudCursor:
    def __init__(self, db: FakeCloudDB):
        self.db = db
        self._results = []

    def execute(self, sql: str, params=()):
        if sql.strip().upper().startswith("SELECT LOC, DTTM"):
            min_dttm, max_dttm = params
            self._results = [
                (r[0], r[1]) for r in self.db.rows if min_dttm <= r[1] <= max_dttm
            ]
        elif sql.strip().upper().startswith("INSERT"):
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


# 9. MQTT tls_set before connect, on_disconnect assigned, QoS 1, toggle_fan, bad payload safe
def test_mqtt_tls_order_disconnect_and_fan_command():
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

    # toggle_fan called cleanly on valid payload; invalid JSON does not raise
    with patch("mqtt_service.plc.toggle_fan", return_value=True) as mock_fan:
        mqtt_service.handle_message("octopus-fan-command", "{'mode': 1, 'command': 1}")
        mock_fan.assert_called_once_with(1)
        mqtt_service.handle_message("octopus-fan-command", "{bad json")

    # Whitespace-padded send-data payload sets gvl.sendMqttData
    gvl.sendMqttData = False
    mqtt_service.handle_message("lightbridgeAirQuality-ask", "  send-data\n")
    assert gvl.sendMqttData is True
    gvl.sendMqttData = False

    # on_connect subscribes to all three command topics with QoS 1
    mock_client = MagicMock()
    mqtt_service.on_connect(mock_client, None, None, 0)
    subscribed = {c.args[0]: c.args[1] for c in mock_client.subscribe.call_args_list}
    assert subscribed["lightbridgeAirQuality-ask"] == 1
    assert subscribed["quantumPeripheralLightsCommand"] == 1
    assert subscribed["octopus-fan-command"] == 1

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
def test_single_instance_lock():
    from instance_lock import SingleInstanceLock

    lock1 = SingleInstanceLock("LightbridgeTestMutexUnique")
    lock2 = SingleInstanceLock("LightbridgeTestMutexUnique")
    assert lock1.acquire() is True
    assert lock2.acquire() is False
    lock1.release()
    assert lock2.acquire() is True
    lock2.release()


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

    # Compare SQLite and FakeCloudDB rows for count, values, and timestamps (oldest-first)
    conn = sqlite3.connect(sqlite_file)
    sqlite_rows = conn.execute(
        "SELECT loc, dttm, dt, tm, temp, rh, co2, pm25, pm10, tvoc "
        "FROM local_lightbridge_air_quality ORDER BY dttm ASC, id ASC"
    ).fetchall()
    conn.close()
    assert len(sqlite_rows) == len(cloud.rows) == 60
    assert sqlite_rows == cloud.rows
