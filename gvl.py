"""Global configuration and PLC/sensor parameter definitions."""

from typing import Any, Dict, List, Optional, Tuple
import pyads

from config_loader import ConfigError, load_config, resolve_config_path
from logger_setup import get_logger

_logger = get_logger("gvl")

client_id = 15
location_id = 7
zone_id = 11
zone_name = ""

sendMqttData = False
controller_port = 851  # use 801 for tc2, use 851 for tc3

try:
    config = load_config()
except ConfigError as exc:
    _logger.critical(str(exc))
    raise

_plc_cfg = config.get("plc", {})
controller_port = int(_plc_cfg.get("controller_port", controller_port))
control_net_id: Optional[str] = _plc_cfg.get("control_net_id") or None

# ============================================================
# MQTT CONFIGURATION
# ============================================================

mqtt_broker_details = config["mqtt"]
_logger.debug(f"Configuration loaded successfully from {resolve_config_path()}")

_SENSOR_SPECS: Tuple[Tuple[str, str], ...] = (
    ("temp", "temp"),
    ("rh", "rh"),
    ("co2", "co2"),
    ("pm25", "p25"),
    ("pm10", "pm10"),
    ("tvoc", "tvoc"),
)


def _build_item(item_id: str, name: str, var_prefix: str) -> Dict[str, Any]:
    """Build one sensor item dict with all 6 air-quality parameters."""
    return {
        "id": item_id,
        "name": name,
        "parameters": [
            {
                "PLCVariableName": f"{var_prefix}_{mqtt_var}",
                "PLCVariableDataType": pyads.PLCTYPE_REAL,
                "MQTTVariableName": mqtt_var,
                "columnName": col_name,
                "lastValue": 0,
                "dbWrite": True,
            }
            for mqtt_var, col_name in _SENSOR_SPECS
        ],
    }


def _build_controller(
    name: str, net_id: str, items: List[Tuple[str, str, str]]
) -> Dict[str, Any]:
    """Build one PLC controller dict."""
    return {
        "controller_name": name,
        "controller_net_id": net_id,
        "dbWrite": True,
        "controllerObj": None,
        "items": [_build_item(item_id, item_name, prefix) for item_id, item_name, prefix in items],
    }


parameter_list: List[Dict[str, Any]] = [
    {
        "device_type": "airQuality",
        "mqtt_topic": "lightbridgeAirQuality",
        "table": config.get("database", {}).get("table", ""),
        "frequency": 3600,
        "counter": 0,
        "controllers": [
            _build_controller(
                "CRISIL-AQI-GROUND-FLOOR-CX",
                "192.168.20.52.1.1",
                [("aq1", "FLOOR GROUND CRISIL", "cr_gnd")],
            ),
            _build_controller(
                "GROUND-FLOOR-NON-CRISIL-CX",
                "192.168.20.63.1.1",
                [
                    ("aq2", "FLOOR GROUND NON-CRISIL", "gnd"),
                    ("aq3", "FLOOR GROUND LIFT LOBBY NON-CRISIL", "gnd_ll"),
                ],
            ),
            _build_controller(
                "2ND-FLOOR-AQI-CX",
                "192.168.20.66.1.1",
                [
                    ("aq4", "FLOOR 2 NON-CRISIL", "floor2"),
                    ("aq5", "FLOOR 4 NON-CRISIL", "floor4"),
                    ("aq6", "FLOOR 6 NON-CRISIL", "floor6"),
                    ("aq7", "FLOOR 8 NON-CRISIL", "floor8"),
                ],
            ),
            _build_controller(
                "3RD-FLOOR-AQI-PLC-CX",
                "192.168.20.67.1.1",
                [
                    ("aq8", "FLOOR 3 NON-CRISIL", "floor3"),
                    ("aq9", "FLOOR 5 NON-CRISIL", "floor5"),
                    ("aq10", "FLOOR 7 NON-CRISIL", "floor7"),
                    ("aq11", "FLOOR 9 NON-CRISIL", "floor9"),
                ],
            ),
            _build_controller(
                "10THFLR-CRISIL-PLC",
                "192.168.20.51.1.1",
                [
                    ("aq12", "FLOOR 10 CRISIL", "floor10"),
                    ("aq13", "FLOOR 11 CRISIL", "floor11"),
                    ("aq14", "FLOOR 12 CRISIL", "floor12"),
                    ("aq15", "FLOOR 13 CRISIL", "floor13"),
                    ("aq16", "FLOOR 14 CRISIL", "floor14"),
                    ("aq17", "FLOOR 15 CRISIL", "floor15"),
                ],
            ),
        ],
    }
]

pyads_datatype_map = {
    "REAL": pyads.PLCTYPE_REAL,
    "BOOL": pyads.PLCTYPE_BOOL,
}

_net_id_overrides = {
    c["controller_name"]: c["controller_net_id"]
    for c in _plc_cfg.get("controllers", [])
    if "controller_name" in c and "controller_net_id" in c
}
if _net_id_overrides:
    for _dt in parameter_list:
        for _ctrl in _dt.get("controllers", []):
            _name = _ctrl.get("controller_name")
            if _name in _net_id_overrides:
                _ctrl["controller_net_id"] = _net_id_overrides[_name]

previous_temperature_reading = 0
temperature_difference_trigger = 0.005
fan_trigger_temperature = 30
fan_mode = 0  # 0- auto, 1-manual
fan_status = 0
