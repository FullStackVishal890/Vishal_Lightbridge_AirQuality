"""AWS web service helpers (currently disabled in main.py)."""

from typing import Any
import requests

import gvl
from logger_setup import get_logger

_logger = get_logger("web_service")

TEMPERATURE_RECIEPT_URL = "https://l94nyfvaf3.execute-api.ap-south-1.amazonaws.com/v1/receive-temperature-data"
ZONE_DATA_URL = "https://l94nyfvaf3.execute-api.ap-south-1.amazonaws.com/v1/bms-zone-data"
PARAM_DATA_SEND_URL = "https://l94nyfvaf3.execute-api.ap-south-1.amazonaws.com/v1/bms-param-data"


def get_zone_data() -> bool:
    """Fetch zone configuration from AWS API with TLS verification enabled."""
    _logger.info(
        f"Connecting to AWS for zone data (client={gvl.client_id}, "
        f"location={gvl.location_id}, zone={gvl.zone_id})..."
    )
    data_json = {
        "client_id": gvl.client_id,
        "location_id": gvl.location_id,
        "zone_id": gvl.zone_id,
    }
    try:
        r = requests.post(url=ZONE_DATA_URL, json=data_json, timeout=15)
        r.raise_for_status()
        data = r.json()
    except (requests.RequestException, ValueError) as exc:
        _logger.error(f"Failed to fetch zone data from AWS: {exc}")
        return False

    if not data.get("dataAvailable"):
        _logger.warning("No data available from the AWS server.")
        return False

    zone_data = data.get("data", {})
    gvl.zone_name = zone_data.get("zone_name", "")
    gvl.controller_net_id = zone_data.get("controller_address", "")
    gvl.controller_port = zone_data.get("controller_port", gvl.controller_port)

    if "mqttData" not in zone_data:
        _logger.error("MQTT Data not available from AWS. Cannot continue without MQTT.")
        return False
    gvl.mqtt_broker_details = zone_data["mqttData"]

    if "parameter_list" not in zone_data:
        _logger.error("Devices and Parameters data not available from AWS.")
        return False
    gvl.parameter_list = zone_data["parameter_list"]

    return True


def send_param_data(param_id: Any, param_value: Any) -> bool:
    """Send a single parameter value to AWS."""
    data_json = {"param_id": param_id, "param_value": param_value}
    try:
        r = requests.post(
            url=PARAM_DATA_SEND_URL,
            json=data_json,
            headers={"Connection": "close"},
            timeout=15,
        )
        r.raise_for_status()
        return True
    except requests.RequestException as exc:
        _logger.error(f"Failed to send param data ({param_id}): {exc}")
        return False


def send_device_type_data(payload: Any) -> None:
    """Log device type data payload (placeholder)."""
    _logger.info(f"Sending device type data: {payload}")
