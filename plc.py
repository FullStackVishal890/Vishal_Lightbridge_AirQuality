"""TwinCAT ADS (pyads) PLC communication helpers."""

from typing import Any, Dict, List, Optional
import pyads

import gvl
from logger_setup import RateLimitedLogger, get_logger

_logger = get_logger("plc")
_rate_logger = RateLimitedLogger(cooldown_seconds=300.0)


def _close_connection(plc_obj: Optional[pyads.Connection], controller_label: str) -> None:
    """Safely close a pyads connection if it was opened."""
    if plc_obj is None:
        return
    try:
        plc_obj.close()
    except Exception as exc:
        _rate_logger.error(
            _logger,
            f"close:{controller_label}",
            f"Error closing PLC connection: {exc}",
            controller=controller_label,
        )


def check_controller_availability() -> Dict[str, bool]:
    """Check availability of all configured controllers once without blocking forever.

    Returns a dict mapping controller_net_id -> is_available.
    """
    results: Dict[str, bool] = {}
    for device_type in gvl.parameter_list:
        for controller in device_type.get("controllers", []):
            net_id = controller["controller_net_id"]
            label = controller.get("controller_name", net_id)
            plc_obj: Optional[pyads.Connection] = None
            try:
                plc_obj = pyads.Connection(net_id, gvl.controller_port)
                plc_obj.open()
                available = bool(
                    plc_obj.read_by_name("GVL_AQI.controller_available", pyads.PLCTYPE_BOOL)
                )
                results[net_id] = available
                _logger.info(
                    f"Controller {net_id} available={available}",
                    extra={"controller": label},
                )
            except Exception as exc:
                results[net_id] = False
                _rate_logger.error(
                    _logger,
                    f"startup:{net_id}",
                    f"Controller {net_id} unreachable on startup: {exc}",
                    controller=label,
                )
            finally:
                _close_connection(plc_obj, label)
    return results


def read_controller_items(
    controller: Dict[str, Any],
    port: Optional[int] = None,
) -> List[Dict[str, Any]]:
    """Read all items and parameters for a single PLC controller.

    Opens and closes the pyads connection cleanly.
    If a single sensor read fails, stores None (SQL NULL) and continues.
    If the controller itself cannot be opened, logs and returns an empty list
    so other controllers are unaffected.
    """
    net_id = controller["controller_net_id"]
    label = controller.get("controller_name", net_id)
    target_port = port if port is not None else gvl.controller_port
    items_out: List[Dict[str, Any]] = []
    plc_obj: Optional[pyads.Connection] = None

    try:
        plc_obj = pyads.Connection(net_id, target_port)
        plc_obj.open()
        _rate_logger.clear(
            _logger,
            f"connect:{net_id}",
            controller=label,
            recovery_message=f"Controller {net_id} connection recovered.",
        )
    except Exception as exc:
        _rate_logger.error(
            _logger,
            f"connect:{net_id}",
            f"Unable to connect to PLC {net_id}: {exc}",
            controller=label,
        )
        _close_connection(plc_obj, label)
        return items_out

    try:
        for item in controller.get("items", []):
            mqtt_item_data: Dict[str, Any] = {
                "aq_id": item["id"],
                "aq_name": item["name"],
                "parameters": {},
            }

            for param in item.get("parameters", []):
                plc_var = param["PLCVariableName"]
                mqtt_var = param["MQTTVariableName"]
                full_var_name = f"GVL_AQI.{plc_var}"
                try:
                    value = plc_obj.read_by_name(
                        full_var_name, param["PLCVariableDataType"]
                    )
                    mqtt_item_data["parameters"][mqtt_var] = value
                    _rate_logger.clear(
                        _logger,
                        f"read:{net_id}:{plc_var}",
                        controller=label,
                    )
                except Exception as exc:
                    mqtt_item_data["parameters"][mqtt_var] = None
                    _rate_logger.error(
                        _logger,
                        f"read:{net_id}:{plc_var}",
                        f"Error reading {full_var_name}: {exc}",
                        controller=label,
                    )

            items_out.append(mqtt_item_data)
    finally:
        _close_connection(plc_obj, label)

    return items_out


def _get_default_control_net_id() -> Optional[str]:
    """Return the first configured controller Net ID for output commands."""
    for device_type in gvl.parameter_list:
        controllers = device_type.get("controllers", [])
        if controllers:
            return controllers[0]["controller_net_id"]
    return None


def _write_plc_bool(var_name: str, value: bool, net_id: Optional[str] = None) -> bool:
    """Open PLC connection, write a BOOL variable, and close cleanly."""
    target_net_id = net_id or _get_default_control_net_id()
    if not target_net_id:
        _logger.error(f"Cannot write {var_name}: no controller configured.")
        return False

    plc_obj: Optional[pyads.Connection] = None
    try:
        plc_obj = pyads.Connection(target_net_id, gvl.controller_port)
        plc_obj.open()
        plc_obj.write_by_name(var_name, bool(value), pyads.PLCTYPE_BOOL)
        _logger.info(
            f"Wrote {var_name} = {bool(value)}",
            extra={"controller": target_net_id},
        )
        return True
    except Exception as exc:
        _rate_logger.error(
            _logger,
            f"write:{target_net_id}:{var_name}",
            f"Failed to write {var_name}: {exc}",
            controller=target_net_id,
        )
        return False
    finally:
        _close_connection(plc_obj, target_net_id)


def setLightingAuto(x: bool) -> bool:
    """Set lighting auto/manual mode on the PLC."""
    return _write_plc_bool("GVL.lightingOctopusAuto", bool(x))


def startLightGroup(num: int) -> bool:
    """Start the given lighting group on the PLC."""
    return _write_plc_bool(f"GVL.light_group_{num}_command", False)


def stopLightGroup(num: int) -> bool:
    """Stop the given lighting group on the PLC."""
    return _write_plc_bool(f"GVL.light_group_{num}_command", True)


def toggle_fan(x: Any) -> bool:
    """Toggle output fan state on the PLC when it differs from current gvl.fan_status."""
    target = bool(x)
    if target != bool(gvl.fan_status):
        ok = _write_plc_bool("GVL.output_fan", target)
        if ok:
            gvl.fan_status = int(target)
        return ok
    return True
