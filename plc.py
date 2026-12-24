"""TwinCAT ADS (pyads) PLC communication helpers."""

from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, timedelta, timezone
import math
import threading
from typing import Any, Callable, Dict, List, Optional
import pyads

import gvl
from logger_setup import RateLimitedLogger, get_logger

_logger = get_logger("plc")
_rate_logger = RateLimitedLogger()
_fan_lock = threading.Lock()
DEFAULT_ADS_TIMEOUT_MS = 5000
IST_TZ = timezone(timedelta(hours=5, minutes=30))


def _set_ads_timeout(plc_obj: pyads.Connection, timeout_ms: int = DEFAULT_ADS_TIMEOUT_MS) -> None:
    """Set explicit ADS timeout if supported by the connection object."""
    setter = getattr(plc_obj, "set_timeout", None)
    if callable(setter):
        try:
            setter(timeout_ms)
        except Exception:
            pass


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


def _sanitize_sensor_value(value: Any) -> Optional[float]:
    """Ensure only finite numeric sensor values are stored; never store error objects/strings."""
    if value is None or isinstance(value, (bool, Exception, dict, list, tuple)):
        return None
    if isinstance(value, (int, float)):
        return float(value) if math.isfinite(float(value)) else None
    return None


def _check_single_controller(controller: Dict[str, Any]) -> tuple:
    """Check availability of a single controller."""
    net_id = controller["controller_net_id"]
    label = controller.get("controller_name", net_id)
    plc_obj: Optional[pyads.Connection] = None
    try:
        plc_obj = pyads.Connection(net_id, gvl.controller_port)
        plc_obj.open()
        _set_ads_timeout(plc_obj)
        available = bool(
            plc_obj.read_by_name("GVL_AQI.controller_available", pyads.PLCTYPE_BOOL)
        )
        _logger.info(
            f"Controller {net_id} available={available}",
            extra={"controller": label},
        )
        return net_id, available
    except Exception as exc:
        _rate_logger.error(
            _logger,
            f"startup:{net_id}",
            f"Controller {net_id} unreachable on startup: {exc}",
            controller=label,
        )
        return net_id, False
    finally:
        _close_connection(plc_obj, label)


def check_controller_availability(
    heartbeat_cb: Optional[Callable[[], None]] = None,
) -> Dict[str, bool]:
    """Check availability of all configured controllers in parallel without blocking forever.

    Returns a dict mapping controller_net_id -> is_available.
    """
    controllers = [
        controller
        for device_type in gvl.parameter_list
        for controller in device_type.get("controllers", [])
    ]
    results: Dict[str, bool] = {}
    if not controllers:
        return results

    with ThreadPoolExecutor(max_workers=min(len(controllers), 5)) as executor:
        futures = {
            executor.submit(_check_single_controller, ctrl): ctrl
            for ctrl in controllers
        }
        for fut in as_completed(futures):
            net_id, available = fut.result()
            results[net_id] = available
            if heartbeat_cb is not None:
                heartbeat_cb()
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
        _set_ads_timeout(plc_obj)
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
        symbol_names = [
            f"GVL_AQI.{param['PLCVariableName']}"
            for item in controller.get("items", [])
            for param in item.get("parameters", [])
        ]

        batch_values: Optional[Dict[str, Any]] = None
        sum_reader = getattr(plc_obj, "read_list_by_name", None)
        if callable(sum_reader) and symbol_names:
            try:
                raw_batch = sum_reader(symbol_names)
                if isinstance(raw_batch, dict):
                    batch_values = raw_batch
            except Exception as exc:
                _rate_logger.error(
                    _logger,
                    f"sumread:{net_id}",
                    f"ADS sum-read failed for {net_id}, falling back to individual reads: {exc}",
                    controller=label,
                )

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
                sanitized: Optional[float] = None
                used_fallback = False

                if batch_values is not None and full_var_name in batch_values:
                    raw_val = batch_values[full_var_name]
                    sanitized = _sanitize_sensor_value(raw_val)
                    if sanitized is not None:
                        mqtt_item_data["parameters"][mqtt_var] = sanitized
                        _rate_logger.clear(
                            _logger,
                            f"read:{net_id}:{plc_var}",
                            controller=label,
                        )
                        continue
                    # Per-symbol error or invalid value in sum-read: try individual read
                    used_fallback = True
                    _rate_logger.error(
                        _logger,
                        f"sumread_sym:{net_id}:{plc_var}",
                        f"Invalid/error sum-read value for {full_var_name} ({raw_val!r}); trying individual read.",
                        controller=label,
                    )

                try:
                    value = plc_obj.read_by_name(
                        full_var_name, param["PLCVariableDataType"]
                    )
                    sanitized = _sanitize_sensor_value(value)
                    mqtt_item_data["parameters"][mqtt_var] = sanitized
                    if sanitized is not None:
                        _rate_logger.clear(
                            _logger,
                            f"read:{net_id}:{plc_var}",
                            controller=label,
                        )
                    elif not used_fallback:
                        _rate_logger.error(
                            _logger,
                            f"read:{net_id}:{plc_var}",
                            f"Invalid sensor value for {full_var_name}: {value!r}",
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

            mqtt_item_data["dttm"] = datetime.now(IST_TZ).strftime("%Y-%m-%d %H:%M:%S")
            # Do not store a completely failed sensor item (all values None) as a reading.
            if any(v is not None for v in mqtt_item_data["parameters"].values()):
                items_out.append(mqtt_item_data)
            else:
                _rate_logger.error(
                    _logger,
                    f"all_null:{net_id}:{item['id']}",
                    f"All sensor parameters failed for {item['name']}; skipping empty reading.",
                    controller=label,
                )
    finally:
        _close_connection(plc_obj, label)

    return items_out


def read_all_controllers(
    controllers: List[Dict[str, Any]],
    port: Optional[int] = None,
    heartbeat_cb: Optional[Callable[[], None]] = None,
) -> List[Dict[str, Any]]:
    """Poll multiple controllers in parallel while preserving controller order."""
    if not controllers:
        return []
    if len(controllers) == 1:
        items = read_controller_items(controllers[0], port=port)
        if heartbeat_cb is not None:
            heartbeat_cb()
        return items

    ordered_results: List[Optional[List[Dict[str, Any]]]] = [None] * len(controllers)
    with ThreadPoolExecutor(max_workers=min(len(controllers), 5)) as executor:
        future_to_idx = {
            executor.submit(read_controller_items, ctrl, port): idx
            for idx, ctrl in enumerate(controllers)
        }
        for fut in as_completed(future_to_idx):
            idx = future_to_idx[fut]
            try:
                ordered_results[idx] = fut.result()
            except Exception as exc:
                ctrl = controllers[idx]
                net_id = ctrl.get("controller_net_id", "unknown")
                _rate_logger.error(
                    _logger,
                    f"poll:{net_id}",
                    f"Unexpected error polling controller {net_id}: {exc}",
                    controller=ctrl.get("controller_name", net_id),
                )
                ordered_results[idx] = []
            if heartbeat_cb is not None:
                heartbeat_cb()

    items_out: List[Dict[str, Any]] = []
    for chunk in ordered_results:
        if chunk:
            items_out.extend(chunk)
    return items_out


def _get_default_control_net_id() -> Optional[str]:
    """Return configured control_net_id, falling back to the first configured controller."""
    configured = getattr(gvl, "control_net_id", None)
    if configured:
        return str(configured)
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
        _set_ads_timeout(plc_obj)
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
    with _fan_lock:
        if target != bool(gvl.fan_status):
            ok = _write_plc_bool("GVL.output_fan", target)
            if ok:
                gvl.fan_status = int(target)
            return ok
    return True
