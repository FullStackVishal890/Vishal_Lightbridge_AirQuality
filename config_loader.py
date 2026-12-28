"""Configuration loader and validator for Lightbridge Air Quality."""

import json
import os
import sys
from typing import Any, Dict, List, Optional

from dotenv import load_dotenv


class ConfigError(Exception):
    """Raised when config.json or required environment variables are missing or invalid."""


PROJECT_DIR = os.path.dirname(os.path.abspath(__file__))
PARENT_DIR = os.path.dirname(PROJECT_DIR)
APP_DIR = (
    os.path.dirname(os.path.abspath(sys.executable))
    if getattr(sys, "frozen", False)
    else PROJECT_DIR
)

_env_loaded = False

_PLC_NET_ID_ENV_MAP: Dict[str, str] = {
    "CRISIL-AQI-GROUND-FLOOR-CX": "PLC_CRISIL_GROUND_NET_ID",
    "GROUND-FLOOR-NON-CRISIL-CX": "PLC_NON_CRISIL_GROUND_NET_ID",
    "2ND-FLOOR-AQI-CX": "PLC_2ND_FLOOR_NET_ID",
    "3RD-FLOOR-AQI-PLC-CX": "PLC_3RD_FLOOR_NET_ID",
    "10THFLR-CRISIL-PLC": "PLC_10TH_FLOOR_NET_ID",
}


def load_env_once(env_path: Optional[str] = None) -> str:
    """Load .env from the application's own folder once, without overriding system env vars."""
    global _env_loaded
    target = env_path or os.path.join(APP_DIR, ".env")
    if not _env_loaded or env_path is not None:
        if os.path.isfile(target):
            load_dotenv(
                dotenv_path=target,
                encoding="utf-8",
                interpolate=False,
                override=False,
            )
        if env_path is None:
            _env_loaded = True
    return target


# Load .env early, before any configuration value is read.
load_env_once()


def resolve_config_path(explicit_path: Optional[str] = None) -> str:
    """Return the path to config.json, checking env var, ../config.json, then ./config.json."""
    if explicit_path:
        return explicit_path

    env_path = os.environ.get("LIGHTBRIDGE_CONFIG_PATH")
    if env_path:
        return env_path

    parent_path = os.path.join(PARENT_DIR, "config.json")
    try:
        if os.path.isfile(parent_path) and os.access(parent_path, os.R_OK):
            return parent_path
    except OSError:
        pass

    local_path = os.path.join(APP_DIR, "config.json")
    try:
        if os.path.isfile(local_path):
            return local_path
    except OSError:
        pass

    return local_path


def _parse_int(raw: Any, var_name: str, errors: List[str]) -> Optional[int]:
    """Parse an integer value explicitly, rejecting booleans and non-numeric strings."""
    if isinstance(raw, bool):
        errors.append(f"invalid integer for '{var_name}'")
        return None
    if isinstance(raw, int):
        return raw
    try:
        return int(str(raw).strip())
    except (TypeError, ValueError):
        errors.append(f"invalid integer for '{var_name}'")
        return None


def _parse_bool(raw: Any, var_name: str, errors: List[str]) -> Optional[bool]:
    """Parse a boolean explicitly so 'false' never evaluates to True."""
    if isinstance(raw, bool):
        return raw
    text = str(raw).strip().lower()
    if text in ("true", "1", "yes", "on"):
        return True
    if text in ("false", "0", "no", "off"):
        return False
    errors.append(f"invalid boolean for '{var_name}' (expected true/false)")
    return None


def _apply_env_section(
    data: Dict[str, Any],
    section_name: str,
    mapping: Dict[str, tuple],
    errors: List[str],
    required: bool = True,
    override_keys: Optional[set] = None,
) -> None:
    """Populate missing keys (or specified override_keys) in data[section_name] from env vars."""
    section = data.get(section_name)
    if section is None:
        if not required and not any(os.environ.get(spec[0]) for spec in mapping.values()):
            return
        section = {}
        data[section_name] = section
    elif not isinstance(section, dict):
        errors.append(f"missing or invalid object '{section_name}'")
        return

    overrides = override_keys or set()
    for json_key, (env_var, val_type, is_required, default_val) in mapping.items():
        raw = os.environ.get(env_var)
        has_env = raw is not None and bool(raw.strip())
        if json_key in section and section[json_key] not in (None, ""):
            if not (json_key in overrides and has_env):
                continue
        if not has_env:
            if default_val is not None:
                section[json_key] = default_val
            elif is_required:
                errors.append(f"missing required environment variable '{env_var}'")
            continue

        val = raw.strip()
        if val_type is int:
            parsed_int = _parse_int(val, env_var, errors)
            if parsed_int is not None:
                section[json_key] = parsed_int
        elif val_type is bool:
            parsed_bool = _parse_bool(val, env_var, errors)
            if parsed_bool is not None:
                section[json_key] = parsed_bool
        else:
            section[json_key] = val


def _apply_plc_net_ids(data: Dict[str, Any], errors: List[str]) -> None:
    """Populate missing PLC controller_net_id values from environment variables."""
    plc_section = data.get("plc")
    if not isinstance(plc_section, dict):
        return
    controllers = plc_section.get("controllers")
    if not isinstance(controllers, list):
        return

    for ctrl in controllers:
        if not isinstance(ctrl, dict):
            continue
        name = ctrl.get("controller_name")
        if ctrl.get("controller_net_id") not in (None, ""):
            if str(ctrl["controller_net_id"]).strip().upper() in ("CHANGE_ME", "REPLACE_ME"):
                errors.append(f"placeholder in 'plc.controllers[{name}].controller_net_id'")
            continue
        env_var = _PLC_NET_ID_ENV_MAP.get(str(name))
        if not env_var:
            continue
        raw = os.environ.get(env_var)
        if raw is None or not raw.strip():
            errors.append(f"missing required environment variable '{env_var}'")
        else:
            ctrl["controller_net_id"] = raw.strip()


def _validate_keys(
    data: Dict[str, Any],
    section_name: str,
    required_types: Dict[str, type],
    errors: List[str],
) -> None:
    if section_name not in data or not isinstance(data[section_name], dict):
        errors.append(f"missing or invalid object '{section_name}'")
        return
    section = data[section_name]
    for key, expected_type in required_types.items():
        if key not in section or section[key] in (None, ""):
            errors.append(f"missing '{section_name}.{key}'")
        elif isinstance(section[key], str) and section[key].strip().upper() in (
            "CHANGE_ME",
            "REPLACE_ME",
        ):
            errors.append(
                f"placeholder '{section[key].strip()}' in '{section_name}.{key}' (set real value)"
            )
        elif expected_type is int and (
            isinstance(section[key], bool) or not isinstance(section[key], int)
        ):
            errors.append(f"invalid type for '{section_name}.{key}' (expected int)")
        elif expected_type is int and section_name == "intervals" and section[key] <= 0:
            errors.append(f"'{section_name}.{key}' must be > 0")
        elif expected_type is bool and not isinstance(section[key], bool):
            errors.append(f"invalid type for '{section_name}.{key}' (expected bool)")
        elif expected_type is not int and not isinstance(section[key], expected_type):
            errors.append(
                f"invalid type for '{section_name}.{key}' (expected {expected_type.__name__})"
            )


def load_config(config_path: Optional[str] = None) -> Dict[str, Any]:
    """Load .env and config.json, validate all settings, and raise ConfigError on failure."""
    load_env_once()
    path = resolve_config_path(config_path)
    if not os.path.isfile(path):
        raise ConfigError(
            f"Missing configuration file at '{path}'. "
            "Create ../config.json (see config.example.json) or set LIGHTBRIDGE_CONFIG_PATH."
        )

    try:
        with open(path, "r", encoding="utf-8") as fh:
            data = json.load(fh)
    except json.JSONDecodeError as exc:
        raise ConfigError(
            f"Invalid JSON in '{path}' at line {exc.lineno}, column {exc.colno}: {exc.msg}"
        ) from exc
    except OSError as exc:
        raise ConfigError(f"Unable to read '{path}': {exc}") from exc

    if not isinstance(data, dict):
        raise ConfigError(f"Invalid config.json at '{path}': root must be a JSON object.")

    errors: List[str] = []
    default_cfg_path = os.path.abspath(os.path.join(APP_DIR, "config.json"))
    use_env_overlay = config_path is None or os.path.abspath(path) == default_cfg_path

    if use_env_overlay:
        _apply_env_section(
            data,
            "database",
            {
                "host": ("DB_HOST", str, True, None),
                "port": ("DB_PORT", int, False, 3306),
                "user": ("DB_USER", str, True, None),
                "password": ("DB_PASSWORD", str, True, None),
                "database": ("DB_NAME", str, True, None),
                "table": ("DB_TABLE", str, False, None),
                "alerts_table": ("DB_ALERTS_TABLE", str, False, None),
            },
            errors,
            required=True,
            override_keys={"table", "alerts_table"},
        )
        _apply_env_section(
            data,
            "mqtt",
            {
                "server_url": ("MQTT_BROKER", str, True, None),
                "port": ("MQTT_PORT", int, True, None),
                "user": ("MQTT_USERNAME", str, True, None),
                "pass": ("MQTT_PASSWORD", str, True, None),
                "use_tls": ("MQTT_USE_TLS", bool, False, False),
            },
            errors,
            required=True,
        )
        _apply_env_section(
            data,
            "local_mysql_migration",
            {
                "host": ("LOCAL_MYSQL_HOST", str, False, None),
                "port": ("LOCAL_MYSQL_PORT", int, False, None),
                "user": ("LOCAL_MYSQL_USER", str, False, None),
                "password": ("LOCAL_MYSQL_PASSWORD", str, False, None),
                "database": ("LOCAL_MYSQL_DB", str, False, None),
            },
            errors,
            required=False,
        )
        _apply_plc_net_ids(data, errors)
        _apply_env_section(
            data,
            "aws_sync_database",
            {
                "host": ("AWS_SYNC_DB_HOST", str, False, None),
                "port": ("AWS_SYNC_DB_PORT", int, False, None),
                "user": ("AWS_SYNC_DB_USER", str, False, None),
                "password": ("AWS_SYNC_DB_PASSWORD", str, False, None),
                "database": ("AWS_SYNC_DB_NAME", str, False, None),
                "table": ("AWS_SYNC_DB_TABLE", str, False, None),
                "alerts_table": ("AWS_SYNC_DB_ALERTS_TABLE", str, False, None),
            },
            errors,
            required=False,
            override_keys={"table", "alerts_table"},
        )
        _apply_plc_net_ids(data, errors)

    if not use_env_overlay or (isinstance(data.get("database"), dict) and not errors):
        _validate_keys(
            data,
            "database",
            {"host": str, "user": str, "password": str, "database": str},
            errors,
        )
    if isinstance(data.get("database"), dict):
        for opt_key in ("table", "alerts_table"):
            if opt_key in data["database"]:
                val = data["database"][opt_key]
                if not isinstance(val, str) or not val.strip():
                    errors.append(f"invalid or empty 'database.{opt_key}'")
    if not use_env_overlay or (isinstance(data.get("mqtt"), dict) and not errors):
        _validate_keys(
            data,
            "mqtt",
            {"server_url": str, "port": int, "user": str, "pass": str},
            errors,
        )

    if "intervals" in data:
        _validate_keys(
            data,
            "intervals",
            {
                "reading_seconds": int,
                "upload_seconds": int,
                "restart_limit_seconds": int,
            },
            errors,
        )
    if "sqlite" in data:
        _validate_keys(data, "sqlite", {"path": str}, errors)
    if "logging" in data:
        _validate_keys(
            data,
            "logging",
            {"file": str, "level": str, "max_bytes": int, "backup_count": int},
            errors,
        )
    if "plc" in data:
        _validate_keys(data, "plc", {"controller_port": int}, errors)

    if errors:
        raise ConfigError(f"Invalid configuration ({path}): " + "; ".join(errors))

    return data
