"""Configuration loader and validator for Lightbridge Air Quality."""

import json
import os
from typing import Any, Dict, List, Optional


class ConfigError(Exception):
    """Raised when config.json is missing, unreadable, or invalid."""


PROJECT_DIR = os.path.dirname(os.path.abspath(__file__))
PARENT_DIR = os.path.dirname(PROJECT_DIR)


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

    local_path = os.path.join(PROJECT_DIR, "config.json")
    try:
        if os.path.isfile(local_path):
            return local_path
    except OSError:
        pass

    return local_path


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
        elif expected_type is not int and not isinstance(section[key], expected_type):
            errors.append(
                f"invalid type for '{section_name}.{key}' (expected {expected_type.__name__})"
            )


def load_config(config_path: Optional[str] = None) -> Dict[str, Any]:
    """Load and validate config.json, raising ConfigError listing every missing/invalid key."""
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
        raise ConfigError(f"Invalid config.json ({path}): " + "; ".join(errors))

    return data
