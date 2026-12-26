"""Rotating logging setup with secret redaction and error rate-limiting."""

import logging
from logging.handlers import RotatingFileHandler
import os
import re
import threading
import time
from typing import Dict, Optional, Tuple


PROJECT_DIR = os.path.dirname(os.path.abspath(__file__))
DEFAULT_LOG_DIR = os.path.join(PROJECT_DIR, "logs")
DEFAULT_LOG_FILE = os.path.join(DEFAULT_LOG_DIR, "lightbridge_airquality.log")

_SECRET_PATTERN = re.compile(
    r"(?i)(password|passwd|pass|pwd|secret|token)\s*[:=]\s*(['\"]?)([^'\",\s}]+)\2"
)


def redact_secrets(text: str) -> str:
    """Mask password-like key/value pairs so credentials never appear in logs."""
    return _SECRET_PATTERN.sub(r"\1=***", text)


class _ControllerDefaultFilter(logging.Filter):
    """Ensure every LogRecord has a 'controller' attribute and redacted message."""

    def filter(self, record: logging.LogRecord) -> bool:
        if not hasattr(record, "controller"):
            record.controller = "-"
        if isinstance(record.msg, str):
            record.msg = redact_secrets(record.msg)
        if record.args:
            if isinstance(record.args, tuple):
                record.args = tuple(
                    redact_secrets(a) if isinstance(a, str) else a for a in record.args
                )
            elif isinstance(record.args, dict):
                record.args = {
                    k: redact_secrets(v) if isinstance(v, str) else v
                    for k, v in record.args.items()
                }
        return True


def setup_logging(
    log_file: str = DEFAULT_LOG_FILE,
    level: int = logging.INFO,
    max_bytes: int = 5 * 1024 * 1024,
    backup_count: int = 5,
) -> logging.Logger:
    """Configure root logger with rotating file handler and console output."""
    root_logger = logging.getLogger("lightbridge")
    if root_logger.handlers:
        return root_logger

    try:
        from config_loader import ConfigError, load_config

        log_cfg = load_config().get("logging", {})
        if log_file == DEFAULT_LOG_FILE and log_cfg.get("file"):
            cfg_file = str(log_cfg["file"])
            log_file = cfg_file if os.path.isabs(cfg_file) else os.path.join(PROJECT_DIR, cfg_file)
        if level == logging.INFO and log_cfg.get("level"):
            level = getattr(logging, str(log_cfg["level"]).upper(), logging.INFO)
        if max_bytes == 5 * 1024 * 1024 and log_cfg.get("max_bytes"):
            max_bytes = int(log_cfg["max_bytes"])
        if backup_count == 5 and log_cfg.get("backup_count"):
            backup_count = int(log_cfg["backup_count"])
    except Exception:
        pass

    os.makedirs(os.path.dirname(log_file), exist_ok=True)
    root_logger.setLevel(level)

    file_formatter = logging.Formatter(
        "%(asctime)s | %(levelname)s | %(name)s | %(controller)s | %(message)s",
        datefmt="%Y-%m-%d %H:%M:%S",
    )
    console_formatter = logging.Formatter(
        "%(asctime)s %(message)s",
        datefmt="%H:%M:%S",
    )
    default_filter = _ControllerDefaultFilter()

    file_handler = RotatingFileHandler(
        log_file, maxBytes=max_bytes, backupCount=backup_count, encoding="utf-8"
    )
    file_handler.setFormatter(file_formatter)
    file_handler.addFilter(default_filter)

    console_handler = logging.StreamHandler()
    console_handler.setFormatter(console_formatter)
    console_handler.addFilter(default_filter)

    root_logger.addHandler(file_handler)
    root_logger.addHandler(console_handler)
    return root_logger


def get_logger(module_name: str, controller: str = "-") -> logging.LoggerAdapter:
    """Return a LoggerAdapter bound to a module name and optional controller."""
    setup_logging()
    base = logging.getLogger(f"lightbridge.{module_name}")
    return logging.LoggerAdapter(base, {"controller": controller})


def get_error_cooldown_seconds(default: float = 300.0) -> float:
    """Read logging.error_cooldown_seconds from config, falling back to default."""
    try:
        from config_loader import load_config

        val = load_config().get("logging", {}).get("error_cooldown_seconds")
        if val is not None:
            return max(1.0, float(val))
    except Exception:
        pass
    return default


class RateLimitedLogger:
    """Suppress repeated identical error messages until cooldown expires or state recovers."""

    def __init__(self, cooldown_seconds: Optional[float] = None) -> None:
        self.cooldown_seconds = (
            float(cooldown_seconds)
            if cooldown_seconds is not None
            else get_error_cooldown_seconds()
        )
        self._state: Dict[Tuple[str, str], Dict[str, object]] = {}
        self._lock = threading.Lock()

    def error(
        self,
        logger: logging.LoggerAdapter,
        key: str,
        message: str,
        controller: str = "-",
    ) -> bool:
        """Log an error if new or past cooldown; returns True if logged."""
        now = time.monotonic()
        state_key = (controller, key)
        with self._lock:
            entry = self._state.get(state_key)

            if entry is None:
                self._state[state_key] = {
                    "last_logged": now,
                    "suppressed": 0,
                    "last_msg": message,
                }
                should_log = True
                log_msg = message
            else:
                elapsed = now - float(entry["last_logged"])
                if elapsed >= self.cooldown_seconds or entry["last_msg"] != message:
                    suppressed = int(entry["suppressed"])
                    suffix = (
                        f" (repeated {suppressed} time(s) since last log)"
                        if suppressed > 0
                        else ""
                    )
                    entry["last_logged"] = now
                    entry["suppressed"] = 0
                    entry["last_msg"] = message
                    should_log = True
                    log_msg = f"{message}{suffix}"
                else:
                    entry["suppressed"] = int(entry["suppressed"]) + 1
                    should_log = False
                    log_msg = ""

        if should_log:
            logger.error(log_msg, extra={"controller": controller})
        return should_log

    def clear(
        self,
        logger: Optional[logging.LoggerAdapter],
        key: str,
        controller: str = "-",
        recovery_message: Optional[str] = None,
    ) -> None:
        """Clear error state on recovery and optionally log a recovery notice."""
        state_key = (controller, key)
        with self._lock:
            entry = self._state.pop(state_key, None)
        if entry is not None and logger is not None and recovery_message:
            suppressed = int(entry["suppressed"])
            suffix = f" (after {suppressed} suppressed error(s))" if suppressed > 0 else ""
            logger.info(f"{recovery_message}{suffix}", extra={"controller": controller})
