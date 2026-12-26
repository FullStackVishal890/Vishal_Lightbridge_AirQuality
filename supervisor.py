"""Process supervisor with heartbeat freeze detection and auto-restart."""

import os
import signal
import subprocess
import sys
import time
from typing import List, Optional

from config_loader import ConfigError, load_config
from instance_lock import SingleInstanceLock
from logger_setup import DEFAULT_LOG_DIR, get_logger, setup_logging

PROJECT_DIR = os.path.dirname(os.path.abspath(__file__))
DEFAULT_WORKER_SCRIPT = os.path.join(PROJECT_DIR, "main.py")
DEFAULT_HEARTBEAT_FILE = os.path.join(PROJECT_DIR, "data", "heartbeat.txt")
SUPERVISOR_LOG_FILE = os.path.join(DEFAULT_LOG_DIR, "lightbridge_supervisor.log")

try:
    _sup_intervals = load_config().get("intervals", {})
except ConfigError:
    _sup_intervals = {}

HEARTBEAT_TIMEOUT_SECONDS = float(_sup_intervals.get("heartbeat_timeout_seconds", 60.0))
RESTART_LIMIT_SECONDS = float(_sup_intervals.get("restart_limit_seconds", 120.0))
POLL_INTERVAL_SECONDS = 5.0
RESTART_DELAY_SECONDS = 3.0
MAX_BACKOFF_SECONDS = 60.0

setup_logging(log_file=SUPERVISOR_LOG_FILE)
_logger = get_logger("supervisor")


def read_heartbeat_age(heartbeat_file: str, now: Optional[float] = None) -> Optional[float]:
    """Return age of heartbeat in seconds, or None if missing/unreadable."""
    if not os.path.isfile(heartbeat_file):
        return None
    try:
        with open(heartbeat_file, "r", encoding="utf-8") as fh:
            raw = fh.read().strip()
        ts = float(raw)
        current = time.time() if now is None else now
        return max(0.0, current - ts)
    except (OSError, ValueError):
        return None


class WorkerSupervisor:
    """Supervises a worker subprocess, restarting on crash or heartbeat freeze."""

    def __init__(
        self,
        worker_cmd: Optional[List[str]] = None,
        heartbeat_file: str = DEFAULT_HEARTBEAT_FILE,
        heartbeat_timeout: float = HEARTBEAT_TIMEOUT_SECONDS,
        poll_interval: float = POLL_INTERVAL_SECONDS,
        restart_delay: float = RESTART_DELAY_SECONDS,
        restart_limit_seconds: float = RESTART_LIMIT_SECONDS,
        max_backoff: float = MAX_BACKOFF_SECONDS,
    ) -> None:
        self.worker_cmd = worker_cmd or [sys.executable, DEFAULT_WORKER_SCRIPT]
        self.heartbeat_file = heartbeat_file
        self.heartbeat_timeout = heartbeat_timeout
        self.poll_interval = poll_interval
        self.restart_delay = restart_delay
        self.restart_limit_seconds = restart_limit_seconds
        self.max_backoff = max_backoff
        self.process: Optional[subprocess.Popen] = None
        self.process_start_time: float = 0.0
        self.running = True
        self.restart_count = 0
        self.consecutive_rapid_restarts = 0

    def _compute_restart_delay(self, uptime: float, exit_code: Optional[int] = None) -> float:
        """Compute backoff delay, resetting rapid-restart counter after stable uptime."""
        if uptime >= self.restart_limit_seconds:
            self.consecutive_rapid_restarts = 0

        exponent = min(self.consecutive_rapid_restarts, 5)
        delay = min(self.max_backoff, self.restart_delay * (2 ** exponent))
        if exit_code == 2 and self.consecutive_rapid_restarts == 0:
            # Give a brief extra pause on configuration errors without breaking 120s recovery.
            delay = min(self.max_backoff, max(delay, self.restart_delay * 2))
        self.consecutive_rapid_restarts += 1
        return delay

    def start_worker(self) -> None:
        """Spawn the worker subprocess and reset startup grace window."""
        self.process_start_time = time.time()
        try:
            self.process = subprocess.Popen(self.worker_cmd, cwd=PROJECT_DIR)
            _logger.info(f"Started worker PID={self.process.pid}: {' '.join(self.worker_cmd)}")
        except OSError as exc:
            self.process = None
            _logger.error(f"Failed to start worker process: {exc}")

    def stop_worker(self, timeout: float = 10.0) -> None:
        """Terminate the worker subprocess, killing forcefully if it does not exit."""
        if self.process is None or self.process.poll() is not None:
            return
        pid = self.process.pid
        try:
            self.process.terminate()
            self.process.wait(timeout=timeout)
        except subprocess.TimeoutExpired:
            _logger.warning(f"Worker PID={pid} did not terminate gracefully; killing.")
            self.process.kill()
            self.process.wait(timeout=5.0)
        except OSError as exc:
            _logger.error(f"Error stopping worker PID={pid}: {exc}")

    def check_once(self) -> Optional[str]:
        """Inspect worker process & heartbeat once; restart if crashed or frozen.

        Returns 'crashed', 'frozen', or None if healthy.
        """
        if self.process is None:
            self.start_worker()
            return None

        now = time.time()
        uptime = now - self.process_start_time

        exit_code = self.process.poll()
        if exit_code is not None:
            if exit_code == 2:
                _logger.critical(
                    "Worker exited with configuration error (code 2); "
                    "stopping supervisor instead of restarting."
                )
                self.running = False
                return "config_error"
            delay = self._compute_restart_delay(uptime, exit_code=exit_code)
            _logger.error(
                f"Worker exited unexpectedly with code {exit_code}; "
                f"restarting in {delay:.1f}s (rapid_restarts={self.consecutive_rapid_restarts})..."
            )
            time.sleep(delay)
            if not self.running:
                return "crashed"
            self.restart_count += 1
            self.start_worker()
            return "crashed"

        if uptime > self.heartbeat_timeout:
            age = read_heartbeat_age(self.heartbeat_file, now=now)
            if age is None or age > self.heartbeat_timeout:
                delay = self._compute_restart_delay(uptime)
                _logger.error(
                    f"Worker heartbeat stale (age={age}s > {self.heartbeat_timeout}s); "
                    f"killing frozen worker and restarting in {delay:.1f}s..."
                )
                self.stop_worker()
                time.sleep(delay)
                if not self.running:
                    return "frozen"
                self.restart_count += 1
                self.start_worker()
                return "frozen"

        return None

    def run(self) -> int:
        """Run supervisor loop until stopped by signal."""
        self.start_worker()
        try:
            while self.running:
                self.check_once()
                time.sleep(self.poll_interval)
        finally:
            self.stop_worker()
        return 0


def main() -> int:
    """Entry point for the Windows supervisor."""
    lock = SingleInstanceLock("LightbridgeAirQualitySupervisor")
    if not lock.acquire():
        if lock.last_error not in (None, 0, 183):
            _logger.error(
                f"Failed to acquire supervisor single-instance lock (Windows error {lock.last_error})."
            )
        else:
            pid_info = f" (PID={lock.owner_pid})" if lock.owner_pid else ""
            _logger.error(f"Another supervisor instance is already running{pid_info}.")
        return 1

    sup = WorkerSupervisor()

    def _on_signal(signum: int, frame: object) -> None:
        _logger.info(f"Supervisor received signal {signum}; shutting down...")
        sup.running = False

    signal.signal(signal.SIGINT, _on_signal)
    signal.signal(signal.SIGTERM, _on_signal)

    try:
        load_config()
        return sup.run()
    except ConfigError as exc:
        _logger.critical(f"Configuration error: {exc}")
        return 2
    finally:
        lock.release()


if __name__ == "__main__":
    sys.exit(main())
