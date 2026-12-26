"""Single-instance named mutex lock for Windows (with companion PID reporting)."""

import ctypes
import os
from typing import Optional

_PROJECT_DIR = os.path.dirname(os.path.abspath(__file__))
_DEFAULT_PID_DIR = os.path.join(_PROJECT_DIR, "data")


class SingleInstanceLock:
    """Prevent two copies of a process from running at the same time."""

    def __init__(self, name: str, pid_dir: str = _DEFAULT_PID_DIR) -> None:
        self.name = name
        self.pid_file = os.path.join(pid_dir, f"{name}.pid")
        self.owner_pid: Optional[int] = None
        self.last_error: Optional[int] = None
        self._handle: Optional[int] = None
        self._lock_file = None

    def _read_pid_file(self) -> Optional[int]:
        try:
            with open(self.pid_file, "r", encoding="utf-8") as fh:
                raw = fh.read().strip()
            return int(raw) if raw else None
        except (OSError, ValueError):
            return None

    def _write_pid_file(self) -> None:
        try:
            os.makedirs(os.path.dirname(self.pid_file), exist_ok=True)
            with open(self.pid_file, "w", encoding="utf-8") as fh:
                fh.write(f"{os.getpid()}\n")
        except OSError:
            pass

    def _remove_pid_file(self) -> None:
        try:
            if self._read_pid_file() == os.getpid():
                os.remove(self.pid_file)
        except OSError:
            pass

    def acquire(self) -> bool:
        """Acquire the lock. Returns True if acquired, False if another instance holds it."""
        self.owner_pid = None
        self.last_error = None
        if os.name == "nt":
            kernel32 = ctypes.WinDLL("kernel32", use_last_error=True)
            mutex_name = f"Local\\{self.name}"
            ctypes.set_last_error(0)
            handle = kernel32.CreateMutexW(None, False, mutex_name)
            last_err = ctypes.get_last_error()
            if not handle:
                self.last_error = last_err
                return False
            # ERROR_ALREADY_EXISTS == 183
            if last_err == 183:
                kernel32.CloseHandle(handle)
                self.last_error = last_err
                self.owner_pid = self._read_pid_file()
                return False
            self._handle = handle
            self.owner_pid = os.getpid()
            self._write_pid_file()
            return True

        return True

    def release(self) -> None:
        """Release the lock if held."""
        if os.name == "nt" and self._handle:
            ctypes.WinDLL("kernel32", use_last_error=True).CloseHandle(self._handle)
            self._handle = None
            self._remove_pid_file()
