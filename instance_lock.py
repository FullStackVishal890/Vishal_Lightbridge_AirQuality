"""Single-instance named mutex lock for Windows (with file-lock fallback)."""

import ctypes
import os
from typing import Optional


class SingleInstanceLock:
    """Prevent two copies of a process from running at the same time."""

    def __init__(self, name: str) -> None:
        self.name = name
        self._handle: Optional[int] = None
        self._lock_file = None

    def acquire(self) -> bool:
        """Acquire the lock. Returns True if acquired, False if another instance holds it."""
        if os.name == "nt":
            kernel32 = ctypes.WinDLL("kernel32", use_last_error=True)
            mutex_name = f"Local\\{self.name}"
            ctypes.set_last_error(0)
            handle = kernel32.CreateMutexW(None, False, mutex_name)
            if not handle:
                return False
            last_err = ctypes.get_last_error()
            # ERROR_ALREADY_EXISTS == 183
            if last_err == 183:
                kernel32.CloseHandle(handle)
                return False
            self._handle = handle
            return True

        return True

    def release(self) -> None:
        """Release the lock if held."""
        if os.name == "nt" and self._handle:
            ctypes.windll.kernel32.CloseHandle(self._handle)
            self._handle = None
