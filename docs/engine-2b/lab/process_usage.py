"""Cumulative CPU and working-set counters for one live lab process."""

import os
import sys
from pathlib import Path
from typing import NamedTuple


class ProcessUsage(NamedTuple):
    cpu_seconds: float
    peak_rss_bytes: int
    rss_bytes: int


def _linux(pid: int) -> ProcessUsage:
    proc = Path("/proc") / str(pid)
    # Field 2 (comm) may contain spaces and closing parentheses. The
    # remaining fields start at 3, so utime and stime (14, 15) are 11, 12.
    fields = (proc / "stat").read_bytes().rpartition(b") ")[2].split()
    if len(fields) < 13:
        raise ValueError("incomplete /proc stat")
    if fields[0] in (b"Z", b"X", b"x"):
        raise ProcessLookupError("process exited")
    ticks = int(fields[11]) + int(fields[12])
    memory = {}
    for line in (proc / "status").read_bytes().splitlines():
        if line.startswith((b"VmHWM:", b"VmRSS:")):
            name, value, unit = line.split()
            if unit != b"kB":
                raise ValueError(f"unexpected /proc memory unit {unit!r}")
            memory[name] = int(value) * 1024
    if len(memory) != 2:
        raise ValueError("missing VmHWM or VmRSS in /proc status")
    return ProcessUsage(
        ticks / os.sysconf("SC_CLK_TCK"), memory[b"VmHWM:"], memory[b"VmRSS:"]
    )


if sys.platform == "win32":
    import ctypes as ct
    from ctypes.wintypes import BOOL, DWORD, FILETIME, HANDLE

    class _MemoryCounters(ct.Structure):
        _fields_ = [
            ("cb", DWORD),
            ("PageFaultCount", DWORD),
            ("PeakWorkingSetSize", ct.c_size_t),
            ("WorkingSetSize", ct.c_size_t),
            ("QuotaPeakPagedPoolUsage", ct.c_size_t),
            ("QuotaPagedPoolUsage", ct.c_size_t),
            ("QuotaPeakNonPagedPoolUsage", ct.c_size_t),
            ("QuotaNonPagedPoolUsage", ct.c_size_t),
            ("PagefileUsage", ct.c_size_t),
            ("PeakPagefileUsage", ct.c_size_t),
        ]

    _kernel = ct.WinDLL("kernel32", use_last_error=True)
    _psapi = ct.WinDLL("psapi", use_last_error=True)
    _kernel.OpenProcess.argtypes = [DWORD, BOOL, DWORD]
    _kernel.OpenProcess.restype = HANDLE
    _kernel.GetProcessTimes.argtypes = [HANDLE] + [ct.POINTER(FILETIME)] * 4
    _kernel.GetProcessTimes.restype = BOOL
    _psapi.GetProcessMemoryInfo.argtypes = [HANDLE, ct.POINTER(_MemoryCounters), DWORD]
    _psapi.GetProcessMemoryInfo.restype = BOOL
    _kernel.WaitForSingleObject.argtypes = [HANDLE, DWORD]
    _kernel.WaitForSingleObject.restype = DWORD
    _kernel.CloseHandle.argtypes = [HANDLE]
    _kernel.CloseHandle.restype = BOOL

    def _ticks(value: FILETIME) -> int:
        return (value.dwHighDateTime << 32) | value.dwLowDateTime

    def _windows(pid: int) -> ProcessUsage:
        if ct.sizeof(ct.c_size_t) != 8:
            raise RuntimeError("Windows process counters require 64-bit Python")
        # PROCESS_QUERY_INFORMATION | PROCESS_VM_READ | SYNCHRONIZE
        handle = _kernel.OpenProcess(0x0400 | 0x0010 | 0x100000, False, pid)
        if not handle:
            raise ct.WinError(ct.get_last_error())
        try:
            created, exited = FILETIME(), FILETIME()
            kernel, user = FILETIME(), FILETIME()
            if not _kernel.GetProcessTimes(handle, created, exited, kernel, user):
                raise ct.WinError(ct.get_last_error())
            memory = _MemoryCounters(cb=ct.sizeof(_MemoryCounters))
            if not _psapi.GetProcessMemoryInfo(handle, memory, memory.cb):
                raise ct.WinError(ct.get_last_error())
            # A parent's open handle can keep the process object alive after exit.
            status = _kernel.WaitForSingleObject(handle, 0)
            if status == 0:  # WAIT_OBJECT_0
                raise ProcessLookupError("process exited")
            if status != 0x102:  # WAIT_TIMEOUT
                raise ct.WinError(ct.get_last_error())
            return ProcessUsage(
                (_ticks(kernel) + _ticks(user)) / 10_000_000,
                memory.PeakWorkingSetSize,
                memory.WorkingSetSize,
            )
        finally:
            if not _kernel.CloseHandle(handle):
                raise ct.WinError(ct.get_last_error())


def sample(pid: int) -> ProcessUsage:
    """Sample all threads of pid. Peak RSS covers the process's entire lifetime."""
    if type(pid) is not int or not 0 < pid <= 0xFFFFFFFF:
        raise ValueError(f"invalid process ID {pid!r}")
    try:
        if sys.platform == "linux":
            return _linux(pid)
        if sys.platform == "win32":
            return _windows(pid)
        raise RuntimeError(f"unsupported platform {sys.platform}")
    except (OSError, ValueError) as error:
        raise RuntimeError(f"cannot sample PID {pid}: {error}") from error
