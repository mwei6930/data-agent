"""Resume an already-contained suspended Windows attempt, including venv redirectors."""

import ctypes as c
from ctypes import wintypes as w


def resume_windows_process(pid):
    class ThreadEntry(c.Structure):
        _fields_ = [
            ("size", w.DWORD),
            ("usage", w.DWORD),
            ("thread_id", w.DWORD),
            ("owner_pid", w.DWORD),
            ("priority", w.LONG),
            ("delta", w.LONG),
            ("flags", w.DWORD),
        ]

    kernel = c.WinDLL("kernel32", use_last_error=True)
    kernel.CreateToolhelp32Snapshot.argtypes = [w.DWORD, w.DWORD]
    kernel.CreateToolhelp32Snapshot.restype = w.HANDLE
    kernel.Thread32First.argtypes = [w.HANDLE, c.POINTER(ThreadEntry)]
    kernel.Thread32First.restype = w.BOOL
    kernel.Thread32Next.argtypes = [w.HANDLE, c.POINTER(ThreadEntry)]
    kernel.Thread32Next.restype = w.BOOL
    kernel.OpenThread.argtypes = [w.DWORD, w.BOOL, w.DWORD]
    kernel.OpenThread.restype = w.HANDLE
    kernel.ResumeThread.argtypes = [w.HANDLE]
    kernel.ResumeThread.restype = w.DWORD
    kernel.CloseHandle.argtypes = [w.HANDLE]
    kernel.CloseHandle.restype = w.BOOL
    snapshot = kernel.CreateToolhelp32Snapshot(4, 0)  # TH32CS_SNAPTHREAD
    if snapshot == c.c_void_p(-1).value:
        raise OSError("Unable to inspect suspended task process")
    entry = ThreadEntry()
    entry.size = c.sizeof(entry)
    resumed = False
    try:
        more = kernel.Thread32First(snapshot, c.byref(entry))
        while more:
            if entry.owner_pid == pid:
                thread = kernel.OpenThread(2, False, entry.thread_id)  # THREAD_SUSPEND_RESUME
                if not thread:
                    raise OSError("Unable to resume contained task process")
                try:
                    if kernel.ResumeThread(thread) == 0xFFFFFFFF:
                        raise OSError("Unable to resume contained task thread")
                    resumed = True
                finally:
                    kernel.CloseHandle(thread)
            more = kernel.Thread32Next(snapshot, c.byref(entry))
    finally:
        kernel.CloseHandle(snapshot)
    if not resumed:
        raise OSError("Contained task thread was not found")
