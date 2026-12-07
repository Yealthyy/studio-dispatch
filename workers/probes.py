"""Read-only local admission observations. Never invoked by the CPU tests.

Windows idle uses GetLastInputInfo. Linux/WSL consume a fresh native desktop
activity JSON file; absent/stale facts are unknown and admission remains closed.
GPU checks query the installed NVIDIA driver utility only, without CUDA work.
"""
import json
import os
import subprocess
import time
from pathlib import Path
from workers.common import JsonHTTP


def windows_user_active(idle_seconds):
    if os.name != 'nt':
        return None
    import ctypes
    from ctypes import wintypes
    class LASTINPUTINFO(ctypes.Structure):
        _fields_ = [('cbSize', wintypes.UINT), ('dwTime', wintypes.DWORD)]
    value = LASTINPUTINFO()
    value.cbSize = ctypes.sizeof(value)
    if not ctypes.windll.user32.GetLastInputInfo(ctypes.byref(value)):
        return None
    tick = ctypes.windll.kernel32.GetTickCount()
    idle_ms = ((tick & 0xffffffff) - value.dwTime) & 0xffffffff
    return idle_ms < idle_seconds * 1000


class LocalProbe:
    def __init__(self, control, device, native_comfy_urls, idle_seconds=300,
                 allowed_gpu_pids=(), max_idle_vram_mib=1024, gpu_index=0,
                 activity_file=None, clock=time.time):
        self.control, self.device = control, device
        self.urls = list(native_comfy_urls)
        self.idle_seconds, self.allowed = idle_seconds, set(allowed_gpu_pids)
        self.vram_limit, self.gpu_index = max_idle_vram_mib, gpu_index
        self.activity_file, self.clock = activity_file, clock

    def _activity(self):
        if os.name == 'nt':
            return windows_user_active(self.idle_seconds)
        if self.activity_file:
            try:
                value = json.loads(Path(self.activity_file).read_text(encoding='utf-8-sig'))
                age = self.clock() - value['ts_unix']
                if 0 <= age <= 30 and type(value.get('user_active')) is bool:
                    return value['user_active']
            except (OSError, ValueError, KeyError, TypeError):
                pass
        return None

    def _query(self, fields, kind):
        command = ['nvidia-smi', '--id=' + str(self.gpu_index),
                   '--query-' + kind + '=' + fields, '--format=csv,noheader,nounits']
        result = subprocess.run(command, capture_output=True, text=True, timeout=5, check=True,
                                creationflags=getattr(subprocess, 'CREATE_NO_WINDOW', 0))
        return [line.strip() for line in result.stdout.splitlines() if line.strip()]

    def __call__(self):
        result = {'held': None, 'project_open': None, 'native_queues': [],
                  'user_active': self._activity(), 'external_gpu': None, 'vram_ok': None}
        try:
            status = self.control.status()
            result['held'] = self.device in status['holds']
            result['project_open'] = any(g['accepting'] for g in status['gates'])
            for url in self.urls:
                queue = JsonHTTP(url).call('/queue')
                if not all(isinstance(queue.get(k), list) for k in ('queue_running', 'queue_pending')):
                    raise ValueError('unknown native queue')
                result['native_queues'].append(len(queue['queue_running']) + len(queue['queue_pending']))
        except Exception:
            result['native_queues'] = []
        try:
            pids = self._query('pid', 'compute-apps')
            result['external_gpu'] = any(int(pid) not in self.allowed for pid in pids)
            memory = self._query('memory.used', 'gpu')
            result['vram_ok'] = len(memory) == 1 and int(memory[0]) <= self.vram_limit
        except (OSError, ValueError, subprocess.SubprocessError):
            pass
        return result
