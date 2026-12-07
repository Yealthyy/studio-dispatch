"""Fail-closed device admission and explicit Windows/WSL lock boundary.

No GPU command runs here. A trusted local probe supplies observations; unknown
values deny admission. Linux flock and Windows msvcrt are NEVER a shared lock.
"""
import argparse
import json
import os
import sys
import threading
import uuid
from datetime import datetime, timedelta, timezone
from pathlib import Path
from control.api import JsonHandler, make_server
from workers.common import JsonHTTP, RemoteError, atomic_json


def shanghai_timezone():
    try:
        from zoneinfo import ZoneInfo, ZoneInfoNotFoundError
        return ZoneInfo('Asia/Shanghai')
    except (ImportError, ZoneInfoNotFoundError):
        return timezone(timedelta(hours=8), name='Asia/Shanghai')


def is_wsl():
    if os.environ.get('WSL_DISTRO_NAME') or os.environ.get('WSL_INTEROP'):
        return True
    try:
        return 'microsoft' in Path('/proc/sys/kernel/osrelease').read_text().lower()
    except OSError:
        return False


class FileLock:
    """Native OS-only process lock. Every instance must use the same device path."""
    def __init__(self, path, allow_wsl=False):
        if is_wsl() and not allow_wsl:
            raise RuntimeError('WSL must use Windows LockClient, not a local flock')
        self.path, self.stream = Path(path), None

    def acquire(self):
        if self.stream is not None:
            return False
        self.path.parent.mkdir(parents=True, exist_ok=True)
        stream = self.path.open('a+b')
        try:
            stream.seek(0, 2)
            if stream.tell() == 0:
                stream.write(b'0')
                stream.flush()
            stream.seek(0)
            if os.name == 'nt':
                import msvcrt
                msvcrt.locking(stream.fileno(), msvcrt.LK_NBLCK, 1)
            else:
                import fcntl
                fcntl.flock(stream.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
        except OSError:
            stream.close()
            return False
        self.stream = stream
        return True

    def check(self):
        return self.stream is not None

    def release(self):
        if self.stream is None:
            return
        if os.name == 'nt':
            import msvcrt
            self.stream.seek(0)
            msvcrt.locking(self.stream.fileno(), msvcrt.LK_UNLCK, 1)
        else:
            import fcntl
            fcntl.flock(self.stream.fileno(), fcntl.LOCK_UN)
        self.stream.close()
        self.stream = None


class LockRegistry:
    """Broker reservations have NO TTL: disconnection must never free a busy GPU.

    Operator may release an abandoned owner only after checking native queue and
    stopped process evidence. Broker restart is an operational reconciliation gate.
    """
    def __init__(self, path=None):
        self.path = Path(path) if path else None
        self.owners = json.loads(self.path.read_text(encoding='utf-8')) if self.path and self.path.exists() else {}
        self.mutex = threading.Lock()

    def persist(self):
        if self.path:
            atomic_json(self.path, self.owners)

    def operation(self, action, device, owner):
        from schemas.validator import identifier
        identifier(device)
        identifier(owner)
        with self.mutex:
            current = self.owners.get(device)
            if action == 'acquire':
                if current not in (None, owner):
                    return False
                self.owners[device] = owner
                self.persist()
                return True
            if action == 'check':
                return current == owner
            if action == 'release' and current == owner:
                del self.owners[device]
                self.persist()
                return True
            return False


class LockHandler(JsonHandler):
    def dispatch(self, p, post, d):
        self.fields(d, ('device', 'owner'))
        action = self.path.strip('/')
        if not post or action not in ('acquire', 'check', 'release'):
            raise ValueError('unknown lock operation')
        if p.get('device_id') != d['device']:
            raise PermissionError()
        return {'ok': self.server.registry.operation(action, **d)}


class LockClient:
    """Use this in BOTH Windows native and WSL workers on the same physical host."""
    def __init__(self, base, token, device):
        self.http, self.device, self.owner = JsonHTTP(base, token), device, uuid.uuid4().hex
        self.held = False

    def _call(self, action):
        try:
            return self.http.call('/' + action, {'device': self.device, 'owner': self.owner})['ok']
        except RemoteError:
            return False

    def acquire(self):
        if self.held:
            return False
        self.held = self._call('acquire')
        return self.held

    def check(self):
        return self.held and self._call('check')

    def release(self):
        if self.held and self._call('release'):
            self.held = False


class Admission:
    def __init__(self, probe, lock, night_start=None, night_end=None, now=None):
        self.probe, self.lock = probe, lock
        self.now = now or (lambda: datetime.now(timezone.utc))
        self.window = None
        if (night_start is None) != (night_end is None):
            raise ValueError('both night window endpoints required')
        if night_start is not None:
            def minute(value):
                parsed = datetime.strptime(value, '%H:%M')
                return parsed.hour * 60 + parsed.minute
            start, end = minute(night_start), minute(night_end)
            if start == end:
                raise ValueError('night window must not span 24 hours')
            self.window = start, end

    def check(self):
        if not self.lock.check():
            return False, 'device_lock_missing'
        if self.window is None:
            return False, 'night_window_unconfigured'
        local = self.now()
        if local.tzinfo is None:
            raise ValueError('clock must be timezone-aware')
        local = local.astimezone(shanghai_timezone())
        minute = local.hour * 60 + local.minute
        start, end = self.window
        night = start <= minute < end if start < end else minute >= start or minute < end
        try:
            s = self.probe()
        except Exception:
            return False, 'probe_unavailable'
        # All configured native instances must be observed; no empty-instance success.
        if s.get('held') is not False or s.get('project_open') is not True:
            return False, 'hold_or_project_gate'
        queues = s.get('native_queues')
        if not isinstance(queues, list) or not queues or any(type(q) is not int or q != 0 for q in queues):
            return False, 'native_queue_busy_or_unknown'
        if not night:
            if s.get('user_active') is not False:
                return False, 'user_active_or_unknown'
            if s.get('external_gpu') is not False or s.get('vram_ok') is not True:
                return False, 'external_gpu_or_vram'
        return True, 'night' if night else 'day'


def main():
    parser = argparse.ArgumentParser(description='Windows-only shared device lock broker')
    parser.add_argument('--lock', required=True)
    parser.add_argument('--host', default='127.0.0.1')
    parser.add_argument('--port', type=int, default=8767)
    args = parser.parse_args()
    if os.name != 'nt':
        parser.error('broker must run on Windows host; WSL uses LockClient')
    lock = FileLock(args.lock)
    if not lock.acquire():
        parser.error('broker already active')
    # Loopback default; WSL NAT may require a host-only address and firewall rule.
    # This listener carries lock requests only, never credentials in URLs or media.
    principals = __import__('json').loads(os.environ['STUDIO_LOCK_PRINCIPALS'])
    server = make_server(None, principals, (args.host, args.port))
    server.RequestHandlerClass = LockHandler
    server.registry = LockRegistry(args.lock + '.owners.json')
    try:
        server.serve_forever()
    finally:
        server.server_close()
        lock.release()


if __name__ == '__main__':
    main()
