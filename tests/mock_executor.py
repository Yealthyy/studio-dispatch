"""CPU executor with a real optional Comfy-shaped HTTP endpoint and fault hooks."""
import copy
import hashlib
import json
import threading
from datetime import datetime, timezone
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from schemas.validator import canonical, safe_path
from workers.common import RemoteError
from workers.transfer import TransferError


class FakeClock:
    def __init__(self, value=1800000000.0):
        self.value = value

    def __call__(self):
        return self.value

    def advance(self, seconds):
        self.value += seconds

    def now(self):
        return datetime.fromtimestamp(self.value, timezone.utc)


class Crash(BaseException):
    """Simulated process death; ordinary retry handlers MUST NOT swallow this."""


class CrashOnce:
    def __init__(self, point):
        self.point, self.fired = point, False

    def __call__(self, point):
        if self.point == point and not self.fired:
            self.fired = True
            raise Crash(point)


class MockExecutor:
    def __init__(self):
        self.mutex = threading.RLock()
        self.queue, self.history, self.calls = {}, {}, []
        self.submit_count = 0
        self.lose_response = False
        self.offline = False

    def call(self, path, data=None):
        with self.mutex:
            self.calls.append(path)
            if self.offline:
                raise RemoteError('injected_offline')
            if path == '/queue':
                return {'queue_running': [[0, pid, {}, {}, []] for pid in self.queue], 'queue_pending': []}
            if path.startswith('/history/'):
                pid = path.split('/')[-1]
                return {pid: copy.deepcopy(self.history[pid])} if pid in self.history else {}
            if path == '/prompt':
                # Intentionally NO deduplication: a blind resend is counted as a bug.
                self.submit_count += 1
                self.queue[data['prompt_id']] = copy.deepcopy(data)
                if self.lose_response:
                    self.lose_response = False
                    raise RemoteError('injected_response_lost')
                return {'prompt_id': data['prompt_id'], 'node_errors': {}}
            raise ValueError('unknown mock route')

    def finish(self, job, directory):
        from workers.comfy import Comfy
        pid = Comfy.prompt_id(job)
        with self.mutex:
            if pid not in self.queue:
                raise AssertionError('finish without accepted submission')
            for name in job['spec']['output_contract']['paths']:
                path = safe_path(directory, name)
                path.parent.mkdir(parents=True, exist_ok=True)
                path.write_bytes(b'CPU-only mock artifact\n' * 20)
            self.queue.pop(pid)
            self.history[pid] = {'status': {'completed': True, 'status_str': 'success'}, 'outputs': {}}

    def server(self):
        executor = self
        class Handler(BaseHTTPRequestHandler):
            def log_message(self, *args):
                pass
            def do_GET(self):
                self.reply(None)
            def do_POST(self):
                data = json.loads(self.rfile.read(int(self.headers['Content-Length'])))
                self.reply(data)
            def reply(self, data):
                try:
                    result = executor.call(self.path, data)
                except RemoteError:
                    self.close_connection = True
                    return
                raw = canonical(result)
                self.send_response(200)
                self.send_header('Content-Type', 'application/json')
                self.send_header('Content-Length', str(len(raw)))
                self.end_headers()
                self.wfile.write(raw)
        server = ThreadingHTTPServer(('127.0.0.1', 0), Handler)
        server.daemon_threads = True
        return server


class FaultReceiver:
    def __init__(self, receiver):
        self.receiver = receiver
        self.chunk_calls, self.offsets = 0, []
        self.fail_chunk = None
        self.corrupt_chunk = False
        self.lose_commit = False
        self.offline = False

    def begin(self, *args):
        if self.offline:
            raise TransferError('receiver_offline')
        return self.receiver.begin(*args)

    def chunk(self, asset_id, offset, data, chunk_hash):
        self.chunk_calls += 1
        self.offsets.append(offset)
        if self.fail_chunk == self.chunk_calls:
            raise TransferError('midstream_disconnect')
        if self.corrupt_chunk:
            self.corrupt_chunk = False
            data = b'!' + data[1:]
        return self.receiver.chunk(asset_id, offset, data, chunk_hash)

    def commit(self, *args):
        result = self.receiver.commit(*args)
        if self.lose_commit:
            self.lose_commit = False
            raise TransferError('confirmation_response_lost')
        return result


def sample_spec():
    workflow = {'1': {'class_type': 'CPUFake', 'inputs': {}}}
    return {'schema_version': 1, 'project_id': 'p', 'shot_id': 's1', 'shot_version': 1,
            'candidate_id': 'c1', 'seed': 7, 'workflow_hash': hashlib.sha256(canonical(workflow)).hexdigest(),
            'model_manifest': [{'id': 'fake_model', 'path': 'model.bin', 'sha256': hashlib.sha256(b'model').hexdigest()}],
            'inputs': [], 'width': 640, 'height': 360, 'fps': 24, 'frames': 49,
            'output_contract': {'format': 'mp4', 'paths': ['shot.mp4']}}


WORKFLOW = {'1': {'class_type': 'CPUFake', 'inputs': {}}}
