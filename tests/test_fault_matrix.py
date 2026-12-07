"""Eight required fault groups, plus strict schema/HTTP boundary regression tests.

Run from repository root: python -B -m unittest discover -s tests -v
All temp files are deliberately under this repository, never system TEMP.
"""
import copy
import hashlib
import json
import tempfile
import threading
import unittest
import urllib.error
import urllib.request
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
from pathlib import Path
from unittest.mock import patch
from control.store import Store, Conflict
from control.api import make_server, ControlClient, MAX_JSON
from schemas.validator import canonical, validate_spec, spec_hash, safe_path, dry_run, digest
from workers.common import JsonHTTP
from workers.admission import Admission, FileLock, LockClient, LockRegistry, LockHandler, shanghai_timezone
from workers.comfy import Comfy
from workers.agent import Worker
from workers.transfer import Receiver, TransferClient, make_receiver, DirectHTTP
from tests.mock_executor import (FakeClock, MockExecutor, Crash, CrashOnce, FaultReceiver,
                                 sample_spec, WORKFLOW)

ROOT = Path(__file__).resolve().parents[1]
TOKEN = 'test-only-token-0123456789'


class FaultMatrix(unittest.TestCase):
    def setUp(self):
        scratch = ROOT / '.test-tmp'
        scratch.mkdir(exist_ok=True)
        self.tmp = tempfile.TemporaryDirectory(dir=scratch)
        self.addCleanup(self.tmp.cleanup)
        self.root = Path(self.tmp.name)
        self.clock = FakeClock()
        self.store = Store(self.root / 'queue.sqlite3', self.clock, 90)
        self.store.project('p', True)
        self.executor = MockExecutor()
        self.comfy = Comfy(transport=self.executor)
        self.receiver = Receiver(self.root / 'receiver')
        self.fault_receiver = FaultReceiver(self.receiver)
        self.transfer = TransferClient(self.fault_receiver, chunk_size=64)
        self.assets = self.root / 'assets'
        self.assets.mkdir()
        (self.assets / 'model.bin').write_bytes(b'model')
        self.observations = {'held': False, 'project_open': True, 'user_active': False,
                             'native_queues': [0, 0], 'external_gpu': False, 'vram_ok': True}
        self.day = datetime(2026, 1, 1, 6, tzinfo=timezone.utc)  # 14:00 Shanghai
        self.night = datetime(2026, 1, 1, 15, tzinfo=timezone.utc)  # 23:00 Shanghai

    def enqueue(self, key='k', device='gpu', **changes):
        spec = sample_spec()
        spec.update(changes)
        return self.store.enqueue(spec, device, key)

    def worker(self, worker='w', fault=None, control=None, comfy=None):
        lock = FileLock(self.root / 'device.lock', allow_wsl=True)
        admission = Admission(lambda: copy.deepcopy(self.observations), lock,
                              '22:00', '08:00', lambda: self.day)
        result = Worker(control or self.store, comfy or self.comfy, self.transfer, admission,
                        self.root / 'runs', worker, 'gpu', lambda j: WORKFLOW, self.assets,
                        {'CPUFake'}, fault=fault, heartbeat_interval=0.02)
        self.addCleanup(result.close)
        return result

    def serve(self, server):
        thread = threading.Thread(target=server.serve_forever, daemon=True)
        thread.start()
        self.addCleanup(server.server_close)
        self.addCleanup(server.shutdown)
        return 'http://127.0.0.1:' + str(server.server_address[1])

    def test_01_double_worker_claim(self):
        for mode in ('same_job', 'same_device_different_jobs'):
            with self.subTest(mode=mode):
                store = Store(self.root / (mode + '.sqlite'), self.clock)
                store.project('p', True)
                store.enqueue(sample_spec(), 'gpu', 'one')
                if mode.endswith('different_jobs'):
                    store.enqueue(sample_spec(), 'gpu', 'two')
                barrier = threading.Barrier(2)
                def claim(worker):
                    barrier.wait(timeout=5)
                    return store.claim(worker, 'gpu')
                with ThreadPoolExecutor(2) as pool:
                    results = list(pool.map(claim, ('a', 'b')))
                claimed = [j for j in results if j]
                self.assertEqual(len(claimed), 1)
                self.assertTrue(claimed[0]['lease_id'])
                self.assertEqual(sum(j['state'] == 'leased' for j in store.status()['jobs']), 1)

    def test_02_idempotency_and_receipts(self):
        job = self.enqueue()
        self.assertEqual(self.enqueue()['job_id'], job['job_id'])
        with self.assertRaises(Conflict):
            self.enqueue(seed=8)
        worker = self.worker()
        self.assertEqual(worker.tick(), 'running')
        self.executor.finish(self.store.get(job['job_id']), worker.directory(job))
        self.assertEqual(worker.tick(), 'complete')
        done = self.store.get(job['job_id'])
        receipt = [self.receiver.commit(a['sha256']) for a in done['artifacts']]
        for _ in range(3):
            result = self.store.mark(done['job_id'], done['attempt'], done['lease_id'], 'complete', receipt=receipt)
            self.assertTrue(result['accepted'])
        self.assertEqual(self.enqueue()['job_id'], job['job_id'])
        self.assertEqual(self.executor.submit_count, 1)
        self.assertEqual(done['attempt'], 1)

    def test_03_network_reconciliation_queue_and_history(self):
        for source in ('queue', 'history'):
            with self.subTest(source=source):
                # Independent DB/device/executor so the two branches cannot mask each other.
                if source == 'history':
                    self.store = Store(self.root / 'history.sqlite', self.clock)
                    self.store.project('p', True)
                    self.executor = MockExecutor()
                    self.comfy = Comfy(transport=self.executor)
                job = self.enqueue(source)
                server = self.executor.server()
                base = self.serve(server)
                worker = self.worker(comfy=Comfy(base))
                self.executor.lose_response = True
                self.assertEqual(worker.tick(), 'reconciling')
                self.clock.advance(91)  # heartbeats lost as well
                self.assertEqual(self.store.get(job['job_id'])['state'], 'reconciling')
                if source == 'history':
                    self.executor.finish(self.store.get(job['job_id']), worker.directory(job))
                self.executor.calls.clear()
                outcome = worker.tick()
                self.assertEqual(outcome, 'complete' if source == 'history' else 'running')
                calls = self.executor.calls
                self.assertEqual(calls[0], '/queue')
                self.assertTrue(calls[1].startswith('/history/'))
                self.assertEqual(self.executor.submit_count, 1)
                self.assertEqual(self.store.get(job['job_id'])['prompt_id'], Comfy.prompt_id(job))
                worker.close()

    def test_04_restart_at_three_crash_points(self):
        for point in ('after_prepare', 'after_response', 'after_artifacts'):
            with self.subTest(point=point):
                self.store = Store(self.root / (point + '.sqlite'), self.clock)
                self.store.project('p', True)
                self.executor = MockExecutor()
                self.comfy = Comfy(transport=self.executor)
                job = self.enqueue(point)
                worker = self.worker(fault=CrashOnce(point))
                if point == 'after_artifacts':
                    self.assertEqual(worker.tick(), 'running')
                    self.executor.finish(self.store.get(job['job_id']), worker.directory(job))
                with self.assertRaises(Crash):
                    worker.tick()
                self.assertTrue((worker.directory(job) / 'pre_submit.json').is_file())
                worker.close()
                new_job = self.enqueue(point + '_new')
                restarted = self.worker()
                result = restarted.tick()
                self.assertEqual(result, 'complete' if point == 'after_artifacts' else 'running')
                self.assertEqual(self.store.get(new_job['job_id'])['state'], 'ready')
                self.assertEqual(self.executor.submit_count, 1)
                restarted.close()

    def test_05_expired_lease_fences_late_worker(self):
        job = self.enqueue()
        leased = self.store.claim('old', 'gpu')
        self.clock.advance(91)
        self.assertEqual(self.store.get(job['job_id'])['state'], 'reconciling')
        self.assertIsNone(self.store.claim('new', 'gpu'))
        stale = self.store.mark(job['job_id'], 1, leased['lease_id'], 'rendered', artifacts=[])
        self.assertFalse(stale['accepted'])
        self.assertEqual(self.store.get(job['job_id'])['state'], 'reconciling')
        with self.assertRaises(Conflict):
            self.store.reconcile(job['job_id'], 1, leased['lease_id'], {'kind': 'unknown'}, True)
        evidence = {'kind': 'stopped', 'queue_absent': True, 'history_absent': True,
                    'artifacts_absent': True, 'stop_confirmation': 'operator-confirmed-process-exit'}
        second = self.store.reconcile(job['job_id'], 1, leased['lease_id'], evidence, True)['job']
        self.assertEqual((second['state'], second['attempt']), ('ready', 2))
        current = self.store.claim('new', 'gpu')
        self.assertNotEqual(current['lease_id'], leased['lease_id'])
        for state in ('running', 'rendered', 'complete'):
            self.assertFalse(self.store.mark(job['job_id'], 1, leased['lease_id'], state)['accepted'])
        self.assertEqual(self.store.get(job['job_id'])['state'], 'leased')
        self.assertTrue(any(r['event'] == 'stale_rendered' for r in self.store.status()['reconciliation']))
        self.assertNotEqual(Comfy.prompt_id(leased), Comfy.prompt_id(current))

    def test_06_pause_revision_and_drain(self):
        job = self.enqueue()
        leased = self.store.claim('w', 'gpu')
        before = leased['project_revision']
        paused = self.store.project('p', False)
        self.assertGreater(paused['revision'], before)
        with self.assertRaises(Conflict):
            self.store.authorize_submit(job['job_id'], 1, leased['lease_id'])
        self.store.project('p', True)
        with self.assertRaises(Conflict):
            self.store.authorize_submit(job['job_id'], 1, leased['lease_id'])
        self.assertEqual(self.executor.submit_count, 0)
        # Already issued permissions are explicitly listed as draining.
        store = Store(self.root / 'drain.sqlite', self.clock)
        store.project('p', True)
        j = store.enqueue(sample_spec(), 'other', 'drain')
        j = store.claim('w', 'other')
        store.authorize_submit(j['job_id'], 1, j['lease_id'])
        self.assertIn(j['job_id'], store.project('p', False)['draining'])
        self.assertTrue(store.mark(j['job_id'], 1, j['lease_id'], 'submitting', prompt_id=Comfy.prompt_id(j))['accepted'])

    def test_07_transfer_faults_never_rerender(self):
        job = self.enqueue()
        worker = self.worker()
        self.assertEqual(worker.tick(), 'running')
        self.executor.finish(self.store.get(job['job_id']), worker.directory(job))
        self.fault_receiver.fail_chunk = 2
        self.assertEqual(worker.tick(), 'transfer_retry')
        j = self.store.get(job['job_id'])
        self.assertEqual((j['state'], j['attempt']), ('transferring', 1))
        sha = j['artifacts'][0]['sha256']
        self.assertEqual(self.receiver.status(sha)['offset'], 64)
        self.fault_receiver.fail_chunk = None
        self.fault_receiver.corrupt_chunk = True
        self.assertEqual(worker.tick(), 'transfer_retry')
        self.assertEqual(self.receiver.status(sha)['offset'], 64)
        # Corrupt a stored byte: receiver revalidates prefix and rewinds safely.
        part = self.receiver.root / (sha + '.part')
        with part.open('r+b') as stream:
            stream.write(b'!')
        self.assertEqual(self.receiver.status(sha)['offset'], 0)
        self.fault_receiver.lose_commit = True
        self.assertEqual(worker.tick(), 'transfer_retry')
        calls = self.fault_receiver.chunk_calls
        self.assertTrue(self.receiver.status(sha)['confirmed'])
        self.assertEqual(worker.tick(), 'complete')
        self.assertEqual(self.fault_receiver.chunk_calls, calls)
        self.assertIn(64, self.fault_receiver.offsets)
        self.assertEqual(self.receiver.commit(sha), self.receiver.commit(sha))
        self.assertEqual(self.executor.submit_count, 1)
        self.assertEqual(self.store.get(job['job_id'])['attempt'], 1)

    def test_08_day_yield_night_lock_and_hold(self):
        job = self.enqueue()
        worker = self.worker()
        worker.start()
        second = FileLock(self.root / 'device.lock', allow_wsl=True)
        self.assertFalse(second.acquire())
        self.addCleanup(second.release)
        other_worker = self.worker('duplicate')
        with self.assertRaises(RuntimeError):
            other_worker.start()
        for key, value in (('user_active', True), ('external_gpu', True), ('vram_ok', False),
                           ('native_queues', [0, 1]), ('held', True), ('project_open', False)):
            with self.subTest(blocker=key):
                old = self.observations[key]
                self.observations[key] = value
                self.assertEqual(worker.tick(), 'blocked')
                self.assertEqual(self.store.get(job['job_id'])['state'], 'ready')
                self.observations[key] = old
        worker.admission.now = lambda: self.night
        self.observations.update(user_active=True, external_gpu=True, vram_ok=False)
        self.assertTrue(worker.admission.check()[0])
        self.observations['held'] = True
        self.assertFalse(worker.admission.check()[0])
        self.observations['held'] = False
        self.observations['native_queues'] = [1]
        self.assertFalse(worker.admission.check()[0])
        self.observations['native_queues'] = [0]
        no_window = Admission(lambda: self.observations, worker.admission.lock)
        self.assertEqual(no_window.check(), (False, 'night_window_unconfigured'))
        worker.close()
        self.assertFalse(worker.admission.check()[0])
        self.assertEqual(self.executor.submit_count, 0)
        # Windows host and WSL clients use the SAME broker reservation.
        server = make_server(None, {TOKEN: {'device_id': 'gpu'}})
        server.RequestHandlerClass = LockHandler
        server.registry = LockRegistry()
        base = self.serve(server)
        native = LockClient(base, TOKEN, 'gpu')
        wsl = LockClient(base, TOKEN, 'gpu')
        self.assertTrue(native.acquire())
        self.assertFalse(wsl.acquire())
        self.assertTrue(native.check())
        native.release()
        self.assertTrue(wsl.acquire())
        wsl.release()

    def test_missing_journal_and_ambiguous_post_never_resubmit(self):
        job = self.enqueue()
        worker = self.worker(fault=CrashOnce('before_post'))
        with self.assertRaises(Crash):
            worker.tick()
        self.assertEqual(self.executor.submit_count, 0)
        self.assertEqual(worker.tick(), 'reconciling')
        self.assertEqual(worker.tick(), 'reconciling')
        self.assertEqual(self.executor.submit_count, 0)
        # Losing the journal cannot convert an unknown submission into a first POST.
        record = worker.directory(job) / 'pre_submit.json'
        record.rename(record.with_suffix('.saved'))
        self.assertEqual(worker.tick(), 'reconciling')
        self.assertEqual(self.executor.submit_count, 0)

    def test_gate_hold_predecessor_and_project_scope(self):
        parent = self.enqueue('parent')
        child = self.store.enqueue(sample_spec(), 'other', 'child', parent['job_id'])
        self.assertIsNone(self.store.claim('child_worker', 'other'))
        self.store.hold('gpu', True)
        self.assertIsNone(self.store.claim('w', 'gpu'))
        self.store.hold('gpu', False)
        self.assertIsNone(self.store.claim('w', 'gpu', projects=['not_p']))
        worker = self.worker()
        self.assertEqual(worker.tick(), 'running')
        self.executor.finish(self.store.get(parent['job_id']), worker.directory(parent))
        self.assertEqual(worker.tick(), 'complete')
        self.assertEqual(self.store.claim('child_worker', 'other')['job_id'], child['job_id'])

    def test_receiver_offline_lease_expiry_and_heartbeat(self):
        job = self.enqueue()
        worker = self.worker()
        self.assertEqual(worker.tick(), 'running')
        current = self.store.get(job['job_id'])
        self.clock.advance(50)
        self.assertTrue(self.store.heartbeat(job['job_id'], 1, current['lease_id'])['accepted'])
        self.clock.advance(50)
        self.assertEqual(self.store.get(job['job_id'])['state'], 'running')
        self.executor.finish(current, worker.directory(job))
        self.fault_receiver.offline = True
        self.assertEqual(worker.tick(), 'transfer_retry')
        self.clock.advance(100)
        self.assertEqual(self.store.get(job['job_id'])['state'], 'transferring')
        self.fault_receiver.offline = False
        self.assertEqual(worker.tick(), 'complete')
        self.assertEqual(self.executor.submit_count, 1)
        self.assertEqual(self.store.get(job['job_id'])['attempt'], 1)
        log = [json.loads(line) for line in (worker.root / 'worker.jsonl').read_text().splitlines()]
        for row in log:
            self.assertEqual(set(row), {'ts_utc', 'job_id', 'attempt', 'lease_id', 'worker',
                                        'stage', 'prompt_id', 'error_code', 'retryable'})
            self.assertNotIn(TOKEN, canonical(row).decode())

    def test_history_collector_and_durable_lock_registry(self):
        job = self.enqueue()
        native = self.root / 'native-output'
        native.mkdir()
        (native / 'native.mp4').write_bytes(b'CPU mock native output')
        history = {'status': {'completed': True, 'status_str': 'success'},
                   'outputs': {'1': {'gifs': [{'filename': 'native.mp4', 'subfolder': '', 'type': 'output'}]}}}
        directory = self.root / 'collection'
        collector = Comfy(transport=self.executor, output_root=native)
        artifacts = collector.collect(job, directory, history)
        self.assertEqual(artifacts[0]['sha256'], digest(native / 'native.mp4'))
        self.assertEqual(collector.artifacts(job, directory), artifacts)
        path = self.root / 'owners.json'
        registry = LockRegistry(path)
        self.assertTrue(registry.operation('acquire', 'gpu', 'native'))
        restarted = LockRegistry(path)
        self.assertFalse(restarted.operation('acquire', 'gpu', 'wsl'))
        self.assertTrue(restarted.operation('check', 'gpu', 'native'))

    def test_independent_heartbeat_thread(self):
        self.enqueue()
        worker = self.worker()
        self.assertEqual(worker.tick(), 'running')
        observed = threading.Event()
        original = self.store.heartbeat
        def heartbeat(*args, **kwargs):
            result = original(*args, **kwargs)
            observed.set()
            return result
        with patch.object(self.store, 'heartbeat', side_effect=heartbeat):
            worker.start(heartbeat=True)
            self.assertTrue(observed.wait(timeout=2))
            worker.close()
        self.assertEqual(self.executor.submit_count, 1)
        rows = [json.loads(line) for line in (worker.root / 'worker.jsonl').read_text().splitlines()]
        self.assertTrue(any(row['stage'] == 'heartbeat' for row in rows))

    def test_local_probe_unknown_is_fail_closed_without_gpu_commands(self):
        from workers.probes import LocalProbe
        probe = LocalProbe(self.store, 'gpu', ['http://local-native-1', 'http://local-native-2'])
        probe.allowed = {101}
        with patch.object(probe, '_activity', return_value=False), \
             patch('workers.probes.JsonHTTP.call', return_value={'queue_running': [], 'queue_pending': []}), \
             patch.object(probe, '_query', side_effect=[['101'], ['512']]):
            observations = probe()
        self.assertEqual(observations['native_queues'], [0, 0])
        self.assertFalse(observations['external_gpu'])
        self.assertTrue(observations['vram_ok'])
        with patch.object(probe, '_activity', return_value=None), \
             patch('workers.probes.JsonHTTP.call', side_effect=OSError()), \
             patch.object(probe, '_query', side_effect=OSError()):
            unknown = probe()
        self.assertIsNone(unknown['user_active'])
        self.assertIsNone(unknown['external_gpu'])
        self.assertEqual(unknown['native_queues'], [])

    def test_schema_paths_and_preflight(self):
        spec = sample_spec()
        self.assertEqual(spec_hash(spec), spec_hash(dict(reversed(list(spec.items())))))
        for key, value in (('fps', float('nan')), ('width', 641), ('frames', True), ('seed', -1), ('unknown', 1)):
            invalid = copy.deepcopy(spec)
            invalid[key] = value
            with self.assertRaises(ValueError):
                validate_spec(invalid)
        for path in ('../escape', 'C:/escape', 'a\\b', '/absolute', 'a/../../x', 'NUL.txt', 'a:stream'):
            with self.assertRaises(ValueError):
                safe_path(self.root, path)
        self.assertTrue(dry_run(spec, self.assets, WORKFLOW, {'CPUFake'}))
        with self.assertRaises(ValueError):
            dry_run(spec, self.assets, WORKFLOW, {'wrong'})
        (self.assets / 'model.bin').write_bytes(b'corrupt')
        with self.assertRaises(ValueError):
            dry_run(spec, self.assets, WORKFLOW, {'CPUFake'})
        with patch('zoneinfo.ZoneInfo', side_effect=__import__('zoneinfo').ZoneInfoNotFoundError('missing')):
            self.assertEqual(shanghai_timezone().utcoffset(None).total_seconds(), 8 * 3600)

    def test_http_auth_body_limit_project_scope_and_direct_plane(self):
        principals = {TOKEN: {'role': 'admin'}, 'worker-token-0123456789':
                      {'role': 'worker', 'worker_id': 'w', 'device_id': 'gpu', 'projects': ['p']}}
        base = self.serve(make_server(self.store, principals))
        http = JsonHTTP(base, TOKEN)
        self.enqueue()
        with self.assertRaises(urllib.error.HTTPError) as unauthorized:
            urllib.request.urlopen(base + '/status')
        self.assertEqual(unauthorized.exception.code, 401)
        unauthorized.exception.close()
        for raw, content_type, status in ((b'X' * (MAX_JSON + 1), 'application/json', 413),
                                           (b'bytes', 'application/octet-stream', 415),
                                           (b'{"spec":{},"media":"base64"}', 'application/json', 400)):
            req = urllib.request.Request(base + '/enqueue', data=raw,
                                         headers={'Authorization': 'Bearer ' + TOKEN, 'Content-Type': content_type})
            with self.assertRaises(urllib.error.HTTPError) as failure:
                urllib.request.urlopen(req)
            self.assertEqual(failure.exception.code, status)
            failure.exception.close()
        client = ControlClient(base, 'worker-token-0123456789')
        worker = self.worker(control=client)
        self.assertEqual(worker.tick(), 'running')
        j = client.status('w')['jobs'][0]
        self.executor.finish(j, worker.directory(j))
        self.assertEqual(worker.tick(), 'complete')
        receiver_base = self.serve(make_receiver(self.root / 'http-receiver', TOKEN))
        path = self.root / 'payload.bin'
        path.write_bytes(b'only direct plane carries binary' * 100)
        transfer = TransferClient(DirectHTTP(receiver_base, TOKEN), chunk_size=256)
        self.assertEqual(transfer.send(path), transfer.send(path))
        self.assertEqual(digest(self.root / 'http-receiver' / digest(path)), digest(path))
        self.assertEqual(self.executor.submit_count, 1)


if __name__ == '__main__':
    unittest.main()
