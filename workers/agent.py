"""Outbound worker. Startup recovery precedes new claims; no GPU imports."""
import argparse
import json
import os
import threading
import time
from datetime import datetime, timezone
from pathlib import Path
from control.api import ControlClient
from control.store import Conflict
from schemas.validator import canonical, dry_run, safe_path
from workers.common import JsonHTTP, RemoteError, atomic_json
from workers.comfy import Comfy, UncertainSubmission
from workers.admission import Admission, FileLock, LockClient, is_wsl
from workers.transfer import DirectHTTP, TransferClient, TransferError


class Worker:
    def __init__(self, control, comfy, transfer, admission, root, worker_id, device_id,
                 workflow_provider, asset_root, node_classes, fault=None, heartbeat_interval=20):
        self.control, self.comfy, self.transfer, self.admission = control, comfy, transfer, admission
        self.root, self.asset_root = Path(root).resolve(), Path(asset_root).resolve()
        self.root.mkdir(parents=True, exist_ok=True)
        self.worker_id, self.device_id = worker_id, device_id
        self.workflow_provider, self.node_classes, self.fault = workflow_provider, node_classes, fault
        self.heartbeat_interval = heartbeat_interval
        self.started = False
        self.stop_event = threading.Event()
        self.jobs_mutex, self.log_mutex = threading.RLock(), threading.Lock()
        self.heartbeat_jobs, self.heartbeat_thread = {}, None

    def directory(self, job):
        from schemas.validator import identifier
        identifier(job['job_id'])
        return safe_path(self.root, job['job_id'] + '/' + str(job['attempt']))

    @staticmethod
    def identity(job):
        return {k: job[k] for k in ('attempt', 'lease_id')}

    def log(self, job, stage, error_code=None, retryable=False):
        # Only known fields, never exception text, arbitrary payloads or credentials.
        row = {'ts_utc': datetime.now(timezone.utc).isoformat(),
               'job_id': job.get('job_id'), 'attempt': job.get('attempt'),
               'lease_id': job.get('lease_id'), 'worker': self.worker_id,
               'stage': stage, 'prompt_id': job.get('prompt_id'),
               'error_code': error_code, 'retryable': bool(retryable)}
        with self.log_mutex:
            with (self.root / 'worker.jsonl').open('ab') as stream:
                stream.write(canonical(row) + b'\n')
                stream.flush()
                os.fsync(stream.fileno())

    def start(self, heartbeat=False):
        if not self.started:
            if not self.admission.lock.acquire():
                raise RuntimeError('single_instance_lock_denied')
            self.started = True
        if heartbeat and self.heartbeat_thread is None:
            self.heartbeat_thread = threading.Thread(target=self._heartbeats, daemon=True)
            self.heartbeat_thread.start()

    def close(self):
        self.stop_event.set()
        if self.heartbeat_thread:
            self.heartbeat_thread.join(timeout=self.heartbeat_interval + 1)
        # A process lock release is safe because a replacement MUST reconcile all
        # old attempts before claiming. Broker reservations require explicit close.
        self.admission.lock.release()
        self.started = False

    def _remember(self, job):
        atomic_json(self.directory(job) / 'assignment.json', job)
        with self.jobs_mutex:
            self.heartbeat_jobs[job['job_id']] = job
        return job

    def _heartbeats(self):
        while not self.stop_event.wait(self.heartbeat_interval):
            with self.jobs_mutex:
                jobs = list(self.heartbeat_jobs.values())
            for job in jobs:
                try:
                    result = self.control.heartbeat(job['job_id'], **self.identity(job))
                    self.log(job, 'heartbeat', None if result['accepted'] else 'stale_lease', not result['accepted'])
                except (RemoteError, OSError):
                    self.log(job, 'heartbeat', 'control_unreachable', True)

    def _mark(self, job, state, **data):
        result = self.control.mark(job['job_id'], state=state, **self.identity(job), **data)
        if not result['accepted']:
            self.log(job, 'receipt', 'stale_lease', False)
            return None
        return self._remember(result['job'])

    def _reconcile(self, job, evidence):
        # Do not send bulky ComfyUI history through the control plane.
        evidence = {k: v for k, v in evidence.items() if k != 'history'}
        result = self.control.reconcile(job['job_id'], evidence=evidence, **self.identity(job))
        if not result['accepted']:
            return None
        return self._remember(result['job'])

    def _transfer(self, job):
        directory = self.directory(job)
        artifacts = self.comfy.artifacts(job, directory)
        if artifacts != job['artifacts']:
            raise ValueError('local and control artifact mismatch')
        # Explicit transfer reconciliation renews expired leases without rerendering.
        job = self._reconcile(job, {'kind': 'transfer'})
        if not job:
            return 'stale'
        if job['state'] == 'rendered':
            job = self._mark(job, 'transferring')
        if not job:
            return 'stale'
        try:
            receipts = [self.transfer.send(safe_path(directory, a['path']), a['sha256']) for a in artifacts]
        except (TransferError, RemoteError, OSError):
            self.log(job, 'transferring', 'transfer_retry', True)
            return 'transfer_retry'
        complete = self._mark(job, 'complete', receipt=receipts)
        if complete:
            with self.jobs_mutex:
                self.heartbeat_jobs.pop(job['job_id'], None)
            self.log(complete, 'complete')
        return 'complete' if complete else 'stale'

    def _submit(self, job):
        allowed, reason = self.admission.check()
        if not allowed:
            self.log(job, 'admission', reason, True)
            return 'blocked'
        directory = self.directory(job)
        self.comfy.prepare(job, directory)
        workflow = self.workflow_provider(job)
        dry_run(job['spec'], self.asset_root, workflow, self.node_classes)
        # The second gate check is immediately before durable submitting + HTTP POST.
        permission = self.control.authorize_submit(job['job_id'], **self.identity(job))
        if not permission['accepted']:
            return 'stale'
        pid = self.comfy.prompt_id(job)
        job = self._mark(job, 'submitting', prompt_id=pid)
        if not job:
            return 'stale'
        # A user may become active during local validation: stop new submission.
        allowed, reason = self.admission.check()
        if not allowed:
            self.log(job, 'admission', reason, True)
            return 'blocked'
        try:
            self.comfy.submit(job, directory, workflow, self.fault)
            job = self._mark(job, 'running', prompt_id=pid)
            if job:
                self.log(job, 'running')
            return 'running'
        except (RemoteError, UncertainSubmission, OSError):
            self._mark(job, 'reconciling', error_code='submit_response_unknown', retryable=True)
            self.log(job, 'reconciling', 'submit_response_unknown', True)
            return 'reconciling'

    def _process(self, job):
        self._remember(job)
        if job['state'] in ('rendered', 'transferring'):
            return self._transfer(job)
        directory = self.directory(job)
        self.comfy.prepare(job, directory)
        evidence = self.comfy.reconcile(job, directory)
        kind = evidence['kind']
        if kind == 'artifacts':
            # A fresh leased job must not adopt an unsubmitted artifact.
            job = self._reconcile(job, evidence)
            return self._transfer(job) if job else 'stale'
        if kind == 'history':
            artifacts = self.comfy.collect(job, directory, evidence['history'])
            if artifacts:
                if self.fault:
                    self.fault('after_artifacts')
                job = self._reconcile(job, {'kind': 'artifacts', 'prompt_id': evidence['prompt_id'], 'artifacts': artifacts})
                return self._transfer(job) if job else 'stale'
        if kind in ('queue', 'history'):
            job = self._reconcile(job, evidence)
            if job:
                self.log(job, 'recovered_' + kind)
            return 'running'
        if kind == 'not_sent':
            # A prepared (never-sending) durable phase allows safe first POST after
            # queue+history absence; sending/submitted records can never take this path.
            if job['state'] != 'leased' or job.get('error_code') == 'lease_expired':
                job = self._reconcile(job, evidence)
            return self._submit(job) if job else 'stale'
        if job['state'] != 'reconciling':
            self._mark(job, 'reconciling', error_code='execution_unknown', retryable=False)
        self.log(job, 'reconciling', 'operator_evidence_required', False)
        return 'reconciling'

    def tick(self):
        self.start()
        if not self.admission.lock.check():
            return 'blocked'
        status = self.control.status(worker_id=self.worker_id)
        old = [j for j in status['jobs'] if j['device'] == self.device_id and j['state'] != 'complete']
        if old:
            # Always recover before claim, including transfer-only old attempts.
            job = sorted(old, key=lambda j: (j['created'], j['job_id']))[0]
            try:
                return self._process(job)
            except Conflict:
                self.log(job, 'gate', 'gate_or_state_conflict', False)
                return 'blocked'
            except (RemoteError, OSError):
                self.log(job, 'recovery', 'recovery_unreachable', True)
                return 'reconciling'
            except ValueError:
                self.log(job, 'validation', 'local_validation_failed', False)
                return 'blocked'
        allowed, reason = self.admission.check()
        if not allowed:
            return 'blocked'
        job = self.control.claim(self.worker_id, self.device_id)
        if not job:
            return 'idle'
        self._remember(job)
        self.log(job, 'leased')
        # Use the same recovery path even for fresh work, not a separate unsafe path.
        try:
            return self._process(job)
        except Conflict:
            self.log(job, 'gate', 'gate_or_state_conflict', False)
            return 'blocked'
        except (ValueError, RemoteError, OSError):
            self.log(job, 'validation', 'validation_or_connection_failed', True)
            return 'blocked'

    def run(self, interval=5):
        self.start(heartbeat=True)
        try:
            while not self.stop_event.is_set():
                try:
                    outcome = self.tick()
                except RemoteError:
                    outcome = 'offline'
                self.stop_event.wait(interval if outcome not in ('complete', 'running') else min(interval, 1))
        finally:
            self.close()


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument('--control', required=True)
    parser.add_argument('--comfy', required=True)
    parser.add_argument('--receiver', required=True)
    parser.add_argument('--probe', help='optional trusted local observation JSON endpoint')
    parser.add_argument('--native-comfy', action='append', default=[], help='ALL native ComfyUI instance URLs')
    parser.add_argument('--comfy-output', help='local ComfyUI output root; history files copied into attempt')
    parser.add_argument('--activity-file', help='Linux/WSL fresh native desktop user-activity observation')
    parser.add_argument('--allowed-gpu-pid', action='append', type=int, default=[])
    parser.add_argument('--idle-seconds', type=int, default=300)
    parser.add_argument('--max-idle-vram-mib', type=int, default=1024)
    parser.add_argument('--gpu-index', type=int, default=0)
    parser.add_argument('--worker', required=True)
    parser.add_argument('--device', required=True)
    parser.add_argument('--root', default='runs')
    parser.add_argument('--assets', required=True)
    parser.add_argument('--workflow-dir', required=True, help='<workflow_hash>.json files')
    parser.add_argument('--node-classes', required=True, help='comma-separated locally verified classes')
    parser.add_argument('--night-start', required=True)
    parser.add_argument('--night-end', required=True)
    parser.add_argument('--lock', default='var/device.lock')
    parser.add_argument('--lock-broker')
    parser.add_argument('--ca-cert', help='optional CA/self-signed cert PEM for HTTPS pinning')
    args = parser.parse_args()
    if is_wsl() and not args.lock_broker:
        parser.error('WSL requires the Windows host --lock-broker')
    lock = (LockClient(args.lock_broker, os.environ['STUDIO_LOCK_TOKEN'], args.device)
            if args.lock_broker else FileLock(args.lock))
    def workflow(job):
        return json.loads(safe_path(args.workflow_dir, job['spec']['workflow_hash'] + '.json').read_text(encoding='utf-8-sig'))
    control = ControlClient(args.control, os.environ['STUDIO_WORKER_TOKEN'], ca_cert=args.ca_cert)
    if args.probe:
        probe = lambda: JsonHTTP(args.probe, ca_cert=args.ca_cert).call('/status')
    else:
        from workers.probes import LocalProbe
        probe = LocalProbe(control, args.device, args.native_comfy or [args.comfy],
                           args.idle_seconds, args.allowed_gpu_pid, args.max_idle_vram_mib,
                           args.gpu_index, args.activity_file)
    admission = Admission(probe, lock, args.night_start, args.night_end)
    worker = Worker(control, Comfy(args.comfy, output_root=args.comfy_output),
                    TransferClient(DirectHTTP(args.receiver, os.environ['STUDIO_TRANSFER_TOKEN'], ca_cert=args.ca_cert)),
                    admission, args.root, args.worker, args.device, workflow, args.assets,
                    set(args.node_classes.split(',')))
    worker.run()


if __name__ == '__main__':
    main()
