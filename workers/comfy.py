"""ComfyUI adapter. A sending record is NEVER retried from absence alone."""
import json
import uuid
from pathlib import Path
from schemas.validator import safe_path, digest
from workers.common import JsonHTTP, atomic_json


class UncertainSubmission(Exception):
    pass


class Comfy:
    def __init__(self, base=None, transport=None, output_root=None):
        self.transport = transport or JsonHTTP(base)
        self.output_root = Path(output_root).resolve() if output_root else None

    @staticmethod
    def prompt_id(job):
        return str(uuid.uuid5(uuid.NAMESPACE_URL,
                             f"{job['job_id']}:{job['attempt']}:{job['spec_hash']}"))

    def prepare(self, job, directory):
        directory = Path(directory)
        record_path = directory / 'pre_submit.json'
        pid = self.prompt_id(job)
        if record_path.exists():
            record = json.loads(record_path.read_text(encoding='utf-8'))
            if (record['job_id'], record['attempt'], record['spec_hash'], record['prompt_id']) != (
                    job['job_id'], job['attempt'], job['spec_hash'], pid):
                raise ValueError('pre-submit identity mismatch')
            return record
        record = {'job_id': job['job_id'], 'attempt': job['attempt'],
                  'spec_hash': job['spec_hash'], 'prompt_id': pid,
                  'phase': 'prepared' if job['state'] == 'leased' and not job.get('prompt_id') else 'unknown'}
        atomic_json(record_path, record)
        return record

    def artifacts(self, job, directory):
        """Only completed, durably sealed artifacts qualify; existence alone never does."""
        path = Path(directory) / 'artifacts.json'
        if not path.is_file():
            return []
        record = json.loads(path.read_text(encoding='utf-8'))
        if record.get('prompt_id') != self.prompt_id(job) or record.get('spec_hash') != job['spec_hash']:
            raise ValueError('artifact ownership mismatch')
        artifacts = record['artifacts']
        if sorted(a['path'] for a in artifacts) != sorted(job['spec']['output_contract']['paths']):
            raise ValueError('artifact output contract mismatch')
        for a in artifacts:
            local = safe_path(directory, a['path'])
            if not local.is_file() or local.stat().st_size != a['size'] or digest(local) != a['sha256']:
                raise ValueError('invalid local artifact')
        return artifacts

    def reconcile(self, job, directory):
        """Order is queue, history, then local sealed artifacts; query errors propagate."""
        pid = self.prompt_id(job)
        queue = self.transport.call('/queue')
        if not isinstance(queue, dict) or not all(isinstance(queue.get(k), list) for k in ('queue_running', 'queue_pending')):
            raise ValueError('unknown queue response')
        present = any(isinstance(row, (list, tuple)) and len(row) > 1 and row[1] == pid
                      for key in ('queue_running', 'queue_pending') for row in queue[key])
        history = self.transport.call('/history/' + pid)
        if not isinstance(history, dict):
            raise ValueError('unknown history response')
        artifacts = self.artifacts(job, directory)
        if artifacts:
            return {'kind': 'artifacts', 'prompt_id': pid, 'artifacts': artifacts}
        if present:
            return {'kind': 'queue', 'prompt_id': pid}
        if pid in history:
            return {'kind': 'history', 'prompt_id': pid, 'history': history[pid]}
        record = self.prepare(job, directory)
        if record['phase'] == 'prepared':
            return {'kind': 'not_sent', 'durable_phase': 'prepared', 'prompt_id': pid}
        # Absence may mean restarted ComfyUI or pruned history. Requires operator
        # stopped-process evidence; never silently resubmit an uncertain HTTP POST.
        return {'kind': 'unknown', 'prompt_id': pid}

    def submit(self, job, directory, workflow, fault=None):
        record = self.prepare(job, directory)
        if record['phase'] != 'prepared':
            raise UncertainSubmission('sending_or_submitted_record')
        evidence = self.reconcile(job, directory)
        if evidence['kind'] != 'not_sent':
            raise UncertainSubmission('existing_or_uncertain_execution')
        if fault:
            fault('after_prepare')
        record['phase'] = 'sending'
        atomic_json(Path(directory) / 'pre_submit.json', record)
        if fault:
            fault('before_post')
        # Exactly one network call. Transport has no automatic POST retry.
        response = self.transport.call('/prompt', {'prompt': workflow, 'prompt_id': record['prompt_id']})
        if response.get('prompt_id') != record['prompt_id']:
            raise UncertainSubmission('server_did_not_preserve_prompt_id')
        if fault:
            fault('after_response')
        record['phase'] = 'submitted'
        atomic_json(Path(directory) / 'pre_submit.json', record)
        return record['prompt_id']

    def collect(self, job, directory, history):
        """Seal contract outputs only after successful ComfyUI history completion.

        ComfyUI output directory must be this attempt directory (workflow prefix),
        or a separately audited collector must copy/rename output here atomically.
        No unfinished arbitrary local file is treated as a successful render.
        """
        status = history.get('status', {})
        if status.get('completed') is not True or status.get('status_str') != 'success':
            return []
        # Standard ComfyUI history identifies exact files under its output root.
        # Copy only files attributed to this prompt, using configured contract order.
        if self.output_root:
            import os
            import shutil
            import tempfile
            outputs = []
            for node in history.get('outputs', {}).values():
                for values in node.values():
                    if not isinstance(values, list):
                        continue
                    for entry in values:
                        if isinstance(entry, dict) and entry.get('type') == 'output' and entry.get('filename'):
                            relative_source = '/'.join(v for v in (entry.get('subfolder', ''), entry['filename']) if v)
                            source = safe_path(self.output_root, relative_source)
                            if source not in outputs:
                                outputs.append(source)
            if len(outputs) != len(job['spec']['output_contract']['paths']):
                return []
            for source, relative in zip(outputs, job['spec']['output_contract']['paths']):
                target = safe_path(directory, relative)
                if source.suffix.lower() != target.suffix.lower() or not source.is_file():
                    raise ValueError('history output does not satisfy contract')
                target.parent.mkdir(parents=True, exist_ok=True)
                fd, name = tempfile.mkstemp(dir=target.parent, suffix='.part')
                try:
                    with os.fdopen(fd, 'wb') as stream, source.open('rb') as incoming:
                        shutil.copyfileobj(incoming, stream)
                        stream.flush()
                        os.fsync(stream.fileno())
                    os.replace(name, target)
                finally:
                    if os.path.exists(name):
                        os.unlink(name)
        artifacts = []
        for relative in job['spec']['output_contract']['paths']:
            path = safe_path(directory, relative)
            if not path.is_file() or path.stat().st_size <= 0:
                return []
            artifacts.append({'path': relative, 'size': path.stat().st_size,
                              'sha256': digest(path), 'ffprobe': {}})
        atomic_json(Path(directory) / 'artifacts.json',
                    {'prompt_id': self.prompt_id(job), 'spec_hash': job['spec_hash'], 'artifacts': artifacts})
        return artifacts
