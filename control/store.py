"""SQLite is local to this service. Every mutation uses BEGIN IMMEDIATE."""
import json
import sqlite3
import time
import uuid
from contextlib import contextmanager
from pathlib import Path
from schemas.validator import canonical, identifier, spec_hash, safe_path, SHA256

ACTIVE = ('leased', 'submitting', 'running', 'reconciling')
NEXT = {'leased': 'submitting', 'submitting': 'running', 'running': 'rendered',
        'rendered': 'transferring', 'transferring': 'complete'}


class Conflict(Exception):
    status = 409


class Store:
    def __init__(self, path, clock=time.time, lease_seconds=90):
        self.path, self.clock, self.lease_seconds = str(path), clock, lease_seconds
        Path(path).parent.mkdir(parents=True, exist_ok=True)
        with self.tx() as c:
            script = '''
            CREATE TABLE IF NOT EXISTS project_gates(
              project TEXT PRIMARY KEY, revision INTEGER NOT NULL,
              accepting INTEGER NOT NULL, priority INTEGER NOT NULL);
            CREATE TABLE IF NOT EXISTS holds(device TEXT PRIMARY KEY);
            CREATE TABLE IF NOT EXISTS jobs(
              job_id TEXT PRIMARY KEY, project TEXT NOT NULL, device TEXT NOT NULL,
              spec TEXT NOT NULL, spec_hash TEXT NOT NULL, content TEXT NOT NULL,
              idempotency_key TEXT NOT NULL UNIQUE, predecessor TEXT REFERENCES jobs(job_id),
              created REAL NOT NULL, current_attempt INTEGER NOT NULL);
            CREATE TABLE IF NOT EXISTS attempts(
              job_id TEXT NOT NULL REFERENCES jobs(job_id), attempt INTEGER NOT NULL,
              state TEXT NOT NULL, project_revision INTEGER NOT NULL,
              worker_id TEXT, lease_id TEXT, lease_expires_at REAL,
              prompt_id TEXT, authorized INTEGER NOT NULL DEFAULT 0,
              submitted_at REAL, heartbeat_at REAL, progress_at REAL,
              artifacts TEXT NOT NULL DEFAULT '[]', transfer_state TEXT,
              error_code TEXT, retryable INTEGER NOT NULL DEFAULT 0, ts_utc REAL,
              PRIMARY KEY(job_id,attempt));
            CREATE TABLE IF NOT EXISTS reconciliation(
              id INTEGER PRIMARY KEY, job_id TEXT, attempt INTEGER, lease_id TEXT,
              event TEXT NOT NULL, payload TEXT NOT NULL, ts_utc REAL NOT NULL);
            CREATE INDEX IF NOT EXISTS device_jobs ON jobs(device);
            '''
            for statement in script.split(';'):
                if statement.strip():
                    c.execute(statement)

    @contextmanager
    def tx(self):
        c = sqlite3.connect(self.path, timeout=30, isolation_level=None)
        c.row_factory = sqlite3.Row
        c.execute('PRAGMA foreign_keys=ON')
        c.execute('BEGIN IMMEDIATE')
        try:
            yield c
            c.commit()
        except BaseException:
            c.rollback()
            raise
        finally:
            c.close()

    def _get(self, c, job_id):
        row = c.execute('''SELECT j.*, a.* FROM jobs j JOIN attempts a
          ON j.job_id=a.job_id AND j.current_attempt=a.attempt WHERE j.job_id=?''', (job_id,)).fetchone()
        if row is None:
            raise ValueError('unknown job')
        result = dict(row)
        result['spec'] = json.loads(result['spec'])
        result['artifacts'] = json.loads(result['artifacts'])
        result.pop('content', None)
        return result

    def get(self, job_id):
        with self.tx() as c:
            self._expire(c)
            return self._get(c, job_id)

    def _expire(self, c):
        # Transfer leases retain rendered/transferring; expiration never causes re-render.
        c.execute("""UPDATE attempts SET state='reconciling', error_code='lease_expired'
          WHERE state IN ('leased','submitting','running') AND lease_expires_at<=?""", (self.clock(),))

    def project(self, project, accepting, priority=None):
        identifier(project)
        if type(accepting) is not bool or (priority is not None and type(priority) is not int):
            raise ValueError('invalid gate')
        with self.tx() as c:
            old = c.execute('SELECT * FROM project_gates WHERE project=?', (project,)).fetchone()
            revision = old['revision'] + 1 if old else 1
            rank = priority if priority is not None else (old['priority'] if old else 100)
            c.execute('INSERT OR REPLACE INTO project_gates VALUES (?,?,?,?)',
                      (project, revision, int(accepting), rank))
            draining = [r[0] for r in c.execute('''SELECT j.job_id FROM jobs j JOIN attempts a
              ON j.job_id=a.job_id AND j.current_attempt=a.attempt
              WHERE j.project=? AND a.authorized=1 AND a.state!='complete' ''', (project,))]
            return {'revision': revision, 'accepting': accepting, 'priority': rank, 'draining': draining}

    def hold(self, device, enabled):
        identifier(device)
        if type(enabled) is not bool:
            raise ValueError('enabled must be boolean')
        with self.tx() as c:
            if enabled:
                c.execute('INSERT OR IGNORE INTO holds VALUES (?)', (device,))
            else:
                c.execute('DELETE FROM holds WHERE device=?', (device,))
        return {'held': enabled}

    def enqueue(self, spec, device_id, idempotency_key, predecessor=None):
        sh = spec_hash(spec)
        identifier(device_id)
        if not isinstance(idempotency_key, str) or not 1 <= len(idempotency_key) <= 256:
            raise ValueError('invalid idempotency_key')
        if predecessor is not None:
            identifier(predecessor)
        content = canonical({'spec': spec, 'device_id': device_id, 'predecessor': predecessor}).decode()
        with self.tx() as c:
            old = c.execute('SELECT job_id,content FROM jobs WHERE idempotency_key=?', (idempotency_key,)).fetchone()
            if old:
                if old['content'] != content:
                    raise Conflict('idempotency_content_conflict')
                return self._get(c, old['job_id'])
            gate = c.execute('SELECT * FROM project_gates WHERE project=?', (spec['project_id'],)).fetchone()
            if not gate or not gate['accepting']:
                raise Conflict('project_closed')
            if predecessor and not c.execute('SELECT 1 FROM jobs WHERE job_id=?', (predecessor,)).fetchone():
                raise ValueError('unknown predecessor')
            job_id = uuid.uuid4().hex
            c.execute('INSERT INTO jobs VALUES (?,?,?,?,?,?,?,?,?,?)',
                      (job_id, spec['project_id'], device_id, canonical(spec).decode(), sh,
                       content, idempotency_key, predecessor, self.clock(), 1))
            c.execute('''INSERT INTO attempts(job_id,attempt,state,project_revision,ts_utc)
                         VALUES (?,1,'ready',?,?)''', (job_id, gate['revision'], self.clock()))
            return self._get(c, job_id)

    def claim(self, worker_id, device_id, projects=None):
        identifier(worker_id)
        identifier(device_id)
        with self.tx() as c:
            self._expire(c)
            row = c.execute('''SELECT j.job_id FROM jobs j JOIN attempts a
              ON j.job_id=a.job_id AND j.current_attempt=a.attempt
              JOIN project_gates g ON j.project=g.project
              WHERE j.device=? AND a.state='ready' AND g.accepting=1
              AND (? IS NULL OR instr(?, '|' || j.project || '|') > 0)
              AND g.revision=a.project_revision
              AND NOT EXISTS(SELECT 1 FROM holds WHERE device=?)
              AND NOT EXISTS(SELECT 1 FROM jobs k JOIN attempts b
                ON k.job_id=b.job_id AND k.current_attempt=b.attempt
                WHERE k.device=? AND b.state IN ('leased','submitting','running','reconciling'))
              AND (j.predecessor IS NULL OR EXISTS(SELECT 1 FROM jobs p JOIN attempts pa
                ON p.job_id=pa.job_id AND p.current_attempt=pa.attempt
                WHERE p.job_id=j.predecessor AND pa.state='complete'))
              ORDER BY g.priority,j.created,j.job_id LIMIT 1''', (device_id, None if projects is None else 'scoped', '|' + '|'.join(projects or []) + '|', device_id, device_id)).fetchone()
            if not row:
                return None
            lease = uuid.uuid4().hex
            c.execute('''UPDATE attempts SET state='leased',worker_id=?,lease_id=?,
              lease_expires_at=?,heartbeat_at=?,ts_utc=? WHERE job_id=? AND
              attempt=(SELECT current_attempt FROM jobs WHERE job_id=?)''',
                      (worker_id, lease, self.clock() + self.lease_seconds, self.clock(),
                       self.clock(), row[0], row[0]))
            return self._get(c, row[0])

    def _record(self, c, job_id, attempt, lease_id, event, payload):
        c.execute('INSERT INTO reconciliation(job_id,attempt,lease_id,event,payload,ts_utc) VALUES (?,?,?,?,?,?)',
                  (job_id, attempt, lease_id, event, canonical(payload).decode(), self.clock()))

    def _fenced(self, c, job_id, attempt, lease_id, event, payload):
        self._expire(c)
        j = self._get(c, job_id)
        if (type(attempt) is not int or j['attempt'] != attempt or j['lease_id'] != lease_id
                or not lease_id or j['lease_expires_at'] <= self.clock()):
            self._record(c, job_id, attempt, lease_id, 'stale_' + event, payload)
            return None
        return j

    def _gate(self, c, j):
        g = c.execute('SELECT * FROM project_gates WHERE project=?', (j['project'],)).fetchone()
        if not g['accepting'] or g['revision'] != j['project_revision']:
            raise Conflict('project_revision_or_pause')
        if c.execute('SELECT 1 FROM holds WHERE device=?', (j['device'],)).fetchone():
            raise Conflict('device_held')

    def authorize_submit(self, job_id, attempt, lease_id):
        with self.tx() as c:
            j = self._fenced(c, job_id, attempt, lease_id, 'authorize', {})
            if j is None:
                return {'accepted': False, 'error_code': 'stale_lease'}
            if j['state'] != 'leased':
                raise Conflict('not_leased')
            self._gate(c, j)
            c.execute('UPDATE attempts SET authorized=1 WHERE job_id=? AND attempt=?', (job_id, attempt))
            return {'accepted': True, 'project_revision': j['project_revision']}

    def heartbeat(self, job_id, attempt, lease_id):
        with self.tx() as c:
            j = self._fenced(c, job_id, attempt, lease_id, 'heartbeat', {})
            if j is None:
                return {'accepted': False, 'error_code': 'stale_lease'}
            c.execute('UPDATE attempts SET heartbeat_at=?,lease_expires_at=? WHERE job_id=? AND attempt=?',
                      (self.clock(), self.clock() + self.lease_seconds, job_id, attempt))
            return {'accepted': True}

    @staticmethod
    def _artifacts(j, artifacts):
        if not isinstance(artifacts, list) or not artifacts:
            raise ValueError('artifacts required')
        expected = j['spec']['output_contract']['paths']
        if sorted(a.get('path', '') for a in artifacts) != sorted(expected):
            raise ValueError('artifact contract mismatch')
        for a in artifacts:
            if set(a) != {'path', 'size', 'sha256', 'ffprobe'}:
                raise ValueError('invalid artifact fields')
            safe_path(Path.cwd(), a['path'])
            if type(a['size']) is not int or a['size'] <= 0 or not isinstance(a['ffprobe'], dict):
                raise ValueError('invalid artifact metadata')
            if not isinstance(a['sha256'], str) or not SHA256.fullmatch(a['sha256']):
                raise ValueError('invalid artifact digest')

    def mark(self, job_id, attempt, lease_id, state, prompt_id=None, artifacts=None, receipt=None,
             error_code=None, retryable=False):
        if state not in set(NEXT.values()) | {'reconciling'}:
            raise ValueError('invalid state')
        with self.tx() as c:
            j = self._fenced(c, job_id, attempt, lease_id, state,
                             {'state': state, 'prompt_id': prompt_id, 'artifacts': artifacts,
                              'receipt': receipt, 'error_code': error_code, 'retryable': retryable})
            if j is None:
                return {'accepted': False, 'error_code': 'stale_lease'}
            if j['state'] == state:
                if prompt_id is not None and prompt_id != j['prompt_id']:
                    raise Conflict('receipt_content_conflict')
                if state == 'complete':
                    expected = [{'asset_id': a['sha256'], 'sha256': a['sha256'], 'size': a['size'], 'confirmed': True}
                                for a in j['artifacts']]
                    if receipt != expected:
                        raise Conflict('receipt_content_conflict')
                if artifacts is not None and artifacts != j['artifacts']:
                    raise Conflict('receipt_content_conflict')
                return {'accepted': True, 'job': j}
            if state != 'reconciling' and NEXT.get(j['state']) != state:
                raise Conflict('invalid_transition')
            if state == 'reconciling' and j['state'] in ('rendered', 'transferring', 'complete'):
                raise Conflict('transfer_must_not_reconcile_render')
            if state == 'submitting':
                if not j['authorized']:
                    raise Conflict('submit_not_authorized')
                expected = str(uuid.uuid5(uuid.NAMESPACE_URL, f"{job_id}:{attempt}:{j['spec_hash']}"))
                if prompt_id != expected:
                    raise Conflict('prompt_id_mismatch')
            if state == 'running' and prompt_id != j['prompt_id']:
                raise Conflict('prompt_id_mismatch')
            if state == 'rendered':
                self._artifacts(j, artifacts)
            if state == 'complete':
                expected = [{'asset_id': a['sha256'], 'sha256': a['sha256'], 'size': a['size'], 'confirmed': True}
                            for a in j['artifacts']]
                if not expected or receipt != expected:
                    raise Conflict('receiver_confirmation_required')
            c.execute('''UPDATE attempts SET state=?,prompt_id=COALESCE(?,prompt_id),
              submitted_at=CASE WHEN ?='submitting' THEN ? ELSE submitted_at END,
              artifacts=?,transfer_state=?,error_code=?,retryable=?,progress_at=?,ts_utc=?
              WHERE job_id=? AND attempt=?''',
                      (state, prompt_id, state, self.clock(), canonical(artifacts if artifacts is not None else j['artifacts']).decode(),
                       state if state in ('transferring', 'complete') else j['transfer_state'],
                       error_code, int(retryable), self.clock(), self.clock(), job_id, attempt))
            return {'accepted': True, 'job': self._get(c, job_id)}

    def reconcile(self, job_id, attempt, lease_id, evidence, new_attempt=False):
        """Explicit evidence path. Renewal rotates lease; late receipts remain fenced.

        Caller must be the assigned worker, or an operator for new_attempt. Evidence is
        a trusted worker observation, not an unauthenticated user assertion.
        """
        with self.tx() as c:
            self._expire(c)
            j = self._get(c, job_id)
            if type(attempt) is not int or j['attempt'] != attempt or j['lease_id'] != lease_id or not lease_id:
                self._record(c, job_id, attempt, lease_id, 'stale_reconcile', {})
                return {'accepted': False, 'error_code': 'stale_lease'}
            if not isinstance(evidence, dict) or type(new_attempt) is not bool:
                raise ValueError('evidence object and boolean new_attempt required')
            self._record(c, job_id, attempt, lease_id, 'reconcile', evidence)
            kind = evidence.get('kind')
            if new_attempt:
                if (j['state'] != 'reconciling' or kind != 'stopped'
                        or evidence.get('queue_absent') is not True
                        or evidence.get('history_absent') is not True
                        or evidence.get('artifacts_absent') is not True
                        or not evidence.get('stop_confirmation')):
                    raise Conflict('explicit_stop_and_no_artifacts_required')
                g = c.execute('SELECT * FROM project_gates WHERE project=?', (j['project'],)).fetchone()
                if not g['accepting']:
                    raise Conflict('project_closed')
                c.execute('UPDATE jobs SET current_attempt=current_attempt+1 WHERE job_id=?', (job_id,))
                c.execute('INSERT INTO attempts(job_id,attempt,state,project_revision,ts_utc) VALUES (?,?,\'ready\',?,?)',
                          (job_id, attempt + 1, g['revision'], self.clock()))
            else:
                state = {'queue': 'running', 'history': 'running', 'artifacts': 'rendered',
                         'transfer': j['state'], 'not_sent': 'leased'}.get(kind)
                if not state or j['state'] == 'complete':
                    raise Conflict('unresolved_execution')
                if kind != 'transfer' and j['state'] in ('rendered', 'transferring'):
                    raise Conflict('transfer_state_is_not_render_recovery')
                if kind == 'transfer' and j['state'] not in ('rendered', 'transferring'):
                    raise Conflict('not_transfer_state')
                if kind == 'not_sent':
                    if (evidence.get('durable_phase') != 'prepared'
                            or j['state'] not in ('leased', 'submitting', 'reconciling')
                            or (j['prompt_id'] and evidence.get('prompt_id') != j['prompt_id'])):
                        raise Conflict('submission_may_have_happened')
                elif kind != 'transfer' and (not j['prompt_id'] or evidence.get('prompt_id') != j['prompt_id']):
                    raise Conflict('reconcile_prompt_mismatch')
                arts = evidence.get('artifacts', j['artifacts'])
                if kind == 'artifacts':
                    self._artifacts(j, arts)
                lease = uuid.uuid4().hex
                c.execute('''UPDATE attempts SET state=?,lease_id=?,lease_expires_at=?,
                  artifacts=?,error_code=NULL,ts_utc=? WHERE job_id=? AND attempt=?''',
                          (state, lease, self.clock() + self.lease_seconds, canonical(arts).decode(), self.clock(), job_id, attempt))
            return {'accepted': True, 'job': self._get(c, job_id)}

    def status(self, worker_id=None):
        with self.tx() as c:
            self._expire(c)
            ids = [r[0] for r in c.execute('SELECT job_id FROM jobs ORDER BY created,job_id')]
            jobs = [self._get(c, i) for i in ids]
            if worker_id:
                jobs = [j for j in jobs if j['worker_id'] == worker_id and j['state'] != 'complete']
            return {'jobs': jobs, 'gates': [dict(r) for r in c.execute('SELECT * FROM project_gates')],
                    'holds': [r[0] for r in c.execute('SELECT device FROM holds')],
                    'reconciliation': [dict(r) for r in c.execute('SELECT * FROM reconciliation ORDER BY id')]}

