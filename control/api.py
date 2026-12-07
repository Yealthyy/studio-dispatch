"""Bearer-authenticated JSON control API. Use TLS on public deployments."""
import argparse
import hmac
import json
import os
import ssl
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import urlsplit, parse_qs
from control.store import Store, Conflict
from schemas.validator import canonical
from workers.common import JsonHTTP

MAX_JSON = 256 * 1024


def strict_json(raw):
    def pairs(items):
        result = {}
        for k, v in items:
            if k in result:
                raise ValueError('duplicate JSON key')
            result[k] = v
        return result
    def invalid_constant(value):
        raise ValueError('nonfinite JSON number')
    return json.loads(raw.decode('utf-8-sig'), object_pairs_hook=pairs, parse_constant=invalid_constant)


class JsonHandler(BaseHTTPRequestHandler):
    server_version = 'StudioDispatch/1'
    def log_message(self, *args):
        pass  # Do not log headers, URLs, credentials or untrusted error strings.

    def setup(self):
        super().setup()
        self.connection.settimeout(15)

    def respond(self, code, value):
        raw = canonical(value)
        self.send_response(code)
        self.send_header('Content-Type', 'application/json; charset=utf-8')
        self.send_header('Content-Length', str(len(raw)))
        self.send_header('Cache-Control', 'no-store')
        self.end_headers()
        self.wfile.write(raw)

    def principal(self):
        auth = self.headers.get('Authorization', '')
        for token, principal in self.server.principals.items():
            if hmac.compare_digest(auth.encode(), ('Bearer ' + token).encode()):
                return principal
        return None

    def body(self, limit=MAX_JSON):
        if self.headers.get('Transfer-Encoding'):
            raise ValueError('transfer encoding unsupported')
        if len(self.headers.get_all('Content-Length', [])) != 1:
            raise ValueError('one Content-Length required')
        size = int(self.headers['Content-Length'])
        if size < 0 or size > limit:
            raise OverflowError('body limit')
        if self.headers.get_content_type() != 'application/json':
            raise TypeError('JSON required')
        raw = self.rfile.read(size)
        if len(raw) != size:
            raise ValueError('truncated body')
        data = strict_json(raw)
        if not isinstance(data, dict):
            raise ValueError('JSON object required')
        return data

    def do_GET(self):
        self.handle_request(False)

    def do_POST(self):
        self.handle_request(True)

    def handle_request(self, post):
        try:
            p = self.principal()
            if p is None:
                self.respond(401, {'error_code': 'unauthorized'})
                return
            data = self.body() if post else {}
            result = self.dispatch(p, post, data)
            self.respond(200, result)
        except PermissionError:
            self.respond(403, {'error_code': 'forbidden'})
        except Conflict as exc:
            self.respond(409, {'error_code': str(exc)})
        except OverflowError:
            self.close_connection = True
            self.respond(413, {'error_code': 'body_too_large'})
        except TypeError:
            self.respond(415, {'error_code': 'json_only'})
        except (ValueError, KeyError, RecursionError):
            self.respond(400, {'error_code': 'invalid_request'})
        except (BrokenPipeError, ConnectionError, TimeoutError):
            self.close_connection = True
        except Exception:
            self.respond(500, {'error_code': 'internal_error'})

    @staticmethod
    def fields(data, required, optional=()):
        if set(data) - set(required) - set(optional) or not set(required) <= set(data):
            raise ValueError('missing or unknown fields; media is not accepted')

    @staticmethod
    def admin(p):
        if p.get('role') != 'admin':
            raise PermissionError()

    @staticmethod
    def scope(p, project):
        if p.get('role') != 'admin' and project not in p.get('projects', []):
            raise PermissionError()

    def dispatch(self, p, post, d):
        store = self.server.store
        path = urlsplit(self.path).path
        if not post:
            if path != '/status':
                raise ValueError('unknown route')
            query = parse_qs(urlsplit(self.path).query)
            worker = query.get('worker_id', [None])[0]
            if p.get('role') != 'admin':
                worker = p['worker_id']
            result = store.status(worker)
            if p.get('role') != 'admin':
                result['jobs'] = [j for j in result['jobs'] if j['project'] in p.get('projects', [])]
                result['gates'] = [g for g in result['gates'] if g['project'] in p.get('projects', [])]
                result['holds'] = [v for v in result['holds'] if v == p.get('device_id')]
                result['reconciliation'] = []
            return result
        if path == '/enqueue':
            self.admin(p)
            self.fields(d, ('spec', 'device_id', 'idempotency_key'), ('predecessor',))
            return store.enqueue(**d)
        if path in ('/projects/pause', '/projects/resume'):
            self.admin(p)
            self.fields(d, ('project',), ('priority',))
            return store.project(d['project'], path.endswith('/resume'), d.get('priority'))
        if path in ('/devices/hold', '/devices/unhold'):
            self.admin(p)
            self.fields(d, ('device_id',))
            return store.hold(d['device_id'], path.endswith('/hold'))
        if path == '/claim':
            self.fields(d, ('worker_id', 'device_id'))
            if p.get('role') != 'admin' and (p.get('worker_id') != d['worker_id'] or p.get('device_id') != d['device_id']):
                raise PermissionError()
            # Claim project filtering is inside the transaction (no unauthorized occupation).
            return store.claim(**d, projects=None if p.get('role') == 'admin' else p.get('projects', []))
        parts = path.strip('/').split('/')
        if len(parts) != 3 or parts[0] != 'jobs':
            raise ValueError('unknown route')
        job_id, action = parts[1:]
        j = store.get(job_id)
        self.scope(p, j['project'])
        if p.get('role') != 'admin' and (j['worker_id'] != p.get('worker_id') or j['device'] != p.get('device_id')):
            raise PermissionError()
        if action in ('authorize-submit', 'heartbeat'):
            self.fields(d, ('attempt', 'lease_id'))
            method = store.authorize_submit if action == 'authorize-submit' else store.heartbeat
            return method(job_id=job_id, **d)
        if action == 'reconcile':
            self.fields(d, ('attempt', 'lease_id', 'evidence'), ('new_attempt',))
            if d.get('new_attempt'):
                self.admin(p)
            return store.reconcile(job_id=job_id, **d)
        if action.startswith('mark-'):
            self.fields(d, ('attempt', 'lease_id'), ('prompt_id', 'artifacts', 'receipt', 'error_code', 'retryable'))
            return store.mark(job_id=job_id, state=action[5:], **d)
        raise ValueError('unknown action')


def make_server(store, principals, address=('127.0.0.1', 0)):
    if not principals or any(not isinstance(t, str) or len(t) < 16 for t in principals):
        raise ValueError('use nonempty high-entropy tokens of at least 16 characters')
    server = ThreadingHTTPServer(address, JsonHandler)
    server.daemon_threads = True
    server.store, server.principals = store, principals
    return server


class ControlClient:
    def __init__(self, base, token, ca_cert=None):
        self.http = JsonHTTP(base, token, ca_cert=ca_cert)

    def status(self, worker_id=None):
        from urllib.parse import urlencode
        return self.http.call('/status' + ('?' + urlencode({'worker_id': worker_id}) if worker_id else ''))

    def claim(self, worker_id, device_id):
        return self.http.call('/claim', {'worker_id': worker_id, 'device_id': device_id})

    def get(self, job_id):
        return next(j for j in self.status()['jobs'] if j['job_id'] == job_id)

    def authorize_submit(self, job_id, attempt, lease_id):
        return self.http.call('/jobs/' + job_id + '/authorize-submit', {'attempt': attempt, 'lease_id': lease_id})

    def heartbeat(self, job_id, attempt, lease_id):
        return self.http.call('/jobs/' + job_id + '/heartbeat', {'attempt': attempt, 'lease_id': lease_id})

    def mark(self, job_id, **data):
        state = data.pop('state')
        return self.http.call('/jobs/' + job_id + '/mark-' + state, data)

    def reconcile(self, job_id, **data):
        return self.http.call('/jobs/' + job_id + '/reconcile', data)


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument('--db', default='var/control.sqlite3')
    parser.add_argument('--host', default='127.0.0.1')
    parser.add_argument('--port', type=int, default=8765)
    parser.add_argument('--cert')
    parser.add_argument('--key')
    args = parser.parse_args()
    # Environment only: credentials never become CLI arguments or source files.
    principals = json.loads(os.environ['STUDIO_PRINCIPALS'])
    server = make_server(Store(args.db), principals, (args.host, args.port))
    if args.cert and args.key:
        context = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
        context.minimum_version = ssl.TLSVersion.TLSv1_2
        context.load_cert_chain(args.cert, args.key)
        server.socket = context.wrap_socket(server.socket, server_side=True)
    elif args.host not in ('127.0.0.1', 'localhost', '::1'):
        parser.error('public bind requires --cert and --key (or bind loopback behind TLS proxy)')
    try:
        server.serve_forever()
    finally:
        server.server_close()


if __name__ == '__main__':
    main()
