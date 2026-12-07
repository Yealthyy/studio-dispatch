"""Direct binary data plane, independent of JSON control plane.

Content-addressed asset ids, fsynced chunks, verified prefix recovery and atomic
rename. The receiver never trusts caller paths and never runs render code.
"""
import argparse
import hashlib
import json
import os
import threading
import urllib.error
import urllib.parse
import urllib.request
from pathlib import Path
from control.api import JsonHandler, make_server
from schemas.validator import SHA256, digest
from workers.common import atomic_json, JsonHTTP, RemoteError

CHUNK_SIZE = 1024 * 1024


class TransferError(RemoteError):
    pass


class Receiver:
    def __init__(self, root):
        self.root = Path(root).resolve()
        self.root.mkdir(parents=True, exist_ok=True)
        self.mutex = threading.RLock()

    def _paths(self, asset_id):
        if not isinstance(asset_id, str) or not SHA256.fullmatch(asset_id):
            raise ValueError('asset_id must be sha256')
        return (self.root / (asset_id + '.json'), self.root / (asset_id + '.part'), self.root / asset_id)

    def begin(self, asset_id, sha256, size):
        if asset_id != sha256 or type(size) is not int or size <= 0:
            raise ValueError('invalid asset metadata')
        with self.mutex:
            meta, part, final = self._paths(asset_id)
            if meta.exists():
                old = json.loads(meta.read_text(encoding='utf-8'))
                if old['sha256'] != sha256 or old['size'] != size:
                    raise TransferError('asset_metadata_conflict', 409, False)
            else:
                atomic_json(meta, {'sha256': sha256, 'size': size, 'chunks': []})
            return self.status(asset_id)

    def status(self, asset_id):
        with self.mutex:
            meta, part, final = self._paths(asset_id)
            m = json.loads(meta.read_text(encoding='utf-8'))
            if final.exists():
                if final.stat().st_size != m['size'] or digest(final) != m['sha256']:
                    raise TransferError('corrupt_final_asset', 409)
                return {'offset': m['size'], 'confirmed': True, 'asset_id': asset_id,
                        'sha256': m['sha256'], 'size': m['size']}
            valid, chunks = 0, []
            if part.exists():
                with part.open('r+b') as stream:
                    for chunk in m['chunks']:
                        raw = stream.read(chunk['size'])
                        if len(raw) != chunk['size'] or hashlib.sha256(raw).hexdigest() != chunk['sha256']:
                            break
                        valid += len(raw)
                        chunks.append(chunk)
                    # Bytes beyond the last durable, verified chunk never count.
                    stream.truncate(valid)
                    stream.flush()
                    os.fsync(stream.fileno())
            if chunks != m['chunks']:
                m['chunks'] = chunks
                atomic_json(meta, m)
            return {'offset': valid, 'confirmed': False, 'asset_id': asset_id,
                    'sha256': m['sha256'], 'size': m['size']}

    def chunk(self, asset_id, offset, data, chunk_hash):
        if type(offset) is not int or not isinstance(data, bytes) or not 0 < len(data) <= CHUNK_SIZE:
            raise ValueError('invalid chunk')
        if hashlib.sha256(data).hexdigest() != chunk_hash:
            raise TransferError('chunk_hash_mismatch', 409)
        with self.mutex:
            s = self.status(asset_id)
            if s['confirmed']:
                return s
            if offset != s['offset'] or offset + len(data) > s['size']:
                raise TransferError('offset_conflict', 409)
            meta, part, final = self._paths(asset_id)
            m = json.loads(meta.read_text(encoding='utf-8'))
            with part.open('ab') as stream:
                stream.write(data)
                stream.flush()
                os.fsync(stream.fileno())
            m['chunks'].append({'size': len(data), 'sha256': chunk_hash})
            atomic_json(meta, m)
            return {'offset': offset + len(data), 'confirmed': False}

    def commit(self, asset_id):
        with self.mutex:
            s = self.status(asset_id)
            meta, part, final = self._paths(asset_id)
            if not s['confirmed']:
                if s['offset'] != s['size'] or digest(part) != s['sha256']:
                    raise TransferError('asset_hash_or_length_mismatch', 409)
                os.replace(part, final)
            return {'asset_id': asset_id, 'sha256': s['sha256'], 'size': s['size'], 'confirmed': True}


class TransferHandler(JsonHandler):
    def do_PUT(self):
        try:
            if self.principal() is None:
                self.respond(401, {'error_code': 'unauthorized'})
                return
            parsed = urllib.parse.urlsplit(self.path)
            parts = parsed.path.strip('/').split('/')
            if len(parts) != 3 or parts[0] != 'assets' or parts[2] != 'chunk':
                raise ValueError('invalid chunk route')
            if self.headers.get('Transfer-Encoding') or len(self.headers.get_all('Content-Length', [])) != 1:
                raise ValueError('Content-Length required')
            if self.headers.get_content_type() != 'application/octet-stream':
                raise ValueError('binary chunk required')
            size = int(self.headers['Content-Length'])
            if not 0 < size <= CHUNK_SIZE:
                raise OverflowError()
            data = self.rfile.read(size)
            if len(data) != size:
                raise ValueError('truncated chunk')
            offset = int(urllib.parse.parse_qs(parsed.query)['offset'][0])
            result = self.server.receiver.chunk(parts[1], offset, data, self.headers.get('X-Chunk-SHA256'))
            self.respond(200, result)
        except TransferError as exc:
            self.respond(exc.status, {'error_code': exc.code})
        except (ValueError, KeyError):
            self.respond(400, {'error_code': 'invalid_chunk'})
        except OverflowError:
            self.respond(413, {'error_code': 'chunk_too_large'})
        except OSError:
            self.close_connection = True

    def dispatch(self, p, post, d):
        parts = self.path.strip('/').split('/')
        if len(parts) != 3 or parts[0] != 'assets':
            raise ValueError('unknown route')
        asset_id, action = parts[1:]
        try:
            if not post and action == 'status':
                return self.server.receiver.status(asset_id)
            if post and action == 'begin':
                self.fields(d, ('sha256', 'size'))
                return self.server.receiver.begin(asset_id, **d)
            if post and action == 'commit':
                self.fields(d, ())
                return self.server.receiver.commit(asset_id)
        except TransferError as exc:
            from control.store import Conflict
            raise Conflict(exc.code) from None
        raise ValueError('unknown transfer operation')


def make_receiver(root, token, address=('127.0.0.1', 0)):
    server = make_server(None, {token: {'role': 'transfer'}}, address)
    server.RequestHandlerClass = TransferHandler
    server.receiver = Receiver(root)
    return server


class DirectHTTP:
    def __init__(self, base, token, ca_cert=None):
        self.http = JsonHTTP(base, token, ca_cert=ca_cert)

    def begin(self, asset_id, sha256, size):
        return self.http.call('/assets/' + asset_id + '/begin', {'sha256': sha256, 'size': size})

    def chunk(self, asset_id, offset, data, chunk_hash):
        request = urllib.request.Request(self.http.base + '/assets/' + asset_id + '/chunk?offset=' + str(offset),
                                         data=data, method='PUT', headers={
                                             'Authorization': 'Bearer ' + self.http.token,
                                             'Content-Type': 'application/octet-stream',
                                             'X-Chunk-SHA256': chunk_hash})
        try:
            with self.http.open(request) as response:
                return json.loads(response.read(65536))
        except urllib.error.HTTPError as exc:
            status = exc.code
            exc.close()
            raise TransferError('chunk_http_' + str(status), status, status >= 500 or status == 409) from None
        except (OSError, ValueError):
            raise TransferError('receiver_offline_or_response_lost') from None

    def commit(self, asset_id):
        return self.http.call('/assets/' + asset_id + '/commit', {})


class TransferClient:
    def __init__(self, receiver, chunk_size=CHUNK_SIZE):
        if not 1 <= chunk_size <= CHUNK_SIZE:
            raise ValueError('invalid chunk_size')
        self.receiver, self.chunk_size = receiver, chunk_size

    def send(self, path, expected_hash=None):
        path = Path(path)
        sha = digest(path)
        if expected_hash is not None and expected_hash != sha:
            raise TransferError('local_artifact_corrupt', 409, False)
        size = path.stat().st_size
        try:
            s = self.receiver.begin(sha, sha, size)
            offset = s['offset']
            if type(offset) is not int or not 0 <= offset <= size or s['sha256'] != sha or s['size'] != size:
                raise TransferError('invalid_receiver_offset')
            with path.open('rb') as stream:
                stream.seek(offset)
                while offset < size:
                    data = stream.read(min(self.chunk_size, size - offset))
                    if not data:
                        raise TransferError('local_artifact_changed', 409, False)
                    r = self.receiver.chunk(sha, offset, data, hashlib.sha256(data).hexdigest())
                    if r.get('offset') != offset + len(data):
                        raise TransferError('receiver_offset_mismatch')
                    offset += len(data)
            receipt = self.receiver.commit(sha)
            expected = {'asset_id': sha, 'sha256': sha, 'size': size, 'confirmed': True}
            if receipt != expected:
                raise TransferError('invalid_confirmation')
            return receipt
        except TransferError:
            raise
        except (OSError, RemoteError):
            raise TransferError('receiver_offline_or_response_lost') from None


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument('--root', default='var/received')
    parser.add_argument('--host', default='127.0.0.1')
    parser.add_argument('--port', type=int, default=8766)
    parser.add_argument('--cert')
    parser.add_argument('--key')
    args = parser.parse_args()
    server = make_receiver(args.root, os.environ['STUDIO_TRANSFER_TOKEN'], (args.host, args.port))
    if args.cert and args.key:
        import ssl
        context = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
        context.load_cert_chain(args.cert, args.key)
        server.socket = context.wrap_socket(server.socket, server_side=True)
    elif args.host not in ('localhost', '127.0.0.1', '::1'):
        parser.error('public bind requires TLS or private authenticated network')
    try:
        server.serve_forever()
    finally:
        server.server_close()


if __name__ == '__main__':
    main()
