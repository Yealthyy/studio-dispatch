"""Small durable JSON and HTTP primitives, with bounded responses."""
import json
import os
import ssl
import tempfile
import urllib.error
import urllib.request
from pathlib import Path
from schemas.validator import canonical


class RemoteError(Exception):
    def __init__(self, code, status=503, retryable=True):
        super().__init__(code)
        self.code, self.status, self.retryable = code, status, retryable


def atomic_json(path, value):
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    fd, name = tempfile.mkstemp(prefix=path.name + '.', suffix='.tmp', dir=path.parent)
    try:
        with os.fdopen(fd, 'wb') as stream:
            stream.write(canonical(value))
            stream.flush()
            os.fsync(stream.fileno())
        os.replace(name, path)
    finally:
        if os.path.exists(name):
            os.unlink(name)


class _NoRedirectHandler(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, req, fp, code, msg, headers, newurl):
        raise urllib.error.HTTPError(req.full_url, code, "redirect blocked", headers, fp)


class JsonHTTP:
    def __init__(self, base, token='', timeout=10, ca_cert=None):
        self.base, self.token, self.timeout = base.rstrip('/'), token, timeout
        ca = ca_cert or os.environ.get('STUDIO_CA_CERT') or None
        self.ssl_context = ssl.create_default_context(cafile=ca) if ca else None
        self.opener = urllib.request.build_opener(
            urllib.request.ProxyHandler({}),
            _NoRedirectHandler(),
            urllib.request.HTTPSHandler(context=self.ssl_context),
        )

    def open(self, request):
        return self.opener.open(request, timeout=self.timeout)

    def call(self, path, data=None):
        body = None if data is None else canonical(data)
        headers = {'Content-Type': 'application/json'}
        if self.token:
            headers['Authorization'] = 'Bearer ' + self.token
        request = urllib.request.Request(self.base + path, data=body, headers=headers)
        try:
            with self.open(request) as response:
                raw = response.read(4 * 1024 * 1024 + 1)
                if len(raw) > 4 * 1024 * 1024:
                    raise RemoteError('response_too_large')
                return json.loads(raw)
        except urllib.error.HTTPError as exc:
            # Never propagate server text, URLs or Authorization headers to logs.
            status = exc.code
            exc.close()
            raise RemoteError('http_' + str(status), status, status >= 500) from None
        except (OSError, ValueError) as exc:
            raise RemoteError('connection_or_json_error') from None
