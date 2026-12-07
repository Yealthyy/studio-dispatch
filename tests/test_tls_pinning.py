import shutil
import ssl
import subprocess
import tempfile
import threading
import unittest
from pathlib import Path

from control.api import ControlClient, make_server
from control.store import Store
from workers.common import JsonHTTP, RemoteError
from workers.transfer import DirectHTTP


OPENSSL_BIN = shutil.which("openssl") or "E:/GIT/Git/usr/bin/openssl.exe"


def _has_openssl() -> bool:
    return Path(OPENSSL_BIN).exists()


def _generate_self_signed_cert(cert_dir: Path) -> tuple[Path, Path]:
    cert_path = cert_dir / "server.crt"
    key_path = cert_dir / "server.key"
    cfg_path = cert_dir / "openssl.cnf"
    cfg_path.write_text(
        "[req]\n"
        "distinguished_name = req_distinguished_name\n"
        "x509_extensions = v3_req\n"
        "prompt = no\n"
        "[req_distinguished_name]\n"
        "CN = 127.0.0.1\n"
        "[v3_req]\n"
        "subjectAltName = IP:127.0.0.1,DNS:localhost\n",
        encoding="utf-8",
    )
    subprocess.run(
        [
            OPENSSL_BIN,
            "req",
            "-x509",
            "-newkey",
            "rsa:2048",
            "-nodes",
            "-keyout",
            str(key_path),
            "-out",
            str(cert_path),
            "-days",
            "2",
            "-config",
            str(cfg_path),
        ],
        check=True,
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
    )
    return cert_path, key_path


@unittest.skipUnless(_has_openssl(), "openssl binary not found")
class TlsPinningTest(unittest.TestCase):
    def test_control_and_direct_http_ca_pinning(self):
        with tempfile.TemporaryDirectory() as tmp:
            tmp_path = Path(tmp)
            cert_path, key_path = _generate_self_signed_cert(tmp_path)
            store = Store(tmp_path / "control.sqlite3")
            token = "test-admin-token-0123456789abcdef"
            principals = {token: {"role": "admin"}}
            server = make_server(store, principals, ("127.0.0.1", 0))
            context = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
            context.load_cert_chain(str(cert_path), str(key_path))
            server.socket = context.wrap_socket(server.socket, server_side=True)
            port = server.server_address[1]
            thread = threading.Thread(target=server.serve_forever, daemon=True)
            thread.start()
            try:
                url = f"https://127.0.0.1:{port}"
                # Untrusted without ca_cert
                untrusted_client = ControlClient(url, token)
                with self.assertRaises(RemoteError):
                    untrusted_client.status()

                # Trusted with ca_cert
                pinned_client = ControlClient(url, token, ca_cert=str(cert_path))
                st = pinned_client.status()
                self.assertIn("gates", st)

                # DirectHTTP uses pinned ca_cert
                direct = DirectHTTP(url, token, ca_cert=str(cert_path))
                st2 = direct.http.call("/status")
                self.assertIn("gates", st2)

                # JsonHTTP directly rejects without ca_cert and accepts with ca_cert
                with self.assertRaises(RemoteError):
                    JsonHTTP(url, token).call("/status")
                st3 = JsonHTTP(url, token, ca_cert=str(cert_path)).call("/status")
                self.assertIn("gates", st3)
            finally:
                server.shutdown()
                server.server_close()


if __name__ == "__main__":
    unittest.main()
