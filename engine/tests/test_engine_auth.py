"""Engine TCP authentication against the real engine (and gateway, if built).

Tokens are ephemeral mock values generated per run; nothing here reads or
needs a real secret.
"""
import json
import os
import secrets
import signal
import socket
import subprocess
import tempfile
import time
import unittest
import urllib.error
import urllib.request

ENGINE = os.environ.get("ENGINE_BIN", "engine/build/liquiflow-engine")
GATEWAY = os.environ.get("GATEWAY_BIN", "bin/liquiflow")


def free_port():
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


def mock_token():
    return "mock-" + secrets.token_hex(24)


class Proc:
    """A background process whose stderr is collected in a file."""

    def __init__(self, args, workdir):
        self.log_path = os.path.join(workdir, f"{os.path.basename(args[0])}-{secrets.token_hex(4)}.log")
        self.log = open(self.log_path, "w+")
        self.proc = subprocess.Popen(args, stdout=subprocess.DEVNULL, stderr=self.log)

    def stderr(self):
        self.log.flush()
        with open(self.log_path) as f:
            return f.read()

    def wait_for(self, text, timeout=5):
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            if text in self.stderr():
                return
            if self.proc.poll() is not None:
                break
            time.sleep(0.02)
        raise AssertionError(f"{text!r} not in log:\n{self.stderr()}")

    def stop(self):
        if self.proc.poll() is None:
            self.proc.send_signal(signal.SIGTERM)
            try:
                self.proc.wait(5)
            except subprocess.TimeoutExpired:
                self.proc.kill()
                self.proc.wait()
        self.log.close()


class EngineFixture(unittest.TestCase):
    """Runs an engine on loopback TCP with a fresh mock token per test."""

    def setUp(self):
        self.dir = tempfile.TemporaryDirectory()
        self.addCleanup(self.dir.cleanup)
        self.token = mock_token()
        self.token_file = self.write_tokens(self.token)
        self.port = free_port()
        self.engine = self.start(ENGINE, "--rate", "200", "--seed", "7",
                                 "--listen", f"127.0.0.1:{self.port}",
                                 "--auth-token-file", self.token_file)
        self.engine.wait_for("listening on")

    def write_tokens(self, *tokens, name="engine.token"):
        path = os.path.join(self.dir.name, name)
        with open(path + ".tmp", "w") as f:
            f.write("# mock tokens for tests\n" + "".join(t + "\n" for t in tokens))
        os.replace(path + ".tmp", path)  # atomic, as an operator should rotate
        return path

    def start(self, *args):
        p = Proc(list(args), self.dir.name)
        self.addCleanup(p.stop)
        return p

    def connect(self):
        s = socket.create_connection(("127.0.0.1", self.port), timeout=10)
        self.addCleanup(s.close)
        return s, s.makefile("rb")


class EngineAuthTests(EngineFixture):
    def test_valid_token_gets_snapshot_then_live_events(self):
        s, r = self.connect()
        s.sendall(f"AUTH {self.token}\n".encode())
        hello = json.loads(r.readline())
        self.assertEqual(hello["type"], "hello")
        events = [json.loads(r.readline()) for _ in range(20)]
        self.assertTrue(any(e.get("snapshot") for e in events))
        self.assertTrue(any(not e.get("snapshot") for e in events), "no live events after snapshot")
        self.engine.wait_for("authenticated")

    def test_nothing_is_sent_before_authentication(self):
        s, r = self.connect()
        s.settimeout(0.5)
        with self.assertRaises(socket.timeout):
            s.recv(1)  # the engine is producing 200 actions/s meanwhile
        s.settimeout(10)
        s.sendall(f"AUTH {self.token}\r\n".encode())
        # The first byte after authenticating is the hello, not buffered events.
        self.assertEqual(json.loads(r.readline())["type"], "hello")

    def assert_rejected(self, payload, reply, log_reason):
        s, r = self.connect()
        if payload:
            s.sendall(payload)
        lines = r.readlines()  # until the engine closes the connection
        self.assertEqual([json.loads(l) for l in lines], [{"type": "error", "error": reply}])
        self.engine.wait_for(log_reason)
        return self.engine.stderr()

    def test_wrong_token_rejected_before_any_event(self):
        wrong = mock_token()
        log = self.assert_rejected(f"AUTH {wrong}\n".encode(), "authentication failed",
                                   "disconnected: authentication failed: invalid token")
        self.assertNotIn(wrong, log)
        self.assertNotIn(self.token, log)

    def test_token_prefix_rejected(self):
        self.assert_rejected(f"AUTH {self.token[:-1]}\n".encode(), "authentication failed",
                             "authentication failed: invalid token")

    def test_empty_token_rejected(self):
        self.assert_rejected(b"AUTH \n", "authentication failed", "authentication failed: missing token")

    def test_malformed_handshake_rejected(self):
        self.assert_rejected(self.token.encode() + b"\n", "authentication failed",
                             "authentication failed: malformed handshake")

    def test_oversized_handshake_rejected(self):
        self.assert_rejected(b"A" * 4096, "authentication failed",
                             "authentication failed: handshake line too long")

    def test_missing_handshake_times_out(self):
        start = time.monotonic()
        self.assert_rejected(None, "authentication timeout",
                             "authentication failed: no AUTH line within the timeout")
        self.assertGreaterEqual(time.monotonic() - start, 4.5)

    def test_close_before_handshake_is_logged(self):
        socket.create_connection(("127.0.0.1", self.port), timeout=10).close()
        self.engine.wait_for("authentication failed: closed before AUTH line")

    def test_rotation_without_restart(self):
        old_conn, old_r = self.connect()
        old_conn.sendall(f"AUTH {self.token}\n".encode())
        self.assertEqual(json.loads(old_r.readline())["type"], "hello")

        new = mock_token()
        self.write_tokens(self.token, new)  # 1. add the new token
        s, r = self.connect()
        s.sendall(f"AUTH {new}\n".encode())  # 2. clients switch
        self.assertEqual(json.loads(r.readline())["type"], "hello")

        self.write_tokens(new)  # 3. retire the old token
        self.assert_rejected(f"AUTH {self.token}\n".encode(), "authentication failed",
                             "authentication failed: invalid token")
        # Connections authenticated earlier are not cut off by rotation.
        for _ in range(50):
            self.assertIn("seq", json.loads(old_r.readline()))

    def test_unusable_token_file_fails_closed(self):
        os.remove(self.token_file)
        self.assert_rejected(f"AUTH {self.token}\n".encode(), "authentication failed",
                             "authentication failed: token file unusable")
        self.assertIn("unusable: cannot read", self.engine.stderr())


class EngineAuthConfigTests(unittest.TestCase):
    def run_engine(self, *args):
        return subprocess.run([ENGINE, "--rate", "0", "--max-actions", "2", *args],
                              capture_output=True, text=True, timeout=10)

    def test_tcp_listen_requires_token_file(self):
        result = self.run_engine("--listen", "127.0.0.1:0")
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("requires --auth-token-file", result.stderr)
        self.assertNotIn("listening on", result.stderr)

    def test_invalid_token_file_refused_at_startup(self):
        with tempfile.TemporaryDirectory() as d:
            path = os.path.join(d, "engine.token")
            for content, why in [("", "no token"), ("weak-mock\n", "line 1"),
                                 ("# only comment\n", "no token")]:
                with open(path, "w") as f:
                    f.write(content)
                result = self.run_engine("--listen", "127.0.0.1:0", "--auth-token-file", path)
                self.assertNotEqual(result.returncode, 0, content)
                self.assertIn(why, result.stderr)
                self.assertNotIn("weak-mock", result.stderr)
            result = self.run_engine("--listen", "127.0.0.1:0", "--auth-token-file", os.path.join(d, "missing"))
            self.assertNotEqual(result.returncode, 0)
            self.assertIn("cannot read", result.stderr)

    def test_unthrottled_engine_reads_handshake(self):
        # --rate 0 never polls; the handshake must still be read.
        with tempfile.TemporaryDirectory() as d:
            token = mock_token()
            path = os.path.join(d, "engine.token")
            with open(path, "w") as f:
                f.write(token + "\n")
            port = free_port()
            p = Proc([ENGINE, "--rate", "0", "--listen", f"127.0.0.1:{port}", "--auth-token-file", path], d)
            self.addCleanup(p.stop)
            p.wait_for("listening on")
            s = socket.create_connection(("127.0.0.1", port), timeout=10)
            self.addCleanup(s.close)
            s.sendall(f"AUTH {token}\n".encode())
            r = s.makefile("rb")
            self.addCleanup(r.close)
            self.assertEqual(json.loads(r.readline())["type"], "hello")

    def test_unix_socket_needs_no_token(self):
        with tempfile.TemporaryDirectory() as d:
            sock_path = os.path.join(d, "engine.sock")
            p = Proc([ENGINE, "--rate", "200", "--listen", "unix:" + sock_path], d)
            self.addCleanup(p.stop)
            p.wait_for("listening on")
            s = socket.socket(socket.AF_UNIX)
            self.addCleanup(s.close)
            s.settimeout(10)
            s.connect(sock_path)
            self.assertEqual(json.loads(s.makefile("rb").readline())["type"], "hello")

    def test_unix_socket_rejects_token_file(self):
        with tempfile.TemporaryDirectory() as d:
            path = os.path.join(d, "engine.token")
            with open(path, "w") as f:
                f.write(mock_token() + "\n")
            result = self.run_engine("--listen", "unix:" + os.path.join(d, "s"), "--auth-token-file", path)
            self.assertNotEqual(result.returncode, 0)
            self.assertIn("applies to TCP only", result.stderr)

    def test_token_file_without_listen_rejected(self):
        result = self.run_engine("--auth-token-file", "/nonexistent")
        self.assertEqual(result.returncode, 2)
        self.assertIn("needs --listen", result.stderr)


@unittest.skipUnless(os.access(GATEWAY, os.X_OK), "gateway binary not built")
class GatewayAuthTests(EngineFixture):
    """The gateway (same feed.Remote client as lfbridge) against the engine."""

    def gateway(self, token_file):
        http = free_port()
        args = [GATEWAY, "-addr", f"127.0.0.1:{http}", "-connect", f"127.0.0.1:{self.port}"]
        if token_file:
            args += ["-engine-token-file", token_file]
        return self.start(*args), f"http://127.0.0.1:{http}/healthz"

    def health(self, url):
        """Returns (status, body) of /healthz; body is {} when unreachable."""
        try:
            with urllib.request.urlopen(url, timeout=2) as resp:
                return resp.status, json.load(resp)
        except urllib.error.HTTPError as e:
            return e.code, json.load(e)
        except OSError:
            return None, {}

    def healthz(self, url):
        return self.health(url)[0]

    def wait_status(self, url, want, timeout=8):
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            if self.healthz(url) == want:
                return
            time.sleep(0.05)
        self.fail(f"{url} never returned {want}")

    def test_gateway_with_token_serves(self):
        gw, url = self.gateway(self.token_file)
        self.wait_status(url, 200)
        gw.wait_for('msg="feed ready"')
        self.assertNotIn(self.token, gw.stderr())

    def test_gateway_with_wrong_token_stays_unavailable(self):
        wrong_token = mock_token()
        wrong = self.write_tokens(wrong_token, name="wrong.token")
        gw, url = self.gateway(wrong)
        gw.wait_for("err_kind=auth")
        gw.wait_for("attempt=2 ")  # a second refusal: retried, still not a connection
        log = gw.stderr()
        self.assertIn('level=ERROR msg="feed retrying"', log)
        self.assertIn('err="engine rejected the connection: authentication failed"', log)
        self.assertNotIn("feed connected", log)
        self.assertNotIn("feed disconnected", log)
        self.assertNotIn(wrong_token, log)
        self.assertNotIn(self.token, log)
        status, body = self.health(url)
        self.assertEqual(status, 503)
        self.assertEqual((body["engine_ready"], body["feed_disconnects"], body["feed_reconnects"]), (False, 0, 0))
        self.engine.wait_for("authentication failed: invalid token")
        self.assertNotIn(wrong_token, self.engine.stderr())

    def test_gateway_without_token_is_timed_out(self):
        gw, url = self.gateway(None)
        gw.wait_for('err="engine rejected the connection: authentication timeout"', timeout=8)
        self.assertIn("err_kind=auth", gw.stderr())
        self.assertEqual(self.healthz(url), 503)

    def test_gateway_picks_up_rotated_token_on_reconnect(self):
        client_token = mock_token()
        client_file = self.write_tokens(client_token, name="client.token")  # not accepted yet
        gw, url = self.gateway(client_file)
        gw.wait_for("err_kind=auth")
        self.write_tokens(self.token, client_token)  # engine accepts it now, no restart
        self.wait_status(url, 200)
        # Refusals before the first ready are neither disconnects nor reconnects.
        _, body = self.health(url)
        self.assertEqual((body["feed_disconnects"], body["feed_reconnects"]), (0, 0))
        self.assertNotIn(client_token, gw.stderr())

    def test_gateway_recovers_when_its_own_token_file_is_fixed(self):
        wrong_token = mock_token()
        gw_file = self.write_tokens(wrong_token, name="gateway.token")
        gw, url = self.gateway(gw_file)
        gw.wait_for("err_kind=auth")
        gw.wait_for("attempt=2 ")  # refused twice: retrying, not connected
        status, body = self.health(url)
        self.assertEqual(status, 503)
        self.assertEqual((body["engine_ready"], body["feed_disconnects"], body["feed_reconnects"]), (False, 0, 0))

        # The operator edits the gateway's token file in place; nothing restarts.
        with open(gw_file, "w") as f:
            f.write(self.token + "\n")
        self.wait_status(url, 200, timeout=12)
        self.assertIsNone(gw.proc.poll(), "gateway exited")
        gw.wait_for('msg="feed ready"')

        status, body = self.health(url)
        self.assertEqual(status, 200)
        # The refusals were never connections, so the first ready is neither.
        self.assertEqual((body["engine_ready"], body["feed_disconnects"], body["feed_reconnects"]), (True, 0, 0))
        log = gw.stderr()
        self.assertEqual(log.count('msg="feed connected"'), 1, log)
        self.assertNotIn("feed disconnected", log)
        for token in (wrong_token, self.token):
            self.assertNotIn(token, log)
            self.assertNotIn(token, self.engine.stderr())


if __name__ == "__main__":
    unittest.main()
