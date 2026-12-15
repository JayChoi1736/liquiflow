"""CLI bind-safety checks; never open a non-loopback interface."""
import os
import secrets
import subprocess
import tempfile
import unittest

ENGINE = os.environ.get("ENGINE_BIN", "engine/build/liquiflow-engine")
_TOKEN_DIR = tempfile.TemporaryDirectory()
TOKEN_FILE = os.path.join(_TOKEN_DIR.name, "engine.token")
with open(TOKEN_FILE, "w") as f:  # ephemeral mock token
    f.write(secrets.token_hex(32) + "\n")


def run_engine(*args):
    # TCP needs a token file (test_engine_auth.py covers its absence).
    auth = [] if args[0].startswith("unix:") else ["--auth-token-file", TOKEN_FILE]
    return subprocess.run(
        [ENGINE, "--rate", "0", "--max-actions", "2", "--listen", *args, *auth],
        capture_output=True, text=True, timeout=10,
    )


class BindSafetyTests(unittest.TestCase):
    def test_loopback_binds_without_confirmation(self):
        result = run_engine("127.0.0.1:0")
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertIn("listening on 127.0.0.1:0", result.stderr)

    def test_wildcard_refused_without_confirmation(self):
        result = run_engine("0.0.0.0:0")
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("--allow-external-bind", result.stderr)
        self.assertNotIn("listening on", result.stderr)

    def test_ipv6_wildcard_refused_without_confirmation(self):
        result = run_engine("[::]:0")
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("--allow-external-bind", result.stderr)
        self.assertNotIn("listening on", result.stderr)

    def test_explicit_confirmation_keeps_loopback_execution_safe(self):
        result = run_engine("127.0.0.1:0", "--allow-external-bind")
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertIn("listening on 127.0.0.1:0", result.stderr)

    def test_ipv6_loopback_allowed(self):
        result = run_engine("[::1]:0")
        self.assertEqual(result.returncode, 0, result.stderr)

    def test_empty_host_is_wildcard_and_refused(self):
        result = run_engine(":0")
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("--allow-external-bind", result.stderr)

    def test_ipv4_mapped_loopback_requires_confirmation(self):
        result = run_engine("[::ffff:127.0.0.1]:0")
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("--allow-external-bind", result.stderr)

    def test_unix_socket_unchanged(self):
        with tempfile.TemporaryDirectory() as directory:
            result = run_engine("unix:" + os.path.join(directory, "engine.sock"))
            self.assertEqual(result.returncode, 0, result.stderr)

    def test_stdout_unchanged(self):
        result = subprocess.run(
            [ENGINE, "--rate", "0", "--max-actions", "2"],
            capture_output=True, text=True, timeout=10,
        )
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertIn('"type":"hello"', result.stdout)

    def test_unknown_flag_is_not_confirmation(self):
        result = run_engine("0.0.0.0:0", "--allow-external-bind-typo")
        self.assertNotEqual(result.returncode, 0)
        self.assertNotIn("listening on", result.stderr)


if __name__ == "__main__":
    unittest.main()
