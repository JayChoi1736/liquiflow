"""The ID file and the one-consumer rule, against the real engine program.

ctest runs this file (see CMakeLists.txt). ENGINE_BIN is the engine,
ENGINE_FAULTS_BIN the same program with a test clock and with a file system
that can stop or fail at one step (engine_with_faults.cpp). WORK_DIR must be
on a disk file system that the engine accepts.
"""
import concurrent.futures
import json
import os
import re
import shutil
import signal
import socket
import subprocess
import sys
import tempfile
import time
import unittest
import zlib

ENGINE = os.environ["ENGINE_BIN"]
FAULTS = os.environ["ENGINE_FAULTS_BIN"]
WORK_DIR = os.environ["WORK_DIR"]
MAX_ID = 2**53 - 1
US = 1000  # nanoseconds
STEPS = ("write", "sync_file", "rename", "sync_dir")
IDS = re.compile(rb'"(?:u|tid|aid|id_base|last_id)":(\d+)')


def line(limit, source="c5f0c91d27ab3e84"):
    head = f"v1 {limit:016d} {source}"
    return f"{head} {zlib.crc32(head.encode()):08x}\n"


def max_id(out):
    return max((int(v) for v in IDS.findall(out)), default=0)


def events(out):
    # A killed engine can leave a part of a line.
    return [json.loads(l) for l in out.splitlines(keepends=True) if l.endswith(b"\n")]


class Case(unittest.TestCase):
    def setUp(self):
        self.dir = tempfile.mkdtemp(dir=WORK_DIR)
        self.addCleanup(shutil.rmtree, self.dir, ignore_errors=True)
        self.path = os.path.join(self.dir, "ids")

    def env(self, wall=None, **faults):
        env = {k: v for k, v in os.environ.items() if not k.startswith("LF_TEST_")}
        # The rules under test do not depend on where the tests are built.
        env["LF_TEST_FS"] = "ext4"
        if wall is not None:
            env["LF_TEST_WALL_NS"] = str(wall * US)
        env.update({"LF_TEST_" + k: str(v) for k, v in faults.items()})
        return env

    def run_engine(self, *args, wall=None, id_file=True, timeout=30, **faults):
        cmd = [FAULTS, *(["--id-file", self.path] if id_file else []), *map(str, args)]
        return subprocess.run(cmd, capture_output=True, timeout=timeout, env=self.env(wall, **faults))

    def setup_file(self, mode="connect"):
        p = self.run_engine("--id-file-create", mode)
        self.assertEqual(p.returncode, 0, p.stderr)
        return p.stdout.decode().strip()

    def content(self):
        with open(self.path, "rb") as f:
            return f.read()

    def limit(self):
        got = self.content().decode()
        self.assertEqual(got, line(int(got[3:19]), got[20:36]), "damaged ID file")
        return int(got[3:19])

    def put(self, data):
        with open(self.path, "wb") as f:
            f.write(data if isinstance(data, bytes) else data.encode())

    def assert_refused(self, p, why):
        self.assertEqual((p.returncode, p.stdout), (1, b""), p.stderr)
        self.assertIn(why, p.stderr.decode())

    def short_run(self, wall=None, actions=50, **faults):
        """One engine run on stdout; returns its events."""
        p = self.run_engine("--rate", 0, "--max-actions", actions, "--seed", 7, wall=wall, **faults)
        self.assertEqual(p.returncode, 0, p.stderr)
        return p.stdout


class SetupTests(Case):
    def test_creates_a_file_for_one_use_and_starts_nothing(self):
        for mode, letter in (("kafka", "k"), ("connect", "c")):
            source = self.setup_file(mode)
            self.assertRegex(source, f"^{letter}[0-9a-f]{{15}}$")
            self.assertEqual(self.content().decode(), line(0, source))
            self.assertEqual(self.setup_file(mode), source)  # keeps a valid file
            other = self.run_engine("--id-file-create", "connect" if mode == "kafka" else "kafka")
            self.assertEqual((other.returncode, other.stdout.decode().strip()), (0, source))
            self.assertIn(b"other use", other.stderr)
            os.remove(self.path)
        self.assertNotEqual(self.setup_file(), source)

    def test_line_format(self):
        # The example of docs/spot-api-architecture.md.
        self.assertEqual(line(1798074020999999, "k5f0c91d27ab3e84"),
                         "v1 1798074020999999 k5f0c91d27ab3e84 7325323b\n")

    def test_never_replaces_a_damaged_file(self):
        self.put(line(5)[:-2])
        self.assert_refused(self.run_engine("--id-file-create", "connect"), "damaged")
        self.assertEqual(self.content().decode(), line(5)[:-2])

    def test_usage(self):
        self.assert_refused(self.run_engine("--id-file-create", "both"), "kafka or connect")
        self.assertFalse(os.path.exists(self.path))
        self.assertEqual(self.run_engine("--id-file-create", "kafka", id_file=False).returncode, 2)
        for flag in ("--id-base", "--time-base"):
            self.assertEqual(self.run_engine(flag, "1x").returncode, 2)
        late = self.run_engine("--time-base", 2**63 - 1, "--max-actions", 1, id_file=False)
        self.assertEqual((late.returncode, late.stdout), (2, b""))

    def test_setup_that_stops_or_fails_can_be_repeated(self):
        for step in STEPS:
            for fault in ({"STOP": f"{step}:before:1"}, {"STOP": f"{step}:after:1"}, {"FAIL": f"{step}:1:1"}):
                p = self.run_engine("--id-file-create", "kafka", **fault)
                self.assertNotEqual(p.returncode, 0)
                self.assertEqual(p.stdout, b"")
                source = self.setup_file("kafka")
                self.assertEqual(self.content().decode(), line(0, source))
                os.remove(self.path)

    def test_only_the_first_consumer_ever_is_told_unused(self):
        source = self.setup_file()
        hello = events(self.short_run())[0]
        self.assertEqual((hello["type"], hello["source"], hello.get("unused")), ("hello", source, True))
        self.assertNotIn("unused", events(self.short_run())[0])

    def test_file_system(self):
        source = self.setup_file()
        for name in ("ext4", "xfs", "apfs"):
            self.assertIn(source.encode(), self.short_run(FS=name))
        for name in ("ext2", "ext3", "btrfs", "overlay", "tmpfs", "nfs", "virtiofs", "fakeowner", "smbfs"):
            self.assert_refused(self.run_engine(FS=name), f"found {name}")
            self.assert_refused(self.run_engine("--id-file-create", "connect", FS=name), f"found {name}")
        self.path = os.path.join(self.dir, "missing", "ids")
        self.assert_refused(self.run_engine("--id-file-create", "connect", FS=""), "unknown file system")

    def test_real_file_system_type(self):
        # Without LF_TEST_FS and with the real program.
        def create(path):
            return subprocess.run([ENGINE, "--id-file", path, "--id-file-create", "kafka"],
                                  capture_output=True, text=True, timeout=10)
        if sys.platform == "darwin":
            want = "apfs"
        else:
            want = subprocess.run(["findmnt", "-no", "FSTYPE", "-T", self.dir],
                                  capture_output=True, text=True, timeout=10).stdout.strip()
        p = create(self.path)
        if want in ("ext4", "xfs", "apfs"):
            self.assertEqual(p.returncode, 0, p.stderr)
        else:
            self.assertIn(f"found {want}", p.stderr)
        if os.path.isdir("/dev/shm"):
            shm = tempfile.mkdtemp(dir="/dev/shm")
            self.addCleanup(shutil.rmtree, shm)
            self.assertIn("found tmpfs", create(os.path.join(shm, "ids")).stderr)


class MissingOrDamagedTests(Case):
    """Nothing replaces the limit: not the clock, not a flag, not a bad line."""

    def assert_never_starts(self, why):
        for wall in (1798074011000000, 1798079999000000):  # set back, and right
            for flags in ((), ("--id-base", 1798079999000000), ("--time-base", 1798079999000000000)):
                self.assert_refused(self.run_engine("--max-actions", 1, *flags, wall=wall), why)

    def test_missing(self):
        self.assert_never_starts("missing")
        self.assertFalse(os.path.exists(self.path))

    def test_symbolic_link(self):
        real = os.path.join(self.dir, "real")
        os.rename(self._valid(), real)
        os.symlink(real, self.path)
        self.assert_never_starts("symbolic link")

    def _valid(self):
        self.setup_file()
        return self.path

    def test_not_a_file(self):
        os.mkdir(self.path)
        self.assert_never_starts("damaged")
        os.rmdir(self.path)
        os.mkfifo(self.path)
        self.assert_never_starts("damaged")

    def test_empty(self):
        self.put("")
        self.assert_never_starts("damaged")

    def test_cut_mixed_and_edited_lines(self):
        old, new = line(1798074019999999), line(1798074020999999)
        bad = {old[:n] for n in range(len(old))}                         # cut
        bad |= {new[:n] + old[n:] for n in range(1, len(old))}           # stopped while overwriting
        bad |= {old[:n] + new[n:] for n in range(1, len(old))}
        for at in range(len(old)):                                       # one character changed
            for c in "0189afk \n":
                bad.add(old[:at] + c + old[at + 1:])
        bad |= {old + old, old + "\n", "\n" + old, old.upper(), old.replace("\n", "\r"),
                line(1798074019999999, "x5f0c91d27ab3e84"), line(MAX_ID + 1)}
        bad -= {old, new}
        for text in sorted(bad):
            self.put(text)
            p = self.run_engine("--max-actions", 1, wall=1798074011000000)
            self.assert_refused(p, "damaged")
            self.assertEqual(self.content().decode(), text)

    def test_a_lower_number_with_a_wrong_checksum(self):
        # A client has seen u 1798074019599999. Taking this number would start
        # the IDs at the clock, 1798074011000000.
        good = line(1798074019999999)
        self.put(good.replace("1798074019999999", "1798074010999999"))
        self.assert_refused(self.run_engine("--max-actions", 1, wall=1798074011000000), "damaged")

    def test_quick_restarts_then_the_file_is_lost(self):
        # The limits of quick restarts run ahead of a clock that is right, so
        # neither the clock nor an earlier limit shows what clients have seen.
        self.setup_file("connect")
        start = 1798074020000000
        self.short_run(wall=start)
        self.assertEqual(self.limit(), 1798074021000000)
        out = self.short_run(wall=start + 200000)
        trades = [e["tid"] for e in events(out) if e["type"] == "trade"]
        self.assertIn(1798074021000007, trades)
        os.remove(self.path)
        for flags in ((), ("--id-base", 1798074021000001)):
            self.assert_refused(self.run_engine("--max-actions", 50, *flags, wall=start + 500000), "missing")


class UpdateTests(Case):
    STEP = 4000

    def busy_run(self, wall, **faults):
        """About 20,000 IDs, so the limit rises at the start and then about ten times."""
        return self.run_engine("--rate", 0, "--max-actions", 60000, "--seed", 7, wall=wall,
                               ID_STEP=self.STEP, **faults)

    def assert_starts_above(self, seen, wall):
        out = self.short_run(wall=wall, ID_STEP=self.STEP)
        ids = [int(v) for v in IDS.findall(out)]
        self.assertGreater(min(ids), seen)
        return max(ids)

    def test_stop_at_every_step(self):
        wall = 1798074020000000
        points = [(s, w) for s in STEPS for w in ("before", "after")] + [("write", "partly")]
        for step, when in points:
            for update in (1, 2, 5):  # update 1 is the one at the start
                with self.subTest(step=step, when=when, update=update):
                    self.setup_file()
                    seen = max_id(self.short_run(wall=wall, ID_STEP=self.STEP))
                    before = self.content()
                    p = self.busy_run(wall + 5000000, STOP=f"{step}:{when}:{update}")
                    self.assertEqual(p.returncode, -signal.SIGKILL, p.stderr)
                    if update == 1:
                        self.assertEqual(p.stdout, b"")
                    seen = max(seen, max_id(p.stdout))
                    self.assertLessEqual(seen, self.limit())

                    # What the disk can hold after a power loss at this point:
                    # what a process sees now, and the line of the update
                    # before while the directory is not synced.
                    states = [self.content()]
                    if (step, when) in (("rename", "after"), ("sync_dir", "before")):
                        last = int(states[0][3:19]) - (self.STEP if update > 1 else 0)
                        states.append(before if update == 1 else line(last, states[0][20:36].decode()).encode())
                    for state in states:
                        self.put(state)
                        with open(self.path + ".tmp", "w") as f:
                            f.write(line(1)[:20])  # left by the stop; never read
                        # Engine and consumer restart, one hour back.
                        self.assert_starts_above(seen, wall - 3600000000)
                    os.remove(self.path)

    def test_every_step_fails_at_the_start(self):
        self.setup_file()
        self.short_run(ID_STEP=self.STEP)
        for step in STEPS:
            p = self.busy_run(None, FAIL=f"{step}:1:1")
            self.assert_refused(p, "cannot be stored")

    def test_a_failed_step_is_repeated_after_a_second(self):
        runs = []
        for step in STEPS:  # side by side, because each one takes seconds
            self.path = os.path.join(self.dir, step)
            self.setup_file()
            self.short_run(ID_STEP=self.STEP)
            # About 1,000 IDs per second; the limit has 2,000 left at the failure.
            runs.append((self.path, subprocess.Popen(
                [FAULTS, "--id-file", self.path, "--rate", "3000", "--max-actions", "10500", "--seed", "7"],
                stdout=subprocess.PIPE, stderr=subprocess.PIPE,
                env=self.env(ID_STEP=self.STEP, FAIL=f"{step}:2:2"))))
        with concurrent.futures.ThreadPoolExecutor(len(runs)) as pool:
            outputs = list(pool.map(lambda run: run[1].communicate(timeout=60), runs))
        for (self.path, p), (out, err) in zip(runs, outputs):
            with self.subTest(step=os.path.basename(self.path)):
                self.assertEqual(p.returncode, 0, err)
                self.assertEqual(err.count(b"not stored"), 1, err)
                first = events(out)[0]["id_base"]
                self.assertEqual(self.limit(), first + 2 * self.STEP)
                self.assertGreater(max_id(out), first + self.STEP / 2)
                self.assertLess(max_id(out), self.limit())

    def test_exits_before_an_action_could_pass_the_old_limit(self):
        for step in STEPS:
            with self.subTest(step=step):
                self.setup_file()
                self.short_run(ID_STEP=self.STEP)
                p = self.busy_run(None, FAIL=f"{step}:2:999")
                self.assertEqual(p.returncode, 1)
                self.assertIn(b"could pass the confirmed ID limit", p.stderr)
                self.assertNotIn(b'"type":"heartbeat"', p.stdout[-300:])
                confirmed = events(p.stdout)[0]["id_base"] + self.STEP
                self.assertLessEqual(max_id(p.stdout), confirmed)
                self.assertGreater(max_id(p.stdout), confirmed - self.STEP / 2)
                self.assert_starts_above(max_id(p.stdout), 1)
                os.remove(self.path)

    def test_clock_set_back(self):
        self.setup_file()
        seen = max_id(self.short_run(wall=1798074011526000))
        out = self.short_run(wall=1798070418128000)
        self.assertEqual(events(out)[0]["id_base"], 1798074012526001)
        self.assertGreater(1798074012526001, seen)

    def test_largest_id(self):
        # The clock is in the year 2256.
        self.setup_file()
        self.short_run(wall=MAX_ID - 1000000)
        self.assert_refused(self.run_engine("--max-actions", 1, wall=1), "largest ID")
        os.remove(self.path)
        self.setup_file()
        self.assert_refused(self.run_engine("--max-actions", 1, wall=MAX_ID), "largest ID")
        self.assert_refused(self.run_engine("--max-actions", 1, "--id-base", 2**62, wall=1), "largest ID")
        # Reached while it runs: the action is finished, and nothing wraps.
        p = self.busy_run(MAX_ID - 10000)
        self.assertEqual(p.returncode, 1)
        self.assertIn(b"largest ID", p.stderr)
        self.assertLessEqual(max_id(p.stdout), MAX_ID)
        self.assertEqual(events(p.stdout)[-1]["type"], "level")

    def test_flags_only_raise(self):
        def bases(*flags, wall):
            p = self.run_engine("--max-actions", 1, "--rate", 0, *flags, wall=wall)
            hello = json.loads(p.stdout.splitlines()[0])
            return hello["id_base"], hello["ts"]
        self.setup_file("kafka")
        self.assertEqual(bases("--id-base", 1798074018128007, wall=1798074018000000)[0], 1798074018128007)
        self.assertEqual(self.limit(), 1798074019128007)
        self.assertEqual(bases("--id-base", 1798074018128007, wall=1798074018000000)[0], 1798074019128008)
        base, ts = bases("--id-base", 5, "--time-base", 1798074030000000123, wall=1798074025000000)
        self.assertEqual(base, 1798074025000000)
        self.assertGreaterEqual(ts, 1798074030000000123)
        base, ts = bases("--time-base", 5, wall=1798074035000000)
        self.assertGreaterEqual(ts, 1798074035000000 * US)

    def test_without_a_file_ids_start_at_the_clock(self):
        p = self.run_engine("--max-actions", 1, "--rate", 0, wall=1798074011526000, id_file=False)
        hello = events(p.stdout)[0]
        self.assertEqual((hello["id_base"], hello["last_id"]), (1798074011526000, 1798074011526000))
        self.assertNotIn("source", hello)
        self.assertNotIn("unused", hello)


class ConsumerTests(Case):
    """An engine that listens on a Unix socket."""

    def setUp(self):
        super().setUp()
        self.sockets = tempfile.mkdtemp()  # short enough for a socket path
        self.addCleanup(shutil.rmtree, self.sockets, ignore_errors=True)
        self.socket_path = os.path.join(self.sockets, "s")
        self.logs = 0

    def start(self, *args, wait=True, **faults):
        self.logs += 1
        log = open(os.path.join(self.dir, f"log{self.logs}"), "w+b")
        self.addCleanup(log.close)
        p = subprocess.Popen([FAULTS, "--id-file", self.path, "--listen", "unix:" + self.socket_path,
                              *map(str, args)], stderr=log, env=self.env(**faults))
        p.log = log
        self.addCleanup(self.stop, p)
        if wait:
            self.wait_log(p, "listening on")
        return p

    def stop(self, p):
        if p.poll() is None:
            p.terminate()
            p.wait(10)

    def wait_log(self, p, text):
        deadline = time.monotonic() + 10
        while time.monotonic() < deadline:
            p.log.seek(0)
            got = p.log.read().decode()
            if text in got:
                return got
            time.sleep(0.01)
        self.fail(f"{text!r} not in log: {got}")

    def connect(self):
        s = socket.socket(socket.AF_UNIX)
        self.addCleanup(s.close)
        s.settimeout(10)
        s.connect(self.socket_path)
        return s

    def hello(self, s):
        """The first event, or None if the engine closes the connection."""
        with s.makefile("rb") as r:
            got = r.readline()
        return json.loads(got) if got else None

    def events_for(self, s, seconds):
        """The events that arrive in this time. It ends on time even if the bytes never stop."""
        deadline = time.monotonic() + seconds
        rest = b""
        while (left := deadline - time.monotonic()) > 0:
            s.settimeout(left)
            try:
                got = s.recv(1 << 16)
            except socket.timeout:
                return
            if not got:
                return
            *lines, rest = (rest + got).split(b"\n")
            yield from map(json.loads, lines)

    def closed_reader(self, s):
        s.shutdown(socket.SHUT_RDWR)
        s.close()

    def test_connect_source_serves_one_consumer_at_a_time(self):
        source = self.setup_file("connect")
        p = self.start("--rate", 200)
        first = self.connect()
        hello = self.hello(first)
        self.assertEqual((hello["source"], hello["unused"], hello["snapshot"]), (source, True, True))
        for _ in range(2):
            self.assertIsNone(self.hello(self.connect()))
        self.wait_log(p, "another consumer is connected")
        with first.makefile("rb") as r:  # the first one is not disturbed
            seqs = [e["seq"] for e in (json.loads(r.readline()) for _ in range(100)) if not e.get("snapshot")]
        self.assertEqual(seqs, list(range(seqs[0], seqs[0] + len(seqs))))
        self.closed_reader(first)
        again = self.hello(self.connect())
        self.assertEqual(again["run"], hello["run"])
        self.assertNotIn("unused", again)
        self.assertGreaterEqual(again["last_id"], hello["last_id"])

    def test_next_consumer_waits_until_the_last_one_has_closed(self):
        # The engine ends a consumer that is too slow. Its gateway may still
        # answer clients until it notices.
        self.setup_file("connect")
        p = self.start("--rate", 0, "--max-backlog-mb", 1)
        slow = self.connect()
        self.wait_log(p, "no other client is served until it closes its side")
        for _ in range(3):
            self.assertIsNone(self.hello(self.connect()))
        slow.settimeout(10)
        while slow.recv(1 << 20):  # everything that was sent, then the end
            pass
        self.assertIsNone(self.hello(self.connect()))
        slow.close()
        self.assertIsNotNone(self.hello(self.connect()))

    def test_each_closed_consumer_makes_room_for_the_next(self):
        # They close while the engine sends. How it notices that differs
        # between systems.
        self.setup_file("connect")
        self.start("--rate", 0)
        for i in range(150):
            deadline = time.monotonic() + 5
            while not self.read_some(1 + i * 7919 % 400000):
                self.assertLess(time.monotonic(), deadline, f"consumer {i} is not served")
                time.sleep(0.01)

    def read_some(self, size):
        with socket.socket(socket.AF_UNIX) as s:
            s.settimeout(10)
            s.connect(self.socket_path)
            got = 0
            try:
                while got < size and (n := len(s.recv(1 << 16))):
                    got += n
            except ConnectionResetError:
                pass
            return got

    def test_kafka_source_serves_several_consumers(self):
        self.setup_file("kafka")
        self.start("--rate", 200)
        a, b = self.connect(), self.connect()
        self.assertTrue(self.hello(a)["unused"])
        self.assertNotIn("unused", self.hello(b))

    def test_limit_is_stored_before_the_first_consumer_gets_an_event(self):
        for step in STEPS:
            with self.subTest(step=step):
                self.setup_file("connect")
                p = self.start("--rate", 200, FAIL=f"{step}:1:1")
                time.sleep(0.2)
                self.assertEqual(self.limit(), 0)  # nobody has got an ID yet
                self.assertIsNone(self.hello(self.connect()))
                self.wait_log(p, "not stored")
                hello = self.hello(self.connect())
                self.assertTrue(hello["unused"])  # still true: the other one got nothing
                self.assertGreater(self.limit(), hello["last_id"])
                self.stop(p)
                os.remove(self.path)

    def test_second_engine_does_not_touch_the_first(self):
        self.setup_file("kafka")
        self.start("--rate", 200)
        inode = os.stat(self.socket_path).st_ino
        for args in (("--listen", "unix:" + self.socket_path), ()):
            self.assert_refused(self.run_engine("--max-actions", 1, *args), "another engine uses this ID file")
        self.assertEqual(os.stat(self.socket_path).st_ino, inode)
        self.assertEqual(self.hello(self.connect())["type"], "hello")
        os.remove(self.path)  # the engine still runs: a setup now would make a second source
        self.assert_refused(self.run_engine("--id-file-create", "kafka"), "another engine uses this ID file")

    def test_the_lock_ends_with_the_process(self):
        self.setup_file("kafka")
        p = self.start("--rate", 200)
        p.kill()
        p.wait(10)
        self.start("--rate", 200)
        self.assertEqual(self.hello(self.connect())["type"], "hello")

    def test_quiet_market_sends_heartbeats(self):
        self.setup_file("kafka")
        self.start("--rate", "0.001")
        s = self.connect()
        with s.makefile("rb") as r:
            live = [e for e in (json.loads(r.readline()) for _ in range(25)) if not e.get("snapshot")]
        beats = live[-10:]
        self.assertEqual({e["type"] for e in beats}, {"heartbeat"})
        self.assertEqual(sorted(beats[0]), ["seq", "ts", "type"])
        self.assertEqual([e["seq"] for e in beats], list(range(beats[0]["seq"], beats[0]["seq"] + 10)))
        gaps = [(b["ts"] - a["ts"]) / 1e6 for a, b in zip(beats, beats[1:])]
        self.assertGreaterEqual(min(gaps), 99)
        self.assertLess(sorted(gaps)[len(gaps) // 2], 200)

    def test_mixed_live_stream_has_contiguous_seq(self):
        self.setup_file("kafka")
        # 8 actions a second leave room for the 100 ms heartbeat between most of them.
        self.start("--rate", 8, "--seed", 7)
        s = self.connect()
        wanted = {"order", "trade", "level", "heartbeat"}
        snapshot, live = [], []
        for e in self.events_for(s, 30):
            (live if live or "snapshot" not in e else snapshot).append(e)
            if len(live) >= 100 and wanted <= {e["type"] for e in live}:
                break
        missing = wanted - {e["type"] for e in live}
        self.assertFalse(missing, f"no live event of type {sorted(missing)} in {len(live)} events")
        self.assertGreaterEqual(len(live), 100, "too few live events")
        self.assertEqual(snapshot[0]["type"], "hello")
        self.assertEqual([e for e in live if "snapshot" in e], [])
        for before, after in zip(live, live[1:]):
            self.assertEqual(after["seq"], before["seq"] + 1,
                             f"{before['type']} seq {before['seq']}, then {after['type']} seq {after['seq']}")


if __name__ == "__main__":
    unittest.main()
