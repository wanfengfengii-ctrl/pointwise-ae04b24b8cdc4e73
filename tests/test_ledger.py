"""Behavioral, crash-safety and concurrency tests for observation_ledger."""

from __future__ import annotations

import os
import random
import shutil
import signal
import subprocess
import sys
import tempfile
import time
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
TESTS_DIR = Path(__file__).resolve().parent
sys.path.insert(0, str(ROOT))
sys.path.insert(0, str(TESTS_DIR))

import observation_ledger as ol  # noqa: E402
import acceptance_lib as lib  # noqa: E402


def ref_summary(state, start, stop, channels, channel_count=24):
    """Reference over a flat final-state dict keyed by (channel, tick)."""
    maps = []
    present = []
    for channel in channels:
        m = {
            tick: value
            for (ch, tick), value in state.items()
            if ch == channel and start <= tick < stop and value is not None
        }
        maps.append(m)
        present.append(set(m))
    common = present[0] if present else set()
    for ticks in present[1:]:
        common &= ticks
    if not common:
        return 0, [0] * len(channels)
    return len(common), [sum(m[t] for t in common) for m in maps]


class TestCoreSemantics(unittest.TestCase):
    def setUp(self):
        self.dir = tempfile.mkdtemp(prefix="ol-unit-", dir="/tmp")
        self.store = ol.open_store(self.dir)

    def tearDown(self):
        self.store.close()
        shutil.rmtree(self.dir, ignore_errors=True)

    def test_write_count_sums_order(self):
        self.store.apply([
            (10, 0, 1), (10, 1, 2),
            (11, 0, 3), (11, 1, 4),
        ])
        self.assertEqual(self.store.summary(0, 100, [0, 1]), (2, [4, 6]))
        # Input order is preserved in sums.
        self.assertEqual(self.store.summary(0, 100, [1, 0]), (2, [6, 4]))
        # Half-open lower bound included, upper excluded.
        self.assertEqual(self.store.summary(10, 11, [0, 1]), (1, [1, 2]))
        self.assertEqual(self.store.summary(11, 12, [0, 1]), (1, [3, 4]))
        self.assertEqual(self.store.summary(10, 11, [0]), (1, [1]))
        self.assertEqual(self.store.summary(11, 11, [0, 1]), (0, [0, 0]))

    def test_zero_is_a_value_and_negatives_add(self):
        self.store.apply([(1, 0, 0), (2, 0, -7), (3, 0, 5)])
        count, sums = self.store.summary(0, 10, [0])
        self.assertEqual((count, sums), (3, [-2]))
        # A recorded zero must not be treated as missing.
        self.assertEqual(self.store.summary(1, 2, [0]), (1, [0]))

    def test_revocation_distinguishes_absence_from_zero(self):
        self.store.apply([(1, 0, 0)])
        self.assertEqual(self.store.summary(0, 10, [0]), (1, [0]))
        self.store.apply([(1, 0, None)])
        self.assertEqual(self.store.summary(0, 10, [0]), (0, [0]))
        # Revoking a never-recorded key is legal.
        self.store.apply([(99, 23, None)])
        self.assertEqual(self.store.summary(99, 100, [23]), (0, [0]))

    def test_correction_across_batches_latest_wins(self):
        self.store.apply([(5, 0, 1), (5, 1, 10)])
        self.store.apply([(5, 0, 2), (5, 1, None)])
        self.assertEqual(self.store.summary(0, 10, [0]), (1, [2]))
        self.assertEqual(self.store.summary(0, 10, [1]), (0, [0]))
        self.store.apply([(5, 1, 9)])
        self.assertEqual(self.store.summary(0, 10, [0, 1]), (1, [2, 9]))

    def test_same_batch_last_correction_wins(self):
        # Last row is a live value.
        self.store.apply([(20, 0, 1), (20, 0, 2), (20, 0, 9)])
        self.assertEqual(self.store.summary(19, 21, [0]), (1, [9]))
        # Last row revokes.
        self.store.apply([(21, 0, 1), (21, 0, 2), (21, 0, None)])
        self.assertEqual(self.store.summary(21, 22, [0]), (0, [0]))
        # Different channels in one batch all commit together.
        self.store.apply([(30, 0, 1), (30, 5, 2), (30, 23, 3)])
        self.assertEqual(self.store.summary(30, 31, [0, 5, 23]), (1, [1, 2, 3]))

    def test_empty_channel_list(self):
        self.store.apply([(1, 0, 1)])
        self.assertEqual(self.store.summary(0, 10, []), (0, []))

    def test_arbitrary_precision_integers(self):
        big = 10 ** 40 + 123
        self.store.apply([(1, 0, big), (1, 1, -big)])
        self.assertEqual(self.store.summary(0, 10, [0, 1]), (1, [big, -big]))

    def test_bad_batch_is_atomic(self):
        good = [(1, 0, 1), (2, 0, 2)]
        self.store.apply(good)
        bad = [(3, 0, 3), (-1, 0, 4)]  # invalid tick in the same batch
        with self.assertRaises(ValueError):
            self.store.apply(bad)
        # The invalid batch contributed nothing.
        self.assertEqual(self.store.summary(0, 100, [0]), (2, [3]))
        # A malformed row likewise.
        with self.assertRaises(ValueError):
            self.store.apply([(4, 0, 5), "not-a-triple"])
        self.assertEqual(self.store.summary(0, 100, [0]), (2, [3]))

    def test_parameter_validation(self):
        bad_apply = [
            [(-1, 0, 1)],
            [(0, 24, 1)],
            [(0, -1, 1)],
            [(0, 0, 1.5)],
            [(0, 0, "x")],
            [(0, 0, [1])],
            [(1, 0)],
            [(1, 0, 1, 2)],
            "not rows",
        ]
        for rows in bad_apply:
            with self.subTest(rows=rows):
                with self.assertRaises(ValueError):
                    self.store.apply(rows)

        bad_summary = [
            (-1, 10, [0]),
            (0, -1, [0]),
            (10, 5, [0]),
            ("0", 10, [0]),
            (0, 10.0, [0]),
            (0, 10, 24),
            (0, 10, [-1]),
            (0, 10, [0, 24]),
            (0, 10, [0, 0]),
            (0, 10, [0, 1, 0]),
            (0, 10, "01"),
            (0, 10, None),
            (None, 10, [0]),
        ]
        for start, stop, channels in bad_summary:
            with self.subTest(start=start, stop=stop, channels=channels):
                with self.assertRaises(ValueError):
                    self.store.summary(start, stop, channels)

    def test_reopen_preserves_state(self):
        # Same tick across two channels so the tick is common to both.
        self.store.apply([(1, 0, 11), (1, 1, 22), (1, 0, 12)])
        self.store.close()
        self.store = ol.open_store(self.dir)
        self.assertEqual(self.store.summary(0, 100, [0, 1]), (1, [12, 22]))
        self.store.close()
        # Context manager path.
        with ol.open_store(self.dir) as reopened:
            self.assertEqual(reopened.summary(0, 100, [0]), (1, [12]))
            self.assertEqual(reopened.summary(0, 100, [0, 1]), (1, [12, 22]))

    def test_double_close_is_safe(self):
        self.store.close()
        self.store.close()
        with self.assertRaises(RuntimeError):
            self.store.summary(0, 1, [0])


class TestRandomizedModel(unittest.TestCase):
    def test_random_batches_match_reference(self):
        rng = random.Random(20261211)
        directory = tempfile.mkdtemp(prefix="ol-random-", dir="/tmp")
        try:
            store = ol.open_store(directory)
            state: dict[tuple[int, int], int | None] = {}
            for _ in range(400):
                batch = []
                last = {}
                for _ in range(rng.randint(0, 14)):
                    tick = rng.randrange(0, 48)
                    channel = rng.randrange(0, 6)
                    value = None if rng.random() < 0.2 else rng.randint(-100, 100)
                    batch.append((tick, channel, value))
                    last[(channel, tick)] = value
                store.apply(batch)
                state.update(last)

            for query_index in range(600):
                start = rng.randrange(0, 48)
                stop = rng.randrange(start, 49)
                channels = rng.sample(range(6), rng.randint(1, 6))
                got = store.summary(start, stop, channels)
                expected = ref_summary(state, start, stop, channels)
                self.assertEqual(
                    got, expected,
                    msg=f"query {query_index} [{start},{stop}) {channels}: "
                         f"got {got} expected {expected}",
                )
            store.close()

            # Reopened store must answer identically.
            reopened = ol.open_store(directory)
            for _ in range(200):
                start = rng.randrange(0, 48)
                stop = rng.randrange(start, 49)
                channels = rng.sample(range(6), rng.randint(1, 6))
                self.assertEqual(
                    reopened.summary(start, stop, channels),
                    ref_summary(state, start, stop, channels),
                )
            reopened.close()
        finally:
            shutil.rmtree(directory, ignore_errors=True)


class TestCrashArtifacts(unittest.TestCase):
    """Deterministically reproduce the byte artifacts a killed writer leaves."""

    def test_uncommitted_channel_and_commit_tails_are_rolled_back(self):
        directory = tempfile.mkdtemp(prefix="ol-crash-art-", dir="/tmp")
        try:
            store = ol.open_store(directory)
            store.apply([(1, 0, 1), (2, 0, 2), (1, 1, 5)])
            committed_ch0_size = os.path.getsize(os.path.join(directory, "ch-00.log"))
            committed_commits_size = os.path.getsize(os.path.join(directory, "commits.log"))
            store.close()

            # Artifact 1: a complete but uncommitted seq=2 channel block ...
            with open(os.path.join(directory, "ch-00.log"), "ab") as handle:
                handle.write(ol._encode_channel_frame(2, [(100, 999)]))
                # Artifact 2: a partial frame (length prefix claims more).
                handle.write(b"\x10\x00\x00\x00" + b"\x00" * 8)
            # Artifact 3: a partial commit-record tail.
            with open(os.path.join(directory, "commits.log"), "ab") as handle:
                handle.write(b"PARTIAL-COMMIT-TAIL")

            recovered = ol.open_store(directory)
            try:
                # Committed seq=1 state intact; orphan seq=2 never visible.
                self.assertEqual(recovered.summary(0, 1000, [0]), (2, [3]))
                self.assertEqual(recovered.summary(0, 1000, [1]), (1, [5]))
            finally:
                recovered.close()

            # Recovery physically removed the orphan tails.
            self.assertEqual(
                os.path.getsize(os.path.join(directory, "ch-00.log")),
                committed_ch0_size,
            )
            self.assertEqual(
                os.path.getsize(os.path.join(directory, "commits.log")),
                committed_commits_size,
            )

            # The recovered writer can continue with seq=2.
            writer = ol.open_store(directory)
            writer.apply([(3, 0, 7)])
            writer.close()
            again = ol.open_store(directory)
            self.assertEqual(again.summary(0, 1000, [0]), (3, [1 + 2 + 7]))
            again.close()
        finally:
            shutil.rmtree(directory, ignore_errors=True)

    def test_invalid_arguments_do_not_create_store(self):
        directory = os.path.join(tempfile.mkdtemp(prefix="ol-bad-", dir="/tmp"), "store")
        store = ol.open_store(directory)
        with self.assertRaises(ValueError):
            store.apply([(0, 99, 1)])
        store.close()
        shutil.rmtree(os.path.dirname(directory), ignore_errors=True)


class TestSubprocessFaults(unittest.TestCase):
    def setUp(self):
        self.root = tempfile.mkdtemp(prefix="ol-subproc-", dir="/tmp")
        self.store_dir = os.path.join(self.root, "store")

    def tearDown(self):
        for proc in getattr(self, "_procs", []):
            if proc.poll() is None:
                proc.kill()
                proc.wait(timeout=10)
            log = getattr(proc, "_ol_log", None)
            if log is not None:
                try:
                    log.close()
                except OSError:
                    pass
        shutil.rmtree(self.root, ignore_errors=True)

    def _spawn_writer(self, mode: str, *extra):
        log_path = os.path.join(self.root, "writer.log")
        log = open(log_path, "wb")  # noqa: SIM115 (kept for child lifetime)
        proc = subprocess.Popen(
            lib.writer_command(mode, self.store_dir, *extra),
            stdout=log,
            stderr=subprocess.STDOUT,
        )
        self.__dict__.setdefault("_procs", []).append(proc)
        proc._ol_log = log  # type: ignore[attr-defined]
        return proc, log_path

    def test_committed_batch_survives_sigkill_and_reopens_complete(self):
        proc, log_path = self._spawn_writer("committed")
        try:
            lib.wait_for_file(os.path.join(self.store_dir, "READY"))
            # The batch is committed (apply returned and READY was written);
            # now forcefully stop the writer process.
            proc.send_signal(signal.SIGKILL)
            self.assertEqual(proc.wait(timeout=10), -signal.SIGKILL)
        finally:
            if proc.poll() is None:
                proc.kill()
                proc.wait(timeout=10)

        report = lib.run_query_cli(self.store_dir, 1000, 1005, [0, 1])
        self.assertEqual((report["count"], report["sums"]), (3, [7, -1]), report)
        single = lib.run_query_cli(self.store_dir, 1000, 1005, [0])
        self.assertEqual((single["count"], single["sums"]), (4, [49]), single)
        self.assertLessEqual(report["data_bytes_read"], lib.COLD_READ_LIMIT)
        self.assertLessEqual(report["vm_hwm_kb"], lib.COLD_RSS_LIMIT_KB)

    def test_kill_mid_stream_recovers_prefix_invariant(self):
        proc, _ = self._spawn_writer("stream", "30")
        try:
            lib.wait_for_file(os.path.join(self.store_dir, "STARTED"))
            time.sleep(0.7)
            proc.send_signal(signal.SIGKILL)
            self.assertEqual(proc.wait(timeout=10), -signal.SIGKILL)
        finally:
            if proc.poll() is None:
                proc.kill()
                proc.wait(timeout=10)

        # The reopening query process performs recovery; the visible state must
        # be a complete prefix of batches (never a partial batch).
        prefix = lib.run_query_cli(
            self.store_dir, lib.PREFIX_BASE_TICK + 1, lib.PREFIX_QUERY_STOP, [0, 1]
        )
        n = prefix["count"]
        self.assertGreaterEqual(n, 1, prefix)
        self.assertEqual(prefix["sums"][0], lib.triangular(n), prefix)
        self.assertEqual(prefix["sums"][1], lib.triangular(n), prefix)

        hot = lib.run_query_cli(
            self.store_dir, lib.HOTKEY_TICK, lib.HOTKEY_TICK + 1, [0, 1, 2, 23]
        )
        self.assertEqual(hot["count"], 1, hot)
        self.assertEqual(len(set(hot["sums"])), 1, hot)
        # Both probes recovered the same committed watermark.
        self.assertEqual(hot["sums"][0], n, hot)

    def test_concurrent_reader_processes_see_consistent_versions(self):
        proc, log_path = self._spawn_writer("stream", "10")
        observations = 0
        try:
            lib.wait_for_file(os.path.join(self.store_dir, "STARTED"))
            deadline = time.monotonic() + 6.0
            while time.monotonic() < deadline:
                hot = lib.run_query_cli(
                    self.store_dir, lib.HOTKEY_TICK, lib.HOTKEY_TICK + 1, [0, 1, 2, 23]
                )
                self.assertEqual(hot["count"], 1, hot)
                self.assertEqual(len(set(hot["sums"])), 1, hot)
                self.assertGreaterEqual(hot["sums"][0], 1, hot)

                prefix = lib.run_query_cli(
                    self.store_dir, lib.PREFIX_BASE_TICK + 1, lib.PREFIX_QUERY_STOP, [0, 1]
                )
                n = prefix["count"]
                self.assertEqual(prefix["sums"][0], lib.triangular(n), prefix)
                self.assertEqual(prefix["sums"][1], lib.triangular(n), prefix)
                observations += 1
                time.sleep(0.05)
            proc.wait(timeout=25)
        finally:
            if proc.poll() is None:
                proc.kill()
                proc.wait(timeout=10)

        self.assertGreaterEqual(observations, 6, f"only {observations} reader rounds")
        with open(log_path, "r", encoding="utf-8", errors="replace") as handle:
            output = handle.read()
        final_seq = int(output.strip().split("FINAL_SEQ=")[-1].splitlines()[0])

        # After the writer exits cleanly the final committed version is exact.
        final_prefix = lib.run_query_cli(
            self.store_dir, lib.PREFIX_BASE_TICK + 1, lib.PREFIX_QUERY_STOP,
            list(range(ol.CHANNEL_COUNT)),
        )
        self.assertEqual(final_prefix["count"], final_seq)
        self.assertEqual(final_prefix["sums"], [lib.triangular(final_seq)] * 24)
        final_hot = lib.run_query_cli(
            self.store_dir, lib.HOTKEY_TICK, lib.HOTKEY_TICK + 1,
            list(range(ol.CHANNEL_COUNT)),
        )
        self.assertEqual(final_hot["sums"], [final_seq] * 24)


if __name__ == "__main__":
    unittest.main(verbosity=2)
