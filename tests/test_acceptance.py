"""Full acceptance-shape load and the cold-query resource gates.

Load shape: 24 channels, 2,000,000-tick domain, 100,000 apply rows,
1,000 range queries.  The designated cold query uses three low-frequency
channels over a span of 2,000,000 with <= 128 common complete ticks; it
runs in a fresh query process and must read <= 4 MiB of store data and stay
within 96 MiB peak RSS.
"""

from __future__ import annotations

import json
import os
import shutil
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


class AcceptanceLoadTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        cls.rows = lib.build_rows()
        cls.batches = lib.chunk_rows(cls.rows)
        cls.queries = lib.make_queries()
        cls.reference_batched = lib.ReferenceModel(cls.batches)
        cls.cold_expected = cls.reference_batched.summary(
            lib.COLD_START, lib.COLD_STOP, list(lib.LOW_CHANNELS)
        )

    def _assert_cold_metrics(self, directory: str, expected) -> dict:
        report = lib.run_query_cli(
            directory, lib.COLD_START, lib.COLD_STOP, list(lib.LOW_CHANNELS)
        )
        self.assertEqual(
            (report["count"], report["sums"]), expected,
            f"cold query mismatch: {report}",
        )
        self.assertLessEqual(
            report["count"], lib.MAX_COMMON_TICKS,
            f"cold common ticks {report['count']} > {lib.MAX_COMMON_TICKS}",
        )
        data_bytes = report["data_bytes_read"]
        hwm_kb = report.get("vm_hwm_kb", -1)
        rusage_kb = report.get("rusage_maxrss_kb", report.get("rss_kb", -1))
        print(
            f"\n[cold] count={report['count']} sums={report['sums']} "
            f"data_read={data_bytes} B ({data_bytes / lib.MI_BYTES:.3f} MiB) "
            f"rchar_delta={report['rchar_delta']} "
            f"vmhwm={hwm_kb / 1024:.1f} MiB rusage_maxrss={rusage_kb / 1024:.1f} MiB"
        )
        self.assertIsNotNone(data_bytes)
        self.assertLessEqual(
            data_bytes, lib.COLD_READ_LIMIT,
            f"cold query read {data_bytes} bytes > {lib.COLD_READ_LIMIT}",
        )
        self.assertLessEqual(
            report["rchar_delta"], lib.COLD_READ_LIMIT,
            f"whole-process read syscall bytes {report['rchar_delta']} > 4 MiB",
        )
        # True query-process peak RSS (/proc VmHWM, independent of fork
        # inheritance quirks).
        self.assertGreater(hwm_kb, 0)
        self.assertLessEqual(
            hwm_kb, lib.COLD_RSS_LIMIT_KB,
            f"cold query VmHWM {hwm_kb} KB > {lib.COLD_RSS_LIMIT_KB} KB",
        )
        # Even the inherited-accounting rusage view stays under the gate in
        # this harness (our workload parent is itself small).
        self.assertLessEqual(
            rusage_kb, lib.COLD_RSS_LIMIT_KB,
            f"cold query rusage maxrss {rusage_kb} KB > {lib.COLD_RSS_LIMIT_KB} KB",
        )

        # Independent external measurement of the whole query process via
        # /proc sampling (grader-style): total read-syscall bytes from process
        # birth (interpreter + data files) and true peak RSS.
        cmd = lib.cold_query_command(
            directory, lib.COLD_START, lib.COLD_STOP, list(lib.LOW_CHANNELS)
        )
        rc, out, err, io_stats, sampled_hwm_kb = lib.measure_process(cmd)
        self.assertEqual(rc, 0, f"external cold measurement failed: {err}")
        external = json.loads(out.strip().splitlines()[-1])
        self.assertEqual((external["count"], external["sums"]), expected)
        whole_rchar = io_stats.get("rchar", 0)
        print(
            f"\n[cold-external] whole-process rchar={whole_rchar} B "
            f"({whole_rchar / lib.MI_BYTES:.3f} MiB); "
            f"sampled VmHWM={sampled_hwm_kb} KB ({sampled_hwm_kb / 1024:.1f} MiB)"
        )
        self.assertLessEqual(
            whole_rchar, lib.COLD_READ_LIMIT,
            f"whole-process read bytes {whole_rchar} > {lib.COLD_READ_LIMIT}",
        )
        self.assertLessEqual(
            sampled_hwm_kb, lib.COLD_RSS_LIMIT_KB,
            f"externally sampled VmHWM {sampled_hwm_kb} KB > {lib.COLD_RSS_LIMIT_KB} KB",
        )
        return report

    def test_batched_load_100k_rows_1000_queries_and_cold_gate(self):
        directory = tempfile.mkdtemp(prefix="ol-accept-batched-", dir="/tmp")
        try:
            store = ol.open_store(directory)
            t0 = time.perf_counter()
            for batch in self.batches:
                store.apply(batch)
            apply_seconds = time.perf_counter() - t0

            t0 = time.perf_counter()
            for index, (start, stop, channels) in enumerate(self.queries):
                got = store.summary(start, stop, channels)
                expected = self.reference_batched.summary(start, stop, channels)
                self.assertEqual(
                    got, expected,
                    msg=f"query #{index} [{start},{stop}) {channels}: "
                        f"got {got} expected {expected}",
                )
            query_seconds = time.perf_counter() - t0
            store.close()

            print(
                f"\n[load-batched] rows={len(self.rows)} batches={len(self.batches)} "
                f"apply={apply_seconds:.2f}s; queries={len(self.queries)} "
                f"query_total={query_seconds:.2f}s "
                f"({query_seconds / len(self.queries) * 1000:.2f} ms/query)"
            )

            report = self._assert_cold_metrics(directory, self.cold_expected)

            # Reopen in-process and confirm the cold answer once more.
            reopened = ol.open_store(directory)
            try:
                self.assertEqual(
                    reopened.summary(lib.COLD_START, lib.COLD_STOP, list(lib.LOW_CHANNELS)),
                    self.cold_expected,
                )
            finally:
                reopened.close()

            # The on-disk footprint stays modest for the compact encoding.
            total_bytes = sum(
                os.path.getsize(os.path.join(directory, name))
                for name in os.listdir(directory)
                if os.path.isfile(os.path.join(directory, name))
            )
            print(f"[load-batched] store footprint={total_bytes / lib.MI_BYTES:.2f} MiB")
        finally:
            shutil.rmtree(directory, ignore_errors=True)

    def test_per_row_batches_worst_case_commit_pattern(self):
        """Apply the same 100k rows as 100k one-row batches.

        This maximises commit-record and frame overhead; correctness and the
        cold-query read/RSS gates must still hold.
        """
        directory = tempfile.mkdtemp(prefix="ol-accept-perrow-", dir="/tmp")
        try:
            store = ol.open_store(directory)
            t0 = time.perf_counter()
            for row in self.rows:
                store.apply([row])
            apply_seconds = time.perf_counter() - t0

            reference = lib.ReferenceModel([[row] for row in self.rows])
            rng_seed = 7
            import random
            rng = random.Random(rng_seed)
            for index in range(200):
                start = rng.randrange(0, lib.TICK_DOMAIN)
                span = rng.choice([rng.randrange(1, 10_000), rng.randrange(1_000_001, lib.TICK_DOMAIN + 1)])
                stop = min(lib.TICK_DOMAIN, start + span)
                channels = rng.sample(range(24), rng.randint(1, 6))
                self.assertEqual(
                    store.summary(start, stop, channels),
                    reference.summary(start, stop, channels),
                    msg=f"per-row query #{index}",
                )
            cold_expected = reference.summary(
                lib.COLD_START, lib.COLD_STOP, list(lib.LOW_CHANNELS)
            )
            store.close()

            print(f"\n[load-per-row] 100000 single-row applies in {apply_seconds:.2f}s")
            self._assert_cold_metrics(directory, cold_expected)
        finally:
            shutil.rmtree(directory, ignore_errors=True)


if __name__ == "__main__":
    unittest.main(verbosity=2)
