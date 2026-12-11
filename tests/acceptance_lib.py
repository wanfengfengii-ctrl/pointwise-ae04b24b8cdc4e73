"""Shared deterministic workloads, reference model and subprocess helpers.

Used by the unittest acceptance gate (``tests/test_acceptance.py``) and the
runnable demonstration (``scripts/demo.py``).  Everything here is standard
library only.
"""

from __future__ import annotations

import json
import os
import random
import subprocess
import sys
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
SCRIPTS_DIR = ROOT / "scripts"
QUERY_CLI = SCRIPTS_DIR / "query_cli.py"
CRASH_WRITER = SCRIPTS_DIR / "crash_writer.py"

CHANNEL_COUNT = 24
TICK_DOMAIN = 2_000_000
TOTAL_ROWS = 100_000
QUERY_COUNT = 1_000
BATCH_SIZE = 100

# The three designated low-frequency channels in the acceptance shape.
LOW_CHANNELS = (3, 17, 22)
COLD_START = 0
COLD_STOP = TICK_DOMAIN  # span 2,000,000 > 1,000,000
MAX_COMMON_TICKS = 128

MI_BYTES = 1024 * 1024
COLD_READ_LIMIT = 4 * MI_BYTES
COLD_RSS_LIMIT_KB = 96 * 1024

WORKLOAD_SEED = 20261211
QUERY_SEED = 20261212

# Cross-channel consistency probes used by the fault/concurrency scenarios.
PREFIX_BASE_TICK = 200_000  # batch k adds tick PREFIX_BASE_TICK + k to all channels
PREFIX_QUERY_STOP = PREFIX_BASE_TICK + 200_000  # covers every stream batch, excludes hotkey
HOTKEY_TICK = 777_777       # every batch corrects this tick on all channels


# ---------------------------------------------------------------------------
# Workload generation
# ---------------------------------------------------------------------------


def build_rows(seed: int = WORKLOAD_SEED, total_rows: int = TOTAL_ROWS):
    """Build the flat, deterministic 100,000-row acceptance workload.

    The shape mirrors the acceptance load: 24 channels, a 2,000,000-tick
    domain, 100,000 apply rows.  Channels ``LOW_CHANNELS`` are deliberately
    sparse and share at most 128 complete ticks over the wide cold interval;
    the other 21 channels carry the bulk of the rows at random ticks.
    """
    rng = random.Random(seed)
    rows: list[tuple[int, int, int | None]] = []

    # 1) Ticks common to all three low channels: 125 points inside a narrow
    #    band, well inside the >1,000,000-span cold interval.
    common_ticks = list(range(100_000, 200_000, 800))  # 125 ticks
    for i, tick in enumerate(common_ticks):
        for channel in LOW_CHANNELS:
            value = ((i * 31 + channel * 17) % 2001) - 1000  # signed, zero-bearing
            rows.append((tick, channel, value))

    # 2) Disjoint unique bands, one per low channel, so the three-way
    #    intersection stays exactly the common set above (before corrections).
    bands = {
        LOW_CHANNELS[0]: (1_000_000, 1_050_000, 137),
        LOW_CHANNELS[1]: (1_100_000, 1_150_000, 149),
        LOW_CHANNELS[2]: (1_200_000, 1_250_000, 151),
    }
    low_keys: list[tuple[int, int]] = [(t, c) for t in common_ticks for c in LOW_CHANNELS]
    for channel, (lo, hi, step) in bands.items():
        index = 0
        for tick in range(lo, hi, step):
            value = ((index * 13 + channel * 7) % 5000) - 2500
            rows.append((tick, channel, value))
            low_keys.append((tick, channel))
            index += 1

    # 3) Corrections / revocations targeting existing low-channel keys.
    for _ in range(300):
        tick, channel = rng.choice(low_keys)
        if rng.random() < 0.12:
            rows.append((tick, channel, None))
        else:
            rows.append((tick, channel, rng.randint(-10**6, 10**6)))

    # 4) Bulk rows on the 21 high-frequency channels.
    high_channels = [c for c in range(CHANNEL_COUNT) if c not in LOW_CHANNELS]
    while len(rows) < total_rows:
        channel = rng.choice(high_channels)
        tick = rng.randrange(TICK_DOMAIN)
        roll = rng.random()
        if roll < 0.08:
            value: int | None = None  # revocation
        elif roll < 0.38:
            value = rng.randint(-10**9, 10**9)
        else:
            value = rng.randint(-10_000, 10_000)
        rows.append((tick, channel, value))

    if len(rows) != total_rows:
        raise AssertionError(f"workload has {len(rows)} rows, expected {total_rows}")

    rng.shuffle(rows)  # mix channels/ticks across batch boundaries
    return rows


def chunk_rows(rows, batch_size: int = BATCH_SIZE):
    return [rows[i : i + batch_size] for i in range(0, len(rows), batch_size)]


def build_batches(seed: int = WORKLOAD_SEED, total_rows: int = TOTAL_ROWS,
                  batch_size: int = BATCH_SIZE):
    """Return the workload as ordered batches of up to ``batch_size`` rows."""
    return chunk_rows(build_rows(seed, total_rows), batch_size)


def make_queries(count: int = QUERY_COUNT, seed: int = QUERY_SEED):
    """Deterministic query plan; query 0 is the designated cold query."""
    rng = random.Random(seed)
    queries = [(COLD_START, COLD_STOP, list(LOW_CHANNELS))]
    while len(queries) < count:
        kind = rng.random()
        if kind < 0.25:
            span = rng.randrange(1, 500)
        elif kind < 0.6:
            span = rng.randrange(1_000, 100_000)
        else:
            span = rng.randrange(1_000_001, TICK_DOMAIN + 1)
        if span > TICK_DOMAIN:
            start = 0
            stop = TICK_DOMAIN
        else:
            start = rng.randrange(0, TICK_DOMAIN - span + 1)
            stop = start + span
        k = rng.randint(1, 6)
        channels = rng.sample(range(CHANNEL_COUNT), k)  # random input order
        queries.append((start, stop, channels))
    return queries


# ---------------------------------------------------------------------------
# Pure-Python reference semantics (batch last-wins, tombstones, intersection)
# ---------------------------------------------------------------------------


class ReferenceModel:
    def __init__(self, batches):
        self.by_channel: dict[int, dict[int, int | None]] = {
            c: {} for c in range(CHANNEL_COUNT)
        }
        for batch in batches:
            last_in_batch: dict[tuple[int, int], int | None] = {}
            for tick, channel, value in batch:
                last_in_batch[(channel, tick)] = value
            for (channel, tick), value in last_in_batch.items():
                self.by_channel[channel][tick] = value

    def summary(self, start: int, stop: int, channels):
        maps: list[dict[int, int]] = []
        present: list[set[int]] = []
        for channel in channels:
            channel_map = {
                tick: value
                for tick, value in self.by_channel[channel].items()
                if start <= tick < stop and value is not None
            }
            maps.append(channel_map)
            present.append(set(channel_map))
        common = present[0] if present else set()
        for ticks in present[1:]:
            common = common & ticks
            if not common:
                break
        if not common:
            return 0, [0] * len(channels)
        sums = [sum(channel_map[tick] for tick in common) for channel_map in maps]
        return len(common), sums


# ---------------------------------------------------------------------------
# Subprocess entry points
# ---------------------------------------------------------------------------


def run_query_cli(store_dir: str | os.PathLike, start: int, stop: int, channels,
                  timeout: float = 120.0) -> dict:
    cmd = [
        sys.executable, "-B", str(QUERY_CLI), str(store_dir),
        str(start), str(stop), ",".join(str(c) for c in channels),
    ]
    proc = subprocess.run(cmd, capture_output=True, text=True, timeout=timeout)
    if proc.returncode != 0:
        raise RuntimeError(
            f"query_cli failed ({proc.returncode}):\nSTDOUT:{proc.stdout}\nSTDERR:{proc.stderr}"
        )
    line = proc.stdout.strip().splitlines()[-1]
    return json.loads(line)


def writer_command(mode: str, store_dir: str | os.PathLike, *extra: str) -> list[str]:
    # crash_writer.py argv convention: <mode> <store_dir> [mode args...]
    return [
        sys.executable, "-B", str(CRASH_WRITER), mode, str(store_dir),
        *[str(item) for item in extra],
    ]


def wait_for_file(path: str | os.PathLike, timeout: float = 20.0) -> None:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if os.path.exists(path):
            return
        time.sleep(0.02)
    raise TimeoutError(f"timed out waiting for {path}")


def triangular(n: int) -> int:
    return n * (n + 1) // 2


def measure_process(cmd, poll_interval: float = 0.002):
    """Run ``cmd`` and sample /proc/<pid>/io and VmHWM until it exits.

    Returns ``(returncode, stdout, stderr, last_io_dict, peak_vmhwm_kb)``.
    This gives an external, grader-style view of a query process's total read
    syscall bytes and peak RSS (including interpreter startup).
    """
    proc = subprocess.Popen(cmd, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
    last_io: dict[str, int] = {}
    peak_hwm_kb = 0
    proc_path = f"/proc/{proc.pid}"
    while True:
        try:
            with open(f"{proc_path}/io", "r", encoding="ascii") as handle:
                for line in handle:
                    key, _, value = line.partition(":")
                    last_io[key] = int(value.strip())
        except OSError:
            pass
        try:
            with open(f"{proc_path}/status", "r", encoding="ascii") as handle:
                for line in handle:
                    if line.startswith("VmHWM:"):
                        peak_hwm_kb = max(peak_hwm_kb, int(line.split()[1]))
        except OSError:
            pass
        if proc.poll() is not None:
            break
        time.sleep(poll_interval)
    stdout, stderr = proc.communicate()
    return proc.returncode, stdout, stderr, last_io, peak_hwm_kb


def cold_query_command(store_dir, start, stop, channels) -> list[str]:
    return [
        sys.executable, "-B", str(QUERY_CLI), str(store_dir),
        str(start), str(stop), ",".join(str(c) for c in channels),
    ]
