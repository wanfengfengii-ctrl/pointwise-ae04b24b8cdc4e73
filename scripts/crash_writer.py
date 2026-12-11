#!/usr/bin/env python3
"""Writer-side scenarios for fault and concurrency verification.

Modes:
  committed <store_dir>
      Apply one fixed cross-channel batch (including an explicit zero and a
      revocation), publish READY, then idle until the parent kills it.

  stream <store_dir> <seconds>
      Apply atomic batches in a tight loop for ``seconds``.  Batch k writes:
        * tick PREFIX_BASE + k on every channel with value k
        * tick HOTKEY_TICK on every channel with value k
      Writes STARTED after the first batch and prints FINAL_SEQ=<k> on exit.
      Intended to be SIGKILLed mid-stream for crash-recovery checks, or run
      concurrently with query_cli processes.
"""

from __future__ import annotations

import os
import sys
import time

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)

import observation_ledger as ol  # noqa: E402

PREFIX_BASE_TICK = 200_000
HOTKEY_TICK = 777_777

# Fixed batch used by the commit-then-kill scenario.
COMMITTED_BATCH = [
    (1001, 0, 10),
    (1001, 1, -5),
    (1002, 0, 0),       # explicit zero must be counted
    (1002, 1, 7),
    (1003, 0, 42),
    (1003, 1, None),    # revocation: channel 1 has no value at 1003
    (1004, 0, -3),      # negatives are added
    (1004, 1, -3),
]

COMMITTED_EXPECTED = {
    "both": ((1000, 1005, [0, 1]), (3, [7, -1])),
    "ch0": ((1000, 1005, [0]), (4, [49])),
}


def _mark(path: str) -> None:
    with open(path, "w", encoding="ascii") as handle:
        handle.write("1\n")


def mode_committed(store_dir: str) -> int:
    store = ol.open_store(store_dir)
    try:
        store.apply(COMMITTED_BATCH)
    finally:
        # Keep the handle (and its writer lock) alive until killed; do not close.
        _mark(os.path.join(store_dir, "READY"))
        print("READY", flush=True)
    while True:
        time.sleep(1)


def mode_stream(store_dir: str, seconds: float) -> int:
    store = ol.open_store(store_dir)
    started = False
    seq = 0
    deadline = time.monotonic() + seconds
    try:
        while time.monotonic() < deadline:
            seq += 1
            batch: list[tuple[int, int, int | None]] = []
            prefix_tick = PREFIX_BASE_TICK + seq
            for channel in range(ol.CHANNEL_COUNT):
                batch.append((prefix_tick, channel, seq))
                batch.append((HOTKEY_TICK, channel, seq))
            store.apply(batch)
            if not started:
                started = True
                _mark(os.path.join(store_dir, "STARTED"))
                print("STARTED", flush=True)
    finally:
        store.close()
    print(f"FINAL_SEQ={seq}", flush=True)
    return 0


def main(argv: list[str]) -> int:
    if len(argv) < 3:
        print(__doc__, file=sys.stderr)
        return 2
    mode = argv[1]
    store_dir = argv[2]
    if mode == "committed":
        return mode_committed(store_dir)
    if mode == "stream":
        seconds = float(argv[3]) if len(argv) > 3 else 3.0
        return mode_stream(store_dir, seconds)
    print(f"unknown mode: {mode}", file=sys.stderr)
    return 2


if __name__ == "__main__":
    raise SystemExit(main(sys.argv))
