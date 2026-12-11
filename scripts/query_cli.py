#!/usr/bin/env python3
"""Cold-query driver: run one ``summary`` in a fresh process and report the
result together with the bytes this process read from the store's data files
and its peak RSS.

Usage: query_cli.py <store_dir> <start> <stop> <c0,c1,...>
Prints one JSON object on stdout.
"""

from __future__ import annotations

import json
import os
import resource
import sys

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)

import observation_ledger as ol  # noqa: E402


def proc_io() -> dict[str, int]:
    stats: dict[str, int] = {}
    try:
        with open("/proc/self/io", "r", encoding="ascii") as handle:
            for line in handle:
                key, _, value = line.partition(":")
                stats[key] = int(value.strip())
    except OSError:
        pass
    return stats


def vm_hwm_kb() -> int:
    """True peak RSS of this process from /proc (ru_maxrss is inherited across
    fork/exec and can reflect a heavy parent)."""
    try:
        with open("/proc/self/status", "r", encoding="ascii") as handle:
            for line in handle:
                if line.startswith("VmHWM:"):
                    return int(line.split()[1])
    except OSError:
        pass
    return -1


def main(argv: list[str]) -> int:
    if len(argv) < 4:
        print(__doc__, file=sys.stderr)
        return 2

    store_dir = argv[1]
    start = int(argv[2])
    stop = int(argv[3])
    channels = [int(part) for part in argv[4].split(",") if part != ""] if len(argv) > 4 else []

    io_before = proc_io()
    store = ol.open_store(store_dir)
    try:
        count, sums = store.summary(start, stop, channels)
        data_bytes_read = store.bytes_read
    finally:
        store.close()
    io_after = proc_io()

    report = {
        "count": count,
        "sums": sums,
        "data_bytes_read": data_bytes_read,
        "vm_hwm_kb": vm_hwm_kb(),
        "rusage_maxrss_kb": resource.getrusage(resource.RUSAGE_SELF).ru_maxrss,
        "rchar_delta": io_after.get("rchar", 0) - io_before.get("rchar", 0),
        "read_bytes_delta": io_after.get("read_bytes", 0) - io_before.get("read_bytes", 0),
    }
    print(json.dumps(report))
    return 0


if __name__ == "__main__":
    raise SystemExit(main(sys.argv))
