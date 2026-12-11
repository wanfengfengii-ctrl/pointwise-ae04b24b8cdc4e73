#!/usr/bin/env python3
"""End-to-end demonstration and verification entry point for observation_ledger.

Runs four scenes against fresh local directories:

  1. Business semantics: zero vs missing, negative sums, cross-batch and
     same-batch corrections, revocation, channel order and duplicate rejection.
  2. Fault injection: SIGKILL the writer immediately after a committed batch;
     reopen the same directory and read the batch back completely; then kill a
     writer mid-stream and show recovery leaves a consistent committed prefix.
  3. Multi-process reads while a writer keeps appending; every fresh query
     process observes a single consistent committed version.
  4. The full acceptance shape (24 channels, 2,000,000 ticks, 100,000 rows,
     1,000 queries) with exact reference cross-checks and the measured cold
     query against the 4 MiB data-read / 96 MiB RSS limits.

Exits non-zero if any asserted check fails.
"""

from __future__ import annotations

import os
import shutil
import signal
import subprocess
import sys
import tempfile
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
sys.path.insert(0, str(ROOT / "tests"))

import observation_ledger as ol  # noqa: E402
import acceptance_lib as lib  # noqa: E402


def banner(title: str) -> None:
    print("\n" + "=" * 78)
    print(title)
    print("=" * 78, flush=True)


def check(condition: bool, message: str) -> None:
    if condition:
        print(f"  PASS  {message}", flush=True)
    else:
        print(f"  FAIL  {message}", flush=True)
        raise AssertionError(message)


def spawn_writer(root: str, mode: str, *extra):
    log = open(os.path.join(root, "writer.log"), "wb")  # noqa: SIM115
    proc = subprocess.Popen(
        lib.writer_command(mode, os.path.join(root, "store"), *extra),
        stdout=log,
        stderr=subprocess.STDOUT,
    )
    return proc, log


def kill_hard(proc: subprocess.Popen) -> None:
    if proc.poll() is None:
        proc.send_signal(signal.SIGKILL)
    proc.wait(timeout=15)


# ---------------------------------------------------------------------------
# Scene 1: business semantics
# ---------------------------------------------------------------------------


def scene_business(root: str) -> None:
    banner("场景 1 / 业务语义：零值、负值、撤销、更正顺序与参数校验")
    directory = os.path.join(root, "business")
    store = ol.open_store(directory)
    try:
        store.apply([
            (100, 0, 12), (100, 1, -5),       # common tick, signed sums
            (101, 0, 0), (101, 1, 7),         # explicit zero counts
            (102, 0, 42), (102, 1, None),     # channel 1 revoked at 102
        ])
        # Cross-batch correction ...
        store.apply([(100, 0, 100)])
        # Same-batch repeated correction: the LAST row in the batch wins.
        store.apply([(103, 2, 1), (103, 2, 2), (103, 2, 9)])

        count, sums = store.summary(0, 1000, [0, 1])
        print(f"  summary([0,1000), channels=[0,1]) -> count={count}, sums={sums}")
        check((count, sums) == (2, [100 + 0, -5 + 7]),
              "共同齐全刻仅 100/101；零值计入、负值照加、跨批更正生效")

        only0 = store.summary(0, 1000, [0])
        print(f"  summary channels=[0] -> {only0}")
        check(only0 == (3, [100 + 0 + 42]), "通道 0：102 的 42 仍在（撤销只影响通道 1）")

        rev = store.summary(102, 103, [0, 1])
        check(rev == (0, [0, 0]), "含撤销的刻被完全排除（缺值不等于记零）")

        ordered = store.summary(0, 1000, [1, 0])
        check(ordered[1] == [-5 + 7, 100 + 0], "sums 严格按输入通道顺序返回")

        empty = store.summary(5000, 5000, [0, 1, 2])
        check(empty == (0, [0, 0, 0]), "空区间返回 0 条且各通道总和为 0")

        try:
            store.summary(0, 1000, [0, 0])
            check(False, "重复通道必须报 ValueError")
        except ValueError:
            print("  PASS  重复通道 [0,0] -> ValueError", flush=True)
        try:
            store.apply([(1, 24, 1)])
            check(False, "越界通道必须报 ValueError")
        except ValueError:
            print("  PASS  apply(channel=24) -> ValueError", flush=True)
    finally:
        store.close()
    print(f"  数据目录: {directory}")


# ---------------------------------------------------------------------------
# Scene 2: hard-kill fault injection
# ---------------------------------------------------------------------------


def scene_faults(root: str) -> None:
    banner("场景 2 / 故障注入：强停写进程后重开同一数据目录")

    # 2a. Kill after the batch has been committed (READY is written post-apply).
    root_a = os.path.join(root, "fault-committed")
    os.makedirs(root_a, exist_ok=True)
    proc, log = spawn_writer(root_a, "committed")
    try:
        lib.wait_for_file(os.path.join(root_a, "store", "READY"))
        print("  写进程已完成批次并发出 READY，随即 SIGKILL ...", flush=True)
        kill_hard(proc)
    finally:
        log.close()

    directory = os.path.join(root_a, "store")
    report = lib.run_query_cli(directory, 1000, 1005, [0, 1])
    print(f"  重开查询 [1000,1005) ch=[0,1] -> {report['count']} {report['sums']}")
    check((report["count"], report["sums"]) == (3, [7, -1]),
          "提交后强停：整批跨通道更正完整反映（含零值与撤销）")
    single = lib.run_query_cli(directory, 1000, 1005, [0])
    check((single["count"], single["sums"]) == (4, [49]),
          "单通道读回：1001=10,1002=0,1003=42,1004=-3 全部正确")

    # 2b. Kill a high-rate stream mid-flight; reopen (query process runs
    #     recovery) and verify the visible state is a complete prefix.
    root_b = os.path.join(root, "fault-stream")
    os.makedirs(root_b, exist_ok=True)
    proc, log = spawn_writer(root_b, "stream", "30")
    try:
        lib.wait_for_file(os.path.join(root_b, "store", "STARTED"))
        time.sleep(0.8)
        print("  流式增补进行中 SIGKILL 写进程 ...", flush=True)
        kill_hard(proc)
    finally:
        log.close()

    directory_b = os.path.join(root_b, "store")
    prefix = lib.run_query_cli(
        directory_b, lib.PREFIX_BASE_TICK + 1, lib.PREFIX_QUERY_STOP, [0, 1]
    )
    n = prefix["count"]
    print(f"  重开恢复后前缀刻数量 n={n}，两通道总和={prefix['sums']}，"
          f"三角数 T(n)={lib.triangular(n)}")
    check(n >= 1 and prefix["sums"] == [lib.triangular(n), lib.triangular(n)],
          "未确认批次的孤儿尾被回滚；可见版本是完整批次前缀，无部分更正")
    hot = lib.run_query_cli(directory_b, lib.HOTKEY_TICK, lib.HOTKEY_TICK + 1,
                            [0, 1, 2, 23])
    check(hot["count"] == 1 and len(set(hot["sums"])) == 1 and hot["sums"][0] == n,
          "跨 24 通道同批更正的热点刻在重开后版本一致")


# ---------------------------------------------------------------------------
# Scene 3: concurrent reader processes during writes
# ---------------------------------------------------------------------------


def scene_concurrency(root: str) -> None:
    banner("场景 3 / 多进程并发：增补持续进行时，独立查询进程观察已提交版本")
    root_c = os.path.join(root, "concurrent")
    os.makedirs(root_c, exist_ok=True)
    proc, log = spawn_writer(root_c, "stream", "8")
    rounds = 0
    hot_versions: list[int] = []
    try:
        lib.wait_for_file(os.path.join(root_c, "store", "STARTED"))
        deadline = time.monotonic() + 5.0
        while time.monotonic() < deadline:
            # Each query is a FRESH process and takes its own snapshot; the
            # guarantee is internal consistency within that one snapshot.
            hot = lib.run_query_cli(
                os.path.join(root_c, "store"),
                lib.HOTKEY_TICK, lib.HOTKEY_TICK + 1, [0, 1, 2, 23],
            )
            prefix = lib.run_query_cli(
                os.path.join(root_c, "store"),
                lib.PREFIX_BASE_TICK + 1, lib.PREFIX_QUERY_STOP, [0, 1],
            )
            n = prefix["count"]
            assert hot["count"] == 1 and len(set(hot["sums"])) == 1
            assert prefix["sums"] == [lib.triangular(n), lib.triangular(n)]
            hot_versions.append(hot["sums"][0])
            rounds += 1
            time.sleep(0.05)
        proc.wait(timeout=25)
    finally:
        if proc.poll() is None:
            kill_hard(proc)
        log.close()

    # Commit sequence is monotonic; every reader observed a valid version and
    # successive cold reader processes never see an older watermark.
    assert hot_versions and all(v >= 1 for v in hot_versions)
    assert hot_versions == sorted(hot_versions), hot_versions
    output = Path(os.path.join(root_c, "writer.log")).read_text(encoding="utf-8", errors="replace")
    final_seq = int(output.strip().split("FINAL_SEQ=")[-1].splitlines()[0])
    final_prefix = lib.run_query_cli(
        os.path.join(root_c, "store"),
        lib.PREFIX_BASE_TICK + 1, lib.PREFIX_QUERY_STOP, list(range(24)),
    )
    check(rounds >= 4, f"完成 {rounds} 轮独立查询进程（每轮 2 次查询），单次查询内通道版本一致")
    check(hot_versions[0] <= hot_versions[-1] <= final_seq,
          f"各读进程观察到的热点版本单调推进 {hot_versions[:3]}...{hot_versions[-3:]}（最终 seq={final_seq}）")
    check(final_prefix["count"] == final_seq and
          final_prefix["sums"] == [lib.triangular(final_seq)] * 24,
          f"写进程正常结束后最终版本 seq={final_seq}，24 通道前缀总和精确匹配")
    print(f"  写进程共提交 {final_seq} 个批次；{rounds} 轮并发读无撕裂版本")


# ---------------------------------------------------------------------------
# Scene 4: acceptance load and cold-query resource gates
# ---------------------------------------------------------------------------


def scene_acceptance(root: str) -> None:
    banner("场景 4 / 验收负载：24 通道 · 200 万刻域 · 10 万笔 · 1000 次查询 · 冷查询资源门")
    directory = os.path.join(root, "acceptance")

    t_gen = time.perf_counter()
    rows = lib.build_rows()
    batches = lib.chunk_rows(rows)
    queries = lib.make_queries()
    reference = lib.ReferenceModel(batches)
    gen_seconds = time.perf_counter() - t_gen
    cold_expected = reference.summary(lib.COLD_START, lib.COLD_STOP, list(lib.LOW_CHANNELS))
    print(f"  生成负载 {len(rows)} 行 / {len(batches)} 批 / {len(queries)} 查询 "
          f"（{gen_seconds:.2f}s）")
    print(f"  指定低频通道 {list(lib.LOW_CHANNELS)}，冷区间 "
          f"[{lib.COLD_START},{lib.COLD_STOP}) 跨度 {lib.COLD_STOP - lib.COLD_START}，"
          f"期望共同齐全刻 {cold_expected[0]} (<= {lib.MAX_COMMON_TICKS})")

    store = ol.open_store(directory)
    try:
        t0 = time.perf_counter()
        for batch in batches:
            store.apply(batch)
        apply_seconds = time.perf_counter() - t0

        t0 = time.perf_counter()
        for index, (start, stop, channels) in enumerate(queries):
            got = store.summary(start, stop, channels)
            expected = reference.summary(start, stop, channels)
            assert got == expected, f"query #{index} mismatch: {got} != {expected}"
        query_seconds = time.perf_counter() - t0
    finally:
        store.close()

    check(cold_expected[0] <= lib.MAX_COMMON_TICKS,
          f"冷查询共同齐全刻数 {cold_expected[0]} <= {lib.MAX_COMMON_TICKS}")
    print(f"  写入耗时 {apply_seconds:.2f}s；1000 次查询全部与独立参考实现一致，"
          f"总耗时 {query_seconds:.2f}s（{query_seconds / len(queries) * 1000:.2f} ms/次）")
    check(True, "1000 次区间查询结果与纯 Python 参考模型逐查询一致")

    # Fresh cold query process with the module's own I/O accounting.
    report = lib.run_query_cli(
        directory, lib.COLD_START, lib.COLD_STOP, list(lib.LOW_CHANNELS)
    )
    check((report["count"], report["sums"]) == cold_expected,
          f"冷查询结果正确: count={report['count']} sums={report['sums']}")

    # Independent external sampling of the whole query process (/proc).
    cmd = lib.cold_query_command(directory, lib.COLD_START, lib.COLD_STOP,
                                 list(lib.LOW_CHANNELS))
    rc, out, err, io_stats, hwm_kb = lib.measure_process(cmd)
    if rc != 0:
        raise AssertionError(f"external cold measurement failed: {err}")
    external = json_loads_last(out)

    data_mib = report["data_bytes_read"] / lib.MI_BYTES
    hwm_kb_self = report.get("vm_hwm_kb", -1)
    rusage_kb = report.get("rusage_maxrss_kb", report.get("rss_kb", -1))
    hwm_mib_self = hwm_kb_self / 1024
    rusage_mib = rusage_kb / 1024
    ext_rchar_mib = io_stats.get("rchar", 0) / lib.MI_BYTES
    ext_hwm_mib = hwm_kb / 1024
    print("  冷查询进程资源实测：")
    print(f"    数据文件读取（模块 I/O 层计数）: {report['data_bytes_read']:>8d} B "
          f"= {data_mib:.3f} MiB  (门限 4.000 MiB)")
    print(f"    进程全部 read 类系统调用 rchar  : {io_stats.get('rchar', 0):>8d} B "
          f"= {ext_rchar_mib:.3f} MiB")
    print(f"    实际块设备读 read_bytes         : {io_stats.get('read_bytes', 0):>8d} B")
    print(f"    峰值 RSS（子进程 /proc VmHWM） : {hwm_kb_self:>8d} KB "
          f"= {hwm_mib_self:.1f} MiB  (门限 96 MiB)")
    print(f"    峰值 RSS（rusage，含 fork 继承）: {rusage_kb:>8d} KB = {rusage_mib:.1f} MiB")
    print(f"    峰值 RSS（父进程外部 VmHWM 采样）: {hwm_kb:>8d} KB = {ext_hwm_mib:.1f} MiB")
    print(f"    冷查询返回: count={external['count']} sums={external['sums']}")

    check(report["data_bytes_read"] <= lib.COLD_READ_LIMIT,
          f"冷查询数据文件读取 {data_mib:.3f} MiB <= 4 MiB")
    check(hwm_kb_self > 0 and hwm_kb_self <= lib.COLD_RSS_LIMIT_KB,
          f"冷查询真实峰值 RSS(VmHWM) {hwm_mib_self:.1f} MiB <= 96 MiB")
    check(rusage_kb <= lib.COLD_RSS_LIMIT_KB,
          f"冷查询 rusage 峰值 {rusage_mib:.1f} MiB <= 96 MiB")
    check(hwm_kb <= lib.COLD_RSS_LIMIT_KB,
          f"外部 VmHWM {ext_hwm_mib:.1f} MiB <= 96 MiB")

    footprint = sum(
        os.path.getsize(os.path.join(directory, name))
        for name in os.listdir(directory)
        if os.path.isfile(os.path.join(directory, name))
    )
    print(f"  验收数据目录总占用: {footprint / lib.MI_BYTES:.2f} MiB")


def json_loads_last(text: str) -> dict:
    import json
    return json.loads(text.strip().splitlines()[-1])


def main() -> int:
    root = tempfile.mkdtemp(prefix="observation-ledger-demo-", dir="/tmp")
    print(f"observation_ledger 演示；工作根目录: {root}")
    started = time.perf_counter()
    try:
        scene_business(root)
        scene_faults(root)
        scene_concurrency(root)
        scene_acceptance(root)
    except Exception as exc:  # noqa: BLE001
        print(f"\nDEMO FAILED: {type(exc).__name__}: {exc}", file=sys.stderr)
        return 1
    print("\n" + "#" * 78)
    print(f"DEMO PASS — 全部场景通过，用时 {time.perf_counter() - started:.1f}s")
    print(f"数据保留在: {root}（可自行用 query_cli.py 复跑查询）")
    print("#" * 78)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
