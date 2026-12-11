# observation_ledger — 本地观测账

为 24 个独立通道记录每个采样刻的**有符号整数**或**撤销（缺值）**。
同一采样刻可多次更正；一个 `apply` 调用是一个原子批次，同批内同一
`(tick, channel)` 以最后一次更正为准。查询返回半开区间
`[start, stop)` 内**所有指定通道都有值**的采样刻数量，以及这些刻上各通道
（按输入顺序）的整数总和；缺值刻完全排除，零值计入，负值照加。

## 公开接口

```python
import observation_ledger as ol

store = ol.open_store("data-dir")          # 目录不存在会自动创建
store.apply([(tick, channel, value), ...])  # value: int 或 None(撤销)；成功返回 None
count, sums = store.summary(start, stop, [0, 3, 17])  # sums 与通道输入同序、无重复
store.close()
```

- `tick`：非负整数；`channel`：`0..23`；`value`：任意精度有符号整数或 `None`。
- `summary(start, stop, channels)`：`start <= stop`，通道为互不重复的 `0..23`
  整数序列；任何参数非法抛 `ValueError`。空通道列表返回 `(0, [])`；
  `start == stop` 或无共同齐全刻返回 `(0, [0, ...])`。
- 支持上下文管理器：`with ol.open_store(path) as s: ...`。

## 存储与并发模型

数据目录内：

- `ch-00.log … ch-23.log`：每通道一个追加式帧流；每个批次在被触及的通道上
  追加一个带长度前缀与 CRC32 的帧（帧内记录按 tick 排序、批内已折叠）。
- `commits.log`：定长 112 字节提交记录（全局序号 + 24 个通道文件的已提交
  长度表 + CRC）。提交记录追加完成即批次原子可见；读取方先取最新完整提交
  序号作为快照版本，所有通道只接受 `seq <= 快照` 的帧——单次查询观察一个
  已提交版本。
- `ledger.lock`：`flock` 写锁。首个打开者获得写锁并做崩溃恢复（按最后一条
  提交记录的长度表截断未确认的孤儿尾）；写进程存活时，其他进程以只读句柄
  无锁读取，增补与查询可跨进程并发。写进程被 `SIGKILL` 后锁由内核释放，
  重开即恢复：已提交批次完整出现，未确认批次最多只留下会被回滚的尾部字节，
  绝不会部分可见。

编码全部为紧凑二进制（LEB128 / zigzag 变长整数），仅依赖 Python 标准库。
冷查询只读取所指定通道的日志与最后一条提交记录，因此 3 个低频通道、跨 200
万刻区间、共同齐全刻 ≤128 的单次冷查询实测数据文件读取约 0.04 MiB、
峰值 RSS 约 15–43 MiB（门限分别为 4 MiB / 96 MiB）。

## 本地入口（`.pointwise-runtime.json`）

- `verify`：`python3 -B -m unittest discover -s tests -v`
  - `tests/test_ledger.py`：语义、参数校验、零/负/撤销、跨批与同批末次胜出、
    400 批随机操作对拍参考模型、孤儿尾恢复、`SIGKILL` 提交批次重开、
    杀流恢复前缀不变量、多进程并发读一致性。
  - `tests/test_acceptance.py`：完整验收负载（24 通道 / 200 万刻域 /
    10 万行 / 1000 查询）逐查询对拍，并以全新查询子进程核验
    `data_bytes_read <= 4 MiB`、`RSS <= 96 MiB`；另含 10 万笔单行车批的
    最坏提交模式。
- `demo`：`python3 -B scripts/demo.py`
  依次演示业务语义、`SIGKILL` 故障注入与重开读回、并发读、完整负载与冷查询
  资源实测；任一检查失败以非零退出。
- 单独的冷查询驱动：`python3 -B scripts/query_cli.py <dir> <start> <stop> c0,c1,c2`
  输出含 `count/sums/data_bytes_read/vm_hwm_kb` 的 JSON。
- 可选的独立 syscall 级读字节审计（不参与运行时）：`tools/io_trace.c`
  用 `gcc -shared -fPIC -o /tmp/io_trace.so tools/io_trace.c -ldl` 编译后，
  以 `OL_TRACE_DIR=<store> OL_TRACE_OUT=/tmp/trace.log LD_PRELOAD=/tmp/io_trace.so`
  前缀运行查询驱动，可按 `/proc/self/fd` 归属汇总数据文件的真实 `read/pread`
  字节数；实测与模块内计数逐字节一致（36,407 B）。

测试与演示均使用 `/tmp` 下的临时数据目录，不向仓库写入数据。最近一次完整
`verify`（19 个测试）约 15 s 退出码 0；`demo` 约 15 s 全部场景通过。
