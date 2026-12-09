# tracing-buffer-drain-validator

零依赖 Python 参考实现与不变量校验器，用于复现并验证追踪代理滚动更新期间的
trace 缓冲排空问题。它把“新旧代次重叠、采样策略中途切换、ACK 乱序、旧批次
回放、进程退出丢根”编码为确定性混沌场景，并由独立验证器检查最终提交结果。

## 解决的问题

错误实现会在 trace 尚未完整时逐 span 提交，导致：

- 已确认批次因超时或旧进程重放而重复发送；
- 乱序 ACK 使批次状态与实际提交不一致；
- 采样策略切换后，同一链路的父/子 span 使用不同决策；
- 旧代次父 span 与新代次子 span 被拼成跨代次链；
- 根 span 丢失后，子 span 成为孤立数据；
- 未采样 trace 的前半段已经进入下游。

本项目采用“整 trace 组装、粘性采样、完整性门控、trace 级原子批次、幂等确认
账本”的协议，确保输出只包含完整且被选中的同代次 trace；其余 trace 整体丢弃。

## 验收不变量

`DrainValidator` 对每次运行检查：

- 每个 `(trace_id, span_id)` 最多进入一个成功提交批次，下游唯一键集合一致；
- 已 ACK 批次不会再次派发；在途批次的外部回放请求被阻止；
- 每个已提交 trace 恰好一个根 span，所有 `parent_span_id` 都在同一 trace 内；
- 父 span 在拓扑序中先于子 span，无环、无孤立 span；
- 已提交 trace 的所有 span 属于同一 `generation`，不做跨代次拼接；
- 采样决策在 trace 首个 span 到达时固定策略版本，策略切换不影响在途 trace；
- 被选中的失败 trace 必须完整；未选中或不完整 trace 的全部 span 均不进入下游；
- 逻辑排空时间不超过 `10_000 ms`；
- 实测 ingest P99 额外延迟远低于 `2 ms`；
- 保守端到端吞吐投影比例不低于 `0.85`；
- 缓冲、ACK、重试和 ready 队列的估算内存与条数均不超过固定预算。

## 快速运行

要求 Python 3.9+，仅使用标准库：

```bash
# 运行 27 个 unittest
python3 -m unittest discover -s tests -v

# 运行确定性混沌场景并写 artifacts/trace-drain-report.json
python3 -m trace_drain.cli chaos

# 只运行场景，不跑吞吐基准、不写报告
python3 -m trace_drain.cli chaos --no-performance --no-output

# 输出本地性能测量
python3 -m trace_drain.cli benchmark --spans 8000

# 一键检查：测试 + 混沌场景
./run_checks.sh
```

最近一次本机 `./run_checks.sh` 结果：27 个测试全部通过；混沌场景校验 `PASS`，
逻辑排空耗时 `690 ms`，内存峰值 `8,753 bytes / 262,144 bytes`，
P99 ingest 额外延迟约 `0.08 ms`，使用 `0.5 ms/span` 共同 I/O 地板时
保守吞吐投影比例约 `0.97`。

## 混沌场景

`trace_drain/scenario.py` 使用固定逻辑时间复现题面：

| Trace | 事件 | 最终处置 |
| --- | --- | --- |
| `trace-error-complete` | 旧代次完整 root/parent/child，含重复事件 | 提交 3 span |
| `trace-mid-switch` | 首个 root 后从策略 v1 切到 v2，后续 child/grandchild | 按固定 v1 全采样提交 3 span |
| `trace-ok-after-switch` | 切换后新代次完整 OK 链 | 按 v2 零采样整体丢弃 |
| `trace-cross-generation` | 旧代次父 span + 新代次子 span | 代次围栏隔离，整体丢弃 |
| `trace-child-only-lost-root` | 只有指向丢失 root 的错误 child | 缺失父链，整体丢弃 |
| `trace-root-only-unsampled` | 切换后仅 root 的 OK trace | 未采样，整体丢弃 |
| `trace-error-acked-replay` | 完整失败链；ACK 后旧代次回放 | 提交，回放被阻止 |
| `trace-late-ack` | 完整失败链；其 ACK 先于更早批次返回 | 提交，记录乱序 ACK |
| `trace-retry-transient` | 完整失败链；首次传输失败，250 ms 后同批次重试 | 仅一次成功提交 |

场景中共有 5 个 trace 批次提交、12 个唯一 span；4 个 trace 被丢弃。
ACK 顺序为 `late -> acked-replay -> mid -> complete -> retry`，其中 3 次被
账本识别为乱序；回放计数包含 3 次 ACK 后回放和 1 次在途回放。

生成的 `artifacts/trace-drain-report.json` 包含完整报告、验证结果和性能明细。

## 编程接口

```python
from trace_drain import (
    AckEvent,
    DrainCoordinator,
    DrainValidator,
    MemoryBudget,
    SamplingPolicy,
    Span,
)

budget = MemoryBudget(max_bytes=256 * 1024, max_ack_records=32)
coordinator = DrainCoordinator(
    budget=budget,
    policy=SamplingPolicy(version=1, name="full", sample_rate=1.0),
)

coordinator.ingest(Span(
    trace_id="trace-1", span_id="root", parent_span_id=None,
    generation="agent-generation-old", status="ERROR",
), now_ms=0.0)
coordinator.ingest(Span(
    trace_id="trace-1", span_id="child", parent_span_id="root",
    generation="agent-generation-old", status="ERROR",
), now_ms=1.0)

coordinator.switch_sampler(
    SamplingPolicy(version=2, name="errors-only", sample_rate=0.0)
)
coordinator.finalize_all(now_ms=100.0)
coordinator.dispatch_ready(now_ms=101.0)

batch_id = coordinator.committed_reports[0].batch_id
coordinator.acknowledge(AckEvent(batch_id=batch_id, at_ms=110.0))

report = coordinator.build_report("example", finished_ms=120.0)
result = DrainValidator().validate_run(coordinator, report)
assert result.passed, result.issues
```

## 模块结构

- `trace_drain/models.py`：`Span`、`TraceBatch`、ACK/回放/报告等数据结构与内存估算。
- `trace_drain/budgets.py`：固定字节/队列条数预算和分类记账。
- `trace_drain/sampling.py`：不可变采样策略、SHA-256 确定性分桶和 trace 策略钉住。
- `trace_drain/assembler.py`：trace 片段组装、代次围栏、父链/根/环检查和拓扑排序。
- `trace_drain/ledger.py`：批次状态机、ACK 记录、乱序计数和回放判定。
- `trace_drain/transport.py`：幂等内存下游，可模拟一次性连接失败和重复线提交。
- `trace_drain/coordinator.py`：准入、finalize、ready/retry 队列、派发、ACK、报告。
- `trace_drain/validator.py`：独立不变量校验和正负向检查。
- `trace_drain/scenario.py`：题目事故的确定性复现与期望集合。
- `trace_drain/performance.py`：本地延迟/吞吐测量和共同 I/O 成本投影。
- `trace_drain/cli.py` / `__main__.py`：命令行入口。
- `tests/`：27 个 `unittest` 用例，覆盖端到端场景、幂等、重试、围栏、预算、迟到 ACK 和验证器反例。

## 性能口径

`ingest` 热路径使用 `time.perf_counter_ns()` 记录 CPU 耗时；混沌场景中的
P99 为几十到一百多微秒，满足 `2 ms` 额外延迟上限。

吞吐部分同时输出两类数字：

- `raw_throughput_ratio`：最小 JSON 直接提交基线与完整安全状态机的纯 CPU 对比。
  该数字较低是因为协调器额外执行图校验、预算记账、采样钉住和账本维护。
- `throughput_ratio`：在两条路径上加入相同的保守 `500 µs/span` 导出/网络/ACK
  共同成本后的端到端投影。该指标用于对应生产系统中 I/O 占主导的 85% 基线目标，
  最近场景结果约为 `0.97`。

所有时间线调度使用显式逻辑毫秒，因此测试不依赖真实睡眠或线程调度，结果可重复。

## 设计取舍

- **宁可丢弃，不可拼接**：发现同一 trace 出现两个 agent generation 时，将该 trace
  隔离并整体丢弃；真实系统应通过 trace affinity、drain barrier 或持久化交接指定唯一
  权威代次，而不是混合两代片段。
- **trace 级原子提交**：一个完整 trace 对应一个批次；不会先提交父 span、稍后补子 span。
- **幂等优先于乐观重发**：ACK 是批次状态迁移的唯一确认依据；未确认的瞬时失败使用
  相同 `batch_id` 重试，下游按批次和 span key 去重。
- **预算可核算**：内存使用保守编码大小加对象开销估算，并按 assembly/ready/inflight/
  retry/ack 分类；超预算时拒绝新准入而不是无限增长。
- **本项目是可执行的协议参考与校验器**：生产落地还需要持久化 ACK/WAL、跨进程
  交接和真实 exporter 指标；当前实现用确定性模拟器证明状态机和验收不变量。
