# Memory BufferQueue 与 Channel：.NET 10 和 .NET 11

[English](channel-runtimes.md) · [完整数据（332 个案例）](channel-runtimes.csv) · [README 主图](../../README.zh-CN.md#写入性能)

2026 年 12 月 12 日在同一台 Apple M2 Max（12 核、Arm64、macOS 27.2.1）上串行测量。使用 .NET SDK 11.0.100、
BenchmarkDotNet 0.16.0-preview.2、Release 构建和 `MemoryDiagnoser`。子进程分别使用 .NET 10.0.0 和 11.0.0，
各用运行时自带的 `System.Threading.Channels`，两边引用的 BufferQueue 都是 `net10.0` 构建。

每次处理 8,192 条 `int` 消息。下表为平均耗时 ± 99.9% 置信区间半宽，单位为 µs。CSV 中 `N` 是保留的测量次数，
`Workers` 是并发写入路数或消费者数，不是线程数。`Allocated_B` 是每次操作累计分配的托管字节数，不是峰值内存。

## 写入

[写入基准](../../tests/BufferQueue.Benchmarks/ChannelVsMemoryBufferQueueProduceBenchmark.cs)将数据分成 12 块，每块通过 `Task.Run`
提交给线程池。12 路写入共享一个 Producer 或一个 Channel。BufferQueue 默认轮询写入，不按分区键路由。
单条 API 共调用 8,192 次，批量 API 共调用 12 次。计入队列创建和调度，bounded 容量为 8,192，无需等待读取释放空间。

| Partition | 模式 | API | .NET 10 | .NET 11 |
|---:|---|---|---:|---:|
| 1 | unbounded | Channel WriteAsync | 311.2 ± 5.0 | 331.1 ± 2.4 |
| 1 | unbounded | BufferQueue 单条 | 280.4 ± 5.4 | 318.5 ± 3.0 |
| 1 | unbounded | BufferQueue 批量 | 60.3 ± 0.5 | 59.3 ± 0.3 |
| 1 | bounded | Channel WriteAsync | 383.3 ± 2.8 | 462.1 ± 7.3 |
| 1 | bounded | BufferQueue 单条 | 307.4 ± 1.4 | 354.6 ± 1.6 |
| 1 | bounded | BufferQueue 批量 | 60.2 ± 10.6 | 59.6 ± 0.5 |
| 12 | unbounded | Channel WriteAsync | 319.7 ± 4.4 | 330.2 ± 3.1 |
| 12 | unbounded | BufferQueue 单条 | 312.6 ± 4.7 | 389.8 ± 3.2 |
| 12 | unbounded | BufferQueue 批量 | 31.2 ± 0.6 | 31.1 ± 0.3 |
| 12 | bounded | Channel WriteAsync | 390.3 ± 4.8 | 474.0 ± 6.4 |
| 12 | bounded | BufferQueue 单条 | 354.3 ± 1.5 | 388.1 ± 4.1 |
| 12 | bounded | BufferQueue 批量 | 36.2 ± 2.9 | 32.5 ± 0.4 |

Partition 数只适用于 BufferQueue，Channel 始终是一个实例。12 个 Partition、unbounded 下，两个运行时的批量写入均约为 31 µs，
单条写入则从 312.6 µs 增至 389.8 µs，约增加 25%。这是两个运行时下的测量差异，不是代码优化前后的差异。

## 消费

[unbounded](../../tests/BufferQueue.Benchmarks/UnboundedChannelVsMemoryBufferQueueConsumeBenchmark.cs) 和
[bounded](../../tests/BufferQueue.Benchmarks/BoundedChannelVsMemoryBufferQueueConsumeBenchmark.cs) 都在计时前填满队列。
每个 Consumer 或 reader 各运行一个读取循环。下表中 BufferQueue 使用 `BatchSize = 10`，Manual 每批提交一次。
原生 `ReadAllAsync` 和同步参考 `TryRead` 不组批，图表和比较固定采用 `BatchSize = 1` 的测量值。CSV 保留所有重复基线。

| Partition / Consumer | 模式 | API | .NET 10 | .NET 11 |
|---|---|---|---:|---:|
| 1 / 1 | unbounded | ReadAllAsync | 189.6 ± 4.4 | 194.0 ± 6.2 |
| 1 / 1 | unbounded | Auto | 42.2 ± 2.8 | 43.7 ± 2.8 |
| 1 / 1 | unbounded | Manual | 40.9 ± 2.0 | 46.5 ± 3.1 |
| 1 / 1 | bounded | ReadAllAsync | 210.6 ± 4.2 | 230.4 ± 9.6 |
| 1 / 1 | bounded | Auto | 42.9 ± 2.6 | 44.9 ± 3.5 |
| 1 / 1 | bounded | Manual | 42.8 ± 2.2 | 50.6 ± 3.3 |
| 12 / 12 | unbounded | ReadAllAsync | 3216.3 ± 181.4 | 3627.6 ± 197.6 |
| 12 / 12 | unbounded | Auto | 87.4 ± 13.4 | 124.5 ± 19.9 |
| 12 / 12 | unbounded | Manual | 90.2 ± 10.4 | 127.8 ± 15.5 |
| 12 / 12 | bounded | ReadAllAsync | 1284.4 ± 172.6 | 1353.3 ± 200.2 |
| 12 / 12 | bounded | Auto | 131.4 ± 9.9 | 158.2 ± 26.0 |
| 12 / 12 | bounded | Manual | 130.9 ± 23.0 | 150.5 ± 14.7 |

消费测试只清空一次队列，迭代短于 BenchmarkDotNet 建议的 100 ms，且系统未允许提高进程优先级。并发调度会影响结果，
不能把单次运行中的差异都归因于运行时。CSV 还包含 12 个 Partition、1 个 Consumer 的结果，以及批大小 1、10、50、100、1000 的完整数据。

## 批次分配

[Channel 数组聚合](../../tests/BufferQueue.Benchmarks/ChannelBatchConsumption.cs)为每批新建数组，末批不足时只返回已填充部分。
BufferQueue 用 `Count()` 计数，Channel 数组用 `Length`，都不逐条处理批次内容。下表为 .NET 11 下 12 个 Partition、
12 个 Consumer 对比共享一个 Channel 的 12 个 reader，`BatchSize = 100`。原生逐条读取不生成可保留的批次。

| API | unbounded 耗时 | unbounded 分配 (B) | bounded 耗时 | bounded 分配 (B) |
|---|---:|---:|---:|---:|
| ReadAllAsync | 3627.6 ± 197.6 | 4720 | 1353.3 ± 200.2 | 5352 |
| ReadAllAsync + 数组聚合 | 3274.6 ± 157.3 | 42512 | 1510.7 ± 182.7 | 41944 |
| Auto | 17.6 ± 1.9 | 41888 | 19.3 ± 2.2 | 41888 |
| Manual | 19.1 ± 2.6 | 41888 | 17.3 ± 1.0 | 41888 |

各路径独立测量，不能用两行均值之差估算组批成本。另见[单分区消费时的内存分配](channel-net11-single-read-allocations.zh-CN.svg)。
此前 .NET 10 的[单分区](memory-single-partition.zh-CN.md)、[多分区](memory-multi-partition.zh-CN.md)和[数组聚合](channel-batch-aggregation.zh-CN.md)报告保留原数据，不作为本次跨版本基线。

## 复测

在仓库根目录运行以下命令。每个案例启动一次，预热 6 次。写入测量 15 次，目标迭代时间 150 ms；消费测量 20 次，每次清空一个队列。
多分区数和写入并发数取自 `Environment.ProcessorCount`，本机为 12。每个运行时有 16 个写入和 150 个消费案例。

```sh
dotnet build tests/BufferQueue.Benchmarks -c Release
for framework in net11.0 net10.0; do
  dotnet tests/BufferQueue.Benchmarks/bin/Release/$framework/BufferQueue.Benchmarks.dll \
    --filter '*BoundedChannelVsMemoryBufferQueueConsumeBenchmark.*' '*UnboundedChannelVsMemoryBufferQueueConsumeBenchmark.*' \
    --launchCount 1 --warmupCount 6 --iterationCount 20 --invocationCount 1 --unrollFactor 1 \
    --artifacts BenchmarkDotNet.Artifacts/$framework-read --exporters json
done
for framework in net11.0 net10.0; do
  dotnet tests/BufferQueue.Benchmarks/bin/Release/$framework/BufferQueue.Benchmarks.dll \
    --filter '*ChannelVsMemoryBufferQueueProduceBenchmark.*' --iterationTime 150 \
    --artifacts BenchmarkDotNet.Artifacts/$framework-write --exporters json
done
```
