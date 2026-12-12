# BufferQueue 基准测试

本项目使用 BenchmarkDotNet 0.16.0-preview.2，默认启用 `MemoryDiagnoser`。.NET 10 SDK 构建 `net10.0`，
.NET 11 SDK 还会构建 `net11.0`。[与 Channel 的对比](../../docs/benchmarks/channel-runtimes.zh-CN.md)通过 `-f` 选择写入和消费测试的运行时。
其他显式指定了 `RuntimeMoniker` 的基准仍使用指定的运行时。另见[分区键批量写入与 MMF 追加性能对比](../../docs/benchmarks/producer-hot-paths.zh-CN.md)。

请在仓库根目录运行：

~~~sh
# 列出可用基准测试
dotnet run --project tests/BufferQueue.Benchmarks/BufferQueue.Benchmarks.csproj --configuration Release --framework net10.0 -- --list flat

# 运行一个基准测试类（也可在类名后追加方法名）
dotnet run --project tests/BufferQueue.Benchmarks/BufferQueue.Benchmarks.csproj --configuration Release --framework net10.0 -- --filter '*MemorySparseBatchBenchmark*'

# 单独测量批次枚举，输出 CSV
dotnet run --project tests/BufferQueue.Benchmarks/BufferQueue.Benchmarks.csproj --configuration Release --framework net10.0 -- --batch-enumeration-probe
~~~

## 场景索引

| 场景 | 代表性基准及比较内容 |
| --- | --- |
| 写入与路由 | [Channel 与 Memory 写入](ChannelVsMemoryBufferQueueProduceBenchmark.cs)、[逐条路由策略](MemoryBufferPartitionerBenchmark.cs)、[分区键批量写入](MemoryKeyedBatchBenchmark.cs)、[字符串键长度](StringPartitionRoutingBenchmark.cs) |
| 读取与调度 | [Channel 与 Memory 读取](ChannelReadPathBenchmark.cs)、[稀疏批次的自动与手动提交](MemorySparseBatchBenchmark.cs)、[不同分区布局下的拉取调度](PullConsumerSchedulingBenchmark.cs) |
| 存储与序列化 | Memory 与 MMF 的[写入](MemoryVsMemoryMappedFileBufferQueueProduceBenchmark.cs)和[读取](MemoryVsMemoryMappedFileBufferQueueConsumeBenchmark.cs)、[消费组数量对 MMF 追加的影响](MemoryMappedFileAppendBenchmark.cs)、[序列化与反序列化](MemoryMappedFileSerializerBenchmark.cs) |
| 消费进度 | [提交模式与消费组数量](MemoryCommitModeBenchmark.cs)、[消费滞后量的查询与定期采样](ConsumerLagSnapshotBenchmark.cs) |

## 批次枚举

[BatchEnumerationProbe](BatchEnumerationProbe.cs) 只接受 `--batch-enumeration-probe` 这一个参数，不经过 BenchmarkDotNet。它先填充队列，再同步读完数据，输出每次读完整个队列的平均耗时和当前线程的平均分配量。Memory 批次比较 `foreach` 和 `Count()`，Channel 只测 `foreach`。这项测试没有索引循环对照，也不测异步端到端吞吐。
