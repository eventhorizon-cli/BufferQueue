# 架构与注册

[English](architecture.md) | [简体中文](architecture.zh-CN.md)

[设计文档首页](../README.zh-CN.md)

## 目标

BufferQueue 是一个面向 .NET 的、按 topic 划分的强类型缓冲队列库，提供统一的队列模型和可插拔的
底层存储实现：

- Memory 把数据保存在进程内的分段内存结构中。
- MemoryMappedFile 把序列化记录写入内存映射分段文件，并持久化 producer offset 和已提交的
  consumer offset。

两个库项目的目标框架均为 `net8.0` 和 `net10.0`。基准测试项目的目标框架为 `net10.0`，
使用 .NET SDK 11.0.100 或更高版本构建时还会生成 `net11.0` 版本。

两种模式共享 producer、pull consumer、consumer group、partition 分配、批量消费和等待唤醒语义。
存储差异被隔离在内部 partition 抽象之后。

两种实现也在 project 和 package 边界上分离：

- `BufferQueue` 包含共享队列抽象、Memory 存储和 push consumer 集成。
- `BufferQueue.MemoryMappedFile` 包含可选的 MemoryMappedFile 存储实现，并依赖
  `BufferQueue`。

核心 project 不引用 MMF project。MMF project 通过 friend assembly 访问并复用共享的 internal 队列抽象。
该拆分不会改变公共 namespace 或 `.UseMemoryMappedFile(...)` 注册调用。

## 公共模型

根据 topic 的确定时机选择 producer 的访问方式：

- 在声明依赖时 topic 已固定：使用 `[FromKeyedServices("topic-name")]` 注入
  `IBufferProducer<T>`。
- topic 需要在运行时确定：注入 `IBufferQueue`，再调用
  `GetProducer<T>(topicName)`。

~~~csharp
public sealed class FooPublisher(
    [FromKeyedServices("topic-foo")] IBufferProducer<Foo> producer)
{
    public ValueTask PublishAsync(Foo item, CancellationToken cancellationToken = default) =>
        producer.ProduceAsync(item, cancellationToken);
}

var producer = bufferQueue.GetProducer<Foo>("topic-foo");
var consumer = bufferQueue.CreatePullConsumer<Foo>(new BufferPullConsumerOptions
{
    TopicName = "topic-foo",
    GroupName = "group-a",
    AutoCommit = false,
    BatchSize = 100
});
~~~

公共 API 有意保持较小的表面积：

- `IBufferProducer<T>`：向 topic 生产强类型数据。
- `IBufferPullConsumer<T>`：从 topic 批量消费数据。
- `IBufferConsumerCommitter`：提交手动消费的批次。
- `BufferPullConsumerOptions`：配置 topic、group、auto commit 和 batch size。
- `BufferOptionsBuilder`：把存储实现注册到依赖注入容器。

内部每个已注册 topic 对应一个 `IBufferQueue<T>`。相应的 keyed
`IBufferProducer<T>` 注册会转发到该 queue 持有的 producer。非泛型
`BufferQueue` 根据 topic name 从 DI 容器中解析对应的 typed queue。

### 批量写入

`IBufferProducer<T>` 自身定义四个核心写入方法，每个方法都接收可选的
`CancellationToken`：

- `ValueTask<bool> TryProduceAsync(T item, CancellationToken cancellationToken = default)`
- `ValueTask<bool> TryProduceAsync(ReadOnlyMemory<T> items, CancellationToken cancellationToken = default)`
- `ValueTask ProduceAsync(T item, CancellationToken cancellationToken = default)`
- `ValueTask ProduceAsync(ReadOnlyMemory<T> items, CancellationToken cancellationToken = default)`

`BufferProducerExtensions` 只保留接收 `IEnumerable<T>` 的便捷重载：

- `ValueTask ProduceAsync(IEnumerable<T> items, CancellationToken cancellationToken = default)`
- `ValueTask<bool> TryProduceAsync(IEnumerable<T> items, CancellationToken cancellationToken = default)`

~~~csharp
CancellationToken cancellationToken = default;
ReadOnlyMemory<Foo> bufferedItems = pendingItems.AsMemory();

await producer.ProduceAsync(bufferedItems, cancellationToken);
var accepted = await producer.TryProduceAsync(bufferedItems, cancellationToken);

IEnumerable<Foo> itemsFromAnEnumerable = GetPendingItems();
await producer.ProduceAsync(itemsFromAnEnumerable, cancellationToken);
~~~

数据已经连续存储，或可以直接表示为内存区间时，应优先使用 `ReadOnlyMemory<T>`。这是核心批量写入形式，
可以避免非数组 `IEnumerable<T>` 在提交前转换成数组的开销。`IEnumerable<T>` 重载用于方便调用；当输入不是数组时，
会先转换为数组，再提交整个批次。核心 `ProduceAsync` 方法不是扩展方法；它们定义各存储模式的正常写入行为。

写入开始前会检查取消；Memory 写入因 `Wait` 等待容量时，也可以通过 token 取消。已接纳的批次或切片开始
append 后，不会在每条数据之间反复检查 token。超过配置容量的 `Wait` 批次会按容量切片，因此取消可以发生在
切片之间，已完成的切片会保留。

批量写入是 Producer 的核心能力。不同存储模式下的容量检查、路由和持久化行为，参见对应的设计文档。

## 共享 Queue 边界

~~~text
Application
    |
    v
IBufferQueue
    |
    v
BufferQueue
    |
    v
按 topic name 注册的 IBufferQueue<T>
    |
    v
BufferQueue<TItem>
    |
    +-- IBufferProducer<TItem>
    +-- BufferPullConsumer<TItem>
    +-- IBufferPartition<TItem>[]
            |
            +-- MemoryBufferPartition<TItem>
            +-- MemoryMappedFileBufferPartition<TItem>
~~~

`BufferQueue<TItem>` 是单个 typed topic 的共享抽象队列父类。它校验 consumer 参数，
阻止同一个 queue 实例中重复创建相同 consumer group，创建
`BufferPullConsumer<TItem>`，在组内分配 partition，并暴露 topic producer。

具体队列只创建自己的存储特定 partition 和 producer：

- `MemoryBufferQueue<T>` 创建
  `MemoryBufferPartition<T>[]` 和 `MemoryBufferProducer<T>`。
- `MemoryMappedFileBufferQueue<T>` 创建
  `MemoryMappedFileBufferPartition<T>[]` 和
  `MemoryMappedFileBufferProducer<T>`。

两个 producer 都使用共享的 `IPartitioner<TItem>`。选定实现会作为 keyed topic
service 注册。共享 partitioner 实现 round-robin 和 PartitionKey 路由，两种存储模式都通过 topic
配置开放这些策略。

存储实现通过 `IBufferPartition<TItem>` 接入通用 queue 和 consumer 逻辑：

~~~csharp
internal interface IBufferPartition<TItem>
{
    int PartitionId { get; }

    void RegisterConsumer(IBufferPartitionConsumer<TItem> consumer);

    void Enqueue(TItem item);

    bool TryPull(string groupName, int batchSize, out IReadOnlyList<TItem>? items);

    void Commit(string groupName);
}
~~~

上层逻辑只依赖该抽象，因此 partition 可以使用不同的存储策略。
`IBufferPartitionConsumer<TItem>` 是 partition 在数据可用后唤醒 consumer 所使用的最小
通知契约。

## 依赖注入

库注册一个公共 `IBufferQueue` 服务。每个 topic 都以 topic name 为 key 注册
`IBufferQueue<T>` 和 `IBufferProducer<T>` 服务。

Memory 注册：

~~~csharp
services.AddBufferQueue(builder =>
{
    builder.UseMemory(memory =>
    {
        memory.AddTopic<Foo>(options =>
        {
            options.TopicName = "topic-foo";
            options.PartitionNumber = 4;
            options.SegmentSize = 1024;
            options.UsePartitionKey(foo => foo.Id);
        });
    });
});
~~~

MemoryMappedFile 注册要求引用 `BufferQueue.MemoryMappedFile` project 或 package。它会传递依赖
核心 package，公共 namespace 和注册 API 保持不变。

~~~csharp
services.AddBufferQueue(builder =>
{
    builder.UseMemoryMappedFile(memoryMappedFile =>
    {
        memoryMappedFile.AddTopic<Foo>(options =>
        {
            options.TopicName = "topic-foo";
            options.PartitionNumber = 4;
            options.SegmentSizeInBytes = 64L * 1024 * 1024;
            options.MaxRetainedConsumedSegments = 2;
            options.DataDirectory = "/var/lib/bufferqueue";
            options.FlushStrategy = MemoryMappedFileFlushStrategy.Batch;
            options.FlushBatchSize = 100;
            options.UsePartitionKey(foo => foo.Id);
        });
    });
});
~~~

MMF topic queue 由 DI 容器创建并持有。Dispose service provider 时会关闭所有 partition view 和
memory-mapped-file handle。Dispose 只负责释放资源，不是显式 flush 边界，也不会为待处理 batch 推进
`producer.offset`。

不同 topic 可以使用不同存储模式，只要 topic name 不重复即可。

## 扩展点

主要扩展点是 `IBufferPartition<TItem>`。新增一种存储实现通常需要：

- 实现一个 `IBufferPartition<TItem>` partition 类型；
- 实现一个负责选择 partition 并调用 `Enqueue` 的 producer；
- 实现一个继承 `BufferQueue<TItem>` 的 queue 类型，把 partition 和 producer 传给父类构造函数；
- 提供 options 和 DI builder 扩展。

存储实现不应重复实现通用 queue 和 consumer 行为。

## 测试策略

测试项目与生产 project 边界保持一致：

- `BufferQueue.Tests` 覆盖核心与 Memory 实现。
- `BufferQueue.MemoryMappedFile.Tests` 覆盖可选的 MMF assembly。

测试覆盖 Memory 生产和消费、手动和自动提交、consumer 等待和唤醒、partition 分配、segment 复用、DI 注册、
MMF 生产和消费、offset 持久化、恢复和未提交重放。这些测试保证两种存储模式共享对外的 queue 语义，同时把
各自的存储行为保留在 partition 抽象之后。
