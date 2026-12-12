# BufferQueue.MemoryMappedFile

English | [简体中文](README.zh-CN.md)

BufferQueue.MemoryMappedFile is the optional local durable storage provider for
BufferQueue. It stores serialized records in per-partition memory-mapped segment
files and persists producer checkpoints and committed consumer offsets.

The package supports .NET 8 and later. It is designed for one active queue instance and
does not coordinate multiple processes writing to the same topic directory.

## Install

```shell
dotnet add package BufferQueue.MemoryMappedFile
```

The package depends on the core `BufferQueue` package.

## Register a topic

```csharp
using BufferQueue;
using BufferQueue.MemoryMappedFile;

builder.Services.AddBufferQueue(queue =>
{
    queue
        .UseMemoryMappedFile(storage =>
        {
            storage.AddTopic<OrderEvent>(options =>
            {
                options.TopicName = "order-events";
                options.DataDirectory = "/var/lib/bufferqueue";
                options.PartitionNumber = 4;
                options.UsePartitionKey(orderEvent => orderEvent.Id);
                options.SegmentSizeInBytes = 64L * 1024 * 1024;
                options.MaxRetainedConsumedSegments = 2;
            });
        })
        .AddPushCustomers(typeof(Program).Assembly);
});

public sealed record OrderEvent(long Id, decimal Total);
```

System.Text.Json is used by default. The other defaults are:

| Option | Default | Meaning |
| --- | ---: | --- |
| `PartitionNumber` | `1` | Partitions in the topic |
| `SegmentSizeInBytes` | `256 MiB` | Size of each mapped segment file |
| `FlushStrategy` | `Immediate` | Explicitly flush every appended record |
| `FlushBatchSize` | `100` | Records per partition before a Batch flush |
| `MaxRetainedConsumedSegments` | `null` | Disable automatic deletion |
| `DataDirectory` | `Path.Combine(AppContext.BaseDirectory, "bufferqueue")` | Topic storage root |

Use a stable, writable `DataDirectory`. The on-disk path does not contain the
CLR type name, so keep `TopicName` unique across message types within the same
directory. Register each `(message type, topic name)` pair in one storage mode
only.

Production and consumption use the same `IBufferProducer<T>`, `IBufferQueue`,
pull consumer, push consumer, and commit APIs as Memory storage.

Producer calls use round-robin partitioning by default. `UsePartitionKey`
requires a selector delegate. Numeric selectors support the built-in
`INumber<TNumber>` types when their result is a finite integer; they route with
the normalized mathematical modulo of `(key - 1)` and `PartitionNumber`, so
zero and negative keys are accepted. String selectors use a deterministic hash of the complete
UTF-16 key to choose a partition. Equal keys are routed to the
same partition, while different keys can share a partition. The selector should
be deterministic and safe for concurrent calls.

String routing uses XXH3-64 with seed zero over the complete key's canonical UTF-16LE bytes, then
maps the unsigned 64-bit hash modulo `PartitionNumber`. Empty strings are accepted and use the
non-zero XXH3 empty-input hash; null keys are rejected. Routing is ordinal: it performs no Unicode
normalization or unpaired-surrogate replacement. A single partition still selects zero after validation.
On supported little-endian .NET targets, the implementation passes the UTF-16 data directly to
`System.IO.Hashing` without an encoding buffer or managed allocation. MMF topic data is not intended
to move between platforms with different byte order. XXH3 uses SIMD for inputs longer than 240 bytes
(more than 120 UTF-16 code units) when supported; shorter inputs use specialized scalar paths with
the same result. Existing MMF data remains readable, but new writes for a key can
move to another partition after this breaking mapping change; there is no legacy mode.

Keep the selector and `PartitionNumber` unchanged while existing records must
preserve per-key order. Numeric and string routing are deterministic across
process restarts; string routing does not use `string.GetHashCode()`.

Batch production applies this routing to every item. A round-robin batch is not
one partition assignment: selection advances once per item. A key-routed batch
runs its selector for every item and preserves equal-key input order in the
selected partition. Ordering remains per partition rather than global across
the batch.

## Produce

Inject a keyed producer when the topic is fixed at the dependency boundary:

```csharp
using BufferQueue;
using Microsoft.Extensions.DependencyInjection;

public sealed class OrderEventWriter(
    [FromKeyedServices("order-events")] IBufferProducer<OrderEvent> producer)
{
    public ValueTask WriteAsync(OrderEvent orderEvent, CancellationToken cancellationToken = default) =>
        producer.ProduceAsync(orderEvent, cancellationToken);
}
```

For a topic selected at runtime, inject `IBufferQueue` and call
`GetProducer<T>(topicName)`.

`IBufferProducer<T>` directly exposes four core methods, each with an optional
`CancellationToken`:

~~~csharp
ValueTask<bool> TryProduceAsync(T item, CancellationToken cancellationToken = default);
ValueTask<bool> TryProduceAsync(ReadOnlyMemory<T> items, CancellationToken cancellationToken = default);
ValueTask ProduceAsync(T item, CancellationToken cancellationToken = default);
ValueTask ProduceAsync(ReadOnlyMemory<T> items, CancellationToken cancellationToken = default);
~~~

`BufferProducerExtensions` provides only the `IEnumerable<T>` convenience
overloads, which also accept a cancellation token:

~~~csharp
CancellationToken cancellationToken = default;
ReadOnlyMemory<OrderEvent> bufferedEvents = pendingEvents.AsMemory();

await producer.ProduceAsync(bufferedEvents, cancellationToken);
var accepted = await producer.TryProduceAsync(bufferedEvents, cancellationToken);

IEnumerable<OrderEvent> eventsFromAnEnumerable = GetPendingEvents();
await producer.ProduceAsync(eventsFromAnEnumerable, cancellationToken);
~~~

Use `ReadOnlyMemory<T>` when the source is already contiguous or can be exposed
as memory. It is the allocation-conscious core form because it avoids the input
materialization required by a non-array `IEnumerable<T>`. The `IEnumerable<T>` form is
convenient but materializes a non-array input before batch submission. The single-item and
`ReadOnlyMemory<T>` `ProduceAsync` methods are core interface methods, not extensions.

MemoryMappedFile topics are unbounded. `TryProduceAsync` and `ProduceAsync` use
the same cancellation-aware API as Memory storage, but neither waits for capacity
and there is no `FullMode` option. Each batch item is still routed and persisted as
an individual record according to the configured flush strategy.

MMF processes every batch item as a normal record: it selects the partition,
serializes the item, writes its record, and applies the configured flush
strategy. A batch is not a combined record, a single-partition group, or a
batch-level flush unit.

## Pull consumers

Consumers wait asynchronously when no data is available; concurrent notifications wake the consumer without changing partition fairness or commit semantics.

Each yielded batch is an already materialized `IReadOnlyList<T>` snapshot. It exposes `Count` and indexed access while
remaining directly usable with `foreach` and LINQ. Batches remain valid after later pulls,
commits, and storage-segment recycling.

When upgrading to 2.1.0, recompile applications and libraries using these interfaces. Custom implementations, mocks, and push handlers must update their batch parameter or return types to `IReadOnlyList<T>`.

Consumers rotate among readable assigned partitions, starting after the partition that supplied the
previous batch. Empty partitions do not favor lower partition indices. This balances pull
opportunities, not processing time; partition-local order and manual-commit replay are preserved.

Register a hosted worker and create a purpose-named consumer group. This example
commits only after the batch has been processed successfully:

```csharp
using BufferQueue;
using Microsoft.Extensions.Hosting;

builder.Services.AddHostedService<OrderProjectionWorker>();

public sealed class OrderProjectionWorker(IBufferQueue queue) : BackgroundService
{
    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        var consumer = queue.CreatePullConsumer<OrderEvent>(
            new BufferPullConsumerOptions
            {
                TopicName = "order-events",
                GroupName = "order-projection",
                BatchSize = 100,
                AutoCommit = false
            });

        await foreach (var batch in consumer.ConsumeAsync(stoppingToken))
        {
            foreach (var orderEvent in batch)
            {
                await UpdateProjectionAsync(orderEvent, stoppingToken);
            }

            await consumer.CommitAsync();
        }
    }

    private static Task UpdateProjectionAsync(
        OrderEvent orderEvent,
        CancellationToken cancellationToken)
    {
        // Replace with application processing.
        return Task.CompletedTask;
    }
}
```

Use `CreatePullConsumers<T>(options, consumerNumber)` to divide the group's
partitions between multiple consumers. The consumer count cannot exceed the
topic's partition count.

`TryGetLagSnapshot(out BufferConsumerLagSnapshot snapshot)` returns the total byte lag of this pull
consumer's assigned partitions (`Unit = BufferOffsetUnit.Bytes`). It subtracts the group's committed
positions from current in-memory published write positions, including unflushed data. The byte span
includes record framing and segment padding; it is not an item count. Manual Commit includes pulled
but uncommitted batches; Auto Commit excludes a batch before application processing. The query can
run when metrics are collected; concurrent writes or commits make the observation approximate.
`true` with zero is valid; `false` means the snapshot is unavailable.

New data arriving while a consumer becomes idle wakes consumption without requiring another write.

## Push consumers

`AddPushCustomers` in the registration example scans the specified assembly and
starts the discovered Push Consumers as hosted services.
Abstract classes are ignored during this scan.

An auto-commit Push Consumer is suitable when progress may advance before the
application finishes processing the batch:

```csharp
using BufferQueue.PushConsumer;
using Microsoft.Extensions.DependencyInjection;

[BufferPushCustomer(
    topicName: "order-events",
    groupName: "order-indexing",
    batchSize: 100,
    serviceLifetime: ServiceLifetime.Singleton,
    concurrency: 4)]
public sealed class OrderIndexConsumer : IBufferAutoCommitPushConsumer<OrderEvent>
{
    public async Task ConsumeAsync(
        IReadOnlyList<OrderEvent> batch,
        CancellationToken cancellationToken)
    {
        foreach (var orderEvent in batch)
        {
            await IndexAsync(orderEvent, cancellationToken);
        }
    }

    private static Task IndexAsync(
        OrderEvent orderEvent,
        CancellationToken cancellationToken)
    {
        // Replace with application processing.
        return Task.CompletedTask;
    }
}
```

Use a manual-commit Push Consumer when processing must finish before the
persisted consumer offset advances:

```csharp
using BufferQueue.PushConsumer;
using Microsoft.Extensions.DependencyInjection;

[BufferPushCustomer(
    topicName: "order-events",
    groupName: "billing",
    batchSize: 100,
    serviceLifetime: ServiceLifetime.Scoped,
    concurrency: 4)]
public sealed class BillingConsumer : IBufferManualCommitPushConsumer<OrderEvent>
{
    public async Task ConsumeAsync(
        IReadOnlyList<OrderEvent> batch,
        IBufferConsumerCommitter committer,
        CancellationToken cancellationToken)
    {
        foreach (var orderEvent in batch)
        {
            await BillAsync(orderEvent, cancellationToken);
        }

        await committer.CommitAsync();
    }

    private static Task BillAsync(
        OrderEvent orderEvent,
        CancellationToken cancellationToken)
    {
        // Replace with application processing.
        return Task.CompletedTask;
    }
}
```

The `concurrency` value creates that many consumers in the group and cannot
exceed the topic's partition count. Each GroupName has an independent persisted
offset. A manual commit first forces pending log data to a flush boundary and
then persists that group's progress.

A Singleton Push Consumer is reused across batches and concurrent consumer
loops, so it must be thread-safe. Scoped and Transient Push Consumers are
resolved in a new asynchronous DI scope for every batch and are disposed after
the handler completes or throws.

The hosted service tracks each push-consumer loop. During shutdown it cancels the
shared token and waits for every loop, including any handler currently processing
a batch, before `StopAsync` returns. Handler exceptions and loop-level exceptions
are logged with the topic and group, while shutdown cancellation is treated as
normal completion. When a loop exits, its pull consumer unregisters from assigned
partitions so stopped consumers do not receive wake-ups or retain registrations
after shutdown.

## MessagePack

The minimum MessagePack dependency is 3.1.9, which fixes [GHSA-qhrr-8q5h-9q3h](https://github.com/advisories/GHSA-qhrr-8q5h-9q3h).

Reference MessagePack directly from the application so its analyzer and source
generator run in the application project:

```shell
dotnet add package MessagePack
```

Define stable numeric keys and select the built-in serializer. This standalone
example registers a MessagePack-backed topic with Batch flushing and automatic
segment cleanup:

```csharp
using BufferQueue;
using BufferQueue.MemoryMappedFile;
using MessagePack;

builder.Services.AddBufferQueue(queue =>
{
    queue.UseMemoryMappedFile(storage =>
    {
        storage.AddTopic<InventoryChanged>(options =>
        {
            options.TopicName = "inventory-events";
            options.DataDirectory = "/var/lib/bufferqueue";
            options.PartitionNumber = 4;
            options.SegmentSizeInBytes = 64L * 1024 * 1024;
            options.FlushStrategy = MemoryMappedFileFlushStrategy.Batch;
            options.FlushBatchSize = 100;
            options.MaxRetainedConsumedSegments = 2;
            options.Serializer =
                new MessagePackMemoryMappedFileSerializer<InventoryChanged>();
        });
    });
});

[MessagePackObject]
public sealed class InventoryChanged
{
    [Key(0)]
    public long ProductId { get; set; }

    [Key(1)]
    public int QuantityDelta { get; set; }
}
```

Numeric keys, resolvers, compression, security options, and custom formatters
are part of the persisted schema. Do not reuse removed keys. Configured
resolvers and formatters must be thread-safe.

## Unmanaged structs

For fixed-layout unmanaged values, the built-in unmanaged serializer copies the
native in-memory representation. This complete example registers a Quote topic:

```csharp
using System.Runtime.InteropServices;
using BufferQueue;
using BufferQueue.MemoryMappedFile;

builder.Services.AddBufferQueue(queue =>
{
    queue.UseMemoryMappedFile(storage =>
    {
        storage.AddTopic<Quote>(options =>
        {
            options.TopicName = "quotes";
            options.DataDirectory = "/var/lib/bufferqueue";
            options.PartitionNumber = 4;
            options.Serializer =
                UnmanagedMemoryMappedFileSerializer<Quote>.Instance;
        });
    });
});

[StructLayout(LayoutKind.Sequential, Pack = 1)]
public struct Quote
{
    public long Sequence;
    public long Timestamp;
    public double Price;
    public int Quantity;
}
```

Field order, packing, native endianness, runtime, and process architecture are
part of this format. Avoid pointer-sized fields and do not change the layout
while old records remain. The queue still materializes a payload `byte[]`; this
is not a zero-copy reader.

Custom `IMemoryMappedFileSerializer<T>` implementations are also supported.
Serializer instances are shared across partitions and must be thread-safe.

## Flush and commit boundaries

Use Batch flushing when fewer explicit flushes are worth the partial-tail risk:

```csharp
options.FlushStrategy = MemoryMappedFileFlushStrategy.Batch;
options.FlushBatchSize = 100;
```

- `Immediate` explicitly flushes every appended record.
- `Batch` flushes after `FlushBatchSize` records have been appended to a partition.
- Moving to the next segment and committing a consumer always force pending log data to a flush boundary.
- A partial Batch tail is not guaranteed to survive abnormal termination.
- Disposing the service provider closes mapped resources but does not create a pending flush boundary.

A consumer commit flushes pending log data and advances `producer.offset` before
persisting the group's `consumer.offset`. Manual commit therefore provides
at-least-once delivery and may replay an uncommitted batch.

## Recovery and segment cleanup

On startup, BufferQueue treats `producer.offset` as a safe checkpoint and scans
forward over complete records. If `producer.offset` is missing, scanning starts
at `earliest.offset`. Malformed, ahead-of-log, or non-record-aligned checkpoints,
an existing consumer group directory without `consumer.offset`, and missing
segments inside the retained range fail fast instead of silently resetting
progress.

A segment can be deleted only after every known consumer group has committed
past it. Slow, uncommitted, offline, and obsolete groups therefore block
cleanup. `MaxRetainedConsumedSegments` is not a hard disk-usage limit. Remove an
obsolete group only while the queue is stopped, deleting its complete group
directory from every partition.

## Important limits

- MemoryMappedFile does not provide multi-process writer coordination.
- MemoryMappedFile does not currently support bounded capacity.
- Do not reduce `PartitionNumber` for an existing topic.
- Do not change a persisted topic's key selector or partition-key routing behavior.
- A serialized record must fit within one segment.
- Multiple partitions preserve partition order, not global FIFO order.
- Persisted serializer schemas must remain compatible with existing records.

## Links

- [Core BufferQueue package](https://www.nuget.org/packages/BufferQueue/)
- [Repository and documentation](https://github.com/eventhorizon-cli/BufferQueue)
- [Chinese documentation](https://github.com/eventhorizon-cli/BufferQueue/blob/main/README.zh-CN.md)
- [MemoryMappedFile design](https://github.com/eventhorizon-cli/BufferQueue/blob/main/docs/design/memory-mapped-file.md)
- [Issues](https://github.com/eventhorizon-cli/BufferQueue/issues)
