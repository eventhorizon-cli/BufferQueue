# BufferQueue benchmarks

This project uses BenchmarkDotNet 0.16.0-preview.2 with `MemoryDiagnoser`. The .NET 10 SDK builds `net10.0`;
the .NET 11 SDK also builds `net11.0`. The [Channel comparison](../../docs/benchmarks/channel-runtimes.md)
uses `-f` to select the runtime for both writes and reads. Other benchmarks with an explicit `RuntimeMoniker`
still use that runtime. See also [keyed Memory batches and MMF appends](../../docs/benchmarks/producer-hot-paths.md).

Run commands from the repository root:

~~~sh
# List available benchmarks
dotnet run --project tests/BufferQueue.Benchmarks/BufferQueue.Benchmarks.csproj --configuration Release --framework net10.0 -- --list flat

# Run one benchmark class (or add a method name after the class)
dotnet run --project tests/BufferQueue.Benchmarks/BufferQueue.Benchmarks.csproj --configuration Release --framework net10.0 -- --filter '*MemorySparseBatchBenchmark*'

# Run the standalone CSV probe
dotnet run --project tests/BufferQueue.Benchmarks/BufferQueue.Benchmarks.csproj --configuration Release --framework net10.0 -- --batch-enumeration-probe
~~~

## Workload guide

| Scenario | Representative comparisons |
| --- | --- |
| Production and routing | [Channel vs. Memory writes](ChannelVsMemoryBufferQueueProduceBenchmark.cs), [single-item routing strategies](MemoryBufferPartitionerBenchmark.cs), [keyed batches](MemoryKeyedBatchBenchmark.cs), [string key length](StringPartitionRoutingBenchmark.cs) |
| Reads and scheduling | [Channel vs. Memory reads](ChannelReadPathBenchmark.cs), [auto vs. manual commit for sparse batches](MemorySparseBatchBenchmark.cs), [pull scheduling across partition layouts](PullConsumerSchedulingBenchmark.cs) |
| Storage and serialization | Memory vs. MMF [writes](MemoryVsMemoryMappedFileBufferQueueProduceBenchmark.cs) and [reads](MemoryVsMemoryMappedFileBufferQueueConsumeBenchmark.cs), [MMF appends by group count](MemoryMappedFileAppendBenchmark.cs), [serialization and deserialization](MemoryMappedFileSerializerBenchmark.cs) |
| Consumer progress | [Commit modes and group counts](MemoryCommitModeBenchmark.cs), [lag queries and periodic sampling](ConsumerLagSnapshotBenchmark.cs) |

## Batch-enumeration probe

[BatchEnumerationProbe](BatchEnumerationProbe.cs) runs outside BenchmarkDotNet when `--batch-enumeration-probe` is the only argument. It drains prefilled queues synchronously and reports average elapsed time and average current-thread allocation per drain. Memory cases compare `foreach` with `Count()`; Channel cases use `foreach` only. The probe does not compare indexed loops or measure end-to-end asynchronous throughput.
