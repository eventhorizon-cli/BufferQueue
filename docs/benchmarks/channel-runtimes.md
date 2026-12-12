# Memory BufferQueue vs. Channel on .NET 10 and .NET 11

[简体中文](channel-runtimes.zh-CN.md) · [All 332 cases](channel-runtimes.csv) · [README charts](../../README.md#production-benchmarks)

The runs used the same Apple M2 Max (12 cores, Arm64, macOS 27.2.1) sequentially on December 12, 2026. Both used
.NET SDK 11.0.100, BenchmarkDotNet 0.16.0-preview.2, Release builds and `MemoryDiagnoser`. The benchmark processes ran
on .NET 10.0.0 and 11.0.0 with their respective built-in `System.Threading.Channels` and the same `net10.0` BufferQueue build.

Each operation processes 8,192 `int` messages. Times are means ± the half-width of the 99.9% confidence interval in µs.
In the CSV, `N` counts retained measurements, `Workers` counts concurrent writers or consumers, not threads, and
`Allocated_B` measures cumulative managed bytes allocated per operation, not peak memory.

## Writes

The [write benchmark](../../tests/BufferQueue.Benchmarks/ChannelVsMemoryBufferQueueProduceBenchmark.cs) submits 12 chunks
to the thread pool via `Task.Run`. The 12 concurrent writers share a single producer or Channel. BufferQueue uses
round-robin routing, not partition keys. Per-item APIs make 8,192 calls and the batch API makes 12. Timing includes
creation and scheduling. Bounded capacity is 8,192, so writers never wait for readers to free space.

| Partition | Mode | API | .NET 10 | .NET 11 |
|---:|---|---|---:|---:|
| 1 | unbounded | Channel WriteAsync | 311.2 ± 5.0 | 331.1 ± 2.4 |
| 1 | unbounded | BufferQueue item | 280.4 ± 5.4 | 318.5 ± 3.0 |
| 1 | unbounded | BufferQueue batch | 60.3 ± 0.5 | 59.3 ± 0.3 |
| 1 | bounded | Channel WriteAsync | 383.3 ± 2.8 | 462.1 ± 7.3 |
| 1 | bounded | BufferQueue item | 307.4 ± 1.4 | 354.6 ± 1.6 |
| 1 | bounded | BufferQueue batch | 60.2 ± 10.6 | 59.6 ± 0.5 |
| 12 | unbounded | Channel WriteAsync | 319.7 ± 4.4 | 330.2 ± 3.1 |
| 12 | unbounded | BufferQueue item | 312.6 ± 4.7 | 389.8 ± 3.2 |
| 12 | unbounded | BufferQueue batch | 31.2 ± 0.6 | 31.1 ± 0.3 |
| 12 | bounded | Channel WriteAsync | 390.3 ± 4.8 | 474.0 ± 6.4 |
| 12 | bounded | BufferQueue item | 354.3 ± 1.5 | 388.1 ± 4.1 |
| 12 | bounded | BufferQueue batch | 36.2 ± 2.9 | 32.5 ± 0.4 |

Partition count applies only to BufferQueue. Channel always uses one instance. With 12 partitions in unbounded mode,
batch writes took about 31 µs on both runtimes, while per-item BufferQueue writes rose from 312.6 to 389.8 µs, about 25%.
This compares two runtimes, not two revisions of the library.

## Reads

Both [unbounded](../../tests/BufferQueue.Benchmarks/UnboundedChannelVsMemoryBufferQueueConsumeBenchmark.cs) and
[bounded](../../tests/BufferQueue.Benchmarks/BoundedChannelVsMemoryBufferQueueConsumeBenchmark.cs) runs prefill queues
before timing. Each consumer or reader runs one loop. BufferQueue uses `BatchSize = 10` in this table. Manual commits
each batch. Native `ReadAllAsync` and synchronous `TryRead` do not batch, so all charts and comparisons use their
`BatchSize = 1` rows. The CSV preserves every repeated baseline.

| Partition / Consumer | Mode | API | .NET 10 | .NET 11 |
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

Each iteration drains one queue and falls short of BenchmarkDotNet's recommended 100 ms. The OS denied elevated process
priority. Scheduling can affect measurements; not all differences can be attributed to the runtime. The CSV includes
the 12-partition, one-consumer configuration and batch sizes 1, 10, 50, 100 and 1000.

## Batch allocations

The [Channel array adapter](../../tests/BufferQueue.Benchmarks/ChannelBatchConsumption.cs) allocates a fresh array per
batch, exposing only the filled prefix of the last array. BufferQueue uses `Count()` and Channel arrays use `Length`;
neither performs per-item business processing. This .NET 11 table compares 12 partitions and 12 consumers against
12 readers sharing one Channel at `BatchSize = 100`. The native per-item reference does not return retainable batches.

| API | unbounded time | unbounded allocated (B) | bounded time | bounded allocated (B) |
|---|---:|---:|---:|---:|
| ReadAllAsync | 3627.6 ± 197.6 | 4720 | 1353.3 ± 200.2 | 5352 |
| ReadAllAsync + arrays | 3274.6 ± 157.3 | 42512 | 1510.7 ± 182.7 | 41944 |
| Auto | 17.6 ± 1.9 | 41888 | 19.3 ± 2.2 | 41888 |
| Manual | 19.1 ± 2.6 | 41888 | 17.3 ± 1.0 | 41888 |

These paths were measured independently. Subtracting their means does not isolate batching overhead. See also
[single-partition read allocations](channel-net11-single-read-allocations.svg). The earlier .NET 10 reports for
[one partition](memory-single-partition.md), [multiple partitions](memory-multi-partition.md) and [array batching](channel-batch-aggregation.md)
retain their original results and are not the baseline for this comparison.

## Reproduction

Run from the repository root. Each case uses one launch and six warmups. Writes use 15 measurements targeting 150 ms
per iteration. Reads use 20 measurements with one drain per iteration. Multi-partition count and writer concurrency
follow `Environment.ProcessorCount`, which was 12 here. Each runtime ran 16 write and 150 read cases.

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
