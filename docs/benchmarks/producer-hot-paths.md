# Keyed Memory batches and MMF appends

[简体中文](producer-hot-paths.zh-CN.md)

## Memory: keyed batches

At 16 items per batch, mean time per item fell by 29.8% to 36.3%. At 1,024 and 8,192 items, the main gain was lower allocation. Time changed by at most 3% in either direction, with the uniform 8,192-item case taking 3.0% longer.

[MemoryKeyedBatchBenchmark](../../tests/BufferQueue.Benchmarks/MemoryKeyedBatchBenchmark.cs) writes 8,388,608 `int` values from one producer to eight unbounded Memory partitions using `ProduceAsync(ReadOnlyMemory<int>)`. Uniform batches cycle through keys 1 to 8. Skewed batches send one item to each partition, then all remaining items to the first partition. Timing includes additional segments allocated during appends but excludes queue setup. One index array now tracks the input order within each partition, replacing the per-partition `List<T>` allocations and growth.

| Items/batch | Distribution | Before ns/item | After ns/item | Time change | Million items/s (before → after) | B/item (before → after) |
| ---: | --- | ---: | ---: | ---: | ---: | ---: |
| 16 | Uniform | 14.213 ± 0.169 | 9.980 ± 0.136 | -29.8% | 70.36 → 100.20 | 42 → 8 |
| 16 | Skewed | 15.876 ± 0.133 | 10.111 ± 0.105 | -36.3% | 62.99 → 98.90 | 53 → 10 |
| 1,024 | Uniform | 5.667 ± 0.149 | 5.547 ± 0.156 | -2.1% | 176.46 → 180.26 | 9 → 4 |
| 1,024 | Skewed | 5.578 ± 0.058 | 5.486 ± 0.033 | -1.6% | 179.28 → 182.27 | 12 → 8 |
| 8,192 | Uniform | 5.140 ± 0.232 | 5.294 ± 0.172 | +3.0% | 194.57 → 188.90 | 8 → 4 |
| 8,192 | Skewed | 5.344 ± 0.081 | 5.214 ± 0.045 | -2.4% | 187.13 → 191.80 | 12 → 8 |

Some Memory iterations were shorter than BenchmarkDotNet's recommended 100 ms. The before and after intervals overlap for both larger uniform batches, so these results do not establish a consistent speedup or slowdown for large batches. The Channel comparison in the root README uses default round-robin routing, which bypasses this grouping code.

## MMF: appends between flushes

[MemoryMappedFileAppendBenchmark](../../tests/BufferQueue.Benchmarks/MemoryMappedFileAppendBenchmark.cs) writes 2,097,152 individual `int` values to one partition using the unmanaged serializer and `Batch` flushing. Setup creates the mapping and registers groups that do not pull. The timed loop does not roll over a segment, explicitly flush or commit consumer offsets. These figures do not measure durable throughput with the default `Immediate` strategy.

| Groups | Before ns/item | After ns/item | Time change | Million items/s (before → after) | B/item (before → after) |
| ---: | ---: | ---: | ---: | ---: | ---: |
| 0 | 76.644 ± 0.572 | 62.154 ± 0.433 | -18.9% | 13.05 → 16.09 | 64 → 0 |
| 1 | 86.229 ± 0.552 | 63.072 ± 0.316 | -26.9% | 11.60 → 15.86 | 96 → 0 |
| 4 | 107.211 ± 1.188 | 66.964 ± 0.261 | -37.5% | 9.33 → 14.93 | 120 → 0 |

The producer now writes the little-endian length directly and rebuilds the notification array only when consumer membership changes. The 0 B figures are managed bytes per item reported by `MemoryDiagnoser` for this workload, not a zero-allocation guarantee for other serializers or a zero-copy claim.

## Reproduction

The runs used the same Apple M2 Max (12 cores, Arm64, macOS 27.2.1), first with production code at `56af9b0`, then with the optimized code. Use the same new benchmarks and their `Program.cs` registrations on the baseline. Both runs used .NET SDK 11.0.100, .NET 10.0.0, BenchmarkDotNet 0.15.8 and Release builds. Each case used one launch, six warmups, 15 measurement iterations and one invocation per iteration. Times are means ± the half-width of the 99.9% confidence interval. Throughput uses unrounded means.

To reproduce these measurements, use separate working copies for the baseline and optimized code. In both copies, use the benchmark project file from `56af9b0` (`net10.0`, BenchmarkDotNet 0.15.8) with the two benchmark classes and `Program.cs` from the optimized revision. The current project uses BenchmarkDotNet 0.16.0-preview.2 for .NET 11 support, so running the command unchanged in the current checkout uses a different harness version.

~~~sh
dotnet run --project tests/BufferQueue.Benchmarks -c Release -f net10.0 -- \
  --filter '*MemoryKeyedBatchBenchmark*' '*MemoryMappedFileAppendBenchmark*' --exporters json
~~~
