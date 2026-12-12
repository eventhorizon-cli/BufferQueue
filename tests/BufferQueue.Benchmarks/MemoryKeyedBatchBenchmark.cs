using BenchmarkDotNet.Attributes;
using BenchmarkDotNet.Jobs;
using BufferQueue.Memory;

namespace BufferQueue.Benchmarks;

[SimpleJob(RuntimeMoniker.Net10_0, launchCount: 1, warmupCount: 6, iterationCount: 15, invocationCount: 1)]
public class MemoryKeyedBatchBenchmark
{
    private const int ItemCount = 8388608;
    private const int PartitionCount = 8;
    private ReadOnlyMemory<int> _batch;
    private IBufferProducer<int> _producer = null!;

    [Params(16, 1024, 8192)] public int BatchSize { get; set; }

    [Params(false, true)] public bool Skewed { get; set; }

    [GlobalSetup]
    public void CreateBatch()
    {
        var batch = new int[BatchSize];
        for (var index = 0; index < batch.Length; index++)
        {
            batch[index] = Skewed && index >= PartitionCount ? 1 : index % PartitionCount + 1;
        }

        _batch = batch;
    }

    [IterationSetup]
    public void Setup()
    {
        var options = new MemoryBufferQueueOptions<int>
        {
            TopicName = "keyed-batch",
            PartitionNumber = PartitionCount,
            SegmentSize = ItemCount / PartitionCount
        };
        options.UsePartitionKey(static item => item);
        _producer = new MemoryBufferQueue<int>(options).GetProducer();
    }

    [Benchmark(OperationsPerInvoke = ItemCount)]
    public void ProduceBatch()
    {
        for (var offset = 0; offset < ItemCount; offset += BatchSize)
        {
            _producer.ProduceAsync(_batch).GetAwaiter().GetResult();
        }
    }
}
