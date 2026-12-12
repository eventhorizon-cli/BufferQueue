using BenchmarkDotNet.Attributes;
using BenchmarkDotNet.Jobs;
using BufferQueue.MemoryMappedFile;

namespace BufferQueue.Benchmarks;

[SimpleJob(RuntimeMoniker.Net10_0, launchCount: 1, warmupCount: 6, iterationCount: 15, invocationCount: 1)]
public class MemoryMappedFileAppendBenchmark
{
    private const int ItemCount = 2097152;
    private MemoryMappedFileBufferQueue<int> _queue = null!;
    private IBufferProducer<int> _producer = null!;
    private string _directory = null!;

    [Params(0, 1, 4)] public int GroupCount { get; set; }

    [IterationSetup]
    public void Setup()
    {
        _directory = Directory.CreateTempSubdirectory().FullName;
        _queue = new MemoryMappedFileBufferQueue<int>(new MemoryMappedFileBufferQueueOptions<int>
        {
            TopicName = "mmf-append",
            DataDirectory = _directory,
            SegmentSizeInBytes = 32 * 1024 * 1024,
            FlushStrategy = MemoryMappedFileFlushStrategy.Batch,
            FlushBatchSize = ItemCount + 2,
            Serializer = UnmanagedMemoryMappedFileSerializer<int>.Instance
        });
        _producer = _queue.GetProducer();
        _producer.ProduceAsync(0).GetAwaiter().GetResult();
        for (var group = 0; group < GroupCount; group++)
        {
            _queue.CreateConsumer(new BufferPullConsumerOptions
            {
                TopicName = _producer.TopicName,
                GroupName = $"group-{group}"
            });
        }
    }

    [Benchmark(OperationsPerInvoke = ItemCount)]
    public void Append()
    {
        for (var item = 0; item < ItemCount; item++)
        {
            _producer.ProduceAsync(item).GetAwaiter().GetResult();
        }
    }

    [IterationCleanup]
    public void Cleanup()
    {
        _queue.Dispose();
        Directory.Delete(_directory, recursive: true);
    }
}
