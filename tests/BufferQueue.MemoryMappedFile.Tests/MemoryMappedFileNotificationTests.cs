namespace BufferQueue.MemoryMappedFile.Tests;

public class MemoryMappedFileNotificationTests
{
    [Fact]
    public async Task Registering_Consumer_During_Notification_Does_Not_Lose_Wakeup()
    {
        using var temporaryDirectory = new TemporaryDirectory();
        using var partition = new MemoryMappedFileBufferPartition<int>(0, new()
        {
            TopicName = "notifications",
            DataDirectory = temporaryDirectory.Path,
            SegmentSizeInBytes = 1024
        });
        using var notificationEntered = new ManualResetEventSlim();
        using var releaseNotification = new ManualResetEventSlim();
        var blocker = new Consumer("blocker")
        {
            OnNotify = () =>
            {
                notificationEntered.Set();
                Assert.True(releaseNotification.Wait(TimeSpan.FromSeconds(5)));
            }
        };
        partition.RegisterConsumer(blocker);

        var existing = new BufferPullConsumer<int>(new BufferPullConsumerOptions
        {
            TopicName = "notifications",
            GroupName = "existing",
            AutoCommit = true,
            BatchSize = 1
        });
        existing.AssignPartitions(partition);
        using var cancellation = new CancellationTokenSource(TimeSpan.FromSeconds(5));
        await using var existingReader = existing.ConsumeAsync(cancellation.Token).GetAsyncEnumerator();
        var existingRead = existingReader.MoveNextAsync().AsTask();
        Assert.False(existingRead.IsCompleted);

        Task? enqueueTask = null;
        BufferPullConsumer<int>? added = null;
        try
        {
            enqueueTask = Task.Run(() => partition.Enqueue(1));
            Assert.True(notificationEntered.Wait(TimeSpan.FromSeconds(5)));

            added = new BufferPullConsumer<int>(new BufferPullConsumerOptions
            {
                TopicName = "notifications",
                GroupName = "added",
                AutoCommit = true,
                BatchSize = 1
            });
            await Task.Run(() => added.AssignPartitions(partition)).WaitAsync(TimeSpan.FromSeconds(5));
            await using var addedReader = added.ConsumeAsync(cancellation.Token).GetAsyncEnumerator();

            releaseNotification.Set();
            await enqueueTask.WaitAsync(TimeSpan.FromSeconds(5));

            Assert.True(await existingRead.WaitAsync(TimeSpan.FromSeconds(5)));
            Assert.Equal(new[] { 1 }, existingReader.Current);
            Assert.True(await addedReader.MoveNextAsync().AsTask().WaitAsync(TimeSpan.FromSeconds(5)));
            Assert.Equal(new[] { 1 }, addedReader.Current);

            var addedRead = addedReader.MoveNextAsync().AsTask();
            Assert.False(addedRead.IsCompleted);
            partition.Enqueue(2);
            Assert.True(await addedRead.WaitAsync(TimeSpan.FromSeconds(5)));
            Assert.Equal(new[] { 2 }, addedReader.Current);
        }
        finally
        {
            releaseNotification.Set();
            if (enqueueTask is not null)
            {
                await enqueueTask.WaitAsync(TimeSpan.FromSeconds(5));
            }

            existing.UnassignPartitions();
            added?.UnassignPartitions();
            partition.UnregisterConsumer(blocker);
        }
    }

    [Fact]
    public void Enqueue_Uses_One_Consumer_Snapshot_Per_Record()
    {
        using var temporaryDirectory = new TemporaryDirectory();
        using var partition = new MemoryMappedFileBufferPartition<int>(0, new()
        {
            TopicName = "notifications",
            DataDirectory = temporaryDirectory.Path,
            SegmentSizeInBytes = 1024
        });
        var replacement = new Consumer("replacement");
        var original = new Consumer("original");
        original.OnNotify = () =>
        {
            partition.UnregisterConsumer(original);
            partition.RegisterConsumer(replacement);
        };
        var other = new Consumer("other");
        partition.RegisterConsumer(original);
        partition.RegisterConsumer(original);
        partition.RegisterConsumer(other);

        partition.Enqueue(1);
        Assert.Equal(1, original.Notifications);
        Assert.Equal(1, other.Notifications);
        Assert.Equal(0, replacement.Notifications);

        partition.Enqueue(2);
        Assert.Equal(1, original.Notifications);
        Assert.Equal(2, other.Notifications);
        Assert.Equal(1, replacement.Notifications);
    }

    private sealed class Consumer(string groupName) : IBufferPartitionConsumer<int>
    {
        public string GroupName => groupName;
        public int Notifications { get; private set; }
        public Action? OnNotify { get; set; }

        public void NotifyNewDataAvailable(IBufferPartition<int> partition)
        {
            Notifications++;
            OnNotify?.Invoke();
        }
    }
}
