/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */

using System.IO.Compression;
using System.Runtime.CompilerServices;
using System.Security.Cryptography;
using OpenDAL.Layer;
using OpenDAL.Options;

namespace OpenDAL.Tests;

public sealed class StreamLifecycleTest
{
    private static readonly TimeSpan Limit = TimeSpan.FromSeconds(30);

    private static CancellationToken CT => TestContext.Current.CancellationToken;

    public static MatrixTheoryData<bool, bool, bool> ThreeFlags => new(
        [false, true],
        [false, true],
        [false, true]);

    public static MatrixTheoryData<string, bool, bool> DisposalsWithoutComplete => new(
        [nameof(Stream.Dispose), nameof(Stream.DisposeAsync), nameof(Stream.Close)],
        [false, true],
        [false, true]);

    [Theory]
    [InlineData(0)]
    [InlineData(-16)]
    public void OpenWriteStream_NonPositiveBufferSize_ValidatesBeforeNativeCreation(int bufferSize)
    {
        using var op = new Operator("memory");

        // A directory path is rejected by native stream creation with OpenDALException,
        // so receiving ArgumentOutOfRangeException proves bufferSize is validated first.
        Assert.Throws<OpenDALException>(() => op.OpenWriteStream("dir/"));
        Assert.Throws<ArgumentOutOfRangeException>(() => op.OpenWriteStream("dir/", bufferSize: bufferSize));
    }

    [Fact]
    public void UndisposedStreams_GcFinalizationDoesNotCommitIncompleteWritesAndAllowsOperatorDispose()
    {
        using var executor = new Executor(1);
        using var op = new Operator("memory", executor: executor);
        using var fs = new TemporaryFs(atomicWrite: true, executor);

        var sourcePayload = new byte[64 * 1024];
        Random.Shared.NextBytes(sourcePayload);
        op.Write("finalizer-read-source", sourcePayload);

        var (inputRef, outputRef) = OpenStreamsWithoutDisposing(op, fs.Op);

        ForceFullCollectionUntilCollected(inputRef, outputRef);

        Assert.False(inputRef.IsAlive);
        Assert.False(outputRef.IsAlive);
        // Finalization must only free the native output stream handle and must
        // never perform blocking I/O, such as an abort, or commit uncommitted bytes.
        Assert.False(fs.Op.Exists("finalizer-uncommitted-output"));
        Assert.Equal(1, fs.CountStagedFiles());
    }

    [MethodImpl(MethodImplOptions.NoInlining)]
    private static (WeakReference InputRef, WeakReference OutputRef) OpenStreamsWithoutDisposing(Operator op, Operator target)
    {
        var input = op.OpenReadStream("finalizer-read-source");
        // Pull a chunk into currentChunk and leave the rest unread so finalization
        // must release both the native chunk buffer and the stream handle.
        Assert.NotEqual(-1, input.ReadByte());

        var output = target.OpenWriteStream("finalizer-uncommitted-output", abortOnDispose: true);
        output.Write("uncommitted"u8);
        output.Flush();

        return (new WeakReference(input), new WeakReference(output));
    }

    [Fact]
    public void InputStream_ReadReturnsBufferedBytesBeforeFetchError()
    {
        using var op = new Operator("memory");
        const string path = "read-fetch-error";
        op.Write(path, "0123456789abcdefghij"u8.ToArray());
        using var input = op.OpenReadStream(path, new ReadOptions { Chunk = 10 });

        var buffer = new byte[10];
        Assert.Equal(0, input.Read(buffer, 0, 0));
        Assert.Equal(5, input.Read(buffer, 0, 5));

        op.Delete(path);

        Assert.Equal(5, input.Read(buffer, 0, buffer.Length));
        Assert.Equal("56789"u8.ToArray(), buffer[..5]);
        var error = Assert.Throws<OpenDALException>(() => input.Read(buffer, 0, buffer.Length));
        Assert.Equal(ErrorCode.NotFound, error.Code);
    }

    [Fact]
    public async Task InputStream_ReadAsyncReturnsBufferedBytesBeforeFetchError()
    {
        using var op = new Operator("memory");
        const string path = "read-fetch-error";
        await op.WriteAsync(path, "0123456789abcdefghij"u8.ToArray(), cancellationToken: CT);
        using var input = op.OpenReadStream(path, new ReadOptions { Chunk = 10 });

        var buffer = new byte[10];
        Assert.Equal(0, await input.ReadAsync(buffer, 0, 0, CT));
        Assert.Equal(5, await input.ReadAsync(buffer, 0, 5, CT));

        await op.DeleteAsync(path, cancellationToken: CT);

        Assert.Equal(5, await input.ReadAsync(buffer, 0, buffer.Length, CT));
        Assert.Equal("56789"u8.ToArray(), buffer[..5]);
        var error = await Assert.ThrowsAsync<OpenDALException>(() => input.ReadAsync(buffer, 0, buffer.Length, CT));
        Assert.Equal(ErrorCode.NotFound, error.Code);
    }

    [Fact]
    public void AsyncState_DisposeCancellationBeforeBind_DoesNotLeakRegistration()
    {
        using var cts = new CancellationTokenSource();
        var weakRef = CreateCompletedThenBoundAsyncState(cts.Token);

        ForceFullCollectionUntilCollected(weakRef);

        Assert.False(weakRef.IsAlive);
        GC.KeepAlive(cts);
    }

    [MethodImpl(MethodImplOptions.NoInlining)]
    private static WeakReference CreateCompletedThenBoundAsyncState(CancellationToken token)
    {
        var state = new AsyncState<int>();
        state.DisposeCancellation();
        state.Completion.TrySetResult(42);
        state.BindCancellation(token);
        return new WeakReference(state);
    }

    [Fact]
    public void AsyncState_ConcurrentBindAndDisposeCancellation_DoesNotLeakRegistrations()
    {
        using var cts = new CancellationTokenSource();
        var refs = RunConcurrentBindAndDisposeRace(cts.Token);

        ForceFullCollectionUntilCollected(refs);

        Assert.All(refs, r => Assert.False(r.IsAlive));
        GC.KeepAlive(cts);
    }

    [MethodImpl(MethodImplOptions.NoInlining)]
    private static WeakReference[] RunConcurrentBindAndDisposeRace(CancellationToken token)
    {
        const int iterations = 1000;
        var refs = new WeakReference[iterations];

        for (var i = 0; i < iterations; i++)
        {
            refs[i] = RunSingleBindAndDisposeRace(token);
        }

        return refs;
    }

    [MethodImpl(MethodImplOptions.NoInlining)]
    private static WeakReference RunSingleBindAndDisposeRace(CancellationToken token)
    {
        var state = new AsyncState<int>();
        using var gate = new ManualResetEventSlim(false);

        var disposeTask = Task.Run(() =>
        {
            gate.Wait();
            state.DisposeCancellation();
            state.Completion.TrySetResult(1);
        });

        var bindTask = Task.Run(() =>
        {
            gate.Wait();
            state.BindCancellation(token);
        });

        gate.Set();
        Task.WaitAll(disposeTask, bindTask);
        return new WeakReference(state);
    }

    [Fact]
    public void AsyncOperations_SharedLongLivedCancellationToken_ReclaimsCompletedTasks()
    {
        using var op = new Operator("memory");
        op.Write("shared-cts-file", "hello"u8.ToArray());
        using var cts = new CancellationTokenSource();

        var taskRefs = RunConcurrentOpsWithSharedToken(op, cts.Token);

        ForceFullCollectionUntilCollected(taskRefs);

        Assert.All(taskRefs, r => Assert.False(r.IsAlive));
        GC.KeepAlive(cts);
    }

    [MethodImpl(MethodImplOptions.NoInlining)]
    private static WeakReference[] RunConcurrentOpsWithSharedToken(Operator op, CancellationToken token)
    {
        const int count = 500;
        var tasks = new Task[count];
        var refs = new WeakReference[count];

        for (var i = 0; i < count; i++)
        {
            var task = (i & 1) == 0
                ? (Task)op.ExistsAsync("shared-cts-file", token)
                : op.ReadAsync("shared-cts-file", cancellationToken: token);
            tasks[i] = task;
            refs[i] = new WeakReference(task);
        }

        Task.WaitAll(tasks);
        return refs;
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void OutputStream_FailedFlushBuffered_PoisonsStreamAndDoesNotReplayOnDispose(bool abortOnDispose)
    {
        using var baseOp = new Operator("memory");
        using var throttled = baseOp.WithLayer(new ThrottleLayer(bandwidth: 4, burst: 4));

        var output = throttled.OpenWriteStream(
            "failed-flush-sync", bufferSize: 16, abortOnDispose: abortOnDispose);
        try
        {
            // 8 bytes exceeds the 4-byte burst, so native write fails with RateLimited.
            output.Write(new byte[8]);
            var ex = Assert.Throws<OpenDALException>(output.Flush);
            Assert.Equal(ErrorCode.RateLimited, ex.Code);

            Assert.False(output.CanWrite);
            Assert.Throws<InvalidOperationException>(() => output.Write(new byte[1]));
            Assert.Throws<InvalidOperationException>(output.Flush);
            Assert.Same(ex, Assert.Throws<InvalidOperationException>(output.Complete).InnerException);
        }
        finally
        {
            output.Dispose();
        }

        Assert.False(baseOp.Exists("failed-flush-sync"));
    }

    [Theory(Timeout = 30_000)]
    [MemberData(nameof(ThreeFlags))]
    public async Task OutputStream_CanceledCompleteAsync_PoisonsStreamAndCanBeDisposed(
        bool duringClose, bool useAsync, bool abortOnDispose)
    {
        // One worker thread starts native calls in the order of their submission.
        using var executor = new Executor(1);
        using var fs = new TemporaryFs(atomicWrite: true, executor);
        using var limited = fs.Op.WithLayer(new ConcurrentLimitLayer(1));

        // This stream holds the only permit, so calls on other streams wait.
        using var blocker = limited.OpenWriteStream("blocker", abortOnDispose: true);
        blocker.WriteByte(1);
        blocker.Flush();

        var output = limited.OpenWriteStream("canceled-complete-async", abortOnDispose: abortOnDispose);
        if (!duringClose)
        {
            await output.WriteAsync(new byte[4], CT);
        }

        // CompleteAsync submits a native write if there is buffered data, and the
        // native close otherwise.
        using var cancelCts = CancellationTokenSource.CreateLinkedTokenSource(CT);
        var completion = output.CompleteAsync(cancelCts.Token);

        // The native call has started once this later one, which needs no permit, is
        // done. Otherwise, an abort could overtake it.
        await fs.Op.ExistsAsync("later-call", CT);
        Assert.False(completion.IsCompleted);
        cancelCts.Cancel();

        var canceled = await Assert.ThrowsAnyAsync<OperationCanceledException>(() => completion);

        Assert.False(output.CanWrite);
        await Assert.ThrowsAsync<InvalidOperationException>(async () => await output.WriteAsync(new byte[1], CT));
        var rejected = await Assert.ThrowsAsync<InvalidOperationException>(() => output.CompleteAsync(CT));
        Assert.Same(canceled, rejected.InnerException);

        var disposal = Task.Run(() => DisposeAsync(output, useAsync), CT);
        if (!abortOnDispose)
        {
            // Only an abort has to wait for the native call.
            await disposal.WaitAsync(Limit, CT);
        }

        blocker.Dispose();
        await disposal.WaitAsync(Limit, CT);
        await limited.WriteAsync("after-canceled-call", [1], cancellationToken: CT).WaitAsync(Limit, CT);

        // Cancellation does not stop the native call. A close still commits, and an
        // abort cannot undo that. After a write, nothing closes the native writer.
        Assert.Equal(duringClose, await fs.Op.ExistsAsync("canceled-complete-async", CT));
        Assert.Equal(duringClose || abortOnDispose ? 0 : 1, fs.CountStagedFiles());
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task OutputStream_FailedCloseAsync_PoisonsStreamAndDoesNotRetryOnDisposeAsync(bool abortOnDispose)
    {
        using var op = new Operator("memory");
        const string path = "failed-close-async";
        await op.WriteAsync(path, new byte[16], cancellationToken: CT);

        var output = op.OpenWriteStream(
            path, new WriteOptions { IfNotExists = true }, abortOnDispose: abortOnDispose);
        try
        {
            await output.WriteAsync(new byte[32], CT);
            // The memory backend checks IfNotExists on close, so flushing first
            // guarantees CompleteAsync reaches native close_async with an empty buffer.
            await output.FlushAsync(CT);

            var ex = await Assert.ThrowsAsync<OpenDALException>(() => output.CompleteAsync(CT));
            Assert.Equal(ErrorCode.ConditionNotMatch, ex.Code);
            Assert.False(output.CanWrite);
            await Assert.ThrowsAsync<InvalidOperationException>(async () => await output.WriteAsync(new byte[1], CT));
            await Assert.ThrowsAsync<InvalidOperationException>(() => output.FlushAsync(CT));
            await Assert.ThrowsAsync<InvalidOperationException>(() => output.CompleteAsync(CT));

            // Remove the existing object before disposal so a retry of close_async()
            // during DisposeAsync() would visibly recreate the path.
            await op.DeleteAsync(path, cancellationToken: CT);
        }
        finally
        {
            await output.DisposeAsync();
        }

        Assert.False(await op.ExistsAsync(path, CT));
    }

    [Theory]
    [MemberData(nameof(ThreeFlags))]
    public async Task OutputStream_AbortRemovesStagedWriteAndDiscardsManagedBuffer(
        bool useAsync, bool failFlush, bool abortOnDispose)
    {
        using var fs = new TemporaryFs(atomicWrite: true);
        const string path = "target.txt";
        var committed = "previous contents"u8.ToArray();
        fs.Op.Write(path, committed);
        using var throttled = fs.Op.WithLayer(new ThrottleLayer(bandwidth: 4, burst: 4));

        var output = throttled.OpenWriteStream(path, bufferSize: 16, abortOnDispose: abortOnDispose);
        try
        {
            output.Write("part"u8);
            output.Flush();
            Assert.Equal(1, fs.CountStagedFiles());

            // This tail exceeds the throttle burst. Abort must discard it without flushing.
            output.Write("discarded"u8);
            OpenDALException? error = null;
            if (failFlush)
            {
                error = useAsync
                    ? await Assert.ThrowsAsync<OpenDALException>(() => output.FlushAsync(CT))
                    : Assert.Throws<OpenDALException>(output.Complete);
                Assert.Equal(ErrorCode.RateLimited, error.Code);
                Assert.False(output.CanWrite);
            }

            if (!abortOnDispose)
            {
                if (useAsync)
                {
                    await output.AbortAsync();
                    await Assert.ThrowsAsync<InvalidOperationException>(output.AbortAsync);
                }
                else
                {
                    output.Abort();
                    Assert.Throws<InvalidOperationException>(output.Abort);
                }

                Assert.False(output.CanWrite);
                Assert.Throws<InvalidOperationException>(() => output.WriteByte(1));
                Assert.Same(error, Assert.Throws<InvalidOperationException>(output.Complete).InnerException);
                Assert.Equal(0, fs.CountStagedFiles());
            }
        }
        finally
        {
            await DisposeAsync(output, useAsync);
        }

        Assert.Equal(0, fs.CountStagedFiles());
        Assert.Throws<ObjectDisposedException>(output.Abort);
        Assert.Equal(committed, fs.Op.Read(path));
    }

    [Theory]
    [MemberData(nameof(DisposalsWithoutComplete))]
    public async Task OutputStream_DisposedWithoutComplete_KeepsPreviousObject(
        string method, bool flush, bool abortOnDispose)
    {
        using var op = new Operator("memory");
        op.Write("target", "previous"u8.ToArray());

        var output = op.OpenWriteStream("target", abortOnDispose: abortOnDispose);
        output.Write("discarded"u8);
        if (flush)
        {
            output.Flush();
        }

        switch (method)
        {
            case nameof(Stream.Dispose):
                output.Dispose();
                break;
            case nameof(Stream.DisposeAsync):
                await output.DisposeAsync();
                break;
            case nameof(Stream.Close):
                output.Close();
                break;
        }

        Assert.Throws<ObjectDisposedException>(output.Complete);
        Assert.Equal("previous"u8.ToArray(), op.Read("target"));
    }

    [Theory]
    [InlineData(false, false)]
    [InlineData(false, true)]
    [InlineData(true, false)]
    [InlineData(true, true)]
    public async Task OutputStream_FailedSource_KeepsPreviousObjectAndSourceError(bool useAsync, bool abortOnDispose)
    {
        using var sourceOp = new Operator("memory");
        sourceOp.Write("source", new byte[64]);
        using var target = new TemporaryFs(atomicWrite: true);
        target.Op.Write("target", "previous"u8.ToArray());

        var error = await Assert.ThrowsAsync<OpenDALException>(() => useAsync ? CopyAsync() : Task.Run(Copy, CT));

        Assert.Equal(ErrorCode.NotFound, error.Code);
        Assert.Equal("previous"u8.ToArray(), target.Op.Read("target"));
        Assert.Equal(abortOnDispose ? 0 : 1, target.CountStagedFiles());

        void Copy()
        {
            using var reader = OpenFailingSource();
            using var writer = OpenTarget();
            reader.CopyTo(writer);
            writer.Complete();
        }

        async Task CopyAsync()
        {
            await using var reader = OpenFailingSource();
            await using var writer = OpenTarget();
            await reader.CopyToAsync(writer, CT);
            await writer.CompleteAsync(CT);
        }

        // Without the argument, the staged file has to stay.
        OperatorOutputStream OpenTarget() => abortOnDispose
            ? target.Op.OpenWriteStream("target", bufferSize: 8, abortOnDispose: true)
            : target.Op.OpenWriteStream("target", bufferSize: 8);

        // Yields the rest of the first chunk and then fails.
        OperatorInputStream OpenFailingSource()
        {
            var reader = sourceOp.OpenReadStream("source", new ReadOptions { Chunk = 32 });
            Assert.NotEqual(-1, reader.ReadByte());
            sourceOp.Delete("source");
            return reader;
        }
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task OutputStream_FailedAbortOnDispose_DoesNotReplaceOriginalError(bool useAsync)
    {
        // Without atomic_write_dir, fs writes in place and cannot abort.
        using var fs = new TemporaryFs(atomicWrite: false);
        var original = new InvalidOperationException("original error");

        Assert.Same(original, await Record.ExceptionAsync(() => useAsync ? FailAsync() : Task.Run(Fail, CT)));

        using var output = OpenUnfinishedWrite();
        var first = Assert.Throws<OpenDALException>(output.Abort);
        Assert.Equal(ErrorCode.Unsupported, first.Code);
        Assert.Throws<OpenDALException>(output.Abort);
        Assert.Same(first, Assert.Throws<InvalidOperationException>(output.Flush).InnerException);

        void Fail()
        {
            using var output = OpenUnfinishedWrite();
            throw original;
        }

        async Task FailAsync()
        {
            await using var output = OpenUnfinishedWrite();
            throw original;
        }

        OperatorOutputStream OpenUnfinishedWrite()
        {
            var output = fs.Op.OpenWriteStream("target", abortOnDispose: true);
            output.Write("partial"u8);
            output.Flush();
            return output;
        }
    }

    [Theory]
    [MemberData(nameof(ThreeFlags))]
    public async Task OutputStream_CompletedAfterItsWrapper_KeepsAllContent(
        bool gzip, bool useAsync, bool abortOnDispose)
    {
        using var op = new Operator("memory");
        var text = string.Concat(Enumerable.Range(0, 10_000).Select(i => $"line {i}\n"));

        using var output = op.OpenWriteStream("wrapped", abortOnDispose: abortOnDispose);
        var wrapper = gzip
            ? new StreamWriter(new GZipStream(output, CompressionMode.Compress, leaveOpen: true))
            : new StreamWriter(output, leaveOpen: true);
        wrapper.Write(text);

        // The wrapper writes its last bytes when it is disposed.
        if (useAsync)
        {
            await wrapper.DisposeAsync();
            await output.CompleteAsync(CT);
        }
        else
        {
            wrapper.Dispose();
            output.Complete();
        }

        // Nothing is left to abort after the commit.
        await DisposeAsync(output, useAsync);

        Stream stored = op.OpenReadStream("wrapped");
        using var reader = new StreamReader(gzip ? new GZipStream(stored, CompressionMode.Decompress) : stored);
        Assert.Equal(text, await reader.ReadToEndAsync(CT));
    }

    [Theory(Timeout = 30_000)]
    [InlineData(false, false, false)]
    [InlineData(false, true, false)]
    [InlineData(false, true, true)]
    [InlineData(true, false, false)]
    [InlineData(true, true, false)]
    [InlineData(true, true, true)]
    public async Task OutputStream_WrapperDisposedAfterFailedWrite_ReportsTheCause(
        bool gzip, bool useAsync, bool cancel)
    {
        using var op = new Operator("memory");
        using var throttled = op.WithLayer(new ThrottleLayer(bandwidth: 1, burst: 64));

        // A native write of 128 bytes exceeds the burst and fails. One of 64 bytes
        // uses up the quota, so the call cannot finish before it is canceled.
        using var output = throttled.OpenWriteStream("target", bufferSize: cancel ? 64 : 128);
        var wrapper = gzip
            ? new StreamWriter(new GZipStream(output, CompressionMode.Compress, leaveOpen: true))
            : new StreamWriter(output, leaveOpen: true);
        // GZipStream has to write before it is disposed, so give it random text.
        var text = Convert.ToBase64String(RandomNumberGenerator.GetBytes(100_000));
        using var cancelCts = CancellationTokenSource.CreateLinkedTokenSource(CT);
        Exception? cause = null;

        var reported = await Assert.ThrowsAsync<InvalidOperationException>(useAsync ? WriteAsync : Write);

        Assert.Equal(cancel ? typeof(TaskCanceledException) : typeof(OpenDALException), cause?.GetType());
        Assert.Same(cause, reported.InnerException);

        if (cancel)
        {
            // The abort waits for the native write, which is still running.
            _ = output.AbortAsync();
            Assert.Same(cause, Assert.Throws<InvalidOperationException>(output.Flush).InnerException);
        }

        Task Write()
        {
            using (wrapper)
            {
                cause = Record.Exception(() => wrapper.Write(text));
            }

            return Task.CompletedTask;
        }

        async Task WriteAsync()
        {
            await using (wrapper)
            {
                var write = wrapper.WriteAsync(text.AsMemory(), cancelCts.Token);
                if (cancel)
                {
                    cancelCts.Cancel();
                }

                cause = await Record.ExceptionAsync(() => write);
            }
        }
    }

    private static async Task DisposeAsync(OperatorOutputStream output, bool useAsync)
    {
        if (useAsync)
        {
            await output.DisposeAsync();
        }
        else
        {
            output.Dispose();
        }
    }

    private static void ForceFullCollectionUntilCollected(params WeakReference[] refs)
    {
        for (var attempt = 0; attempt < 20; attempt++)
        {
            GC.Collect(GC.MaxGeneration, GCCollectionMode.Forced, blocking: true, compacting: true);
            GC.WaitForPendingFinalizers();
            GC.Collect(GC.MaxGeneration, GCCollectionMode.Forced, blocking: true, compacting: true);

            var anyAlive = false;
            foreach (var r in refs)
            {
                if (r.IsAlive)
                {
                    anyAlive = true;
                    break;
                }
            }

            if (!anyAlive)
            {
                return;
            }

            Thread.Sleep(10);
        }
    }

    /// <summary>
    /// An fs operator over a temporary directory. With <c>atomicWrite</c>, a write
    /// stays in a separate staging directory until it is committed.
    /// </summary>
    private sealed class TemporaryFs : IDisposable
    {
        private readonly DirectoryInfo directory = Directory.CreateTempSubdirectory("opendal-stream-");
        private readonly DirectoryInfo staging;

        public TemporaryFs(bool atomicWrite, Executor? executor = null)
        {
            staging = directory.CreateSubdirectory("staging");
            var options = new Dictionary<string, string>
            {
                ["root"] = directory.CreateSubdirectory("storage").FullName,
            };
            if (atomicWrite)
            {
                options["atomic_write_dir"] = staging.FullName;
            }

            Op = new Operator("fs", options, executor);
        }

        public Operator Op { get; }

        public int CountStagedFiles() => staging.EnumerateFiles().Count();

        public void Dispose()
        {
            Op.Dispose();
            directory.Delete(recursive: true);
        }
    }
}
