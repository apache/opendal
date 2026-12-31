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

using System.Reflection;
using System.Runtime.InteropServices;
using OpenDAL.Interop.Result;
using OpenDAL.Layer;
using OpenDAL.Options;

namespace OpenDAL.Tests;

/// <summary>
/// Covers panics inside storage operations. The operator under test panics on
/// paths containing <c>panic</c> and on the root path that <c>Check</c> lists,
/// and forwards other paths to the memory service.
/// </summary>
/// <remarks>
/// The tests that use this operator skip unless the native library is built with
/// <c>--features test-native-panics</c>. CI sets <c>OPENDAL_TEST_NATIVE_PANICS</c>
/// to <c>true</c>, so that a missing feature fails the job instead.
/// </remarks>
public sealed class NativePanicTest
{
    private const string LayerExport = "operator_layer_test_panic";

    private static readonly TimeSpan Limit = TimeSpan.FromSeconds(30);

    private static CancellationToken CT => TestContext.Current.CancellationToken;

    [DllImport("opendal_dotnet", EntryPoint = LayerExport, CallingConvention = CallingConvention.Cdecl)]
    private static extern OpenDALOperatorResult ApplyPanicLayer(Operator op);

    // Both tables map a native export to the operation that its panic message
    // names and to a call that reaches the export.
    private static readonly Dictionary<string, (string Operation, Action<Operator> Call)> SyncExports = new()
    {
        ["operator_stat_with_options"] = ("stat", op => op.Stat("panic")),
        ["operator_exists"] = ("stat", op => op.Exists("panic")),
        ["operator_check"] = ("list", op => op.Check()),
        ["operator_list_with_options"] = ("list", op => op.List("panic/")),
        ["operator_lister_next"] = ("list", op => op.EnumerateEntries("panic/").Count()),
        ["operator_read_with_options"] = ("read", op => op.Read("panic")),
        ["operator_input_stream_create"] = ("create", op => op.OpenReadStream("panic-create")),
        ["operator_input_stream_read_next"] = ("read", op =>
        {
            using var stream = op.OpenReadStream("panic");
            stream.ReadByte();
        }),
        ["operator_write_bytes_with_options"] = ("write", op => op.Write("panic", [1])),
        ["operator_write_with_options"] = ("write", op =>
        {
            using var buffer = op.AllocateWriteBuffer();
            buffer.GetSpan()[0] = 1;
            buffer.Advance(1);
            op.Write("panic", buffer);
        }),
        ["operator_output_stream_create"] = ("create", op => op.OpenWriteStream("panic-create")),
        ["operator_output_stream_write"] = ("write", op =>
        {
            using var stream = op.OpenWriteStream("panic");
            stream.WriteByte(1);
            stream.Flush();
        }),
        ["operator_output_stream_close"] = ("close", op =>
        {
            using var stream = op.OpenWriteStream("panic");
            stream.Complete();
        }),
        ["operator_output_stream_abort"] = ("abort", op =>
        {
            using var stream = op.OpenWriteStream("panic");
            stream.Abort();
        }),
        ["operator_delete_with_options"] = ("delete", op => op.Delete("panic")),
        ["operator_delete_many"] = ("delete", op => op.DeleteMany(["ok", "panic"])),
        ["operator_create_dir"] = ("create_dir", op => op.CreateDir("panic/")),
        ["operator_copy_with_options"] = ("copy", op => op.Copy("panic", "target")),
        ["operator_rename_with_options"] = ("rename", op => op.Rename("panic", "target")),
        ["operator_restore_with_options"] = ("restore", op => op.Restore("panic")),
        ["operator_compose_with_options"] = ("compose", op => op.Compose(["ok"], "panic")),
    };

    private static readonly Dictionary<string, (string Operation, Func<Operator, Task> Call)> AsyncExports = new()
    {
        ["operator_stat_with_options_async"] = ("stat", op => op.StatAsync("panic")),
        ["operator_exists_async"] = ("stat", op => op.ExistsAsync("panic")),
        ["operator_check_async"] = ("list", op => op.CheckAsync()),
        ["operator_list_with_options_async"] = ("list", op => op.ListAsync("panic/")),
        ["operator_lister_next_async"] = ("list", async op =>
        {
            await foreach (var _ in op.EnumerateEntriesAsync("panic/"))
            {
            }
        }),
        ["operator_read_with_options_async"] = ("read", op => op.ReadAsync("panic")),
        ["operator_input_stream_read_next_async"] = ("read", async op =>
        {
            await using var stream = op.OpenReadStream("panic");
            _ = await stream.ReadAsync(new byte[1]);
        }),
        ["operator_write_bytes_with_options_async"] = ("write", op => op.WriteAsync("panic", [1])),
        ["operator_write_with_options_async"] = ("write", async op =>
        {
            using var buffer = op.AllocateWriteBuffer();
            buffer.GetSpan()[0] = 1;
            buffer.Advance(1);
            await op.WriteAsync("panic", buffer);
        }),
        ["operator_output_stream_write_async"] = ("write", async op =>
        {
            await using var stream = op.OpenWriteStream("panic");
            await stream.WriteAsync(new byte[1]);
            await stream.FlushAsync();
        }),
        ["operator_output_stream_close_async"] = ("close", async op =>
        {
            await using var stream = op.OpenWriteStream("panic");
            await stream.CompleteAsync();
        }),
        ["operator_output_stream_abort_async"] = ("abort", async op =>
        {
            await using var stream = op.OpenWriteStream("panic");
            await stream.AbortAsync();
        }),
        ["operator_delete_with_options_async"] = ("delete", op => op.DeleteAsync("panic")),
        ["operator_delete_many_async"] = ("delete", op => op.DeleteManyAsync(["ok", "panic"])),
        ["operator_create_dir_async"] = ("create_dir", op => op.CreateDirAsync("panic/")),
        ["operator_copy_with_options_async"] = ("copy", op => op.CopyAsync("panic", "target")),
        ["operator_rename_with_options_async"] = ("rename", op => op.RenameAsync("panic", "target")),
        ["operator_restore_with_options_async"] = ("restore", op => op.RestoreAsync("panic")),
        ["operator_compose_with_options_async"] = ("compose", op => op.ComposeAsync(["ok"], "panic")),
        ["operator_presign_read_async"] = ("presign", op => op.PresignReadAsync("panic", TimeSpan.FromMinutes(1))),
        ["operator_presign_write_async"] = ("presign", op => op.PresignWriteAsync("panic", TimeSpan.FromMinutes(1))),
        ["operator_presign_stat_async"] = ("presign", op => op.PresignStatAsync("panic", TimeSpan.FromMinutes(1))),
        ["operator_presign_delete_async"] = ("presign", op => op.PresignDeleteAsync("panic", TimeSpan.FromMinutes(1))),
    };

    public static TheoryData<string> SyncExportNames => [.. SyncExports.Keys];

    public static TheoryData<string> AsyncExportNames => [.. AsyncExports.Keys];

    /// <summary>
    /// Fails when an asynchronous native export is added without a panic test for
    /// it and for its synchronous twin.
    /// </summary>
    [Fact]
    public void EveryStorageOperation_HasAPanicTest()
    {
        var exports = typeof(NativeMethods)
            .GetMethods(BindingFlags.Static | BindingFlags.Public | BindingFlags.NonPublic)
            .Select(method => method.Name)
            .ToHashSet();
        var asyncExports = exports.Where(name => name.EndsWith("_async", StringComparison.Ordinal)).ToHashSet();
        var syncTwins = asyncExports.Select(name => name[..^"_async".Length]).Where(exports.Contains);

        Assert.NotEmpty(asyncExports);
        Assert.Equal(asyncExports.Order(), AsyncExports.Keys.Order());
        Assert.Empty(syncTwins.Except(SyncExports.Keys));
    }

    [Theory]
    [MemberData(nameof(SyncExportNames))]
    public void SyncPanic_ThrowsAndLeavesOperatorsUsable(string export)
    {
        using var op = CreatePanickingOperator();
        var (operation, call) = SyncExports[export];

        AssertPanic(Assert.Throws<OpenDALPanicException>(() => call(op)), operation);

        AssertUsable(op);
        using var fresh = new Operator("memory");
        AssertUsable(fresh);

        static void AssertUsable(Operator op)
        {
            op.Write("ok", [1, 2, 3]);
            Assert.Equal([1, 2, 3], op.Read("ok"));
        }
    }

    [Theory]
    [MemberData(nameof(AsyncExportNames))]
    public async Task AsyncPanic_CompletesTheTaskAndLeavesOperatorsUsable(string export)
    {
        using var op = CreatePanickingOperator();
        var (operation, call) = AsyncExports[export];

        // Without containment the task never completes, so bound the wait.
        AssertPanic(await Assert.ThrowsAsync<OpenDALPanicException>(() => call(op).WaitAsync(Limit, CT)), operation);

        await AssertUsable(op);
        using var fresh = new Operator("memory");
        await AssertUsable(fresh);

        static async Task AssertUsable(Operator op)
        {
            await op.WriteAsync("ok", [1, 2, 3], cancellationToken: CT).WaitAsync(Limit, CT);
            Assert.Equal([1, 2, 3], await op.ReadAsync("ok", cancellationToken: CT).WaitAsync(Limit, CT));
        }
    }

    [Theory(Timeout = 30_000)]
    [InlineData(false, false)]
    [InlineData(false, true)]
    [InlineData(true, false)]
    [InlineData(true, true)]
    public async Task PanickedWriteStream_RejectsEveryLaterWrite(bool panicOnClose, bool useAsync)
    {
        using var op = CreatePanickingOperator(out var inner);
        using var _ = inner;

        await using (var stream = op.OpenWriteStream("panic"))
        {
            if (!panicOnClose)
            {
                stream.WriteByte(1);
            }

            // The native writer panics in its first call, which is the write if
            // there is something to write, and forwards every later call.
            var panic = await Assert.ThrowsAsync<OpenDALPanicException>(() => Complete(stream));

            Assert.False(stream.CanWrite);
            Assert.Throws<InvalidOperationException>(() => stream.WriteByte(1));
            await Assert.ThrowsAsync<InvalidOperationException>(() => stream.WriteAsync(new byte[1], CT).AsTask());
            Assert.Throws<InvalidOperationException>(stream.Flush);
            await Assert.ThrowsAsync<InvalidOperationException>(() => stream.FlushAsync(CT));
            Assert.Same(panic, Assert.Throws<InvalidOperationException>(stream.Complete).InnerException);
            await Assert.ThrowsAsync<InvalidOperationException>(() => stream.CompleteAsync(CT));
        }

        Assert.False(inner.Exists("panic"));

        async Task Complete(OperatorOutputStream stream)
        {
            if (useAsync)
            {
                await stream.CompleteAsync(CT);
            }
            else
            {
                stream.Complete();
            }
        }
    }

    [Fact(Timeout = 30_000)]
    public async Task PanickedWriteStream_CanAbortAndNeverCommits()
    {
        using var op = CreatePanickingOperator(out var inner);
        using var _ = inner;

        using (var stream = op.OpenWriteStream("panic-sync"))
        {
            stream.WriteByte(1);
            Assert.Throws<OpenDALPanicException>(stream.Flush);
            stream.Abort();
        }

        await using (var stream = op.OpenWriteStream("panic-async"))
        {
            await stream.WriteAsync(new byte[1], CT);
            await Assert.ThrowsAsync<OpenDALPanicException>(() => stream.FlushAsync(CT));
            await stream.AbortAsync();
        }

        // The abort on disposal panics, and disposal discards the panic.
        op.OpenWriteStream("panic-dispose", abortOnDispose: true).Dispose();
        await op.OpenWriteStream("panic-dispose", abortOnDispose: true).DisposeAsync();

        Assert.False(inner.Exists("panic-sync"));
        Assert.False(inner.Exists("panic-async"));
        Assert.False(inner.Exists("panic-dispose"));
    }

    [Fact(Timeout = 30_000)]
    public async Task PanickedAbort_CanBeRetried()
    {
        using var op = CreatePanickingOperator();

        using (var stream = op.OpenWriteStream("panic"))
        {
            Assert.Throws<OpenDALPanicException>(stream.Abort);
            Assert.False(stream.CanWrite);
            stream.Abort();
        }

        await using (var stream = op.OpenWriteStream("panic"))
        {
            var panic = await Assert.ThrowsAsync<OpenDALPanicException>(stream.AbortAsync);
            Assert.False(stream.CanWrite);
            await stream.AbortAsync();
            Assert.Same(panic, Assert.Throws<InvalidOperationException>(stream.Flush).InnerException);
        }
    }

    [Theory]
    [InlineData(false, false)]
    [InlineData(false, true)]
    [InlineData(true, false)]
    [InlineData(true, true)]
    public async Task PanickedAbort_IsNotRepeatedByDisposal(bool abortExplicitly, bool useAsync)
    {
        using var unlimited = CreatePanickingOperator(out var inner);
        using var _ = inner;
        using var limited = inner.WithLayer(new ConcurrentLimitLayer(1));
        using var op = limited.ApplyLayerResult(ApplyPanicLayer(limited));

        // The first abort panics before it reaches the inner writer. A second one
        // would reach it and wait for the permit that this stream holds.
        using var blocker = limited.OpenWriteStream("blocker");
        blocker.WriteByte(1);
        blocker.Flush();

        var stream = op.OpenWriteStream("panic", abortOnDispose: true);
        if (abortExplicitly)
        {
            Assert.Throws<OpenDALPanicException>(stream.Abort);
        }

        await Task.Run(
            async () =>
            {
                if (useAsync)
                {
                    await stream.DisposeAsync();
                }
                else
                {
                    stream.Dispose();
                }
            },
            CT).WaitAsync(Limit, CT);
    }

    [Theory(Timeout = 30_000)]
    [InlineData(false)]
    [InlineData(true)]
    public async Task PanickedReadStream_DoesNotReportTheEndOfData(bool useAsync)
    {
        using var op = CreatePanickingOperator(out var inner);
        using var _ = inner;
        inner.Write("panic", [1, 2, 3]);
        await using var stream = op.OpenReadStream("panic");

        await Assert.ThrowsAsync<OpenDALPanicException>(Read);

        // The second read must neither return 0 nor resume the stream.
        await Assert.ThrowsAsync<OpenDALPanicException>(Read);

        async Task<int> Read()
        {
            return useAsync ? await stream.ReadAsync(new byte[1], CT) : stream.Read(new byte[1]);
        }
    }

    [Theory(Timeout = 30_000)]
    [InlineData(false, false)]
    [InlineData(false, true)]
    [InlineData(true, false)]
    public async Task PanickedCopy_LeavesNoPartialObject(bool abortOnDispose, bool abortExplicitly)
    {
        using var op = CreatePanickingOperator(out var inner);
        using var _ = inner;
        inner.Write("panic", [1, 2, 3]);

        await Assert.ThrowsAsync<OpenDALPanicException>(Copy);

        Assert.False(inner.Exists("copy"));

        // The header is written before the source panics. Only CompleteAsync, which
        // the copy never reaches, commits it.
        async Task Copy()
        {
            await using var reader = op.OpenReadStream("panic");
            await using var writer = op.OpenWriteStream("copy", abortOnDispose: abortOnDispose);
            try
            {
                await writer.WriteAsync("header"u8.ToArray(), CT);
                await reader.CopyToAsync(writer, CT);
                await writer.CompleteAsync(CT);
            }
            catch when (abortExplicitly)
            {
                await writer.AbortAsync();
                throw;
            }
        }
    }

    [Fact]
    public async Task PanickedChunk_FailsTheWholeConcurrentRead()
    {
        using var op = CreatePanickingOperator(out var inner);
        using var _ = inner;
        inner.Write("panic", new byte[64]);

        // The core reads chunks on tasks of its own. Only one of them panics.
        var error = await Assert.ThrowsAsync<OpenDALPanicException>(
            () => op.ReadAsync("panic", new ReadOptions { Length = 64, Chunk = 8, Concurrent = 4 }, CT)
                .WaitAsync(Limit, CT));

        AssertPanic(error, "read");
    }

    [Fact]
    public async Task ConcurrentPanics_DoNotDisturbOtherOperations()
    {
        // One worker thread, so a panic that took it down would stall the rest.
        using var executor = new Executor(1);
        using var op = CreatePanickingOperator(out var inner, executor);
        using var _ = inner;
        await op.WriteAsync("ok", [1, 2, 3], cancellationToken: CT);

        await Task.WhenAll(Enumerable.Range(0, 20).Select(async i =>
        {
            if (i % 2 == 0)
            {
                Assert.Equal([1, 2, 3], await op.ReadAsync("ok", cancellationToken: CT));
            }
            else
            {
                await Assert.ThrowsAsync<OpenDALPanicException>(() => op.StatAsync("panic", cancellationToken: CT));
            }
        })).WaitAsync(Limit, CT);
    }

    [Fact]
    public async Task CanceledPanics_DoNotDisturbOtherOperations()
    {
        using var executor = new Executor(1);
        using var op = CreatePanickingOperator(out var inner, executor);
        using var _ = inner;

        for (var i = 0; i < 100; i++)
        {
            using var cancellation = CancellationTokenSource.CreateLinkedTokenSource(CT);
            var pending = op.StatAsync("panic", cancellationToken: cancellation.Token);
            cancellation.Cancel();

            // Canceling does not stop the native operation, so either can win.
            var error = await Record.ExceptionAsync(() => pending.WaitAsync(Limit, CT));
            Assert.True(error is OperationCanceledException or OpenDALPanicException, $"unexpected result: {error}");
        }

        await op.WriteAsync("ok", [1, 2, 3], cancellationToken: CT).WaitAsync(Limit, CT);
        Assert.Equal([1, 2, 3], await op.ReadAsync("ok", cancellationToken: CT).WaitAsync(Limit, CT));
    }

    private static void AssertPanic(OpenDALPanicException error, string operation)
    {
        Assert.Equal($"native code panicked: panic during {operation}", error.Message);
    }

    private static Operator CreatePanickingOperator()
    {
        var op = CreatePanickingOperator(out var inner);
        inner.Dispose();
        return op;
    }

    private static Operator CreatePanickingOperator(out Operator inner, Executor? executor = null)
    {
        var library = NativeLibrary.Load("opendal_dotnet", typeof(Operator).Assembly, null);
        Assert.SkipUnless(
            NativeLibrary.TryGetExport(library, LayerExport, out _)
                || Environment.GetEnvironmentVariable("OPENDAL_TEST_NATIVE_PANICS") == "true",
            "The native library was built without the test-native-panics feature.");

        inner = new Operator("memory", executor: executor);
        return inner.ApplyLayerResult(ApplyPanicLayer(inner));
    }
}
