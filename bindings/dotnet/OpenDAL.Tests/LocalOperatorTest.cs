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

using System.Buffers;
using OpenDAL.Options;

namespace OpenDAL.Tests;

public sealed class LocalOperatorTest
{
    private static CancellationToken CT => TestContext.Current.CancellationToken;

    [Fact]
    public void ComposeBehavior_NullSource_RejectsArguments()
    {
        using var op = new Operator("memory");
        Assert.Throws<ArgumentException>(() => op.Compose([null!], "compose-null"));
    }

    [Fact]
    public void DeleteBehavior_DeleteMany_RejectsNullTarget()
    {
        using var op = new Operator("memory");
        Assert.Throws<ArgumentException>(() => op.DeleteMany(["delete-many-null", null!]));
    }

    [Fact]
    public async Task ReadBehavior_ConsumeCallback_RejectsNullConsumer()
    {
        using var op = new Operator("memory");
        var path = "read-consume-arguments";

        Assert.Throws<ArgumentNullException>(() => op.Read(
            path, (Func<ReadOnlySequence<byte>, byte[]>)null!));
        await Assert.ThrowsAsync<ArgumentNullException>(() => op.ReadAsync(
            path, (Func<ReadOnlySequence<byte>, byte[]>)null!, cancellationToken: CT));
    }

    [Fact]
    public void ReadBehavior_WithSuffixLengthAndOffset_RejectsOptions()
    {
        using var op = new Operator("memory");
        var ex = Assert.Throws<ArgumentException>(
            () => op.Read("read-suffix-offset", new ReadOptions { Offset = 1, SuffixLength = 1 }));
        Assert.Equal("SuffixLength", ex.ParamName);
    }

    [Fact]
    public async Task WriteBehavior_FillCallback_RejectsInvalidArguments()
    {
        using var op = new Operator("memory");
        var path = "write-fill-arguments";

        await Assert.ThrowsAsync<ArgumentNullException>(() => op.WriteAsync(
            path, (Action<IBufferWriter<byte>>)null!, cancellationToken: CT));
        await Assert.ThrowsAsync<ArgumentOutOfRangeException>(() => op.WriteAsync(
            path, _ => { }, sizeHint: -1, cancellationToken: CT));
    }

    [Theory]
    [InlineData(0)]
    [InlineData(-1)]
    public void StreamBehavior_OpenWriteStream_NonPositiveBufferSize_ThrowsArgumentOutOfRange(int bufferSize)
    {
        using var op = new Operator("memory");
        var path = "stream-invalid-buffer-size";
        Assert.Throws<ArgumentOutOfRangeException>(() => op.OpenWriteStream(path, bufferSize: bufferSize));
    }

    [Fact]
    public async Task WriteBehavior_OptionsLargerThanStackBuffer_RoundTripAsync()
    {
        using var op = new Operator("memory");

        // Well past the stack buffer, so the options go through native memory
        // instead. ASCII only, since it travels as an HTTP header.
        var contentType = $"text/x-{new string('a', 1024)}";
        var syncPath = "write-large-options";
        var asyncPath = "write-large-options-async";

        op.Write(syncPath, new byte[] { 1 }, new WriteOptions { ContentType = contentType });
        await op.WriteAsync(asyncPath, new byte[] { 1 }, new WriteOptions { ContentType = contentType }, CT);

        Assert.Equal(contentType, (await op.StatAsync(syncPath, cancellationToken: CT)).ContentType);
        Assert.Equal(contentType, (await op.StatAsync(asyncPath, cancellationToken: CT)).ContentType);
    }

    [Fact]
    public async Task WriteBehavior_ConcurrentWrites_KeepEachCallsOptionsAsync()
    {
        using var op = new Operator("memory");

        // Each call writes its options into a buffer of its own, so
        // concurrent calls must never see each other's options.
        var writes = Enumerable.Range(0, 1000).Select(i => Task.Run(async () =>
        {
            var path = $"write-concurrent-{i}";
            var options = new WriteOptions { ContentType = $"text/x-{i}-{new string('a', i % 64)}" };
            if (i % 2 == 0)
            {
                op.Write(path, new byte[] { 1 }, options);
            }
            else
            {
                await op.WriteAsync(path, new byte[] { 1 }, options, CT);
            }

            var meta = await op.StatAsync(path, cancellationToken: CT);
            Assert.Equal(options.ContentType, meta.ContentType);
        }, CT));

        await Task.WhenAll(writes);
    }

    [Fact]
    public async Task DeleteBehavior_ConcurrentDeleteMany_DeletesOnlyEachCallsTargetsAsync()
    {
        using var op = new Operator("memory");

        const int calls = 128;
        const int filesPerCall = 4;
        // Missing paths are cheap to delete and fill each call with several
        // full native batches plus a partial one, so calls serialize both
        // batches that outgrow a thread's reused buffer and batches that fit.
        const int targetsPerCall = 1000;
        var dir = "delete-many-concurrent/";
        string FilePath(int call, int file) => $"{dir}call-{call:D3}/file-{file:D3}";

        // The last call's files are never targeted and must survive.
        for (var call = 0; call <= calls; call++)
        {
            for (var file = 0; file < filesPerCall; file++)
            {
                await op.WriteAsync(FilePath(call, file), new byte[1], cancellationToken: CT);
            }
        }

        var deletions = Enumerable.Range(0, calls).Select(call => Task.Run(() => op.DeleteManyAsync(
            Enumerable.Range(0, targetsPerCall).Select(file => new DeleteInput(FilePath(call, file))), CT), CT));
        await Task.WhenAll(deletions);

        var remaining = op.List(dir, new ListOptions { Recursive = true })
            .Where(e => e.Metadata.IsFile)
            .Select(e => e.Path)
            .ToList();
        Assert.Equal(filesPerCall, remaining.Count);
        Assert.All(remaining, path => Assert.Contains($"call-{calls:D3}/", path));
    }

    [Theory]
    [InlineData("memory")]
    [InlineData("fs")]
    public void NonRecursiveDelete_PreservesTreeUntilRecursiveDelete(string scheme)
    {
        using var storage = new LocalStorage(scheme);
        var op = storage.Operator;

        var dir = "recursive-delete/";

        op.Write($"{dir}a.txt", new byte[16]);
        op.Write($"{dir}nested/b.txt", new byte[16]);
        var error = Assert.Throws<OpenDALException>(() => op.Delete(dir));
        Assert.Equal(ErrorCode.Unexpected, error.Code);
        Assert.Equal(16, op.Read($"{dir}nested/b.txt").Length);

        op.Delete(dir, new DeleteOptions { Recursive = true });

        var entries = op.List(dir, new ListOptions { Recursive = true });
        Assert.Empty(entries);
    }

    [Theory]
    [InlineData("memory")]
    [InlineData("fs")]
    public async Task NonRecursiveDelete_PreservesTreeUntilRecursiveDeleteAsync(string scheme)
    {
        using var storage = new LocalStorage(scheme);
        var op = storage.Operator;

        var dir = "recursive-delete-async/";

        await op.WriteAsync($"{dir}a.txt", new byte[16], cancellationToken: CT);
        await op.WriteAsync($"{dir}nested/b.txt", new byte[16], cancellationToken: CT);
        var error = await Assert.ThrowsAsync<OpenDALException>(() => op.DeleteAsync(dir, cancellationToken: CT));
        Assert.Equal(ErrorCode.Unexpected, error.Code);
        Assert.Equal(16, (await op.ReadAsync($"{dir}nested/b.txt", cancellationToken: CT)).Length);

        await op.DeleteAsync(dir, new DeleteOptions { Recursive = true }, CT);

        var entries = await op.ListAsync(dir, new ListOptions { Recursive = true }, CT);
        Assert.Empty(entries);
    }

    private sealed class LocalStorage : IDisposable
    {
        private readonly DirectoryInfo? root;
        public Operator Operator { get; }

        public LocalStorage(string scheme)
        {
            if (scheme == "fs")
            {
                root = Directory.CreateTempSubdirectory();
                Operator = new Operator(scheme, new Dictionary<string, string> { ["root"] = root.FullName });
            }
            else
            {
                Operator = new Operator(scheme);
            }
        }

        public void Dispose()
        {
            Operator.Dispose();
            root?.Delete(true);
        }
    }
}
