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

using System.Runtime.CompilerServices;
using System.Runtime.InteropServices;
using OpenDAL.Interop.Result;

namespace OpenDAL;

internal sealed class OutputStreamHandle : SafeHandle
{
    internal OutputStreamHandle(IntPtr nativeHandle) : base(IntPtr.Zero, true)
    {
        if (nativeHandle == IntPtr.Zero)
        {
            throw new ArgumentException("Native output stream handle must not be zero.", nameof(nativeHandle));
        }

        SetHandle(nativeHandle);
    }

    public override bool IsInvalid => handle == IntPtr.Zero;

    protected override bool ReleaseHandle()
    {
        NativeMethods.operator_output_stream_free(handle);
        return true;
    }
}

/// <summary>
/// Write-only stream over an OpenDAL path.
/// </summary>
public sealed class OperatorOutputStream : Stream
{
    internal const int DefaultBufferSize = 16 * 1024; // 16 KiB

    private enum WriteState
    {
        Open,
        Completed,
        Abandoned,
        Aborting,
        Aborted,
    }

    private readonly OutputStreamHandle handle;
    private readonly byte[] buffer;
    private WriteState writeState;
    private int buffered;
    private bool disposed;

    internal OperatorOutputStream(OutputStreamHandle handle, byte[] buffer)
    {
        ArgumentNullException.ThrowIfNull(handle);
        if (handle.IsInvalid)
        {
            throw new ArgumentException("Native output stream handle must not be zero.", nameof(handle));
        }

        ArgumentNullException.ThrowIfNull(buffer);
        if (buffer.Length == 0)
        {
            throw new ArgumentOutOfRangeException(nameof(buffer), "Buffer size must be greater than zero.");
        }

        this.handle = handle;
        this.buffer = buffer;
    }

    public override bool CanRead => false;

    public override bool CanSeek => false;

    public override bool CanWrite => !disposed && writeState == WriteState.Open;

    public override long Length => throw new NotSupportedException();

    public override long Position
    {
        get => throw new NotSupportedException();
        set => throw new NotSupportedException();
    }

    public override void Write(byte[] source, int offset, int count)
    {
        ArgumentNullException.ThrowIfNull(source);
        Write(source.AsSpan(offset, count));
    }

    public override void Write(ReadOnlySpan<byte> source)
    {
        ThrowIfNotWritable();
        while (!source.IsEmpty)
        {
            var writable = buffer.Length - buffered;
            if (writable == 0)
            {
                FlushBuffered();
                writable = buffer.Length;
            }

            var take = Math.Min(writable, source.Length);
            source[..take].CopyTo(buffer.AsSpan(buffered));
            buffered += take;
            source = source[take..];
        }
    }

    public override Task WriteAsync(byte[] buffer, int offset, int count, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(buffer);
        return WriteAsync(buffer.AsMemory(offset, count), cancellationToken).AsTask();
    }

    public override async ValueTask WriteAsync(ReadOnlyMemory<byte> source, CancellationToken cancellationToken = default)
    {
        ThrowIfNotWritable();
        cancellationToken.ThrowIfCancellationRequested();

        while (!source.IsEmpty)
        {
            var writable = buffer.Length - buffered;
            if (writable == 0)
            {
                await FlushBufferedAsync(cancellationToken).ConfigureAwait(false);
                writable = buffer.Length;
            }

            var take = Math.Min(writable, source.Length);
            source.Span[..take].CopyTo(buffer.AsSpan(buffered));
            buffered += take;
            source = source[take..];
        }
    }

    /// <summary>
    /// Pushes buffered bytes to the native writer.
    /// </summary>
    /// <remarks>
    /// This does not persist the content: the backend finalizes the write
    /// only when the stream completes, through <see cref="Complete"/>,
    /// <see cref="CompleteAsync"/>, or disposal.
    /// </remarks>
    public override void Flush()
    {
        ThrowIfNotWritable();
        FlushBuffered();
        var result = NativeMethods.operator_output_stream_flush(handle);
        Operator.ThrowIfErrorAndRelease(result);
    }

    /// <inheritdoc cref="Flush" />
    public override async Task FlushAsync(CancellationToken cancellationToken)
    {
        ThrowIfNotWritable();
        cancellationToken.ThrowIfCancellationRequested();
        await FlushBufferedAsync(cancellationToken).ConfigureAwait(false);
        var result = NativeMethods.operator_output_stream_flush(handle);
        Operator.ThrowIfErrorAndRelease(result);
    }

    /// <summary>
    /// Flushes buffered bytes and finalizes the write, persisting the
    /// content.
    /// </summary>
    /// <remarks>
    /// Errors surface here, so prefer completing explicitly over relying on
    /// disposal, which can only close best-effort. After completion the
    /// stream rejects further writes and disposal just releases native
    /// resources.
    /// </remarks>
    /// <exception cref="ObjectDisposedException">The stream has been disposed.</exception>
    /// <exception cref="InvalidOperationException">The stream no longer accepts writes.</exception>
    /// <exception cref="OpenDALException">Native close fails.</exception>
    public void Complete()
    {
        ThrowIfNotWritable();
        FlushBuffered();
        try
        {
            var result = NativeMethods.operator_output_stream_close(handle);
            Operator.ThrowIfErrorAndRelease(result);
        }
        catch
        {
            writeState = WriteState.Abandoned;
            throw;
        }

        writeState = WriteState.Completed;
    }

    /// <inheritdoc cref="Complete" />
    /// <param name="cancellationToken">Cancellation token for the managed task.</param>
    public async Task CompleteAsync(CancellationToken cancellationToken = default)
    {
        ThrowIfNotWritable();
        cancellationToken.ThrowIfCancellationRequested();
        await FlushBufferedAsync(cancellationToken).ConfigureAwait(false);

        var context = AsyncStateRegistry.Register<bool>(out var state);
        OpenDALResult submit;
        unsafe
        {
            submit = NativeMethods.operator_output_stream_close_async(
                handle, &OnStreamWriteCompleted, context);
        }

        try
        {
            Operator.ThrowIfErrorAndRelease(submit);
        }
        catch
        {
            AsyncStateRegistry.Unregister(context);
            writeState = WriteState.Abandoned;
            throw;
        }

        state.BindCancellation(cancellationToken);
        try
        {
            await state.Completion.Task.ConfigureAwait(false);
        }
        catch
        {
            writeState = WriteState.Abandoned;
            throw;
        }

        writeState = WriteState.Completed;
    }

    /// <summary>
    /// Discards buffered bytes and asks the backend to clean up the unfinished write.
    /// </summary>
    /// <remarks>
    /// Already visible data may remain. Abort can be retried after a cleanup
    /// failure. Once abort starts, the stream rejects writes and disposal only
    /// releases the native handle.
    /// </remarks>
    /// <exception cref="ObjectDisposedException">The stream has been disposed.</exception>
    /// <exception cref="InvalidOperationException">The stream was completed, was aborted, or is aborting.</exception>
    /// <exception cref="OpenDALException">Backend cleanup fails.</exception>
    public void Abort()
    {
        BeginAbort();
        try
        {
            Operator.ThrowIfErrorAndRelease(NativeMethods.operator_output_stream_abort(handle));
            writeState = WriteState.Aborted;
        }
        catch
        {
            writeState = WriteState.Abandoned;
            throw;
        }
    }

    /// <inheritdoc cref="Abort" />
    /// <returns>A task that completes when the backend reports the cleanup result.</returns>
    public async Task AbortAsync()
    {
        BeginAbort();
        var context = AsyncStateRegistry.Register<bool>(out var state);
        try
        {
            OpenDALResult submit;
            unsafe
            {
                submit = NativeMethods.operator_output_stream_abort_async(
                    handle, &OnStreamWriteCompleted, context);
            }

            Operator.ThrowIfErrorAndRelease(submit);
            await state.Completion.Task.ConfigureAwait(false);
            writeState = WriteState.Aborted;
        }
        catch
        {
            AsyncStateRegistry.Unregister(context);
            writeState = WriteState.Abandoned;
            throw;
        }
    }

    private void BeginAbort()
    {
        ThrowIfTerminated();
        buffered = 0;
        writeState = WriteState.Aborting;
    }

    /// <summary>
    /// Pushes the managed buffer to the native writer without blocking the
    /// calling thread.
    /// </summary>
    private async ValueTask FlushBufferedAsync(CancellationToken cancellationToken)
    {
        if (buffered == 0)
        {
            return;
        }

        var context = AsyncStateRegistry.Register<bool>(out var state);
        OpenDALResult submit;
        unsafe
        {
            submit = NativeMethods.operator_output_stream_write_async(
                handle, buffer, (nuint)buffered, &OnStreamWriteCompleted, context);
        }

        try
        {
            Operator.ThrowIfErrorAndRelease(submit);
        }
        catch
        {
            AsyncStateRegistry.Unregister(context);
            writeState = WriteState.Abandoned;
            buffered = 0;
            throw;
        }

        state.BindCancellation(cancellationToken);
        try
        {
            await state.Completion.Task.ConfigureAwait(false);
        }
        catch
        {
            // The submitted bytes already belong to the native writer, so the
            // stream cannot tell what landed. Poison it rather than risk
            // flushing the same bytes twice.
            writeState = WriteState.Abandoned;
            buffered = 0;
            throw;
        }

        buffered = 0;
    }

    /// <summary>
    /// Native callback invoked when an asynchronous stream write finishes.
    /// </summary>
    [UnmanagedCallersOnly(CallConvs = [typeof(CallConvCdecl)])]
    private static void OnStreamWriteCompleted(long context, OpenDALResult result)
    {
        Operator.CompleteAsyncCallback(context, result);
    }

    public override int Read(byte[] buffer, int offset, int count)
    {
        throw new NotSupportedException();
    }

    public override long Seek(long offset, SeekOrigin origin)
    {
        throw new NotSupportedException();
    }

    public override void SetLength(long value)
    {
        throw new NotSupportedException();
    }

    private void FlushBuffered()
    {
        if (buffered == 0)
        {
            return;
        }

        try
        {
            var result = NativeMethods.operator_output_stream_write(handle, buffer, (nuint)buffered);
            Operator.ThrowIfErrorAndRelease(result);
        }
        catch
        {
            writeState = WriteState.Abandoned;
            buffered = 0;
            throw;
        }

        buffered = 0;
    }

    private void ThrowIfNotWritable()
    {
        ThrowIfTerminated();
        if (writeState == WriteState.Abandoned)
        {
            throw new InvalidOperationException(
                "The stream no longer accepts writes after a failed flush, close, or abort.");
        }
    }

    private void ThrowIfTerminated()
    {
        ObjectDisposedException.ThrowIf(disposed || handle.IsInvalid, this);
        switch (writeState)
        {
            case WriteState.Completed:
                throw new InvalidOperationException("The stream was already completed. Open a new write stream for further writes.");
            case WriteState.Aborting:
                throw new InvalidOperationException("An abort is in progress.");
            case WriteState.Aborted:
                throw new InvalidOperationException("The stream was already aborted. Open a new write stream for further writes.");
        }
    }

    /// <summary>
    /// Releases the stream. For an open stream, disposal closes the write
    /// best-effort. Call <see cref="Complete"/> or <see cref="CompleteAsync"/>
    /// to observe close errors. After abort or a failed flush or close,
    /// disposal releases the handle without committing the write.
    /// </summary>
    protected override void Dispose(bool disposing)
    {
        if (!disposed)
        {
            try
            {
                if (disposing && writeState == WriteState.Open)
                {
                    FlushBuffered();
                    var close = NativeMethods.operator_output_stream_close(handle);
                    Operator.ThrowIfErrorAndRelease(close);
                }
            }
            catch
            {
                // Best-effort close only; Complete() is the throwing path.
            }
            finally
            {
                buffered = 0;
                disposed = true;
                if (disposing)
                {
                    handle.Dispose();
                }
            }
        }

        base.Dispose(disposing);
    }

    /// <inheritdoc cref="Dispose(bool)" />
    public override async ValueTask DisposeAsync()
    {
        if (!disposed && writeState == WriteState.Open)
        {
            try
            {
                await CompleteAsync().ConfigureAwait(false);
            }
            catch
            {
                // Best-effort close only; CompleteAsync() is the throwing path.
            }
        }

        Dispose();
        GC.SuppressFinalize(this);
    }
}
