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
/// <remarks>
/// Only <see cref="Complete"/> and <see cref="CompleteAsync"/> commit the write.
/// Disposing or closing the stream without completing it discards the write.
/// If a failed or canceled call makes the stream unusable, later writes throw an
/// <see cref="InvalidOperationException"/> with the first error as its inner
/// exception.
/// </remarks>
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
    private bool abortOnDispose;
    private WriteState writeState;
    private Exception? failure;
    private int buffered;
    private bool disposed;

    internal OperatorOutputStream(OutputStreamHandle handle, byte[] buffer, bool abortOnDispose)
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
        this.abortOnDispose = abortOnDispose;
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
    /// This does not commit the write. Only <see cref="Complete"/> and
    /// <see cref="CompleteAsync"/> do. A backend that writes in place can
    /// expose the pushed bytes earlier.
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
    /// Flushes buffered bytes and commits the write, persisting the content.
    /// </summary>
    /// <remarks>
    /// Nothing else commits the write, so call this method or
    /// <see cref="CompleteAsync"/> before disposing the stream. After completion
    /// the stream rejects further writes and disposal just releases native
    /// resources. After an error the write may still have been committed, for
    /// example if the response was lost.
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
        catch (Exception error)
        {
            Abandon(error);
            throw;
        }

        writeState = WriteState.Completed;
    }

    /// <inheritdoc cref="Complete" />
    /// <param name="cancellationToken">
    /// Cancellation token for the managed task. Cancellation does not stop the
    /// native operation, so a canceled call may still commit the write.
    /// </param>
    public async Task CompleteAsync(CancellationToken cancellationToken = default)
    {
        ThrowIfNotWritable();
        cancellationToken.ThrowIfCancellationRequested();
        await FlushBufferedAsync(cancellationToken).ConfigureAwait(false);

        var context = AsyncStateRegistry.Register<bool>(out var state);
        try
        {
            OpenDALResult submit;
            unsafe
            {
                submit = NativeMethods.operator_output_stream_close_async(
                    handle, &OnStreamWriteCompleted, context);
            }

            Operator.ThrowIfErrorAndRelease(submit);
        }
        catch (Exception error)
        {
            AsyncStateRegistry.Unregister(context);
            Abandon(error);
            throw;
        }

        state.BindCancellation(cancellationToken);
        try
        {
            await state.Completion.Task.ConfigureAwait(false);
        }
        catch (Exception error)
        {
            Abandon(error);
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
        catch (Exception error)
        {
            Abandon(error);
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
        catch (Exception error)
        {
            AsyncStateRegistry.Unregister(context);
            Abandon(error);
            throw;
        }
    }

    private void BeginAbort()
    {
        ThrowIfTerminated();
        buffered = 0;
        // Disposal must not repeat an abort, even if this one fails.
        abortOnDispose = false;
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
        try
        {
            OpenDALResult submit;
            unsafe
            {
                submit = NativeMethods.operator_output_stream_write_async(
                    handle, buffer, (nuint)buffered, &OnStreamWriteCompleted, context);
            }

            Operator.ThrowIfErrorAndRelease(submit);
        }
        catch (Exception error)
        {
            AsyncStateRegistry.Unregister(context);
            Abandon(error);
            throw;
        }

        state.BindCancellation(cancellationToken);
        try
        {
            await state.Completion.Task.ConfigureAwait(false);
        }
        catch (Exception error)
        {
            // The submitted bytes already belong to the native writer, so the
            // stream cannot tell what landed. Poison it rather than risk
            // flushing the same bytes twice.
            Abandon(error);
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
        catch (Exception error)
        {
            Abandon(error);
            throw;
        }

        buffered = 0;
    }

    /// <summary>
    /// Stops accepting writes after an error and keeps the first one as the cause to
    /// report. A wrapper such as <see cref="StreamWriter"/> flushes the stream when
    /// it is disposed, and the exception from that call replaces the original one.
    /// </summary>
    private void Abandon(Exception error)
    {
        failure ??= error;
        buffered = 0;
        writeState = WriteState.Abandoned;
    }

    private void ThrowIfNotWritable()
    {
        ThrowIfTerminated();
        if (writeState == WriteState.Abandoned)
        {
            throw new InvalidOperationException(
                "The stream no longer accepts writes after a failed flush, close, or abort.", failure);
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
                throw new InvalidOperationException("An abort is in progress.", failure);
            case WriteState.Aborted:
                throw new InvalidOperationException(
                    "The stream was already aborted. Open a new write stream for further writes.", failure);
        }
    }

    /// <summary>
    /// Releases the stream without committing the write.
    /// </summary>
    /// <remarks>
    /// Unless the write completed, disposal discards buffered bytes, and the
    /// backend may keep what it already received, such as a staged file or a
    /// multipart upload. If the stream was opened with <c>abortOnDispose: true</c>,
    /// disposal also calls abort, unless that already happened, and ignores every
    /// error from it. The call waits for a native operation that is still running,
    /// for example after a canceled <see cref="CompleteAsync"/>.
    /// </remarks>
    protected override void Dispose(bool disposing)
    {
        if (!disposed)
        {
            try
            {
                if (disposing && abortOnDispose && writeState != WriteState.Completed)
                {
                    Abort();
                }
            }
            catch
            {
                // The caller may be handling another exception, which an error
                // from here would replace. Abort() is the throwing path.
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
        if (!disposed && abortOnDispose && writeState != WriteState.Completed)
        {
            try
            {
                await AbortAsync().ConfigureAwait(false);
            }
            catch
            {
                // Ignored for the same reason as in Dispose(bool).
            }
        }

        Dispose();
        GC.SuppressFinalize(this);
    }
}
